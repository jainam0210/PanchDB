package snapshot

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash"
	"hash/crc32"
	"io"
	"io/fs"

	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/internal/wal"
)

const (
	headerSize  = 4 + 4 + 8 + 8
	trailerSize = 4
)

var table = crc32.MakeTable(crc32.Castagnoli)
var le = binary.LittleEndian

func header(p wal.Position) []byte {
	b := le.AppendUint32([]byte("PSNP"), 1)
	b = le.AppendUint64(b, p.Index)
	return le.AppendUint64(b, p.Term)
}

func encode(w io.Writer, p wal.Position, body io.WriterTo) error {
	sum := crc32.New(table)
	out := io.MultiWriter(w, sum)
	if _, err := out.Write(header(p)); err != nil {
		return err
	}
	if _, err := body.WriteTo(out); err != nil {
		return err
	}
	_, err := w.Write(le.AppendUint32(nil, sum.Sum32()))
	return err
}

type rawReader struct {
	*io.SectionReader
	io.Closer
}

func openRaw(d vfs.FS, name string) (*rawReader, error) {
	f, err := d.Open(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	size, err := f.Size()
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return &rawReader{io.NewSectionReader(f, 0, size), f}, nil
}

type bodyReader struct {
	r io.Reader
	io.Closer
	sum       hash.Hash32
	want      uint32
	remaining int64
}

func decode(raw *rawReader, p wal.Position) (*bodyReader, error) {
	size := raw.Size()
	if size < headerSize+trailerSize {
		return nil, ErrCorrupt
	}
	var h [headerSize]byte
	var tail [trailerSize]byte
	if _, err := raw.ReadAt(h[:], 0); err != nil {
		return nil, err
	}
	if !bytes.Equal(h[:], header(p)) {
		return nil, ErrCorrupt
	}
	if _, err := raw.ReadAt(tail[:], size-trailerSize); err != nil {
		return nil, err
	}
	sum := crc32.New(table)
	sum.Write(h[:])
	n := size - headerSize - trailerSize
	body := io.NewSectionReader(raw, headerSize, n)
	return &bodyReader{io.TeeReader(body, sum), raw, sum, le.Uint32(tail[:]), n}, nil
}

func (b *bodyReader) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	b.remaining -= int64(n)
	if err == io.EOF && (b.remaining != 0 || b.sum.Sum32() != b.want) {
		err = ErrCorrupt
	}
	return n, err
}

func verify(d vfs.FS, name string, p wal.Position) (Info, error) {
	raw, err := openRaw(d, name)
	if err != nil {
		return Info{}, err
	}
	r, err := decode(raw, p)
	if err == nil {
		_, err = io.Copy(io.Discard, r)
	}
	if err = errors.Join(err, raw.Close()); err != nil {
		return Info{}, err
	}
	return Info{p, raw.Size()}, nil
}
