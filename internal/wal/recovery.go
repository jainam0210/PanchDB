package wal

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"

	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/vfs"
)

type tornTail struct {
	name         string
	offset, size int64
}

func recoverLog(fs vfs.FS, o LogOptions) (Log, Recovery, error) {
	if o.SegmentBytes == 0 {
		o.SegmentBytes = 16 << 20
	}
	l := &logStore{disk: disk{fs, o.Sync}, opts: o, prev: o.Snapshot}
	var r Recovery
	names, err := fs.List(o.Dir)
	if err != nil {
		return nil, r, err
	}
	var files, temps []string
	for _, name := range names {
		full := path.Join(o.Dir, name)
		switch {
		case strings.HasSuffix(name, ".tmp"):
			temps = append(temps, full)
		case strings.HasSuffix(name, ".seg"):
			files = append(files, full)
		default:
			return nil, r, fmt.Errorf("%w: unexpected log file %s", ErrCorrupt, name)
		}
	}
	var torn *tornTail
	for i, name := range files {
		f, err := fs.Open(name)
		if err != nil {
			return nil, r, err
		}
		torn, err = l.scan(f, name, i == len(files)-1)
		if err = errors.Join(err, f.Close()); err != nil {
			return nil, r, fmt.Errorf("scan %s: %w", name, err)
		}
	}
	if l.prev.Index > o.Snapshot.Index {
		return nil, r, fmt.Errorf("%w: gap after snapshot", ErrCorrupt)
	}
	// Terms never decrease along the log, so the last one is the highest.
	if last := l.Bounds().Last; last.Term > o.Term {
		return nil, r, fmt.Errorf("%w: entry %d of term %d, but the current term is %d", ErrCorrupt, last.Index, last.Term, o.Term)
	}
	term, err := l.Term(o.Snapshot.Index)
	r.Discarded = err != nil || term != o.Snapshot.Term

	// Finish validation before repairing anything. Sync surviving names and
	// the tail in case a process crash left them only in the page cache.
	if err = l.syncDir(o.Dir); err != nil {
		return nil, r, err
	}
	for _, tmp := range temps {
		if err = l.remove(tmp); err != nil {
			return nil, r, err
		}
	}
	if torn != nil {
		r.TornBytes = torn.size - torn.offset
		r.TornFile = path.Join(o.QuarantineDir, fmt.Sprintf("%s-%d.torn", path.Base(torn.name), torn.offset))
		if err = l.quarantine(*torn, r.TornFile); err != nil {
			return nil, r, fmt.Errorf("quarantine: %w", err)
		}
	}
	if r.Discarded {
		if err = l.Reset(o.Snapshot); err != nil {
			return nil, r, err
		}
	} else if n := len(l.segments); n > 0 && o.Sync != SyncNever && (torn == nil || torn.offset == 0) {
		f, err := fs.OpenAppend(l.segments[n-1].name)
		if err != nil {
			return nil, r, err
		}
		if err = errors.Join(f.Sync(), f.Close()); err != nil {
			return nil, r, err
		}
	}
	r.Segments = len(l.segments)
	r.Entries = len(l.entries)
	return l, r, nil
}

func (l *logStore) scan(f vfs.File, name string, last bool) (*tornTail, error) {
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	var hdr [segmentSize]byte
	if size >= segmentSize {
		if _, err = f.ReadAt(hdr[:], 0); err != nil {
			return nil, err
		}
	}
	seq, prev, err := decodeSegment(hdr[:])
	if err != nil {
		return invalidTail(f, name, 0, size, last)
	}
	if seq == 0 || prev.Index == ^uint64(0) || path.Base(name) != fmt.Sprintf("%020d-%020d.seg", seq, prev.Index+1) {
		return nil, fmt.Errorf("%w: segment name or sequence", ErrCorrupt)
	}
	if n := len(l.segments); n == 0 {
		if prev.Index == 0 && prev.Term != 0 {
			return nil, ErrCorrupt
		}
		l.prev = prev
	} else if l.segments[n-1].seq+1 != seq || l.Bounds().Last != prev || len(l.segments[n-1].frames) == 0 {
		return nil, fmt.Errorf("%w: discontinuous segment", ErrCorrupt)
	}
	s := &segment{name: name, seq: seq, prev: prev, size: segmentSize}
	l.segments = append(l.segments, s)
	for s.size < size {
		es, used, err := readFrame(f, s.size, size)
		if errors.Is(err, ErrCorrupt) {
			return invalidTail(f, name, s.size, size, last)
		}
		if err != nil {
			return nil, err
		}
		p := l.Bounds().Last
		if es[0].Index != p.Index+1 || es[0].Term < p.Term {
			return nil, fmt.Errorf("%w: discontinuous frame at %d", ErrCorrupt, s.size)
		}
		s.frames = append(s.frames, frame{es[0].Index, s.size})
		s.size += used
		l.entries = append(l.entries, es...)
	}
	return nil, nil
}

func readFrame(f vfs.File, off, size int64) ([]raft.Entry, int64, error) {
	if size-off < frameSize {
		return nil, 0, ErrCorrupt
	}
	var h [frameSize]byte
	if _, err := f.ReadAt(h[:], off); err != nil {
		return nil, 0, err
	}
	n, err := payloadSize(h[:])
	if err != nil || int64(n) > size-off-frameSize {
		return nil, 0, ErrCorrupt
	}
	b := make([]byte, n)
	if _, err = f.ReadAt(b, off+frameSize); err != nil {
		return nil, 0, err
	}
	es, err := decodeFrame(h[:], b)
	return es, int64(frameSize + n), err
}

func invalidTail(f vfs.File, name string, off, size int64, last bool) (*tornTail, error) {
	if !last {
		return nil, fmt.Errorf("%w: damaged non-final segment at %d", ErrCorrupt, off)
	}
	// Never trust a damaged length. Search overlapping windows for magic,
	// validating each candidate independently of its position in the log.
	start := off
	if off != 0 {
		start++
	}
	var buf [32 << 10]byte
	for start <= size-frameSize {
		n := min(int64(len(buf)), size-start)
		if _, err := f.ReadAt(buf[:n], start); err != nil {
			return nil, err
		}
		window := buf[:n]
		for len(window) >= len(frameMagic) {
			i := bytes.Index(window, []byte(frameMagic))
			if i < 0 {
				break
			}
			pos := start + n - int64(len(window)-i)
			_, _, err := readFrame(f, pos, size)
			if err == nil {
				return nil, fmt.Errorf("%w: valid frame at %d after damage", ErrCorrupt, pos)
			}
			if !errors.Is(err, ErrCorrupt) {
				return nil, err
			}
			window = window[i+1:]
		}
		start += n - int64(len(frameMagic)-1)
	}
	return &tornTail{name, off, size}, nil
}

func (l *logStore) quarantine(t tornTail, target string) error {
	if err := l.clearTemp(target + ".tmp"); err != nil {
		return err
	}
	err := l.replace(target, func(dst vfs.File) error {
		src, err := l.fs.Open(t.name)
		if err != nil {
			return err
		}
		n, err := io.Copy(dst, io.NewSectionReader(src, t.offset, t.size-t.offset))
		if err == nil && n != t.size-t.offset {
			err = io.ErrUnexpectedEOF
		}
		return errors.Join(err, src.Close())
	})
	if err != nil {
		return err
	}
	if t.offset == 0 {
		return l.remove(t.name)
	}
	return l.truncate(t.name, t.offset)
}
