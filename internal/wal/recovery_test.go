package wal

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/vfs"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

var options = LogOptions{Dir: "wal", QuarantineDir: "q", Term: 1}

func command(i uint64, data []byte) raft.Entry {
	return raft.Entry{Index: i, Term: 1, Type: raft.EntryCommand, Data: data}
}

// newLog holds one entry in its first segment.
func newLog(t *testing.T) (vfs.CrashFS, Log) {
	t.Helper()
	fs := vfs.NewMemory()
	must(t, fs.MkdirAll("wal"))
	must(t, fs.MkdirAll("q"))
	must(t, CreateLog(fs, "wal", SyncAlways))
	l, _, err := OpenLog(fs, options)
	must(t, err)
	must(t, l.Append([]raft.Entry{command(1, []byte("first"))}))
	return fs, l
}

func contents(t *testing.T, fs vfs.FS, name string) []byte {
	t.Helper()
	f, err := fs.Open(name)
	must(t, err)
	size, err := f.Size()
	must(t, err)
	b := make([]byte, size)
	_, err = f.ReadAt(b, 0)
	must(t, err)
	return b
}

const firstSegment = "wal/00000000000000000001-00000000000000000001.seg"

// tear appends an entry and crashes in the middle of the write.
func tear(t *testing.T, fs vfs.CrashFS, l Log, data []byte) vfs.CrashFS {
	t.Helper()
	fs.SetInjector(func(op vfs.Op) vfs.Fault {
		if op.Kind == vfs.OpWrite {
			return vfs.FaultCrashDuring
		}
		return vfs.FaultNone
	})
	if err := l.Append([]raft.Entry{command(2, data)}); !errors.Is(err, vfs.ErrCrashed) {
		t.Fatal(err)
	}
	fs, err := fs.RestartKeepAll()
	must(t, err)
	return fs
}

// A client stores the backup of a segment, and the write is torn behind the copy.
// The frames in the copy are intact, but they are not frames of this log.
func TestEmbeddedFrame(t *testing.T) {
	fs, l := newLog(t)
	backup := contents(t, fs, firstSegment)
	for name, value := range map[string][]byte{
		"plain value": make([]byte, len(backup)),
		"a segment":   backup,
		"its frames":  backup[segmentSize:],
	} {
		t.Run(name, func(t *testing.T) {
			fs, l = newLog(t)
			fs = tear(t, fs, l, append(bytes.Clone(value), make([]byte, 4096)...))
			l, r, err := OpenLog(fs, options)
			must(t, err)
			if r.TornFile == "" || l.Bounds().Last.Index != 1 {
				t.Fatalf("recovered %+v with %+v", r, l.Bounds())
			}
		})
	}
}

// The other side of the same rule: if a synced frame follows, the damage before it
// is corruption, also with a copy of a frame in the damaged one.
func TestDamageBeforeASyncedFrame(t *testing.T) {
	fs, l := newLog(t)
	must(t, l.Append([]raft.Entry{command(2, contents(t, fs, firstSegment))}))
	second := int(l.SizeBytes())
	must(t, l.Append([]raft.Entry{command(3, []byte("synced"))}))
	whole := contents(t, fs, firstSegment)
	for _, at := range []int{segmentSize + 1, segmentSize + 6, segmentSize + frameSize + 2, second - 1} {
		damaged := bytes.Clone(whole)
		damaged[at] ^= 1
		fs := vfs.NewMemory()
		must(t, fs.MkdirAll("wal"))
		must(t, fs.MkdirAll("q"))
		f, err := fs.Create(firstSegment)
		must(t, err)
		_, err = f.Write(damaged)
		must(t, err)
		if _, _, err = OpenLog(fs, options); !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "valid frame at") {
			t.Fatalf("damage at %d: %v", at, err)
		}
	}
}

// A frame is found wherever it starts, also across the windows of the search.
func TestSearchFindsEveryOffset(t *testing.T) {
	for _, offset := range []int64{1, 27, 28, 32767 - 28, 32768 - 28, 32769 - 28, 32765, 32766, 32767, 32768, 65500} {
		fs := vfs.NewMemory()
		f, err := fs.Create("f")
		must(t, err)
		b := append(make([]byte, offset), encodeFrame([]raft.Entry{command(1, []byte("x"))}, place{7, offset})...)
		_, err = f.Write(b)
		must(t, err)
		if _, err = invalidTail(f, "f", place{7, 0}, int64(len(b)), true); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("missed the frame at %d: %v", offset, err)
		}
		// In another segment the same bytes are no frame.
		if torn, err := invalidTail(f, "f", place{8, 0}, int64(len(b)), true); err != nil || torn == nil {
			t.Fatalf("took the bytes at %d for a frame: %v", offset, err)
		}
	}
}

// The search reads each byte about once, also if the torn value is full of frame
// headers. It must not read a payload for each of them.
func TestRecoveryReadsAreLinear(t *testing.T) {
	const headers = 4000
	real := encodeFrame([]raft.Entry{command(1, make([]byte, headers*frameSize))}, place{1, segmentSize})
	real[len(real)-1] ^= 1 // each header promises a payload with a wrong checksum
	for name, value := range map[string][]byte{
		"headers of another place": bytes.Repeat(real[:frameSize], headers),
		"magic only":               bytes.Repeat([]byte(frameMagic), headers*frameSize/len(frameMagic)),
	} {
		fs, l := newLog(t)
		fs = tear(t, fs, l, append(bytes.Clone(value), make([]byte, len(value)+4096)...))
		size := len(contents(t, fs, firstSegment))
		read := 0
		fs.SetInjector(func(op vfs.Op) vfs.Fault {
			if op.Kind == vfs.OpRead {
				read += op.Len
			}
			return vfs.FaultNone
		})
		_, r, err := OpenLog(fs, options)
		must(t, err)
		if r.TornFile == "" {
			t.Fatal("not torn")
		}
		// Once to scan, once to search, once to copy to quarantine, and some more.
		if read > 5*size {
			t.Fatalf("%s: recovery of %d bytes read %d", name, size, read)
		}
	}
}

// A log of an earlier format is refused with a message that says so. It must never
// be taken for damage: the last segment would then go to quarantine.
func TestOlderVersion(t *testing.T) {
	fs, _ := newLog(t)
	b := contents(t, fs, firstSegment)
	le.PutUint32(b[4:], 1)
	le.PutUint32(b[segmentSize-4:], checksum(b[:segmentSize-4]))
	must(t, fs.Remove(firstSegment))
	f, err := fs.Create(firstSegment)
	must(t, err)
	_, err = f.Write(b)
	must(t, err)
	_, _, err = OpenLog(fs, options)
	if !errors.Is(err, ErrVersion) || errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "found 1, this build reads only 2") {
		t.Fatal(err)
	}
	if !bytes.Equal(contents(t, fs, firstSegment), b) {
		t.Fatal("refusal changed the segment")
	}
}
