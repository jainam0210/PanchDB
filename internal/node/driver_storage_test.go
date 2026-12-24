package node

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"maps"
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/snapshot"
	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/internal/wal"
)

// A single-threaded test disk. Names and file contents have independent
// durability. Restart can keep the page cache or lose unsynced changes.
type inode struct{ data, synced []byte }

type disk struct {
	vfs.FS       // directories already exist and these tests need no lock
	live, stable map[string]*inode
	calls        []string
	stop         int
	once         error
	failed       bool
	tear         bool
}

func newDisk() *disk { return &disk{live: map[string]*inode{}, stable: map[string]*inode{}} }

func (d *disk) restart(keep bool) *disk {
	n := newDisk()
	n.stable = maps.Clone(d.stable)
	if keep {
		n.live = maps.Clone(d.live)
	} else {
		n.live = maps.Clone(n.stable)
		for _, f := range n.live {
			f.data = bytes.Clone(f.synced)
		}
	}
	return n
}

func (d *disk) call(op, name string) error {
	d.calls = append(d.calls, op+" "+name)
	if len(d.calls) == d.stop {
		if d.once != nil {
			return d.once
		}
		d.failed = true
	}
	if d.failed {
		return vfs.ErrCrashed
	}
	return nil
}

type file struct {
	*inode
	d    *disk
	name string
}

func (d *disk) Create(name string) (vfs.File, error) {
	if err := d.call("create", name); err != nil {
		return nil, err
	}
	if d.live[name] != nil {
		return nil, fs.ErrExist
	}
	d.live[name] = new(inode)
	return &file{d.live[name], d, name}, nil
}

func (d *disk) Open(name string) (vfs.File, error) {
	if err := d.call("open", name); err != nil {
		return nil, err
	}
	if d.live[name] == nil {
		return nil, fs.ErrNotExist
	}
	return &file{d.live[name], d, name}, nil
}

func (d *disk) OpenAppend(name string) (vfs.File, error) { return d.Open(name) }

func (d *disk) Rename(a, b string) error {
	if err := d.call("rename", b); err != nil {
		return err
	}
	if d.live[a] == nil {
		return fs.ErrNotExist
	}
	d.live[b] = d.live[a]
	delete(d.live, a)
	return nil
}

func (d *disk) Remove(name string) error {
	if err := d.call("remove", name); err != nil {
		return err
	}
	if d.live[name] == nil {
		return fs.ErrNotExist
	}
	delete(d.live, name)
	return nil
}

func (d *disk) List(dir string) ([]string, error) {
	if err := d.call("list", dir); err != nil {
		return nil, err
	}
	var names []string
	for name := range d.live {
		if path.Dir(name) == dir {
			names = append(names, path.Base(name))
		}
	}
	slices.Sort(names)
	return names, nil
}

func (d *disk) SyncDir(dir string) error {
	if err := d.call("dir", dir); err != nil {
		return err
	}
	for name := range d.stable {
		if path.Dir(name) == dir {
			delete(d.stable, name)
		}
	}
	for name, f := range d.live {
		if path.Dir(name) == dir {
			d.stable[name] = f
		}
	}
	return nil
}

func (f *file) ReadAt(p []byte, off int64) (int, error) {
	if err := f.d.call("read", f.name); err != nil {
		return 0, err
	}
	return bytes.NewReader(f.data).ReadAt(p, off)
}

func (f *file) Write(p []byte) (int, error) {
	if err := f.d.call("write", f.name); err != nil {
		if f.d.tear {
			n := len(p) / 2
			f.data = append(f.data, p[:n]...)
			return n, err
		}
		return 0, err
	}
	f.data = append(f.data, p...)
	return len(p), nil
}

func (f *file) Sync() error {
	if err := f.d.call("sync", f.name); err != nil {
		return err
	}
	f.synced = bytes.Clone(f.data)
	return nil
}

func (f *file) Truncate(size int64) error {
	if err := f.d.call("truncate", f.name); err != nil {
		return err
	}
	if size > int64(len(f.data)) {
		return io.ErrUnexpectedEOF
	}
	f.data = f.data[:size]
	return nil
}

func (f *file) Size() (int64, error) { return int64(len(f.data)), f.d.call("size", f.name) }

func (f *file) Close() error { return f.d.call("close", f.name) }

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// Replay through the first uninterrupted run, including a crash immediately
// after success. A failed call may only be followed by closes.
func crashEach(t *testing.T, prepare func(*disk) func() error, check func(*disk, bool)) {
	t.Helper()
	for _, keep := range []bool{false, true} {
		for n := 1; ; n++ {
			d := newDisk()
			work := prepare(d)
			d.calls = nil
			d.stop = n
			d.tear = keep
			err := work()
			if d.failed != (err != nil) {
				t.Fatalf("stop=%d calls=%v err=%v", n, d.calls, err)
			}
			if d.failed {
				for _, op := range d.calls[n:] {
					if !bytes.HasPrefix([]byte(op), []byte("close ")) {
						t.Fatalf("continued after call %d: %v", n, d.calls)
					}
				}
			}
			t.Logf("keep=%v stop=%d calls=%v", keep, n, d.calls)
			check(d.restart(keep), !d.failed)
			if !d.failed {
				break
			}
		}
	}
}

func logOptions() wal.LogOptions {
	return wal.LogOptions{Dir: "wal", QuarantineDir: "q", SegmentBytes: 1}
}

func openLog(t *testing.T, d *disk, o wal.LogOptions) wal.Log {
	t.Helper()
	l, _, err := wal.OpenLog(d, o)
	must(t, err)
	return l
}

func entry(i uint64) raft.Entry {
	return raft.Entry{Index: i, Term: 1, Type: raft.EntryCommand, Data: []byte{byte(i)}}
}

func TestCompactBelowStart(t *testing.T) {
	d := newDisk()
	l := openLog(t, d, logOptions())
	must(t, l.Reset(wal.Position{Index: 9, Term: 2}))
	must(t, l.Append([]raft.Entry{{Index: 10, Term: 2, Type: raft.EntryNoOp}}))
	before := l.Bounds()
	n := len(d.calls)
	must(t, l.CompactTo(3))
	if l.Bounds() != before || len(d.calls) != n {
		t.Fatal("old compact changed reset log")
	}
	if _, err := l.Term(8); !errors.Is(err, wal.ErrCompacted) {
		t.Fatal(err)
	}
}

func TestMetaReplacement(t *testing.T) {
	next := raft.Meta{Term: 5, VotedFor: 3}
	crashEach(t, func(d *disk) func() error {
		m, err := wal.CreateMeta(d, ".", wal.SyncAlways)
		must(t, err)
		return func() error { return m.Save(next) }
	}, func(d *disk, done bool) {
		m, err := wal.OpenMeta(d, ".", wal.SyncAlways)
		must(t, err)
		if m.Load() != next && (done || m.Load() != (raft.Meta{})) {
			t.Fatal(m.Load())
		}
	})
	d := newDisk()
	if _, err := wal.OpenMeta(d, ".", 0); !errors.Is(err, wal.ErrCorrupt) {
		t.Fatal(err)
	}
	m, err := wal.CreateMeta(d, ".", 0)
	must(t, err)
	if _, err := wal.CreateMeta(d, ".", 0); !errors.Is(err, fs.ErrExist) {
		t.Fatal(err)
	}
	d.live["meta"].data[5] ^= 1
	if _, err := wal.OpenMeta(d, ".", 0); !errors.Is(err, wal.ErrCorrupt) {
		t.Fatal(err)
	}
	d.stop = len(d.calls) + 3
	if m.Save(next) == nil || !errors.Is(m.Save(next), wal.ErrFailed) {
		t.Fatal("metadata store still usable")
	}
}

func TestLogCrashes(t *testing.T) {
	for _, op := range []string{"append", "rotate", "truncate", "mid-frame", "compact", "reset"} {
		t.Run(op, func(t *testing.T) {
			o := logOptions()
			if op == "append" || op == "truncate" {
				o.SegmentBytes = 0
			}
			if op == "mid-frame" {
				o.SegmentBytes = 200
			}
			crashEach(t, func(d *disk) func() error {
				l := openLog(t, d, o)
				for i := uint64(1); i < 9; i += 2 {
					must(t, l.Append([]raft.Entry{entry(i), entry(i + 1)}))
				}
				return func() error {
					switch op {
					case "truncate":
						return l.TruncateFrom(3)
					case "mid-frame":
						return l.TruncateFrom(4)
					case "compact":
						return l.CompactTo(8)
					case "reset":
						return l.Reset(wal.Position{Index: 10, Term: 2})
					default:
						return l.Append([]raft.Entry{entry(9), entry(10)})
					}
				}
			}, func(d *disk, done bool) {
				opts := o
				if op == "compact" {
					opts.Snapshot = wal.Position{Index: 8, Term: 1}
				}
				if op == "reset" {
					opts.Snapshot = wal.Position{Index: 10, Term: 2}
				}
				l := openLog(t, d, opts)
				b := l.Bounds()
				switch op {
				case "compact":
					if b.Last.Index != 8 || b.Prev.Index > 6 || done && b.Prev.Index != 6 {
						t.Fatal(b)
					}
				case "reset":
					if b.Prev != opts.Snapshot || b.Last != b.Prev {
						t.Fatal(b)
					}
				case "truncate":
					if b.Last.Index != 2 && (done || b.Last.Index != 8) {
						t.Fatal(b)
					}
				case "mid-frame":
					if b.Last.Index < 3 || b.Last.Index > 8 || done && b.Last.Index != 3 {
						t.Fatal(b)
					}
				default:
					if b.Last.Index != 10 && (done || b.Last.Index != 8) {
						t.Fatal(b)
					}
				}
				for i := b.Prev.Index + 1; i <= b.Last.Index; i++ {
					es, err := l.Entries(i, i)
					must(t, err)
					if len(es) != 1 || es[0].Index != i || es[0].Term != 1 || !bytes.Equal(es[0].Data, entry(i).Data) {
						t.Fatal("bad prefix", i)
					}
				}
			})
		})
	}
}

func TestLogLookupsAndOrdering(t *testing.T) {
	d := newDisk()
	o := logOptions()
	o.SegmentBytes = 0
	l := openLog(t, d, o)
	d.calls = nil
	must(t, l.Append([]raft.Entry{entry(1), entry(2)}))
	name := segmentName(t, d, 0)
	if !slices.Equal(d.calls[:8], []string{"create " + name, "write " + name, "sync " + name, "close " + name, "dir wal", "open " + name, "write " + name, "sync " + name}) {
		t.Fatal(d.calls)
	}
	if l.SizeBytes() != int64(len(d.live[name].data)) {
		t.Fatal("size")
	}
	es, err := l.Entries(1, 2)
	must(t, err)
	must(t, l.TruncateFrom(2))
	must(t, l.Append([]raft.Entry{{Index: 2, Term: 3, Type: raft.EntryNoOp}}))
	term, err := l.Term(2)
	must(t, err)
	if es[1].Term != 1 || term != 3 {
		t.Fatal("range changed")
	}
	if _, err = l.Entries(1, 3); !errors.Is(err, wal.ErrOutOfRange) {
		t.Fatal(err)
	}
	if l.Append([]raft.Entry{entry(3)}) == nil || !errors.Is(l.Reset(wal.Position{}), wal.ErrFailed) {
		t.Fatal("accepted decreasing term or retry")
	}
}

func segmentName(t *testing.T, d *disk, i int) string {
	t.Helper()
	names, err := d.List("wal")
	must(t, err)
	return "wal/" + names[i]
}

func damaged(t *testing.T, d *disk, kind string) wal.LogOptions {
	o := logOptions()
	o.SegmentBytes = 0
	l := openLog(t, d, o)
	var starts []int64
	for i := uint64(1); i <= 3; i++ {
		starts = append(starts, l.SizeBytes())
		must(t, l.Append([]raft.Entry{entry(i)}))
	}
	b := d.live[segmentName(t, d, 0)]
	switch kind {
	case "header":
		b.data[1] ^= 1
	case "middle header":
		b.data[starts[1]+4] ^= 1
	case "middle payload":
		b.data[starts[2]-1] ^= 1
	case "final header":
		b.data[starts[2]+4] ^= 1
	case "final payload", "penultimate":
		b.data[len(b.data)-1] ^= 1
	case "hidden":
		b.data = append(make([]byte, 32767), b.data[starts[2]:]...)
	}
	b.synced = bytes.Clone(b.data)
	if kind == "penultimate" || kind == "unfinished" {
		name := "wal/00000000000000000002-00000000000000000004.seg"
		d.live[name] = &inode{data: []byte("bad"), synced: []byte("bad")}
		d.stable[name] = d.live[name]
	}
	return o
}

func TestCorruptLeavesSegments(t *testing.T) {
	for _, kind := range []string{"header", "middle header", "middle payload", "penultimate", "hidden"} {
		t.Run(kind, func(t *testing.T) {
			d := newDisk()
			o := damaged(t, d, kind)
			o.Snapshot = wal.Position{Index: 10, Term: 3}
			d.calls = nil
			if _, _, err := wal.OpenLog(d, o); !errors.Is(err, wal.ErrCorrupt) {
				t.Fatal(err)
			}
			for _, c := range d.calls {
				switch c[:3] {
				case "rem", "tru", "wri", "ren", "cre":
					t.Fatal(d.calls)
				}
			}
		})
	}
}

func TestTornRecovery(t *testing.T) {
	for _, kind := range []string{"unfinished", "final header", "final payload"} {
		t.Run(kind, func(t *testing.T) {
			var o wal.LogOptions
			var want []byte
			crashEach(t, func(d *disk) func() error {
				o = damaged(t, d, kind)
				b := d.live[segmentName(t, d, 0)].data
				want = bytes.Clone(b[len(b)-50:])
				if kind == "unfinished" {
					want = []byte("bad")
				}
				return func() error {
					_, r, err := wal.OpenLog(d, o)
					if err == nil && (r.TornFile == "" || r.TornBytes != int64(len(want))) {
						t.Fatal(r)
					}
					return err
				}
			}, func(d *disk, done bool) {
				l := openLog(t, d, o)
				last := uint64(2)
				if kind == "unfinished" {
					last = 3
				}
				if l.Bounds().Last.Index != last {
					t.Fatal(l.Bounds())
				}
				names, err := d.List("q")
				must(t, err)
				if len(names) != 1 || !bytes.Equal(d.live["q/"+names[0]].data, want) {
					t.Fatal("lost quarantine", names)
				}
			})
		})
	}
}

func TestSnapshotLogMatch(t *testing.T) {
	for _, term := range []uint64{1, 2} {
		d := newDisk()
		o := logOptions()
		l := openLog(t, d, o)
		for i := uint64(1); i <= 4; i++ {
			must(t, l.Append([]raft.Entry{entry(i)}))
		}
		must(t, l.CompactTo(2))
		if _, _, err := wal.OpenLog(d, o); !errors.Is(err, wal.ErrCorrupt) {
			t.Fatal("gap", err)
		}
		o.Snapshot = wal.Position{Index: 2, Term: term}
		l, r, err := wal.OpenLog(d, o)
		must(t, err)
		if r.Discarded != (term == 2) || l.Bounds().Prev != o.Snapshot || term == 1 && l.Bounds().Last.Index != 4 {
			t.Fatal(l.Bounds(), r)
		}
	}
}

func TestRemovalOrder(t *testing.T) {
	for _, op := range []string{"reset", "truncate", "compact"} {
		t.Run(op, func(t *testing.T) {
			d := newDisk()
			l := openLog(t, d, logOptions())
			var names []string
			for i := uint64(1); i <= 4; i++ {
				must(t, l.Append([]raft.Entry{entry(i)}))
				names = append(names, segmentName(t, d, int(i-1)))
			}
			d.calls = nil
			switch op {
			case "reset":
				must(t, l.Reset(wal.Position{Index: 5, Term: 2}))
				slices.Reverse(names)
			case "truncate":
				must(t, l.TruncateFrom(2))
				names = names[1:]
				slices.Reverse(names)
			case "compact":
				must(t, l.CompactTo(4))
				names = names[:3]
			}
			var want []string
			for _, name := range names {
				want = append(want, "remove "+name, "dir wal")
			}
			if !slices.Equal(d.calls, want) {
				t.Fatalf("calls %v, want %v", d.calls, want)
			}
		})
	}
}

func TestSplitAppend(t *testing.T) {
	d := newDisk()
	o := logOptions()
	o.SegmentBytes = 64 << 20
	l := openLog(t, d, o)
	must(t, l.Append([]raft.Entry{entry(1)}))
	name := segmentName(t, d, 0)
	big := entry(2)
	big.Data = make([]byte, (16<<20)-32)
	d.calls = nil
	must(t, l.Append([]raft.Entry{big, entry(3)}))
	want := []string{"open " + name, "write " + name, "sync " + name, "close " + name}
	if !slices.Equal(d.calls, slices.Concat(want, want)) {
		t.Fatal(d.calls)
	}
	if last := openLog(t, d.restart(false), o).Bounds().Last.Index; last != 3 {
		t.Fatal(last)
	}
}

func TestSyncNever(t *testing.T) {
	d := newDisk()
	m, err := wal.CreateMeta(d, ".", wal.SyncNever)
	must(t, err)
	must(t, m.Save(raft.Meta{Term: 1}))
	o := logOptions()
	o.Sync = wal.SyncNever
	l := openLog(t, d, o)
	must(t, l.Append([]raft.Entry{entry(1), entry(2)}))
	must(t, l.TruncateFrom(2))
	s, err := snapshot.Open(d, snapshot.Options{Dir: "snap", Sync: wal.SyncNever})
	must(t, err)
	save(t, s, wal.Position{Index: 1, Term: 1})
	for _, op := range d.calls {
		if strings.HasPrefix(op, "sync ") || strings.HasPrefix(op, "dir ") {
			t.Fatal(d.calls)
		}
	}
}

func TestRetainedLogViews(t *testing.T) {
	d := newDisk()
	l := openLog(t, d, logOptions())
	for i := uint64(1); i <= 4; i++ {
		must(t, l.Append([]raft.Entry{entry(i)}))
	}
	view, err := l.Entries(1, 4)
	must(t, err)
	must(t, l.CompactTo(2))
	must(t, l.TruncateFrom(4))
	must(t, l.Append([]raft.Entry{{Index: 4, Term: 2, Type: raft.EntryNoOp}}))
	for i, e := range view {
		if e.Index != uint64(i+1) || e.Term != 1 {
			t.Fatal("old view mutated")
		}
	}
}
