package node

import (
	"bytes"
	"errors"
	"io/fs"
	"slices"
	"strings"
	"testing"

	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/snapshot"
	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/internal/wal"
)

func logOptions() wal.LogOptions {
	return wal.LogOptions{Dir: "wal", QuarantineDir: "q", SegmentBytes: 1, Term: 9}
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
	d.flip(t, "meta", 5)
	if _, err := wal.OpenMeta(d, ".", 0); !errors.Is(err, wal.ErrCorrupt) {
		t.Fatal(err)
	}
	d.stop, d.fault = len(d.calls)+3, vfs.FaultError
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

// The header and the name of a new segment are durable before its first frame.
func TestNewSegmentOrder(t *testing.T) {
	d := newDisk()
	l := openLog(t, d, logOptions())
	must(t, l.Append([]raft.Entry{entry(1)}))
	d.calls = nil
	must(t, l.Append([]raft.Entry{entry(2)}))
	name := segmentName(t, d, 1)
	if !slices.Equal(d.calls, []string{"create " + name, "write " + name, "sync " + name, "close " + name, "dir wal",
		"open " + name, "write " + name, "sync " + name, "close " + name}) {
		t.Fatal(d.calls)
	}
}

func TestLogLookupsAndOrdering(t *testing.T) {
	d := newDisk()
	o := logOptions()
	o.SegmentBytes = 0
	l := openLog(t, d, o)
	must(t, l.Append([]raft.Entry{entry(1), entry(2)}))
	name := segmentName(t, d, 0)
	if l.SizeBytes() != int64(len(d.read(t, name))) {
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
	var names []string
	d.quietly(t, func() (err error) { names, err = d.List("wal"); return err })
	return "wal/" + names[i]
}

func damaged(t *testing.T, d *disk, kind string) wal.LogOptions {
	o := logOptions()
	o.SegmentBytes = 0
	l := openLog(t, d, o)
	var starts []int64
	for i := uint64(1); i <= 3; i++ {
		starts = append(starts, l.SizeBytes())
		e := entry(i)
		if kind == "hidden" && i == 2 {
			// The search after the damage reads 32 KiB at a time from the byte after
			// the start of this frame. The next header lies across the first border.
			e.Data = make([]byte, 32<<10-(starts[1]-starts[0]-int64(len(entry(1).Data))))
		}
		must(t, l.Append([]raft.Entry{e}))
	}
	name := segmentName(t, d, 0)
	b := d.read(t, name)
	switch kind {
	case "header":
		b[1] ^= 1
	case "middle header":
		b[starts[1]+4] ^= 1
	case "middle payload":
		b[starts[2]-1] ^= 1
	case "final header":
		b[starts[2]+4] ^= 1
	case "final payload", "penultimate":
		b[len(b)-1] ^= 1
	case "hidden":
		if starts[2]-starts[1] != 32<<10 {
			t.Fatal("fixture", starts)
		}
		b[starts[1]+4] ^= 1
	}
	d.put(t, name, b)
	if kind == "penultimate" || kind == "unfinished" {
		d.put(t, "wal/00000000000000000002-00000000000000000004.seg", []byte("bad"))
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
				b := d.read(t, segmentName(t, d, 0))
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
				if len(names) != 1 || !bytes.Equal(d.read(t, "q/"+names[0]), want) {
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
			if op == "reset" {
				// The new segment is durable before the first old one goes.
				next := segmentName(t, d, 0)
				want = []string{"create " + next, "write " + next, "sync " + next, "close " + next, "dir wal"}
			}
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
