package node

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/internal/wal"
)

// What a node finds at a start, it acts on: it votes, confirms entries and drops
// the log behind a snapshot. So a power loss right after the start must not take
// any of it away, also if the process before had stopped because a sync failed,
// or was killed between a change and its sync.
func TestRecoveredStateIsDurable(t *testing.T) {
	p := wal.Position{Index: 20, Term: 2}
	received := save(t, snapshots(t, newDisk()), p)
	for _, op := range []struct {
		name string
		run  func(*Storage) error
	}{
		{"append", func(st *Storage) error { return st.Log.Append([]raft.Entry{entry(9)}) }},
		{"metadata", func(st *Storage) error { return st.Meta.Save(raft.Meta{Term: 5, VotedFor: 2}) }},
		{"snapshot", func(st *Storage) error {
			if _, err := st.Snapshots.Save(wal.Position{Index: 6, Term: 1}, strings.NewReader("state")); err != nil {
				return err
			}
			return errors.Join(st.Log.CompactTo(6), st.Snapshots.Prune())
		}},
		{"install", func(st *Storage) error {
			tr, err := st.Snapshots.Stage(p, int64(len(received)))
			if err != nil {
				return err
			}
			if _, err = tr.Write(received); err != nil {
				return err
			}
			id, err := tr.Finish()
			if err != nil {
				return err
			}
			if _, err = st.Snapshots.Install(id); err != nil {
				return err
			}
			if err = st.Log.Reset(p); err != nil {
				return err
			}
			return st.Snapshots.Prune()
		}},
		{"truncate", func(st *Storage) error { return st.Log.TruncateFrom(6) }},
		{"mid-frame", func(st *Storage) error { return st.Log.TruncateFrom(12) }},
	} {
		// With small segments each entry has its own. Otherwise they share one.
		for _, segment := range []int64{1, 1 << 20} {
			t.Run(fmt.Sprintf("%s/%d", op.name, segment), func(t *testing.T) { recoveredStateIsDurable(t, segment, op.name, op.run) })
		}
	}
}

func recoveredStateIsDurable(t *testing.T, segment int64, name string, op func(*Storage) error) {
	o := storageOptions(InitNever)
	o.SegmentBytes = segment
	for _, fault := range []vfs.Fault{vfs.FaultError, vfs.FaultErrorKept, vfs.FaultCrashBefore, vfs.FaultCrashDuring, vfs.FaultCrashAfter} {
		for n := 1; ; n++ {
			d, _ := usedNode(t)
			st, err := OpenStorage(d, o)
			must(t, err)
			if name == "mid-frame" {
				must(t, st.Log.Append([]raft.Entry{entry(9), entry(10), entry(11), entry(12), entry(13)}))
			}
			d.calls, d.stop, d.fault = nil, n, fault
			err = op(st)
			if len(d.calls) < n {
				must(t, err)
				break
			}
			// The process ends, and the next one sees the page cache.
			d = d.restart(true)
			st, err = OpenStorage(d, o)
			must(t, err)
			want := st.Restored
			d.Crash()
			for seed := range uint64(8) {
				fs, err := d.Restart(rand.New(rand.NewPCG(seed, uint64(n))))
				must(t, err)
				again, err := OpenStorage(record(fs), o)
				if err != nil {
					t.Fatalf("fault=%d stop=%d seed=%d: after a power loss: %v", fault, n, seed, err)
				}
				got := again.Restored
				if back := returned(fs); back != "" {
					// It continues the log at one end, so nothing is missing.
					t.Logf("fault=%d stop=%d seed=%d: %s came back", fault, n, seed, back)
					got.PrevIndex, got.PrevTerm = want.PrevIndex, want.PrevTerm
					got.Entries = slices.DeleteFunc(slices.Clone(got.Entries), func(e raft.Entry) bool {
						return e.Index <= want.PrevIndex || e.Index > want.PrevIndex+uint64(len(want.Entries))
					})
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("fault=%d stop=%d seed=%d: started with\n%+v\nand after a power loss with\n%+v", fault, n, seed, want, again.Restored)
				}
			}
		}
	}
}

// returned names a segment that a power loss brought back, because the sync of its
// removal had failed.
func returned(fs vfs.CrashFS) string {
	for _, name := range fs.Undead() {
		if strings.HasSuffix(name, ".seg") {
			return name
		}
	}
	return ""
}

// The same for the first start, which a node owes its identity and directories.
func TestInitializedNodeIsDurable(t *testing.T) {
	for _, fault := range []vfs.Fault{vfs.FaultError, vfs.FaultErrorKept, vfs.FaultCrashBefore, vfs.FaultCrashDuring, vfs.FaultCrashAfter} {
		for n := 1; ; n++ {
			d := newDisk()
			// The name of the data directory itself is not covered (SPEC 6.6).
			must(t, d.MkdirAll("data"))
			must(t, d.SyncDir("."))
			d.calls, d.stop, d.fault = nil, n, fault
			if _, err := OpenStorage(d, storageOptions(InitIfEmpty)); err == nil && len(d.calls) < n {
				break
			}
			d = d.restart(true)
			st := mustOpen(t, d, InitIfEmpty)
			must(t, st.Meta.Save(raft.Meta{Term: 1, VotedFor: 1}))
			must(t, st.Log.Append([]raft.Entry{entry(1)}))
			d.Crash()
			for seed := range uint64(8) {
				fs, err := d.Restart(rand.New(rand.NewPCG(seed, uint64(n))))
				must(t, err)
				st, err := OpenStorage(record(fs), storageOptions(InitNever))
				if err != nil || st.Restored.Meta.Term != 1 || len(st.Restored.Entries) != 1 {
					t.Fatalf("fault=%d stop=%d seed=%d: %v", fault, n, seed, err)
				}
			}
		}
	}
}

// failSync lets the first directory sync after n removals of segments fail, and
// the removals stay visible.
func failSync(d *disk, removals int) {
	d.SetInjector(func(op vfs.Op) vfs.Fault {
		if op.Kind == vfs.OpRemove && strings.HasSuffix(op.Name, ".seg") {
			removals--
		}
		if op.Kind == vfs.OpSyncDir && removals == 0 {
			removals--
			return vfs.FaultErrorKept
		}
		return vfs.FaultNone
	})
}

func powerLoss(t *testing.T, d *disk, seed uint64) *disk {
	t.Helper()
	d.Crash()
	fs, err := d.Restart(rand.New(rand.NewPCG(seed, 0)))
	must(t, err)
	return record(fs)
}

// A compacted or reset segment comes back after a power loss, because the sync of
// its removal had failed. The snapshot covers it, so the node starts without it.
func TestReturnedSegmentBehindTheSnapshot(t *testing.T) {
	for _, op := range []string{"compact", "reset"} {
		t.Run(op, func(t *testing.T) {
			d, _ := usedNode(t) // segments 3 to 8, one entry each, snapshot at 4
			st := mustOpen(t, d, InitNever)
			p := wal.Position{Index: 6, Term: 1}
			if op == "reset" {
				p = wal.Position{Index: 20, Term: 2}
			}
			save(t, st.Snapshots, p)
			failSync(d, 1)
			var err error
			if op == "compact" {
				err = st.Log.CompactTo(6)
			} else {
				err = st.Log.Reset(p)
			}
			if err == nil {
				t.Fatal("no fault")
			}

			// Without the power loss, the node goes on and removes more segments.
			d = d.restart(true)
			st = mustOpen(t, d, InitNever)
			must(t, st.Log.CompactTo(p.Index))
			next := entry(st.Log.Bounds().Last.Index + 1)
			next.Term = 2
			must(t, st.Log.Append([]raft.Entry{next}))
			want := st.Log.Bounds()
			d = powerLoss(t, d, 1)
			back := returned(d.CrashFS)
			if back == "" {
				t.Fatal("no segment came back")
			}
			for range 2 {
				st = mustOpen(t, d, InitNever)
				if got := st.Log.Bounds(); got != want {
					t.Fatalf("%s came back: log %+v, want %+v", back, got, want)
				}
				if _, err := d.Open(back); err == nil {
					t.Fatalf("%s is still there", back)
				}
				must(t, st.Close())
				d = powerLoss(t, d, 2)
			}
		})
	}
}

// After a truncation nothing covers the segment that comes back. If the log went
// on meanwhile, the two contradict each other, and that looks like corruption. The
// node must refuse, and not guess which one is right.
func TestReturnedSegmentAfterTruncation(t *testing.T) {
	d, _ := usedNode(t)
	o := storageOptions(InitNever)
	o.SegmentBytes = 200
	st, err := OpenStorage(d, o)
	must(t, err)
	failSync(d, 1)
	if st.Log.TruncateFrom(8) == nil {
		t.Fatal("no fault")
	}
	d = d.restart(true)
	st, err = OpenStorage(d, o)
	must(t, err)
	if last := st.Log.Bounds().Last.Index; last != 7 {
		t.Fatal(last)
	}
	// It fits into the segment before the removed one.
	must(t, st.Log.Append([]raft.Entry{{Index: 8, Term: 2, Type: raft.EntryNoOp}}))
	d = powerLoss(t, d, 1)
	if returned(d.CrashFS) == "" {
		t.Fatal("no segment came back")
	}
	before := dataFiles(t, d)
	for range 2 {
		if _, err := OpenStorage(d, o); !errors.Is(err, wal.ErrCorrupt) {
			t.Fatal(err)
		}
		if !sameFiles(before, dataFiles(t, d)) {
			t.Fatal("refusal changed files")
		}
	}
}

// kill -9 hits between the sync of a new segment and the sync of its name. The
// next process appends to it and confirms the entry, and then the power fails.
func TestSegmentName(t *testing.T) {
	for seed := range uint64(20) {
		d := newDisk()
		l := openLog(t, d, logOptions())
		must(t, l.Append([]raft.Entry{entry(1)}))
		d.SetInjector(func(op vfs.Op) vfs.Fault {
			if op.Kind == vfs.OpSyncDir {
				return vfs.FaultCrashBefore
			}
			return vfs.FaultNone
		})
		if l.Append([]raft.Entry{entry(2)}) == nil {
			t.Fatal("no crash")
		}
		d = d.restart(true)
		must(t, openLog(t, d, logOptions()).Append([]raft.Entry{entry(2)}))
		d = powerLoss(t, d, seed)
		if last := openLog(t, d, logOptions()).Bounds().Last.Index; last != 2 {
			t.Fatalf("seed %d: the synced entry 2 is lost, the log ends at %d", seed, last)
		}
	}
}

// kill -9 hits between the rename of meta and the sync of the directory. The next
// process answers with the new term and vote, and then the power fails.
func TestMetaName(t *testing.T) {
	want := raft.Meta{Term: 5, VotedFor: 2}
	for seed := range uint64(20) {
		d := newDisk()
		m, err := wal.CreateMeta(d, ".", wal.SyncAlways)
		must(t, err)
		d.SetInjector(func(op vfs.Op) vfs.Fault {
			if op.Kind == vfs.OpSyncDir {
				return vfs.FaultCrashBefore
			}
			return vfs.FaultNone
		})
		if m.Save(want) == nil {
			t.Fatal("no crash")
		}
		d = d.restart(true)
		m, err = wal.OpenMeta(d, ".", wal.SyncAlways)
		must(t, err)
		if m.Load() != want {
			t.Fatal("fixture", m.Load())
		}
		d = powerLoss(t, d, seed)
		m, err = wal.OpenMeta(d, ".", wal.SyncAlways)
		must(t, err)
		if m.Load() != want {
			t.Fatalf("seed %d: the vote was forgotten, the node is back at %+v", seed, m.Load())
		}
	}
}

// An initialized node has at least one segment. Without any, it has forgotten all
// that it ever confirmed. The first one was complete before the node was used, so
// a damaged one is not an unfinished creation either.
func TestMissingSegments(t *testing.T) {
	for _, tc := range []struct {
		name   string
		damage func(*disk, []string)
		want   error
	}{
		{"all", func(d *disk, names []string) {
			for _, name := range names {
				d.drop(t, "data/wal/"+name)
			}
		}, wal.ErrCorrupt},
		{"a middle one", func(d *disk, names []string) { d.drop(t, "data/wal/"+names[3]) }, wal.ErrCorrupt},
		{"all but a damaged first one", func(d *disk, names []string) {
			for _, name := range names {
				d.drop(t, "data/wal/"+name)
			}
			d.put(t, "data/wal/00000000000000000001-00000000000000000001.seg", []byte("bad"))
		}, wal.ErrCorrupt},
		// The documented limit: nothing records the newest segment.
		{"the last one", func(d *disk, names []string) { d.drop(t, "data/wal/"+names[len(names)-1]) }, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, _ := usedNode(t)
			names, err := d.List("data/wal")
			must(t, err)
			tc.damage(d, names)
			for range 2 {
				if _, err := OpenStorage(d, storageOptions(InitNever)); !errors.Is(err, tc.want) {
					t.Fatalf("got %v, want %v", err, tc.want)
				}
				d = d.restart(false)
			}
		})
	}
}

// A new node has its first segment before it counts as initialized, also after a
// truncation of everything or a reset.
func TestThereIsAlwaysASegment(t *testing.T) {
	d := newDisk()
	st := mustOpen(t, d, InitNew)
	count := func(want int) {
		t.Helper()
		if names, err := d.List("data/wal"); err != nil || len(names) != want {
			t.Fatal(names, err)
		}
	}
	count(1)
	must(t, st.Log.Append([]raft.Entry{entry(1)}))
	must(t, st.Log.Append([]raft.Entry{entry(2)}))
	count(2)
	must(t, st.Log.TruncateFrom(1))
	count(1)
	if b := st.Log.Bounds(); b != (wal.Bounds{}) {
		t.Fatal(b)
	}
	must(t, st.Log.Append([]raft.Entry{entry(1)}))
	must(t, st.Log.Reset(wal.Position{Index: 9, Term: 2}))
	count(1)
}
