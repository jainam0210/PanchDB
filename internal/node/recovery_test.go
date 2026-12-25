package node

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/snapshot"
	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/internal/wal"
)

// A batch above the frame limit takes two frames. Whatever interrupts it, even
// after the first frame is durable, nothing of the batch may be released, and
// the core must not hear that anything is persisted.
func TestSplitBatchReleasesNothingEarly(t *testing.T) {
	big := func(i uint64) raft.Entry {
		e := entry(i)
		e.Data = bytes.Repeat([]byte{byte(i)}, 9<<20)
		return e
	}
	run := func(stop int, fault vfs.Fault) (*disk, *script, Output, error) {
		d := newDisk()
		c := &script{steps: []raft.Effects{
			{Append: []raft.Entry{big(1)}, Send: []raft.Send{{Call: 1}}, Proposals: []raft.ProposalResult{{ID: 1, Accepted: true}}},
			{Append: []raft.Entry{big(2)}, Send: []raft.Send{{Call: 2}}, Commit: 1},
		}}
		driver, _ := setupDriver(t, d, c)
		d.calls, d.stop, d.fault = nil, stop, fault
		out, err := driver.Process([]raft.Event{raft.Tick{}, raft.Tick{}})
		return d, c, out, err
	}
	d, c, out, err := run(0, vfs.FaultNone)
	must(t, err)
	if len(out.Send) != 2 || len(c.seen) != 3 || c.seen[2] != (raft.Persisted{Index: 2, Term: 1}) {
		t.Fatal("reference run", len(out.Send), c.seen)
	}
	// Each frame has its own write, and the sync of the first comes before the
	// write of the second. The header of the second segment is between them.
	var order []string
	for _, op := range d.calls {
		if kind, name, _ := strings.Cut(op, " "); strings.HasSuffix(name, ".seg") && (kind == "write" || kind == "sync") {
			order = append(order, kind)
		}
	}
	if want := slices.Repeat([]string{"write", "sync"}, 3); !slices.Equal(order, want) {
		t.Fatal(order)
	}
	total := len(d.calls)
	firstDurable := false
	for stop := 1; stop <= total; stop++ {
		for _, fault := range []vfs.Fault{vfs.FaultError, vfs.FaultCrashAfter} {
			d, c, out, err := run(stop, fault)
			if err == nil || !reflect.DeepEqual(out, Output{}) || len(c.seen) != 2 {
				t.Fatalf("stop %d released %+v after %v", stop, out, err)
			}
			l := openLog(t, d.restart(false), logOptions())
			firstDurable = firstDurable || l.Bounds().Last.Index == 1
		}
	}
	if !firstDurable {
		t.Fatal("no cut fell between the two frames")
	}
}

// Truncating inside a frame rewrites its segment. A crash leaves the segment
// exactly as it was or exactly as it should be.
func TestCutIsAtomic(t *testing.T) {
	o := logOptions()
	o.SegmentBytes = 0
	build := func(d *disk) wal.Log {
		l := openLog(t, d, o)
		for i := uint64(1); i < 9; i += 2 {
			must(t, l.Append([]raft.Entry{entry(i), entry(i + 1)}))
		}
		return l
	}
	ref := newDisk()
	l := build(ref)
	name := segmentName(t, ref, 0)
	before := ref.read(t, name)
	must(t, l.TruncateFrom(4))
	after := ref.read(t, name)
	if bytes.Equal(before, after) || bytes.HasPrefix(before, after) {
		t.Fatal("fixture does not cut inside a frame")
	}
	var sawOld, sawNew bool
	crashEach(t, func(d *disk) func() error {
		l := build(d)
		return func() error { return l.TruncateFrom(4) }
	}, func(d *disk, done bool) {
		got := d.read(t, name)
		isOld, isNew := bytes.Equal(got, before), bytes.Equal(got, after)
		if !isOld && !isNew || done && !isNew {
			t.Fatalf("segment is a mixture of %d bytes, old %d, new %d", len(got), len(before), len(after))
		}
		sawOld, sawNew = sawOld || isOld, sawNew || isNew
		want := uint64(8)
		if isNew {
			want = 3
		}
		if last := openLog(t, d, o).Bounds().Last.Index; last != want {
			t.Fatal(last)
		}
	})
	if !sawOld || !sawNew {
		t.Fatal("sweep did not reach both outcomes")
	}
}

// guardedCore checks each truncation and compaction against what is durable at
// the moment the core asks for it.
type guardedCore struct {
	Core
	t         *testing.T
	snapshots snapshot.Store
	committed uint64
	cut, kept int
}

func (g *guardedCore) Step(ev raft.Event) raft.Effects {
	fx := g.Core.Step(ev)
	if fx.TruncateFrom != 0 {
		g.cut++
		if fx.TruncateFrom <= g.committed {
			g.t.Fatalf("truncate from %d, but %d is committed", fx.TruncateFrom, g.committed)
		}
	}
	if fx.CompactTo != 0 {
		g.kept++
		if info, ok := g.snapshots.Latest(); !ok || fx.CompactTo > info.Position.Index {
			g.t.Fatalf("compact to %d, but the snapshot is at %d", fx.CompactTo, info.Position.Index)
		}
	}
	g.committed = max(g.committed, fx.Commit)
	return fx
}

// The real core follows a scripted leader that changes terms, replaces its
// uncommitted suffix and offers snapshots, while local snapshots compact the
// log. After any batch a power loss must give back the same node: the same
// snapshot, term, vote and entries, with nothing committed out of reach.
func TestRecoveryAfterEveryCutAndCompaction(t *testing.T) {
	var cuts, compactions, installs int
	for seed := range uint64(60) {
		rng := rand.New(rand.NewPCG(seed, 7))
		d := newDisk()
		opts := storageOptions(InitNew)
		opts.SegmentBytes = int64(1 + rng.IntN(400))
		var st *Storage
		var driver *Driver
		var core *guardedCore
		start := func() {
			var err error
			st, err = OpenStorage(d, opts)
			must(t, err)
			opts.Init = InitNever
			r := st.Restored
			core = &guardedCore{t: t, snapshots: st.Snapshots, committed: r.SnapshotIndex, Core: raft.New(raft.Config{
				ID: 1, Peers: []raft.NodeID{2, 3}, ElectionTicksMin: 10, ElectionTicksMax: 20, HeartbeatTicks: 2, MaxBatchBytes: 1 << 20,
				MaxBatchEntries: 16, MaxPendingReads: 1, SnapshotTail: uint64(seed % 4), Rand: rand.New(rand.NewPCG(seed, 8)),
			}, r)}
			driver, err = NewDriver(DriverConfig{Core: core, Meta: st.Meta, Log: st.Log, Snapshots: st.Snapshots,
				Applied: wal.Position{Index: r.SnapshotIndex, Term: r.SnapshotTerm}})
			must(t, err)
		}
		start()

		leader := []raft.Entry{{}} // index 0 is the position before the log
		term, committed, seq := uint64(1), uint64(0), uint64(0)
		for range 60 {
			if rng.IntN(5) == 0 {
				term++
				leader = slices.Clone(leader[:committed+1+uint64(rng.IntN(len(leader)-int(committed)))])
			}
			for range rng.IntN(4) {
				leader = append(leader, raft.Entry{Index: uint64(len(leader)), Term: term, Type: raft.EntryCommand, Data: make([]byte, rng.IntN(60))})
			}
			last := uint64(len(leader) - 1)
			seq++
			var events []raft.Event
			switch status := driver.Status(); {
			case rng.IntN(8) == 0 && status.CommitIndex > status.SnapshotIndex:
				// A worker is often behind the commit index when it finishes.
				i := status.SnapshotIndex + 1 + uint64(rng.IntN(int(status.CommitIndex-status.SnapshotIndex)))
				p := wal.Position{Index: i, Term: leader[i].Term}
				save(t, st.Snapshots, p)
				events = append(events, raft.SnapshotTaken{Index: p.Index, Term: p.Term})
			case rng.IntN(8) == 0 && committed > status.CommitIndex:
				p := wal.Position{Index: committed, Term: leader[committed].Term}
				id := stage(t, st.Snapshots, p, save(t, snapshots(t, newDisk()), p))
				events = append(events, raft.Recv{From: 2, Call: seq, Msg: raft.SnapshotRequest{Seq: seq, Term: term,
					LastIncludedIndex: p.Index, LastIncludedTerm: p.Term, Staged: uint64(id)}})
				installs++
			default:
				// The newest matching point at random, or a probe that fails.
				prev := min(status.LastIndex, last)
				for prev > status.CommitIndex && rng.IntN(3) != 0 {
					prev--
				}
				n := uint64(rng.IntN(int(last-prev) + 1))
				committed = max(committed, min(last, status.CommitIndex+uint64(rng.IntN(3))))
				events = append(events, raft.Recv{From: 2, Call: seq, Msg: raft.AppendRequest{Seq: seq, Term: term,
					PrevLogIndex: prev, PrevLogTerm: leader[prev].Term, Entries: leader[prev+1 : prev+1+n], LeaderCommit: committed}})
			}
			_, err := driver.Process(events)
			must(t, err)
			if rng.IntN(4) != 0 {
				continue
			}

			status := driver.Status()
			bounds := st.Log.Bounds()
			d = d.restart(false)
			cuts, compactions = cuts+core.cut, compactions+core.kept
			start()
			r := st.Restored
			lastTerm := r.PrevTerm
			if n := len(r.Entries); n > 0 {
				lastTerm = r.Entries[n-1].Term
			}
			if r.Meta != status.Meta || r.SnapshotIndex != status.SnapshotIndex || r.SnapshotTerm != status.SnapshotTerm ||
				r.PrevIndex != bounds.Prev.Index || r.PrevIndex+uint64(len(r.Entries)) != status.LastIndex || lastTerm != status.LastTerm {
				t.Fatalf("seed=%d recovered %+v, but had %+v", seed, r, status)
			}
			for _, e := range r.Entries {
				if e.Index <= status.CommitIndex && !reflect.DeepEqual(e.Data, leader[e.Index].Data) && len(e.Data)+len(leader[e.Index].Data) > 0 {
					t.Fatalf("seed=%d committed entry %d changed", seed, e.Index)
				}
			}
			if r.PrevIndex > r.SnapshotIndex || status.CommitIndex > max(r.SnapshotIndex, r.PrevIndex+uint64(len(r.Entries))) {
				t.Fatalf("seed=%d commit %d is out of reach of %+v", seed, status.CommitIndex, r)
			}
		}
		must(t, st.Close())
	}
	t.Logf("%d truncations, %d compactions, %d installations", cuts, compactions, installs)
	if cuts < 50 || compactions < 50 || installs < 50 {
		t.Fatalf("too little activity: %d truncations, %d compactions, %d installations", cuts, compactions, installs)
	}
}

// A transfer above the limit is refused with an error that says so, whether it
// announces its size or lies about it. The store, the log and the disk stay as
// they were, and a transfer within the limit still works afterwards.
func TestOversizedSnapshotChangesNothing(t *testing.T) {
	d, want := usedNode(t)
	st := mustOpen(t, d, InitNever)
	old, _ := st.Snapshots.Latest()
	before := dataFiles(t, d)
	p := wal.Position{Index: 50, Term: 2}
	limit := storageOptions(InitNever).MaxSnapshotBytes

	if _, err := st.Snapshots.Stage(p, limit+1); !errors.Is(err, snapshot.ErrTooLarge) {
		t.Fatal(err)
	}
	for _, finish := range []bool{false, true} {
		tr, err := st.Snapshots.Stage(p, limit)
		must(t, err)
		_, err = tr.Write(make([]byte, limit))
		must(t, err)
		if _, err = tr.Write([]byte{1}); !errors.Is(err, snapshot.ErrTooLarge) {
			t.Fatal(err)
		}
		if finish {
			if id, err := tr.Finish(); !errors.Is(err, snapshot.ErrTooLarge) || id != 0 {
				t.Fatal(id, err)
			}
		}
		must(t, tr.Abort())
	}
	if now, _ := st.Snapshots.Latest(); now != old || !sameFiles(before, dataFiles(t, d)) {
		t.Fatal("refused transfer changed the store")
	}
	must(t, st.Close())
	st = mustOpen(t, d.restart(false), InitNever)
	if !reflect.DeepEqual(st.Restored, want) {
		t.Fatal(st.Restored)
	}
	id := stage(t, st.Snapshots, p, save(t, snapshots(t, newDisk()), p))
	if info, err := st.Snapshots.Install(id); err != nil || info.Position != p {
		t.Fatal(info, err)
	}
}
