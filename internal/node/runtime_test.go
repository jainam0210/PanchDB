package node

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/snapshot"
	"github.com/jainam0210/PanchDB/internal/vfs"
)

func newHold(fs vfs.FS) heldFS {
	return heldFS{FS: fs, hold: &atomic.Bool{}, held: make(chan struct{}, 1), open: make(chan struct{})}
}

// heldSnapshots stops only the syncs of snapshot files.
type heldSnapshots struct{ heldFS }

func (h heldSnapshots) Create(name string) (vfs.File, error) {
	if strings.HasPrefix(name, "data/snap/") {
		return h.heldFS.Create(name)
	}
	return h.FS.Create(name)
}

func (h heldSnapshots) OpenAppend(name string) (vfs.File, error) { return h.FS.OpenAppend(name) }

// heldCluster is one node whose syncs can be held. The function releases them. It
// also runs before the node is stopped, or a test that fails would hang.
func heldCluster(t *testing.T, onlySnapshots bool, edit func(*Options)) (*cluster, *Node, heldFS, func()) {
	t.Helper()
	var disk heldFS
	c := newCluster(t, 1, func(o *Options) {
		disk = newHold(o.FS)
		o.FS = disk
		if onlySnapshots {
			o.FS = heldSnapshots{disk}
		}
		if edit != nil {
			edit(o)
		}
	})
	release := sync.OnceFunc(func() { close(disk.open) })
	t.Cleanup(release)
	_, n := c.leader(0)
	return c, n, disk, release
}

func failSyncs(fs vfs.CrashFS) {
	fs.SetInjector(func(op vfs.Op) vfs.Fault {
		if op.Kind == vfs.OpSync {
			return vfs.FaultError
		}
		return vfs.FaultNone
	})
}

// A write to the disk is under way when somebody stops the node, and then it
// fails. Stop must not report a clean end. The other order is covered by
// TestFailedSyncStopsTheNode and by the second part of each case.
func TestLateStorageErrorIsReported(t *testing.T) {
	for _, stopFirst := range []bool{true, false} {
		for _, worker := range []bool{false, true} {
			c, n, disk, release := heldCluster(t, worker, nil)
			s := register(t, n)
			disk.hold.Store(true)
			result := make(chan error, 1)
			ctx := background(t)
			go func() {
				var err error
				if worker {
					_, err = n.Snapshot(ctx)
				} else {
					_, err = n.Propose(ctx, put(s, 1, "k", "v"))
				}
				result <- err
			}()
			<-disk.held
			failSyncs(c.disks[1])
			if stopFirst {
				n.BeginStop()
				release()
			} else {
				release()
				<-n.Stopping()
			}
			if err := n.Stop(); err == nil || !strings.Contains(err.Error(), "injected I/O error") {
				t.Errorf("stop first %t, snapshot worker %t: the node ended with %v", stopFirst, worker, err)
			}
			if err := <-result; err == nil {
				t.Errorf("stop first %t, snapshot worker %t: the caller was told that it worked", stopFirst, worker)
			}
			delete(c.nodes, 1)
		}
	}
}

// Reads that are confirmed and wait for the applier still count. Otherwise a slow
// applier lets them pile up without bound.
func TestWaitingReadsAreBounded(t *testing.T) {
	gated := make(chan struct{})
	c := newCluster(t, 1, func(o *Options) {
		o.Raft.MaxPendingReads = 2
		o.wrapMachine = func(sm kv.StateMachine) kv.StateMachine { return gate{sm, gated} }
	})
	open := sync.OnceFunc(func() { close(gated) })
	t.Cleanup(open)
	_, n := c.leader(0)
	inUse := func(want int) func() bool {
		return func() bool { used, _ := n.reading.inUse(); return used == want }
	}
	results := make(chan error, 3)
	first, cancel := context.WithCancel(background(t))
	read := func(ctx context.Context) { go func() { results <- n.Barrier(ctx) }() }
	read(first)
	eventually(t, "the first read", inUse(1))
	read(background(t))
	eventually(t, "the second read", inUse(2))
	for range 10 {
		if err := n.Barrier(background(t)); !errors.Is(err, ErrOverloaded) {
			t.Fatalf("a read above the bound gave %v", err)
		}
	}
	// A cancelled read makes room for another one.
	cancel()
	if err := <-results; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	eventually(t, "the end of the cancelled read", inUse(1))
	third := background(t)
	eventually(t, "room for the third read", func() bool {
		ctx, cancel := context.WithTimeout(third, 20*time.Millisecond)
		defer cancel()
		return errors.Is(n.Barrier(ctx), context.DeadlineExceeded)
	})
	open()
	must(t, <-results)
	must(t, n.Barrier(background(t)))
	eventually(t, "the end of all reads", inUse(0))
}

// The pending proposals are bounded by their bytes as well, not only by number.
// What is refused was never proposed.
func TestPendingBytesAreBounded(t *testing.T) {
	c, n, disk, release := heldCluster(t, false, func(o *Options) { o.PendingBytes = 4096 })
	s := register(t, n)
	big := strings.Repeat("x", 3000)
	disk.hold.Store(true)
	result := make(chan error, 1)
	ctx := background(t)
	go func() { _, err := n.Propose(ctx, put(s, 1, "a", big)); result <- err }()
	<-disk.held
	// It counts until its outcome is known, whether or not its client still waits.
	if _, err := n.Propose(background(t), put(s, 2, "b", big)); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("above the bound: %v", err)
	}
	small := make(chan error, 1)
	go func() { _, err := n.Propose(ctx, put(s, 3, "c", "small")); small <- err }()
	eventually(t, "the small proposal", func() bool { used, _ := n.slots.inUse(); return used == 2 })
	release()
	must(t, <-result)
	must(t, <-small)
	if used, bytes := n.slots.inUse(); used != 0 || bytes != 0 {
		t.Fatalf("%d proposals with %d bytes are left", used, bytes)
	}
	if _, err := n.Propose(background(t), put(s, 4, "b", big)); err != nil {
		t.Fatal(err)
	}
	if v, _, _ := c.node(1).Machine().Get([]byte("b")); string(v) != big {
		t.Fatal("the last write is missing")
	}
	if last := n.Status().LastIndex; last != 5 { // no-op, session and three writes
		t.Fatalf("the log ends at %d, so a refused proposal was in it", last)
	}
}

// While one save is stuck, all later callers wait for the same next snapshot. So
// those that give up leave nothing behind. The next snapshot covers what was
// applied when they asked, which the one under way does not.
func TestSnapshotCallersShareTheNext(t *testing.T) {
	_, n, disk, release := heldCluster(t, true, nil)
	s := register(t, n)
	disk.hold.Store(true)
	early := make(chan snapshot.Info, 1)
	ctx := background(t)
	go func() { info, _ := n.Snapshot(ctx); early <- info }()
	<-disk.held
	before := n.Machine().Applied().Index
	if _, err := n.Propose(ctx, put(s, 1, "k", "v")); err != nil {
		t.Fatal(err)
	}
	asked := n.Machine().Applied().Index

	var kept []weak.Pointer[savePoint]
	for range 500 {
		p, err := n.nextSavePoint(ctx)
		must(t, err)
		kept = append(kept, weak.Make(p))
	}
	for _, p := range kept {
		if p != kept[0] {
			t.Fatal("two callers of the same save got different save points")
		}
	}
	cancelled, cancel := context.WithCancel(ctx)
	late := make(chan error, 1)
	go func() { _, err := n.Snapshot(cancelled); late <- err }()
	cancel()
	if err := <-late; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	second := make(chan snapshot.Info, 1)
	p, err := n.nextSavePoint(ctx)
	must(t, err)
	go func() { <-p.done; second <- p.result.info }()

	release()
	if info := <-early; info.Position.Index != before {
		t.Fatalf("the first snapshot is at %d, want %d", info.Position.Index, before)
	}
	if info := <-second; info.Position.Index < asked {
		t.Fatalf("the shared snapshot is at %d, but %d was applied before it was asked for", info.Position.Index, asked)
	}
}

// After a restart and a compaction, nothing may hold on to the log as it was at
// the start.
func TestStartupLogIsReleased(t *testing.T) {
	fs := vfs.NewMemory()
	open := func() *Node {
		n, err := Open(Options{
			FS: fs, Storage: StorageOptions{Dir: "data", ClusterID: "test", NodeID: 1, Init: InitIfEmpty, SegmentBytes: 1 << 17},
			Raft: raft.Config{ID: 1, ElectionTicksMin: 5, ElectionTicksMax: 10, HeartbeatTicks: 1,
				MaxBatchBytes: 1 << 20, MaxBatchEntries: 1024, MaxPendingReads: 16},
			Tick: time.Millisecond, GroupCommitEvents: 16, PendingProposals: 16, PendingBytes: 1 << 20,
			SnapshotEntries: 1 << 40, SnapshotBytes: 1 << 40,
		})
		must(t, err)
		return n
	}
	n := open()
	n.Start(nil)
	eventually(t, "a leader", func() bool { return n.Status().Role == raft.Leader })
	s := register(t, n)
	for i := uint64(1); i <= 8; i++ {
		_, err := n.Propose(background(t), put(s, i, "k", strings.Repeat("v", 1<<18)))
		must(t, err)
	}
	must(t, n.Stop())

	n = open()
	// Before Start, this goroutine may look at the log.
	var old []weak.Pointer[byte]
	b := n.storage.Log.Bounds()
	entries, err := n.storage.Log.Entries(b.Prev.Index+1, b.Last.Index)
	must(t, err)
	for _, e := range entries {
		if len(e.Data) > 1<<17 {
			old = append(old, weak.Make(&e.Data[0]))
		}
	}
	entries = nil
	if len(old) != 8 {
		t.Fatalf("%d large entries in the log", len(old))
	}
	n.Start(nil)
	eventually(t, "a leader", func() bool { return n.Status().Role == raft.Leader })
	_, err = n.Propose(background(t), put(s, 9, "k", "small"))
	must(t, err)
	_, err = n.Snapshot(background(t))
	must(t, err)
	eventually(t, "the release of the old log", func() bool {
		runtime.GC()
		for _, p := range old {
			if p.Value() != nil {
				return false
			}
		}
		return true
	})
	must(t, n.Stop())
}

// A read is confirmed, and then the leader steps down while the read still waits
// for the applier. It may finish: the quorum answered after the read had arrived,
// so its index covers every write acknowledged before. But it must not finish with
// a state older than that index.
func TestConfirmedReadAfterStepDown(t *testing.T) {
	gates := map[raft.NodeID]chan struct{}{1: make(chan struct{}), 2: make(chan struct{}), 3: make(chan struct{})}
	c := newCluster(t, 3, func(o *Options) {
		o.wrapMachine = func(sm kv.StateMachine) kv.StateMachine { return gate{sm, gates[o.Raft.ID]} }
	})
	closed := map[raft.NodeID]bool{}
	open := func(id raft.NodeID) {
		if !closed[id] {
			closed[id] = true
			close(gates[id])
		}
	}
	defer func() {
		for id := range gates {
			open(id)
		}
	}()
	first, n := c.leader(0)
	open(first)
	_, err := n.Propose(background(t), put(register(t, n), 1, "k", "acknowledged"))
	must(t, err)
	c.stop(first)

	second, n := c.leader(first)
	atLeast := n.Status().CommitIndex // the read index cannot be lower
	waiting := make(chan struct{})
	ctx := &secondWait{Context: background(t), reached: waiting}
	result := make(chan error, 1)
	go func() { result <- n.Barrier(ctx) }()
	select {
	case <-waiting: // confirmed, and now it waits for the applier
	case err := <-result:
		t.Fatalf("the read ended with %v at index %d without waiting for the applier", err, n.Machine().Applied().Index)
	}
	c.isolate(second, true)
	eventually(t, "the step-down", func() bool { return n.Status().Role != raft.Leader })
	select {
	case err := <-result:
		t.Fatalf("the read ended with %v at index %d, but its index is at least %d", err, n.Machine().Applied().Index, atLeast)
	default:
	}
	open(second)
	if err := <-result; err != nil {
		t.Fatalf("a confirmed read failed: %v", err)
	}
	v, _, at := n.Machine().Get([]byte("k"))
	if at.Index < atLeast || string(v) != "acknowledged" {
		t.Fatalf("the read saw %q at index %d, but its index is at least %d", v, at.Index, atLeast)
	}
}

// secondWait reports when Barrier waits for the second time. The first wait is for
// the core and the second for the applier.
type secondWait struct {
	context.Context
	calls   atomic.Int32
	reached chan struct{}
}

func (c *secondWait) Done() <-chan struct{} {
	if c.calls.Add(1) == 2 {
		close(c.reached)
	}
	return c.Context.Done()
}

// roleless is a node without goroutines. The test does the work of the event loop.
func roleless(t *testing.T) *Node {
	codec, err := kv.NewCodec()
	must(t, err)
	n := &Node{codec: codec, proposals: make(chan *proposal, 1), slots: slots{max: 10, maxBytes: 1 << 20},
		stopping: make(chan struct{}), drained: make(chan struct{})}
	n.status.Store(&Status{Status: raft.Status{Role: raft.Leader}})
	return n
}

// Once a proposal is queued, only the event loop knows what becomes of it. The
// role that this node shows meanwhile says nothing: the entry can commit under the
// next leader. So a queued write must never be reported as refused.
func TestQueuedProposalIsNotRefused(t *testing.T) {
	n := roleless(t)
	n.proposals <- nil // the queue is full
	result := make(chan error, 1)
	ctx := background(t)
	go func() { _, err := n.Propose(ctx, kv.Command{Type: kv.CmdRegisterSession}); result <- err }()
	// Its slot shows that it has passed the check of the role.
	eventually(t, "the proposal", func() bool { used, _ := n.slots.inUse(); return used == 1 })
	n.status.Store(&Status{Status: raft.Status{Role: raft.Follower}})
	<-n.proposals
	p := <-n.proposals
	// The next leader had the entry and committed it.
	p.finish(kv.Result{Status: kv.ResultOK}, nil)
	if err := <-result; err != nil {
		t.Fatalf("the write was applied, but its caller got %v", err)
	}
}

// The applier hears late that term 1 was lost. Proposals of term 3 are not concerned.
func TestLostTermKeepsLaterProposals(t *testing.T) {
	n := roleless(t)
	add := func(index, term uint64) *proposal {
		p := &proposal{slots: &n.slots, done: make(chan outcome, 1)}
		n.slots.take(0)
		n.waiters.add(index, term, p)
		return p
	}
	old, current := add(5, 1), add(6, 3)
	must(t, n.applyStep(applyStep{lostTerm: 1}, nil))
	if len(old.done) != 1 || len(current.done) != 0 {
		t.Fatalf("answers for the lost term: %d, want 1; for the current term: %d, want 0", len(old.done), len(current.done))
	}
}
