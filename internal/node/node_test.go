package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/internal/wal"
)

// patience bounds every wait for a condition. It is long, because a loaded
// machine is not a bug.
const patience = 30 * time.Second

// eventually polls a condition. It fails with the stacks of all goroutines, so
// that a deadlock can be read from the output.
func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(patience); !ok(); time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			buf := make([]byte, 1<<20)
			t.Fatalf("timed out waiting for %s\n%s", what, buf[:runtime.Stack(buf, true)])
		}
	}
}

// cluster connects nodes in memory. It follows the rules of the transport: each
// request ends in one response or one failure.
type cluster struct {
	t     *testing.T
	disks map[raft.NodeID]vfs.CrashFS
	edit  func(*Options)

	mu    sync.Mutex
	nodes map[raft.NodeID]*Node
	cut   map[raft.NodeID]bool
}

type link struct {
	c      *cluster
	node   *Node
	from   raft.NodeID
	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc
}

func (l *link) Send(reqs []raft.Send) {
	for _, r := range reqs {
		l.wg.Go(func() { l.call(r) })
	}
}

func (l *link) Close() error {
	l.cancel()
	l.wg.Wait()
	return nil
}

func (l *link) call(r raft.Send) {
	c := l.c
	c.mu.Lock()
	from, to := l.node, c.nodes[r.To]
	cut := c.cut[l.from] || c.cut[r.To]
	c.mu.Unlock()
	ctx, cancel := context.WithTimeout(l.ctx, 2*time.Second)
	defer cancel()
	msg := r.Msg
	var resp raft.Message
	err := errors.New("unreachable")
	if to != nil && !cut {
		if s, ok := msg.(raft.SnapshotRequest); ok {
			msg, err = copySnapshot(from, to, s)
		} else {
			err = nil
		}
		if err == nil {
			resp, err = to.HandleRequest(ctx, l.from, msg)
		}
	}
	if err != nil {
		from.HandleSendFailed(r.To, r.Msg.Sequence())
	} else {
		from.HandleResponse(r.To, resp)
	}
}

func copySnapshot(from, to *Node, s raft.SnapshotRequest) (raft.Message, error) {
	pos := wal.Position{Index: s.LastIncludedIndex, Term: s.LastIncludedTerm}
	f, info, err := from.Snapshots().OpenRaw(pos)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	st, err := to.Snapshots().Stage(pos, info.Size)
	if err != nil {
		return nil, err
	}
	if _, err = io.Copy(st, f); err != nil {
		return nil, errors.Join(err, st.Abort())
	}
	id, err := st.Finish()
	s.Staged = uint64(id)
	return s, err
}

func newCluster(t *testing.T, size int, edit func(*Options)) *cluster {
	c := &cluster{t: t, disks: map[raft.NodeID]vfs.CrashFS{}, edit: edit, nodes: map[raft.NodeID]*Node{}, cut: map[raft.NodeID]bool{}}
	for id := raft.NodeID(1); id <= raft.NodeID(size); id++ {
		c.disks[id] = vfs.NewMemory()
	}
	for id := range c.disks {
		c.start(id)
	}
	t.Cleanup(func() {
		for id := range c.disks {
			c.stop(id)
		}
	})
	return c
}

func (c *cluster) start(id raft.NodeID) *Node {
	c.t.Helper()
	var peers []raft.NodeID
	for p := range c.disks {
		if p != id {
			peers = append(peers, p)
		}
	}
	opts := Options{
		FS:      c.disks[id],
		Storage: StorageOptions{Dir: "data", ClusterID: "test", NodeID: id, Init: InitIfEmpty},
		Raft: raft.Config{ID: id, Peers: peers, ElectionTicksMin: 25, ElectionTicksMax: 50, HeartbeatTicks: 5,
			MaxBatchBytes: 1 << 20, MaxBatchEntries: 1024, MaxPendingReads: 1024, SnapshotTail: 5},
		Tick: 4 * time.Millisecond, GroupCommitEvents: 1024, PendingProposals: 1024, PendingBytes: 64 << 20,
		SnapshotEntries: 1 << 40, SnapshotBytes: 1 << 40,
	}
	if c.edit != nil {
		c.edit(&opts)
	}
	n, err := Open(opts)
	must(c.t, err)
	ctx, cancel := context.WithCancel(context.Background())
	c.mu.Lock()
	c.nodes[id] = n
	c.mu.Unlock()
	n.Start(&link{c: c, node: n, from: id, ctx: ctx, cancel: cancel})
	return n
}

func (c *cluster) node(id raft.NodeID) *Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

func (c *cluster) stop(id raft.NodeID) {
	c.t.Helper()
	c.mu.Lock()
	n := c.nodes[id]
	delete(c.nodes, id)
	c.mu.Unlock()
	if n != nil {
		must(c.t, n.Stop())
	}
}

func (c *cluster) isolate(id raft.NodeID, cut bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cut[id] = cut
}

// leader waits for one that has committed in its term, other than not.
func (c *cluster) leader(not raft.NodeID) (raft.NodeID, *Node) {
	c.t.Helper()
	var id raft.NodeID
	eventually(c.t, "a leader", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		id = 0
		var term uint64
		for i, n := range c.nodes {
			s := n.Status()
			if i != not && s.Role == raft.Leader && s.Meta.Term > term && s.LastTerm == s.Meta.Term && s.CommitIndex == s.LastIndex {
				id, term = i, s.Meta.Term
			}
		}
		return id != 0
	})
	return id, c.node(id)
}

func background(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), patience)
	t.Cleanup(cancel)
	return ctx
}

func register(t *testing.T, n *Node) uint64 {
	t.Helper()
	r, err := n.Propose(background(t), kv.Command{Type: kv.CmdRegisterSession})
	must(t, err)
	return r.SessionID
}

func put(session, seq uint64, key, value string) kv.Command {
	return kv.Command{Type: kv.CmdPut, Session: session, Sequence: seq, Key: []byte(key), Value: []byte(value)}
}

func TestNodesReplicateAndRestart(t *testing.T) {
	for _, size := range []int{1, 3} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			c := newCluster(t, size, nil)
			id, n := c.leader(0)
			s := register(t, n)
			for i := uint64(1); i <= 20; i++ {
				r, err := n.Propose(background(t), put(s, i, "k", fmt.Sprint(i)))
				if err != nil || r.Status != kv.ResultOK || r.Existed != (i > 1) {
					t.Fatal(r, err)
				}
			}
			must(t, n.Barrier(background(t)))
			for other := range c.disks {
				eventually(t, "replication", func() bool {
					v, _, _ := c.node(other).Machine().Get([]byte("k"))
					return string(v) == "20"
				})
			}
			c.stop(id)
			c.start(id)
			_, n = c.leader(0)
			must(t, n.Barrier(background(t)))
			if v, _, _ := n.Machine().Get([]byte("k")); string(v) != "20" {
				t.Fatalf("got %q after the restart", v)
			}
		})
	}
}

// gate holds Apply back until it is opened.
type gate struct {
	kv.StateMachine
	open chan struct{}
}

func (g gate) Apply(e raft.Entry) (kv.Result, error) {
	<-g.open
	return g.StateMachine.Apply(e)
}

// A write was acknowledged by one leader. The next leader has committed it, but
// its applier is stuck before it. A read there must wait, and then see it.
func TestReadWaitsForTheApplier(t *testing.T) {
	gates := map[raft.NodeID]chan struct{}{1: make(chan struct{}), 2: make(chan struct{}), 3: make(chan struct{})}
	opened := map[raft.NodeID]bool{}
	open := func(id raft.NodeID) {
		if !opened[id] {
			opened[id] = true
			close(gates[id])
		}
	}
	c := newCluster(t, 3, func(o *Options) {
		o.wrapMachine = func(sm kv.StateMachine) kv.StateMachine { return gate{sm, gates[o.Raft.ID]} }
	})
	defer func() {
		for id := range gates {
			open(id)
		}
	}()
	first, n := c.leader(0)
	open(first)
	_, err := n.Propose(background(t), put(register(t, n), 1, "k", "new"))
	must(t, err)
	c.stop(first)

	second, n := c.leader(first)
	// The leader has its majority, so only the applier can hold the read up.
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := n.Barrier(ctx); !errors.Is(err, context.DeadlineExceeded) {
		v, _, at := n.Machine().Get([]byte("k"))
		t.Fatalf("the read was released with %v at index %d and saw %q, but %d is committed", err, at.Index, v, n.Status().CommitIndex)
	}
	open(second)
	must(t, n.Barrier(background(t)))
	if v, _, _ := n.Machine().Get([]byte("k")); string(v) != "new" {
		t.Fatalf("the read returned %q, which is older than the acknowledged write", v)
	}
}

// heldFS stops every sync of a file while hold is set, like a disk that stalls.
type heldFS struct {
	vfs.FS
	hold *atomic.Bool
	held chan struct{} // gets a value when a sync begins to wait
	open chan struct{} // ends the wait
}

type heldFile struct {
	vfs.File
	fs heldFS
}

func (h heldFS) Create(name string) (vfs.File, error) {
	f, err := h.FS.Create(name)
	return heldFile{f, h}, err
}

func (h heldFS) OpenAppend(name string) (vfs.File, error) {
	f, err := h.FS.OpenAppend(name)
	return heldFile{f, h}, err
}

func (f heldFile) Sync() error {
	if f.fs.hold.Load() {
		select {
		case f.fs.held <- struct{}{}:
		default:
		}
		<-f.fs.open
	}
	return f.File.Sync()
}

// A node that does not lead refuses at once, also while its event loop waits for
// the disk. The client could already ask the leader.
func TestFollowerRefusesDuringASlowSync(t *testing.T) {
	disks := map[raft.NodeID]heldFS{}
	for id := raft.NodeID(1); id <= 3; id++ {
		disks[id] = heldFS{hold: &atomic.Bool{}, held: make(chan struct{}, 1), open: make(chan struct{})}
	}
	c := newCluster(t, 3, func(o *Options) {
		d := disks[o.Raft.ID]
		d.FS = o.FS
		o.FS = d
	})
	id, leader := c.leader(0)
	s := register(t, leader)
	follower := id%3 + 1
	n := c.node(follower)
	eventually(t, "the follower to know its leader", func() bool { return n.Status().Leader == id })

	disk := disks[follower]
	disk.hold.Store(true)
	var once sync.Once
	release := func() { once.Do(func() { disk.hold.Store(false); close(disk.open) }) }
	defer release()
	_, err := leader.Propose(background(t), put(s, 1, "k", "v")) // the other two are a majority
	must(t, err)
	<-disk.held

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := n.Barrier(ctx); !errors.Is(err, ErrNotLeader) {
		t.Errorf("a read got %v from a follower that waits for its disk, want %v", err, ErrNotLeader)
	}
	if _, err := n.Propose(ctx, put(s, 2, "k", "w")); !errors.Is(err, ErrNotLeader) {
		t.Errorf("a write got %v from a follower that waits for its disk, want %v", err, ErrNotLeader)
	}
	release()
	eventually(t, "the follower to catch up", func() bool {
		v, _, _ := n.Machine().Get([]byte("k"))
		return string(v) == "v"
	})
}

func TestPendingProposalsAreBounded(t *testing.T) {
	open := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(open) }) }
	c := newCluster(t, 1, func(o *Options) {
		o.PendingProposals = 2
		o.wrapMachine = func(sm kv.StateMachine) kv.StateMachine { return gate{sm, open} }
	})
	defer release()
	_, n := c.leader(0)
	for range 2 {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		if _, err := n.Propose(ctx, kv.Command{Type: kv.CmdBarrier}); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		cancel()
	}
	// The clients are gone, but their entries still wait to be applied.
	if _, err := n.Propose(background(t), kv.Command{Type: kv.CmdBarrier}); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("got %v, want an overload", err)
	}
	release()
	eventually(t, "a free slot", func() bool {
		_, err := n.Propose(background(t), kv.Command{Type: kv.CmdBarrier})
		return err == nil
	})
}

func TestIsolatedLeader(t *testing.T) {
	c := newCluster(t, 3, nil)
	id, n := c.leader(0)
	s := register(t, n)
	c.isolate(id, true)
	wrote := make(chan error, 1)
	go func() { _, err := n.Propose(context.Background(), put(s, 1, "k", "lost")); wrote <- err }()
	if err := n.Barrier(background(t)); !errors.Is(err, ErrReadFailed) && !errors.Is(err, ErrNotLeader) {
		t.Fatalf("a leader without a quorum answered a read with %v", err)
	}
	if err := <-wrote; !errors.Is(err, ErrOutcomeUnknown) && !errors.Is(err, ErrNotLeader) {
		t.Fatalf("a leader without a quorum answered a write with %v", err)
	}
	_, other := c.leader(id)
	if _, err := other.Propose(background(t), put(s, 1, "k", "kept")); err != nil {
		t.Fatal(err)
	}
	if _, err := n.Propose(background(t), put(s, 2, "k", "x")); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("got %v from the old leader", err)
	}
	c.isolate(id, false)
	eventually(t, "the old leader to follow", func() bool {
		v, _, _ := n.Machine().Get([]byte("k"))
		return string(v) == "kept"
	})
}

// lagMetrics keeps what a node reports about its peers.
type lagMetrics struct {
	NoMetrics
	mu       sync.Mutex
	reports  int
	lag      map[uint64]uint64 // the last report for each peer
	greatest map[uint64]uint64
}

func (m *lagMetrics) Peer(peer, lag uint64, _ bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reports++
	m.lag[peer] = lag
	m.greatest[peer] = max(m.greatest[peer], lag)
}

// A new leader does not know where a peer's log ends until the peer confirms a
// position. It must not report its whole log as the lag of a node that is down.
func TestLagIsUnknownUntilThePeerConfirmsAPosition(t *testing.T) {
	seen := map[raft.NodeID]*lagMetrics{}
	for id := raft.NodeID(1); id <= 3; id++ {
		seen[id] = &lagMetrics{lag: map[uint64]uint64{}, greatest: map[uint64]uint64{}}
	}
	c := newCluster(t, 3, func(o *Options) { o.Metrics = seen[o.Raft.ID] })
	write := func(n *Node, writes int) {
		t.Helper()
		s := register(t, n)
		for i := 1; i <= writes; i++ {
			_, err := n.Propose(background(t), put(s, uint64(i), "k", "v"))
			must(t, err)
		}
	}
	old, n := c.leader(0)
	write(n, 200)
	c.stop(old)
	id, n := c.leader(old)
	const missed = 20
	write(n, missed)

	m := seen[id]
	reports := func() int { m.mu.Lock(); defer m.mu.Unlock(); return m.reports }
	before := reports()
	eventually(t, "reports about the running peer", func() bool { return reports() >= before+20 })
	m.mu.Lock()
	if lag, ok := m.lag[uint64(old)]; ok {
		t.Errorf("node %d is down since before the election, and its lag is reported as %d of %d entries", old, lag, n.Status().LastIndex)
	}
	m.mu.Unlock()

	c.start(old)
	eventually(t, "the lag of the node that is back", func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		lag, ok := m.lag[uint64(old)]
		return ok && lag == 0
	})
	m.mu.Lock()
	defer m.mu.Unlock()
	// Its own log lacks the writes above, a session and a no-op, and perhaps the
	// no-op of one more election.
	if g := m.greatest[uint64(old)]; g > missed+10 {
		t.Errorf("a lag of %d was reported for a node that missed about %d entries", g, missed)
	}
}

type countingMetrics struct {
	NoMetrics
	saved, installed, tooLarge, won, torn atomic.Int64
}

func (m *countingMetrics) SnapshotSaved(int64, time.Duration) { m.saved.Add(1) }
func (m *countingMetrics) SnapshotInstalled(int64)            { m.installed.Add(1) }
func (m *countingMetrics) SnapshotTooLarge(int64, int64)      { m.tooLarge.Add(1) }
func (m *countingMetrics) ElectionWon()                       { m.won.Add(1) }
func (m *countingMetrics) Recovered(_ time.Duration, torn bool, _ int64) {
	if torn {
		m.torn.Add(1)
	}
}

// A crash right after the creation of a segment can leave a file of 0 bytes. It
// goes to quarantine like any torn tail, and has to be counted like one.
func TestEmptyTornTailIsReported(t *testing.T) {
	m := &countingMetrics{}
	d := vfs.NewMemory()
	open := func() {
		t.Helper()
		// It is never started, so that it writes nothing to the log.
		n, err := Open(Options{
			FS: d, Storage: StorageOptions{Dir: "data", ClusterID: "test", NodeID: 1, Init: InitIfEmpty},
			Raft: raft.Config{ID: 1, ElectionTicksMin: 25, ElectionTicksMax: 50, HeartbeatTicks: 5,
				MaxBatchBytes: 1 << 20, MaxBatchEntries: 1024, MaxPendingReads: 1024, SnapshotTail: 5},
			Tick: time.Second, GroupCommitEvents: 1, PendingProposals: 1, PendingBytes: 1, SnapshotEntries: 1, SnapshotBytes: 1, Metrics: m,
		})
		must(t, err)
		must(t, n.Stop())
	}
	open()
	if m.torn.Load() != 0 {
		t.Fatal("a clean start reported a torn tail")
	}
	f, err := d.Create(fmt.Sprintf("data/wal/%020d-%020d.seg", 2, 1))
	must(t, err)
	must(t, errors.Join(f.Close(), d.SyncDir("data/wal")))
	open()
	if m.torn.Load() != 1 {
		t.Fatalf("%d torn tails were reported, want 1", m.torn.Load())
	}
}

func TestSnapshotsAndCatchUp(t *testing.T) {
	m := &countingMetrics{}
	c := newCluster(t, 3, func(o *Options) { o.SnapshotEntries, o.Metrics = 30, m })
	id, n := c.leader(0)
	var slow raft.NodeID
	for other := range c.disks {
		if other != id {
			slow = other
		}
	}
	c.stop(slow)
	s := register(t, n)
	for i := uint64(1); i <= 100; i++ {
		_, err := n.Propose(background(t), put(s, i, fmt.Sprint(i%7), fmt.Sprint(i)))
		must(t, err)
	}
	eventually(t, "a snapshot by threshold", func() bool { return n.Status().SnapshotIndex >= 30 })
	info, err := n.Snapshot(background(t))
	must(t, err)
	if at := n.Machine().Applied(); info.Position != at {
		t.Fatalf("snapshot at %v, but %v was applied before it was asked for", info.Position, at)
	}
	if again, err := n.Snapshot(background(t)); err != nil || again != info {
		t.Fatalf("a second snapshot of the same state gave %v, %v", again, err)
	}
	if m.won.Load() == 0 || m.saved.Load() == 0 || m.tooLarge.Load() != 0 {
		t.Fatal("wrong metrics", m.won.Load(), m.saved.Load(), m.tooLarge.Load())
	}
	eventually(t, "compaction", func() bool { return n.Status().SnapshotIndex == info.Position.Index })
	n = c.start(slow)
	eventually(t, "the follower to catch up", func() bool { return n.Machine().Applied().Index >= info.Position.Index })
	if m.installed.Load() == 0 {
		t.Fatal("the follower caught up without a snapshot")
	}
}

func TestSnapshotAboveTheIncomingLimit(t *testing.T) {
	m := &countingMetrics{}
	c := newCluster(t, 1, func(o *Options) { o.Storage.MaxSnapshotBytes, o.Metrics = 200, m })
	_, n := c.leader(0)
	s := register(t, n)
	must2 := func(_ any, err error) { must(t, err) }
	must2(n.Snapshot(background(t)))
	if m.tooLarge.Load() != 0 {
		t.Fatal("a small snapshot was reported")
	}
	must2(n.Propose(background(t), put(s, 1, "k", string(make([]byte, 300)))))
	must2(n.Snapshot(background(t)))
	if m.tooLarge.Load() != 1 {
		t.Fatal("a snapshot above the limit was not reported")
	}
}

// A failed fsync ends the node at once, and the client learns that the outcome
// is unknown, not that the write failed.
func TestFailedSyncStopsTheNode(t *testing.T) {
	c := newCluster(t, 1, nil)
	id, n := c.leader(0)
	s := register(t, n)
	c.disks[id].SetInjector(func(op vfs.Op) vfs.Fault {
		if op.Kind == vfs.OpSync {
			return vfs.FaultError
		}
		return vfs.FaultNone
	})
	if _, err := n.Propose(background(t), put(s, 1, "k", "v")); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("got %v", err)
	}
	<-n.Stopping()
	if err := n.Stop(); err == nil {
		t.Fatal("the node stopped without saying why")
	}
	if _, err := n.Propose(background(t), put(s, 1, "k", "v")); !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("got %v after the stop", err)
	}
	c.mu.Lock()
	delete(c.nodes, id)
	c.mu.Unlock()
}

func TestPendingProposalsRange(t *testing.T) {
	for count, ok := range map[int]bool{-1: false, 0: false, 1: true, 4096: true, 4097: false} {
		n, err := Open(Options{
			FS: vfs.NewMemory(), Storage: StorageOptions{Dir: "data", ClusterID: "test", NodeID: 1, Init: InitIfEmpty},
			Raft: raft.Config{ID: 1, ElectionTicksMin: 5, ElectionTicksMax: 10, HeartbeatTicks: 1, MaxBatchBytes: 1, MaxBatchEntries: 1, MaxPendingReads: 1},
			Tick: time.Second, GroupCommitEvents: 1, PendingProposals: count, PendingBytes: 1, SnapshotEntries: 1, SnapshotBytes: 1,
		})
		if (err == nil) != ok {
			t.Errorf("%d pending proposals: %v", count, err)
		}
		if err == nil {
			must(t, n.Stop())
		}
	}
}

func TestStopWithoutStart(t *testing.T) {
	fs := vfs.NewMemory()
	for range 2 {
		n, err := Open(Options{
			FS: fs, Storage: StorageOptions{Dir: "data", ClusterID: "test", NodeID: 1, Init: InitIfEmpty},
			Raft: raft.Config{ID: 1, ElectionTicksMin: 5, ElectionTicksMax: 10, HeartbeatTicks: 1, MaxBatchBytes: 1, MaxBatchEntries: 1, MaxPendingReads: 1},
			Tick: time.Second, GroupCommitEvents: 1, PendingProposals: 1, PendingBytes: 1, SnapshotEntries: 1, SnapshotBytes: 1,
		})
		must(t, err)
		must(t, n.Stop())
		must(t, n.Stop())
	}
}

// Nodes stop in a random order while clients write and read, snapshots are taken
// and elections run. Every call must return, and goleak finds what is left.
func TestShutdownRaces(t *testing.T) {
	rounds := 40
	if testing.Short() {
		rounds = 5
	}
	for seed := range uint64(rounds) {
		rng := rand.New(rand.NewPCG(seed, 7))
		c := newCluster(t, 3, func(o *Options) {
			o.SnapshotEntries = 10
			o.PendingProposals = 32
		})
		if seed%4 != 0 { // otherwise stop during the first election
			c.leader(0)
		}
		stop := make(chan struct{})
		var clients sync.WaitGroup
		for client := range 6 {
			for id := raft.NodeID(1); id <= 3; id++ {
				n := c.node(id)
				clients.Go(func() {
					ctx := context.Background()
					for i := uint64(1); ; i++ {
						select {
						case <-stop:
							return
						default:
						}
						var err error
						switch client {
						case 0:
							err = n.Barrier(ctx)
						case 1:
							_, err = n.Snapshot(ctx)
						default:
							_, err = n.Propose(ctx, kv.Command{Type: kv.CmdRegisterSession})
						}
						if errors.Is(err, ErrShuttingDown) {
							return
						}
						if err != nil {
							time.Sleep(time.Millisecond) // do not spin on a follower
						}
					}
				})
			}
		}
		time.Sleep(time.Duration(rng.IntN(20)) * time.Millisecond) // a random moment, not a synchronisation
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			var stops sync.WaitGroup
			for _, i := range rng.Perm(3) {
				id := raft.NodeID(i + 1)
				if rng.IntN(2) == 0 {
					stops.Go(func() { c.stop(id) })
				} else {
					c.stop(id)
				}
			}
			stops.Wait()
			close(stop)
			clients.Wait()
		}()
		eventually(t, fmt.Sprintf("the shutdown of seed %d", seed), func() bool {
			select {
			case <-stopped:
				return true
			default:
				return false
			}
		})
	}
}

func TestWaiters(t *testing.T) {
	var s slots
	s.max, s.maxBytes = 10, 100
	add := func(w *waiters, index, term uint64) *proposal {
		p := &proposal{data: []byte("ten bytes."), slots: &s, done: make(chan outcome, 1)}
		if !s.take(len(p.data)) {
			t.Fatal("no slot")
		}
		w.add(index, term, p)
		return p
	}
	outcomeOf := func(p *proposal) any {
		select {
		case o := <-p.done:
			if o.err != nil {
				return o.err
			}
			return o.result.Status
		default:
			return "pending"
		}
	}
	var w waiters
	// The node led term 1, lost it, and leads term 3, where index 5 is reused
	// before the applier hears of the loss.
	old, tail, reused, later := add(&w, 5, 1), add(&w, 6, 1), add(&w, 5, 3), add(&w, 7, 3)
	w.applied(Applied{Position: wal.Position{Index: 5, Term: 3}, Result: kv.Result{Status: kv.ResultOK}})
	w.applied(Applied{Position: wal.Position{Index: 4, Term: 1}})
	w.abandon(func(_, term uint64) bool { return term <= 1 })
	for i, x := range []struct {
		p    *proposal
		want any
	}{{old, ErrProposalDropped}, {tail, ErrOutcomeUnknown}, {reused, kv.ResultOK}, {later, "pending"}} {
		if got := outcomeOf(x.p); got != x.want {
			t.Errorf("waiter %d ended as %v, want %v", i, got, x.want)
		}
	}
	if used, bytes := s.inUse(); used != 1 || bytes != 10 || len(w.byIndex) != 1 {
		t.Errorf("%d slots, %d bytes and %d indexes are in use, want 1, 10 and 1", used, bytes, len(w.byIndex))
	}
}

// A follower whose applier is stuck refuses entries, but not heartbeats.
func TestFollowerBacklog(t *testing.T) {
	open := make(chan struct{})
	c := newCluster(t, 1, func(o *Options) {
		o.wrapMachine = func(sm kv.StateMachine) kv.StateMachine { return gate{sm, open} }
	})
	defer close(open)
	_, n := c.leader(0)
	n.queue.push(applyStep{items: []ApplyItem{{Entries: []raft.Entry{{Data: make([]byte, maxBacklogBytes)}}}}})
	defer func() { // take the invented entry away before the gate opens
		n.queue.mu.Lock()
		n.queue.steps = nil
		n.queue.mu.Unlock()
	}()
	_, err := n.HandleRequest(background(t), 2, raft.AppendRequest{Entries: []raft.Entry{{Index: 1}}})
	if !errors.Is(err, errBacklog) {
		t.Fatalf("got %v", err)
	}
}

func TestElectionEventsAreLogged(t *testing.T) {
	var out bytes.Buffer
	n := &Node{log: slog.New(slog.NewTextHandler(&out, nil)), metrics: NoMetrics{}, queue: applyQueue{wake: make(chan struct{}, 1)}}
	l := &loop{n: n, last: raft.RoleChange{Role: raft.Follower, Term: 1, Leader: 2}}
	for _, rc := range []raft.RoleChange{
		{Role: raft.PreCandidate, Term: 1},
		{Role: raft.Candidate, Term: 2, ElectionStarted: true},
		{Role: raft.PreCandidate, Term: 2},
		{Role: raft.Candidate, Term: 3, ElectionStarted: true},
		{Role: raft.Leader, Term: 3, Leader: 1},
		{Role: raft.Follower, Term: 3},
	} {
		l.roleChanged(rc)
	}
	for event, want := range map[string]int{
		"election started": 2, "election lost": 1, "election won": 1, "role changed": 6, "term changed": 2, "leader changed": 3,
	} {
		if got := strings.Count(out.String(), event); got != want {
			t.Errorf("%q was logged %d times, want %d", event, got, want)
		}
	}
	if s, ok := n.queue.pop(); !ok || s.lostTerm != 3 {
		t.Errorf("the applier was told %v", s)
	}
}
