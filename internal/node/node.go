package node

import (
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/snapshot"
	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/internal/wal"
)

// Errors of a request. What each means for a write is on pb.ErrorReason.
var (
	// ErrNotLeader means refused before proposing.
	ErrNotLeader = errors.New("node: not the leader")
	// ErrOverloaded means refused before proposing, because a queue is full.
	ErrOverloaded = errors.New("node: too many pending requests")
	// ErrProposalDropped means that another entry committed in its place.
	ErrProposalDropped = errors.New("node: the proposal lost its place in the log")
	// ErrOutcomeUnknown means proposed, but it is not known what became of it.
	ErrOutcomeUnknown = errors.New("node: the outcome of the proposal is unknown")
	// ErrReadFailed means that a read lost its leader before it was confirmed.
	ErrReadFailed = errors.New("node: the read was not confirmed")
	// ErrShuttingDown means refused before proposing, or a read that ended.
	ErrShuttingDown = errors.New("node: shutting down")
	// ErrNothingApplied means that there is no state to take a snapshot of.
	ErrNothingApplied = errors.New("node: nothing is applied yet")

	errBacklog = errors.New("node: too many entries wait to be applied")
)

// Peers sends requests to the other members. transport.Transport implements it.
type Peers interface {
	Send([]raft.Send)
	Close() error
}

// MaxPendingProposals is the most proposals that may wait for their outcome at the
// same time, whatever the configuration says.
const MaxPendingProposals = 4096

// Options configures Open.
type Options struct {
	// FS is the filesystem of the host, except in tests.
	FS      vfs.FS
	Storage StorageOptions
	// Raft needs no Rand: Open seeds one from the system.
	Raft raft.Config
	Tick time.Duration

	// GroupCommitEvents is the most events that share one fsync.
	GroupCommitEvents int
	// PendingProposals and PendingBytes bound the proposals whose outcome is not
	// known yet, by number, from 1 to MaxPendingProposals, and by the size of their
	// commands. PendingBytes must have room for the largest command.
	PendingProposals int
	PendingBytes     int64
	// A snapshot is taken after this many entries, or this many bytes of them,
	// were applied since the last one.
	SnapshotEntries uint64
	SnapshotBytes   int64

	Logger  *slog.Logger
	Metrics Metrics

	// wrapMachine lets a test slow the state machine down.
	wrapMachine func(kv.StateMachine) kv.StateMachine
}

// Status is a node's own view of itself.
type Status struct {
	raft.Status
	LogBytes         int64
	ElectionsStarted uint64
	ElectionsWon     uint64
}

// Node runs a Driver and an Applier in goroutines.
//
//	callers ──> event loop (Driver) ──> apply queue ──> applier (Applier) ──> snapshot worker
//	                ^                                                              │
//	                └──────────────────────── SnapshotTaken ───────────────────────┘
//
// The arrows are the only places where one goroutine can wait for another. The
// loop never waits: the apply queue has no fixed size, but the pending
// proposals of a leader and the backlog check of a follower bound it. The
// applier waits for nobody either. So there is no cycle, and no deadlock.
//
// Everything about ordering is in Driver, Applier and the order in which the
// loop handles an Output.
type Node struct {
	opts    Options
	log     *slog.Logger
	metrics Metrics
	storage *Storage
	codec   kv.Codec
	sm      kv.StateMachine
	driver  *Driver
	applier *Applier
	peers   Peers

	// Input of the event loop. proposals has room for every slot, so a caller
	// that holds one never waits.
	proposals chan *proposal
	reads     chan *readRequest
	fromPeers chan peerEvent
	taken     chan raft.SnapshotTaken
	lastCall  atomic.Uint64

	slots slots
	// reading bounds the reads from admission to the end of Barrier. The core
	// bounds only those that are not confirmed yet, and a confirmed one can still
	// wait for the applier.
	reading slots
	queue   applyQueue
	waiters waiters
	applied *appliedIndex
	manual  chan chan *savePoint

	status atomic.Pointer[Status]

	stopOnce sync.Once
	failOnce sync.Once
	stopping chan struct{} // closed first: refuse new work
	loopDone chan struct{}
	drained  chan struct{} // closed when every request of a client has its answer
	done     chan struct{} // closed last: everything is joined and closed
	started  bool
	// closeOnce is for a node that was never started.
	closeOnce sync.Once
	err       error // the first failure; read it only after done is closed
	closeErr  error // set before done is closed
}

// Open recovers a node from its data directory. It starts no goroutine.
func Open(opts Options) (*Node, error) {
	if opts.Metrics == nil {
		opts.Metrics = NoMetrics{}
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.GroupCommitEvents < 1 || opts.PendingProposals < 1 || opts.PendingBytes < 1 || opts.SnapshotEntries < 1 || opts.SnapshotBytes < 1 || opts.Tick <= 0 {
		return nil, errors.New("node: incomplete configuration")
	}
	if opts.PendingProposals > MaxPendingProposals {
		return nil, fmt.Errorf("node: %d pending proposals, the limit is %d", opts.PendingProposals, MaxPendingProposals)
	}
	if opts.Storage.MaxSnapshotBytes == 0 {
		opts.Storage.MaxSnapshotBytes = 1 << 30
	}
	var seed [16]byte
	if _, err := crand.Read(seed[:]); err != nil {
		return nil, fmt.Errorf("node: random seed: %w", err)
	}
	opts.Raft.Rand = rand.New(rand.NewPCG(binary.LittleEndian.Uint64(seed[:]), binary.LittleEndian.Uint64(seed[8:])))
	if err := opts.Raft.Validate(); err != nil {
		return nil, err
	}

	start := time.Now()
	st, err := OpenStorage(observedFS{opts.FS, opts.Metrics}, opts.Storage)
	if err != nil {
		return nil, err
	}
	n := &Node{
		opts: opts, log: opts.Logger, metrics: opts.Metrics, storage: st,
		proposals: make(chan *proposal, opts.PendingProposals),
		reads:     make(chan *readRequest, opts.Raft.MaxPendingReads),
		fromPeers: make(chan peerEvent, 256),
		taken:     make(chan raft.SnapshotTaken, 1),
		slots:     slots{max: opts.PendingProposals, maxBytes: opts.PendingBytes},
		reading:   slots{max: opts.Raft.MaxPendingReads},
		queue:     applyQueue{wake: make(chan struct{}, 1)},
		manual:    make(chan chan *savePoint),
		stopping:  make(chan struct{}),
		loopDone:  make(chan struct{}),
		drained:   make(chan struct{}),
		done:      make(chan struct{}),
	}
	if err := n.restore(); err != nil {
		return nil, errors.Join(fmt.Errorf("node: restore: %w", err), st.Close())
	}
	took := time.Since(start)
	r := st.Recovery
	n.log.Info("recovered", "new", st.Initialized, "term", st.Restored.Meta.Term,
		"snapshot_index", st.Restored.SnapshotIndex, "last_index", n.Status().LastIndex,
		"entries", r.Entries, "segments", r.Segments, "duration", took)
	torn := r.TornFile != "" // it can be an empty file, with 0 bytes
	if torn {
		n.log.Warn("the log ended in a torn write, which was moved to quarantine", "bytes", r.TornBytes, "file", r.TornFile)
	}
	if r.Discarded {
		n.log.Warn("the log did not match the snapshot and was discarded, as after a crash during installation")
	}
	if r.Leftovers > 0 {
		n.log.Warn("deleted old segments that the snapshot covers, as after a crash during installation or a failed sync", "segments", r.Leftovers)
	}
	latest, _ := st.Snapshots.Latest()
	n.metrics.Recovered(took, torn, latest.Size)
	return n, nil
}

func (n *Node) restore() error {
	var err error
	if n.codec, err = kv.NewCodec(); err != nil {
		return err
	}
	if n.sm, err = kv.NewStateMachine(n.codec); err != nil {
		return err
	}
	if n.opts.wrapMachine != nil {
		n.sm = n.opts.wrapMachine(n.sm)
	}
	r := n.storage.Restored
	pos := wal.Position{Index: r.SnapshotIndex, Term: r.SnapshotTerm}
	if pos.Index > 0 {
		body, err := n.storage.Snapshots.OpenBody(pos)
		if err != nil {
			return err
		}
		if err := errors.Join(n.sm.Restore(pos, body), body.Close()); err != nil {
			return err
		}
	}
	n.applied = newAppliedIndex(pos.Index)
	n.driver, err = NewDriver(DriverConfig{
		Core: raft.New(n.opts.Raft, r), Meta: n.storage.Meta, Snapshots: n.storage.Snapshots, Applied: pos,
		Log: observedLog{n.storage.Log, n.metrics, n.log},
	})
	if err != nil {
		return err
	}
	// The core and the log have what they need. This view would keep every entry
	// of the log at this start in memory, also after compaction.
	n.storage.Restored.Entries = nil
	n.status.Store(&Status{Status: n.driver.Status(), LogBytes: n.driver.LogBytes()})
	n.applier, err = NewApplier(n.sm, n.storage.Snapshots)
	return err
}

// Start runs the node. peers may be nil in a cluster of one. The node closes it
// when it stops. Requests from peers may arrive before Start and wait for it.
func (n *Node) Start(peers Peers) {
	n.peers = peers
	n.started = true
	go n.runLoop()
	applierDone := make(chan struct{})
	go func() {
		defer close(applierDone)
		n.runApplier()
	}()
	go func() {
		defer close(n.done)
		<-n.loopDone
		// Everything that was proposed gets its answer here, and what is still
		// queued never will be proposed.
		n.waiters.abandon(func(uint64, uint64) bool { return true })
		n.refuseQueued()
		close(n.drained)
		if peers != nil {
			n.closeErr = peers.Close()
		}
		<-applierDone
		n.closeErr = errors.Join(n.closeErr, n.storage.Close())
	}()
}

// BeginStop makes the node refuse new requests and stop, without waiting.
func (n *Node) BeginStop() { n.stop(nil) }

// Stop stops the node, joins every goroutine and closes the files. It returns
// the error that ended the node, if any. It may be called repeatedly.
func (n *Node) Stop() error {
	n.stop(nil)
	if !n.started {
		n.closeOnce.Do(func() { n.closeErr = n.storage.Close() })
		return n.closeErr
	}
	<-n.done
	return errors.Join(n.err, n.closeErr)
}

// Stopping is closed when the node begins to stop, by request or after an error.
// The caller must then call Stop.
func (n *Node) Stopping() <-chan struct{} { return n.stopping }

// stop makes the node stop, and records err if it is the first failure. A failure
// comes from the driver, the applier or the snapshot worker. It counts also when
// the node is stopping already: work that was under way then can still fail, and
// whoever stopped the node must not take that for a clean end. Nothing is retried
// or written afterwards.
func (n *Node) stop(err error) {
	if err != nil {
		n.failOnce.Do(func() {
			n.err = err
			n.log.Error("fatal error, the node stops", "error", err)
		})
	}
	n.stopOnce.Do(func() { close(n.stopping) })
}

// Status returns the state after the last batch of the event loop.
func (n *Node) Status() Status { return *n.status.Load() }

// Machine returns the state machine, for reading only.
func (n *Node) Machine() kv.StateMachine { return n.sm }

// Snapshots returns the snapshot store, for the transport.
func (n *Node) Snapshots() snapshot.Store { return n.storage.Snapshots }

// leads reports whether this node led after the last batch of the event loop.
// Without it, a follower would refuse a request only once the loop takes it, and
// the loop can be waiting for the disk. The answer may be out of date, which is
// safe: a refusal has no effect, and if this node no longer leads, the core still
// decides.
func (n *Node) leads() bool { return n.Status().Role == raft.Leader }

// Propose replicates a command and waits until it is applied here. The command
// must have passed the limits. If ctx ends first, the outcome is unknown.
func (n *Node) Propose(ctx context.Context, c kv.Command) (kv.Result, error) {
	data, err := n.codec.Encode(c)
	if err != nil {
		return kv.Result{}, err
	}
	select {
	case <-n.stopping:
		return kv.Result{}, ErrShuttingDown
	default:
	}
	if !n.leads() {
		return kv.Result{}, ErrNotLeader
	}
	if !n.slots.take(len(data)) {
		return kv.Result{}, ErrOverloaded
	}
	p := &proposal{data: data, slots: &n.slots, done: make(chan outcome, 1)}
	n.proposals <- p
	select {
	case o := <-p.done:
		return o.result, o.err
	case <-ctx.Done():
		return kv.Result{}, ctx.Err()
	case <-n.drained:
	}
	select {
	case o := <-p.done:
		return o.result, o.err
	default:
		// It was queued after the queue was emptied, so nobody proposed it.
		return kv.Result{}, ErrShuttingDown
	}
}

type readOutcome struct {
	index uint64
	err   error
}

type readRequest struct{ done chan readOutcome }

// Barrier waits until the local state machine is fresh enough for a
// linearizable read that starts afterwards (ReadIndex, SPEC section 5.6).
func (n *Node) Barrier(ctx context.Context) error {
	r := &readRequest{done: make(chan readOutcome, 1)}
	select {
	case <-n.stopping:
		return ErrShuttingDown
	default:
	}
	if !n.leads() {
		return ErrNotLeader
	}
	if !n.reading.take(0) {
		return ErrOverloaded
	}
	defer n.reading.give(0)
	select {
	case n.reads <- r:
	default:
		return ErrOverloaded
	}
	var o readOutcome
	select {
	case o = <-r.done:
	case <-ctx.Done():
		return ctx.Err()
	case <-n.drained:
		return ErrShuttingDown
	}
	if o.err != nil {
		return o.err
	}
	return n.applied.wait(ctx, n.stopping, o.index)
}

// refuseQueued answers the requests that the loop never took.
func (n *Node) refuseQueued() {
	for {
		select {
		case p := <-n.proposals:
			p.finish(kv.Result{}, ErrShuttingDown)
		case r := <-n.reads:
			r.done <- readOutcome{err: ErrShuttingDown}
		default:
			return
		}
	}
}
