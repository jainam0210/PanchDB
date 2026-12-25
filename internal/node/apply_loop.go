package node

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/snapshot"
)

// applyStep is one thing the event loop tells the applier: items to apply, or
// that this node lost the leadership of a term. The order matters. What was
// committed before leadership was lost is still answered with its result.
type applyStep struct {
	items    []ApplyItem
	lostTerm uint64
	bytes    int64 // of the entries
}

// entryOverhead is roughly what an entry takes besides its data, in memory and
// in the log.
const entryOverhead = 32

func entryBytes(entries []raft.Entry) int64 {
	var n int64
	for _, e := range entries {
		n += int64(len(e.Data)) + entryOverhead
	}
	return n
}

// applyQueue connects the event loop to the applier. push never waits.
type applyQueue struct {
	mu    sync.Mutex
	steps []applyStep
	bytes int64
	wake  chan struct{}
}

func (q *applyQueue) push(s applyStep) {
	for _, item := range s.items {
		s.bytes += entryBytes(item.Entries)
	}
	q.mu.Lock()
	q.steps = append(q.steps, s)
	q.bytes += s.bytes
	q.mu.Unlock()
	q.signal()
}

func (q *applyQueue) signal() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// pop takes one step. If there are more, it leaves the signal set.
func (q *applyQueue) pop() (applyStep, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.steps) == 0 {
		return applyStep{}, false
	}
	s := q.steps[0]
	q.steps[0] = applyStep{}
	q.steps = q.steps[1:]
	if len(q.steps) > 0 {
		q.signal()
	}
	return s, true
}

// applied takes the bytes of a step off the backlog, once it is applied.
func (q *applyQueue) applied(s applyStep) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.bytes -= s.bytes
}

func (q *applyQueue) backlog() int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.bytes
}

type snapshotResult struct {
	info snapshot.Info
	err  error
}

// savePoint is one snapshot that callers wait for. They share it, so a caller that
// gives up leaves nothing behind, however long the disk takes.
type savePoint struct {
	done   chan struct{} // closed when result is set
	result snapshotResult
}

// snapshotter is the applier's part of taking snapshots. One is saved at a time.
type snapshotter struct {
	n *Node
	// since is what was applied after the image of the last snapshot, or after
	// the restored one. The total size of the log would not do as a trigger: the
	// tail that compaction keeps can be larger than the threshold by itself, and
	// every snapshot would then start the next.
	since struct {
		entries uint64
		bytes   int64
	}
	saving bool
	saved  chan error // from the worker; the error is fatal
	// serving is what the save under way answers, if anybody asked. waiting is for
	// callers that came after it began. Its image is older than their call, so
	// they need the next one.
	serving *savePoint
	waiting *savePoint
	last    snapshotResult
}

func (n *Node) runApplier() {
	s := &snapshotter{n: n, saved: make(chan error, 1)}
	defer func() {
		if s.saving {
			if err := <-s.saved; err != nil { // join the worker
				n.stop(err)
			}
		}
	}()
	for {
		select {
		case <-n.stopping:
			return
		case <-n.queue.wake:
			// One step at a time, so that a steady load cannot keep the other
			// cases waiting.
			step, ok := n.queue.pop()
			if !ok {
				continue
			}
			if err := n.applyStep(step, s); err != nil {
				n.stop(err)
				return
			}
			n.queue.applied(step)
			s.startIfDue()
		case reply := <-n.manual:
			if s.waiting == nil {
				s.waiting = &savePoint{done: make(chan struct{})}
			}
			reply <- s.waiting // has room for it
			s.startIfDue()
		case err := <-s.saved:
			s.finished(err)
			if err != nil {
				n.stop(err)
				return
			}
			s.startIfDue()
		}
	}
}

func (n *Node) applyStep(step applyStep, s *snapshotter) error {
	if step.lostTerm != 0 {
		n.waiters.abandon(func(_, term uint64) bool { return term <= step.lostTerm })
		return nil
	}
	for _, item := range step.items {
		applied, err := n.applier.Apply([]ApplyItem{item})
		if err != nil {
			return err
		}
		at := n.sm.Applied()
		if item.Restore != nil {
			// Entries that the snapshot covers were not applied one by one, so
			// nobody knows their results.
			n.waiters.abandon(func(index, _ uint64) bool { return index <= at.Index })
			s.since.entries, s.since.bytes = 0, 0
			n.log.Info("snapshot installed", "index", item.Restore.Index, "term", item.Restore.Term)
			installed, _ := n.storage.Snapshots.Latest() // or a newer one, which is just as good
			n.metrics.SnapshotInstalled(installed.Size)
		}
		s.since.entries += uint64(len(item.Entries))
		s.since.bytes += entryBytes(item.Entries)
		n.applied.advance(at.Index)
		for _, a := range applied {
			n.waiters.applied(a)
		}
		// A skipped entry is covered by a newer snapshot than the one expected.
		if len(applied) < len(item.Entries) {
			n.waiters.abandon(func(index, _ uint64) bool { return index <= at.Index })
		}
	}
	n.log.Debug("applied", "index", n.sm.Applied().Index)
	return nil
}

// startIfDue starts a snapshot if a threshold is reached or somebody asked.
func (s *snapshotter) startIfDue() {
	due := s.since.entries >= s.n.opts.SnapshotEntries || s.since.bytes >= s.n.opts.SnapshotBytes
	if s.saving || !due && s.waiting == nil {
		return
	}
	n := s.n
	pos := n.sm.Applied()
	if info, ok := n.storage.Snapshots.Latest(); pos.Index == 0 || ok && info.Position == pos {
		r := snapshotResult{info: info}
		if pos.Index == 0 {
			r.err = ErrNothingApplied
		}
		s.answer(&s.waiting, r)
		return
	}
	s.serving, s.waiting = s.waiting, nil
	s.since.entries, s.since.bytes = 0, 0
	s.saving = true
	image := n.sm.Image() // copies the maps only, so the applier goes on soon
	go func() { s.saved <- s.save(image) }()
}

// save runs on the worker goroutine. It may use s.last, which the applier reads
// only after the result has arrived.
func (s *snapshotter) save(image kv.Image) error {
	n := s.n
	start := time.Now()
	info, err := n.storage.Snapshots.Save(image.Position(), image)
	if errors.Is(err, snapshot.ErrOutdated) {
		// A newer one was installed meanwhile, which serves as well.
		s.last.info, _ = n.storage.Snapshots.Latest()
		return nil
	}
	if err != nil {
		return err
	}
	s.last.info = info
	took := time.Since(start)
	n.log.Info("snapshot saved", "index", info.Position.Index, "term", info.Position.Term, "bytes", info.Size, "duration", took)
	n.metrics.SnapshotSaved(info.Size, took)
	if limit := n.opts.Storage.MaxSnapshotBytes; info.Size > limit {
		n.log.Error("the snapshot is larger than the limit for incoming snapshots: a follower that needs it cannot catch up; raise snapshot.max_incoming_bytes on every node",
			"bytes", info.Size, "limit", limit)
		n.metrics.SnapshotTooLarge(info.Size, limit)
	}
	select {
	case n.taken <- raft.SnapshotTaken{Index: info.Position.Index, Term: info.Position.Term}:
	case <-n.stopping: // the next start finds the file
	}
	return nil
}

func (s *snapshotter) finished(err error) {
	s.saving = false
	s.answer(&s.serving, snapshotResult{info: s.last.info, err: err})
}

func (s *snapshotter) answer(to **savePoint, r snapshotResult) {
	if p := *to; p != nil {
		p.result = r
		close(p.done)
	}
	*to = nil
}

// Snapshot takes a snapshot of at least the state applied now, and returns once
// it is durable and verified.
func (n *Node) Snapshot(ctx context.Context) (snapshot.Info, error) {
	p, err := n.nextSavePoint(ctx)
	if err != nil {
		return snapshot.Info{}, err
	}
	select {
	case <-p.done:
		return p.result.info, p.result.err
	case <-ctx.Done():
		return snapshot.Info{}, ctx.Err()
	case <-n.stopping:
		return snapshot.Info{}, ErrShuttingDown
	}
}

// nextSavePoint returns the next snapshot whose image is made after this call began.
func (n *Node) nextSavePoint(ctx context.Context) (*savePoint, error) {
	reply := make(chan *savePoint, 1)
	select {
	case n.manual <- reply:
		return <-reply, nil // the applier answers in the same step
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-n.stopping:
		return nil, ErrShuttingDown
	}
}
