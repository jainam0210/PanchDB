package node

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/jainam0210/PanchDB/internal/kv"
)

// slots bounds the pending proposals. A slot is taken before the proposal is
// queued and given back when its outcome is known, even if the client left long
// before: until then the entry still takes memory.
type slots struct {
	used atomic.Int64
	max  int64
}

func (s *slots) take() bool {
	if s.used.Add(1) > s.max {
		s.used.Add(-1)
		return false
	}
	return true
}

type outcome struct {
	result kv.Result
	err    error
}

// proposal is one client command on its way through the node.
type proposal struct {
	data  []byte
	slots *slots
	done  chan outcome // has room for the only outcome, so finish never blocks
}

// finish is called exactly once.
func (p *proposal) finish(r kv.Result, err error) {
	p.slots.used.Add(-1)
	p.done <- outcome{r, err}
}

type waiter struct {
	term     uint64
	proposal *proposal
}

// waiters holds the accepted proposals until their fate is known. The event loop
// adds them and the applier resolves them.
//
// An index can have several waiters for a moment: the node lost leadership, won
// it again and reused the index, while the applier still has the earlier
// step-down ahead of it.
type waiters struct {
	mu      sync.Mutex
	byIndex map[uint64][]waiter
}

func (w *waiters) add(index, term uint64, p *proposal) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.byIndex == nil {
		w.byIndex = map[uint64][]waiter{}
	}
	w.byIndex[index] = append(w.byIndex[index], waiter{term, p})
}

// applied resolves the waiters of one applied entry. Those that wait for another
// term at the index have lost it: that entry can never commit.
func (w *waiters) applied(a Applied) {
	w.mu.Lock()
	defer w.mu.Unlock()
	list, ok := w.byIndex[a.Position.Index]
	if !ok {
		return
	}
	delete(w.byIndex, a.Position.Index)
	for _, x := range list {
		if x.term == a.Position.Term {
			x.proposal.finish(a.Result, nil)
		} else {
			x.proposal.finish(kv.Result{}, ErrProposalDropped)
		}
	}
}

// abandon ends the waiters that match as ErrOutcomeUnknown.
func (w *waiters) abandon(match func(index, term uint64) bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for index, list := range w.byIndex {
		keep := list[:0]
		for _, x := range list {
			if match(index, x.term) {
				x.proposal.finish(kv.Result{}, ErrOutcomeUnknown)
			} else {
				keep = append(keep, x)
			}
		}
		if len(keep) == 0 {
			delete(w.byIndex, index)
		} else {
			w.byIndex[index] = keep
		}
	}
}

// appliedIndex lets reads wait for the applier.
type appliedIndex struct {
	mu    sync.Mutex
	index uint64
	moved chan struct{} // closed and replaced at each advance
}

func newAppliedIndex(index uint64) *appliedIndex {
	return &appliedIndex{index: index, moved: make(chan struct{})}
}

func (a *appliedIndex) advance(index uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if index > a.index {
		a.index = index
		close(a.moved)
		a.moved = make(chan struct{})
	}
}

// wait returns once the applied index is at least index.
func (a *appliedIndex) wait(ctx context.Context, stopping <-chan struct{}, index uint64) error {
	for {
		a.mu.Lock()
		reached, moved := a.index >= index, a.moved
		a.mu.Unlock()
		if reached {
			return nil
		}
		select {
		case <-moved:
		case <-ctx.Done():
			return ctx.Err()
		case <-stopping:
			return ErrShuttingDown
		}
	}
}
