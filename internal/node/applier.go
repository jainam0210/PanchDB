package node

import (
	"errors"
	"fmt"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/snapshot"
	"github.com/jainam0210/PanchDB/internal/wal"
)

// Applied is the result of one applied entry. A waiter for (Index, Term) gets
// Result. A waiter for the same index with another term learns that its proposal
// was dropped and can never commit.
type Applied struct {
	Position wal.Position
	Result   kv.Result
}

// Applier feeds committed entries and installed snapshots to the state machine.
// One goroutine owns it: the applier goroutine, or the simulator.
type Applier struct {
	sm        kv.StateMachine
	snapshots snapshot.Store
	// covered is the last index of a snapshot that was loaded in place of an
	// older one. Entries up to it may still arrive and are skipped.
	covered uint64
	stopped bool
}

// NewApplier returns an applier for a state machine that was already restored.
func NewApplier(sm kv.StateMachine, snapshots snapshot.Store) (*Applier, error) {
	if sm == nil || snapshots == nil {
		return nil, errors.New("node: incomplete applier configuration")
	}
	return &Applier{sm: sm, snapshots: snapshots}, nil
}

// Apply carries out items in order. It loads a Restore through
// snapshot.Store.OpenBody and kv.StateMachine.Restore. A Restore at or before
// the applied index is skipped. If its snapshot is gone, because a newer one was
// installed meanwhile, it loads the newer one, and skips the entries that this
// covers.
//
// Waiters at or below a restored index whose entry was not applied one by one
// get no Applied. The runtime ends them as OUTCOME_UNKNOWN.
//
// An error is fatal to the node, like one from Driver.Process.
func (a *Applier) Apply(items []ApplyItem) ([]Applied, error) {
	if a.stopped {
		return nil, ErrStopped
	}
	applied, err := a.apply(items)
	if err != nil {
		a.stopped = true
		return nil, fmt.Errorf("node: apply: %w", err)
	}
	return applied, nil
}

func (a *Applier) apply(items []ApplyItem) ([]Applied, error) {
	var applied []Applied
	for _, item := range items {
		if item.Restore != nil {
			if err := a.restore(*item.Restore); err != nil {
				return nil, err
			}
		}
		for _, e := range item.Entries {
			if e.Index <= a.covered {
				continue
			}
			result, err := a.sm.Apply(e)
			if err != nil {
				return nil, err
			}
			applied = append(applied, Applied{Position: wal.Position{Index: e.Index, Term: e.Term}, Result: result})
		}
	}
	return applied, nil
}

func (a *Applier) restore(pos wal.Position) error {
	if pos.Index <= a.sm.Applied().Index {
		return nil
	}
	wanted := pos
	body, err := a.snapshots.OpenBody(pos)
	for errors.Is(err, snapshot.ErrNotFound) {
		// Another one may replace this one too, but only with a later index.
		info, ok := a.snapshots.Latest()
		if !ok || info.Position.Index <= pos.Index {
			return fmt.Errorf("snapshot %d: %w", pos.Index, err)
		}
		pos = info.Position
		body, err = a.snapshots.OpenBody(pos)
	}
	if err != nil {
		return err
	}
	if err = errors.Join(a.sm.Restore(pos, body), body.Close()); err != nil {
		return err
	}
	if pos != wanted {
		a.covered = pos.Index
	}
	return nil
}
