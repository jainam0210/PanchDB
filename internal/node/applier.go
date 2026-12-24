package node

import (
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
type Applier struct{}

// NewApplier returns an applier for a state machine that was already restored.
//
// Not implemented yet. It belongs to the consensus lane.
func NewApplier(sm kv.StateMachine, snapshots snapshot.Store) (*Applier, error) {
	return nil, ErrNotImplemented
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
	return nil, ErrNotImplemented
}
