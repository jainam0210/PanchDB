// Package node runs a node: it carries out the core's effects, applies committed
// entries and answers waiting requests.
//
// Everything about ordering is in synchronous code: Driver, Applier and
// OpenStorage. Production wraps them in goroutines, and the simulator calls them
// directly, so the simulator tests the same code that runs in production. None
// of the three starts a goroutine, reads a clock, logs or exits the process.
package node

import (
	"errors"

	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/snapshot"
	"github.com/jainam0210/PanchDB/internal/wal"
)

var (
	// ErrStopped is returned by a Driver or Applier after an earlier error.
	ErrStopped = errors.New("node: stopped after an earlier error")
	// ErrNotImplemented marks the parts that later steps still have to add.
	ErrNotImplemented = errors.New("node: not implemented yet")
)

// Core is the part of *raft.Core the driver uses. Tests of the driver can use a
// scripted one.
type Core interface {
	Step(raft.Event) raft.Effects
	Status() raft.Status
}

var _ Core = (*raft.Core)(nil)

// DriverConfig holds what a Driver owns. Nothing else may use the core, the log
// or the metadata store afterwards, except that the simulator may read the log
// between calls of Process. The snapshot store is shared.
type DriverConfig struct {
	Core      Core
	Meta      wal.MetaStore
	Log       wal.Log
	Snapshots snapshot.Store
	// Applied is the position of the restored state machine, which is the
	// snapshot's. The first entry handed out for applying is the next one.
	Applied wal.Position
}

// Driver executes the effects of the core in the order that makes them safe. It
// is the only caller of Core.Step. One goroutine owns it.
type Driver struct{}

// NewDriver checks that the parts are present and consistent. It does no I/O.
//
// Not implemented yet. It belongs to the consensus lane.
func NewDriver(cfg DriverConfig) (*Driver, error) { return nil, ErrNotImplemented }

// Process steps the core through events, makes the results durable, and returns
// what may now leave the driver. It is the only entry point, for the event loop
// and the simulator alike. It returns after all disk work is done.
//
// Order of work:
//
//  1. Step each event in turn. Hold back all of its Send, Commit, Proposals,
//     Reads and RoleChange. Merge adjacent Append effects, to share one frame
//     and one fsync.
//  2. Before an event's Meta, Install or TruncateFrom, write the merged appends
//     collected so far. Then carry out, each synced before the next: Meta;
//     Install; TruncateFrom. Its own Append starts a new merge.
//  3. After the last event, write the remaining merged appends.
//  4. After a Log.Append, once the disk effects of every event stepped so far
//     are done, step raft.Persisted for the last entry that is still in the log.
//     Its effects are held and carried out in the same way.
//  5. Carry out CompactTo last: Log.CompactTo, then Snapshots.Prune.
//  6. Return everything held.
//
// For Install: Snapshots.Install, then Log.Reset unless KeepSuffix. A staged
// snapshot that arrived in a Recv and was not installed by that Step is
// discarded with Snapshots.Discard.
//
// Entries to apply are read from the log after the disk effects of the event that
// committed them, and before those of the next event, which may reset the log.
//
// On any error the Output is empty: nothing was released, though the disk may
// have changed. The node must stop, and further calls return ErrStopped. The
// error is never retried here or by the caller.
func (d *Driver) Process(events []raft.Event) (Output, error) {
	return Output{}, ErrNotImplemented
}

// Status returns the core's state after the last Process.
func (d *Driver) Status() raft.Status { return raft.Status{} }

// LogBytes returns the size of the log on disk.
func (d *Driver) LogBytes() int64 { return 0 }

// Output is what one Process call releases. Everything it depends on is synced.
//
// The runtime handles the fields in the order they are declared. Proposals come
// before Apply so that a waiter exists before its entry is applied. RoleChanges
// come after Apply so that a write applied in this very call is answered with
// its result, before losing leadership turns the rest into OUTCOME_UNKNOWN.
type Output struct {
	Proposals   []raft.ProposalResult
	Apply       []ApplyItem
	RoleChanges []raft.RoleChange
	// Reads that are OK must still wait for the applied index.
	Reads []raft.ReadResult
	// Send holds replies, with a Call, and new requests. Order is kept.
	Send []raft.Send
}

// ApplyItem is one step for the applier: a snapshot to load or entries to apply,
// never both. Items are applied in order.
type ApplyItem struct {
	// Restore, when set, is a current snapshot to load. It replaces the state.
	Restore *wal.Position
	// Entries are committed, contiguous, and follow the item before.
	Entries []raft.Entry
}
