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
	"fmt"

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
type Driver struct {
	cfg       DriverConfig
	delivered uint64
	stopped   bool
}

// NewDriver checks that the parts are present and consistent. It does no I/O.
func NewDriver(cfg DriverConfig) (*Driver, error) {
	if cfg.Core == nil || cfg.Log == nil || cfg.Meta == nil || cfg.Snapshots == nil {
		return nil, errors.New("node: incomplete driver configuration")
	}
	st := cfg.Core.Status()
	if st.Meta != cfg.Meta.Load() {
		return nil, errors.New("node: metadata differs from core")
	}
	bounds := cfg.Log.Bounds()
	if bounds.Last != (wal.Position{Index: st.LastIndex, Term: st.LastTerm}) {
		return nil, errors.New("node: log differs from core")
	}
	p := cfg.Applied
	info, found := cfg.Snapshots.Latest()
	if (found && info.Position != p) || (!found && p != (wal.Position{})) ||
		p.Index != st.SnapshotIndex || p.Term != st.SnapshotTerm || p.Index != st.CommitIndex {
		return nil, errors.New("node: inconsistent restored snapshot or commit index")
	}
	term, err := cfg.Log.Term(p.Index)
	if err != nil || term != p.Term {
		return nil, errors.New("node: log does not match applied snapshot")
	}
	return &Driver{cfg: cfg, delivered: p.Index}, nil
}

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
	if d.stopped {
		return Output{}, ErrStopped
	}
	b := batch{driver: d}
	if err := b.run(events); err != nil {
		d.stopped = true
		return Output{}, fmt.Errorf("node: process batch: %w", err)
	}
	return b.out, nil
}

// Status returns the core's state after the last Process.
func (d *Driver) Status() raft.Status { return d.cfg.Core.Status() }

// LogBytes returns the size of the log on disk.
func (d *Driver) LogBytes() int64 { return d.cfg.Log.SizeBytes() }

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

// A batch owns all effects until even the last compaction has succeeded.
type batch struct {
	driver        *Driver
	out           Output
	appendEntries []raft.Entry
	commits       []uint64
	// Each successful Append needs feedback, including an early flush before
	// a metadata change. Truncation can shorten or remove a pending range.
	synced  [][]raft.Entry
	compact uint64
	prune   bool
}

func (b *batch) run(events []raft.Event) error {
	for _, e := range events {
		if err := b.step(e); err != nil {
			return err
		}
	}
	if err := b.flush(); err != nil {
		return err
	}
	for len(b.synced) > 0 {
		es := b.synced[0]
		b.synced = b.synced[1:]
		last := es[len(es)-1]
		if err := b.step(raft.Persisted{Index: last.Index, Term: last.Term}); err != nil {
			return err
		}
		if err := b.flush(); err != nil {
			return err
		}
	}
	if b.compact != 0 {
		info, ok := b.driver.cfg.Snapshots.Latest()
		if !ok || info.Position.Index < b.compact {
			return fmt.Errorf("no verified snapshot covers compaction through %d", b.compact)
		}
		if err := b.driver.cfg.Log.CompactTo(b.compact); err != nil {
			return err
		}
	}
	if b.prune {
		return b.driver.cfg.Snapshots.Prune()
	}
	return nil
}

func (b *batch) flush() error {
	d := b.driver
	if len(b.appendEntries) > 0 {
		if err := d.cfg.Log.Append(b.appendEntries); err != nil {
			return err
		}
		b.synced = append(b.synced, b.appendEntries)
		b.appendEntries = nil
	}
	// Capture each committed range now. The next disk change might reset the
	// log, even though the applier must still see these entries first.
	for _, index := range b.commits {
		if index < d.delivered {
			return errors.New("commit moved backwards")
		}
		if index == d.delivered {
			continue
		}
		es, err := d.cfg.Log.Entries(d.delivered+1, index)
		if err != nil {
			return fmt.Errorf("committed range through %d: %w", index, err)
		}
		b.out.Apply = append(b.out.Apply, ApplyItem{Entries: es})
		d.delivered = index
	}
	b.commits = nil
	return nil
}

func (b *batch) step(ev raft.Event) error {
	cfg := b.driver.cfg
	fx := cfg.Core.Step(ev)
	if fx.Meta != nil || fx.Install != nil || fx.TruncateFrom != 0 {
		if err := b.flush(); err != nil {
			return err
		}
	}
	if fx.Meta != nil {
		if err := cfg.Meta.Save(*fx.Meta); err != nil {
			return err
		}
	}
	if fx.Install != nil {
		if err := b.install(*fx.Install); err != nil {
			return err
		}
	} else if id := receivedSnapshot(ev); id != 0 {
		if err := cfg.Snapshots.Discard(id); err != nil {
			return err
		}
	}
	if index := fx.TruncateFrom; index != 0 {
		if index <= b.driver.delivered {
			return errors.New("truncate through committed entries")
		}
		if err := cfg.Log.TruncateFrom(index); err != nil {
			return err
		}
		b.truncateFeedback(index)
	}
	b.appendEntries = append(b.appendEntries, fx.Append...)
	if fx.Commit != 0 {
		b.commits = append(b.commits, fx.Commit)
	}
	b.out.Send = append(b.out.Send, fx.Send...)
	b.out.Proposals = append(b.out.Proposals, fx.Proposals...)
	b.out.Reads = append(b.out.Reads, fx.Reads...)
	if fx.RoleChange != nil {
		b.out.RoleChanges = append(b.out.RoleChanges, *fx.RoleChange)
	}
	b.compact = max(b.compact, fx.CompactTo)
	switch ev.(type) {
	case raft.SnapshotTaken, *raft.SnapshotTaken:
		b.prune = true
	}
	b.prune = b.prune || fx.CompactTo != 0 || fx.Install != nil
	return nil
}

func (b *batch) truncateFeedback(index uint64) {
	for len(b.synced) > 0 {
		i := len(b.synced) - 1
		es := b.synced[i]
		if es[0].Index >= index {
			b.synced = b.synced[:i]
			continue
		}
		if es[len(es)-1].Index >= index {
			b.synced[i] = es[:index-es[0].Index]
		}
		break
	}
}

func (b *batch) install(x raft.Install) error {
	d := b.driver
	info, err := d.cfg.Snapshots.Install(snapshot.StagedID(x.Staged))
	if err != nil {
		return fmt.Errorf("install snapshot: %w", err)
	}
	p := info.Position
	if p.Index != x.Index || p.Term != x.Term || p.Index <= d.delivered {
		return errors.New("installed snapshot position mismatch")
	}
	if !x.KeepSuffix {
		if err = d.cfg.Log.Reset(p); err != nil {
			return err
		}
		b.synced = nil
	}
	b.out.Apply = append(b.out.Apply, ApplyItem{Restore: &p})
	d.delivered = p.Index
	return nil
}

func receivedSnapshot(ev raft.Event) snapshot.StagedID {
	var msg raft.Message
	switch e := ev.(type) {
	case raft.Recv:
		msg = e.Msg
	case *raft.Recv:
		msg = e.Msg
	}
	switch r := msg.(type) {
	case raft.SnapshotRequest:
		return snapshot.StagedID(r.Staged)
	case *raft.SnapshotRequest:
		return snapshot.StagedID(r.Staged)
	}
	return 0
}
