package kv

import (
	"io"

	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/wal"
)

// MaxSessions bounds the session table. It affects the output of Apply, so it
// is a compile-time constant. When the table is full, registering evicts the
// session with the lowest last-used log index.
const MaxSessions = 10_000

// MaxCASCurrentBytes is the longest value that a CAS mismatch returns. It keeps
// the session table small. It affects the output of Apply, so it is a
// compile-time constant.
const MaxCASCurrentBytes = 4 << 10

// CurrentState says what a CAS mismatch reports about the key. The values are
// part of the snapshot format.
type CurrentState uint8

const (
	// CurrentNone means that there was no mismatch to report.
	CurrentNone CurrentState = iota
	// CurrentAbsent means that the key did not exist.
	CurrentAbsent
	// CurrentReturned means that the key existed and its value is included. The
	// value may be empty.
	CurrentReturned
	// CurrentOmitted means that the key existed, but its value is longer than
	// MaxCASCurrentBytes and is not included.
	CurrentOmitted
)

// CASCurrent returns what a CAS mismatch reports for a key. Apply calls it once,
// when it applies the entry, and stores the outcome in the session's Result. A
// retry gets that Result, never a fresh look at the key.
func CASCurrent(value []byte, exists bool) (CurrentState, []byte) {
	switch {
	case !exists:
		return CurrentAbsent, nil
	case len(value) > MaxCASCurrentBytes:
		return CurrentOmitted, nil
	default:
		return CurrentReturned, value
	}
}

// ResultStatus is the outcome of a committed command.
type ResultStatus uint8

const (
	// ResultOK means applied, or answered from the session's stored result.
	ResultOK ResultStatus = iota + 1
	// ResultStaleRequest means not applied: a higher sequence was applied.
	ResultStaleRequest
	// ResultSessionExpired means not applied: the session is unknown.
	ResultSessionExpired
)

// Result is what applying a command produced. The latest result of each session
// is part of the replicated state and of snapshots.
type Result struct {
	Status ResultStatus
	// SessionID is set by CmdRegisterSession.
	SessionID uint64
	// Existed is set by CmdPut and CmdDelete.
	Existed bool
	// Swapped is set by CmdCAS. On a mismatch, Current and CurrentValue are the
	// outcome of CASCurrent at apply time.
	Swapped      bool
	Current      CurrentState
	CurrentValue []byte
	// BatchExisted has one element per operation of a CmdBatch.
	BatchExisted []bool
}

// KeyValue is one pair of a scan. Neither slice may be modified.
type KeyValue struct {
	Key   []byte
	Value []byte
}

// StateMachine is the map and the session table behind one RWMutex. One applier
// calls Apply and Restore; any goroutine may call the other methods.
//
// Values are immutable once stored: overwriting a key replaces the slice.
// Therefore reads and images return slices without copying.
type StateMachine interface {
	// Apply applies the entry at Applied().Index + 1. The caller applies only
	// committed entries, in order, each exactly once per run. A raft.EntryNoOp
	// advances the position and returns ResultOK.
	//
	// An error means that the entry is out of order or cannot be decoded. The
	// node must stop, because skipping it would make replicas diverge.
	Apply(e raft.Entry) (Result, error)

	// Applied is the position of the last applied entry or restored snapshot.
	Applied() wal.Position

	// Get reads the applied state and returns the position it reflects. For a
	// linearizable read the caller first waits until Applied().Index reaches
	// the read index.
	Get(key []byte) (value []byte, found bool, at wal.Position)
	// Scan returns up to limit keys with the prefix that sort after startAfter,
	// in byte order, from one consistent state. An empty startAfter starts at
	// the first key. It stops early before a pair that would take the keys plus
	// values above MaxScanBytes, but always returns the first pair. more tells
	// if other matching keys follow, whatever the reason for stopping.
	Scan(prefix, startAfter []byte, limit int) (pairs []KeyValue, more bool, at wal.Position)

	// Image returns a consistent copy of the state for a snapshot. It copies
	// the map and the session table but not the values, so it is short.
	Image() Image
	// Restore replaces the whole state with a snapshot body, atomically for
	// readers. On error the state is unchanged and the node must stop.
	Restore(pos wal.Position, body io.Reader) error

	Stats() Stats
}

// Image is an immutable copy of the state. To take a snapshot, pass it to
// snapshot.Store.Save, then give the core raft.SnapshotTaken for its Position.
type Image interface {
	Position() wal.Position
	// WriteTo writes the body: sessions in ID order, then pairs in key order.
	// Each session has its last sequence, last-used index and stored Result. The
	// Result is written exactly as Apply made it, with CurrentAbsent,
	// CurrentReturned and CurrentOmitted kept apart, and Restore never computes
	// it again. Equal states give equal bytes. WriteTo may run on another
	// goroutine during later Apply calls.
	io.WriterTo
}

// Stats is for status and metrics.
type Stats struct {
	Keys     int
	Sessions int
	// Bytes is the total size of keys and values.
	Bytes int64
}

// NewCodec returns the command codec.
//
// Not implemented yet. It belongs to the state machine lane.
func NewCodec() (Codec, error) { return nil, ErrNotImplemented }

// NewStateMachine returns an empty state machine at position zero.
//
// Not implemented yet. It belongs to the state machine lane.
func NewStateMachine(c Codec) (StateMachine, error) { return nil, ErrNotImplemented }
