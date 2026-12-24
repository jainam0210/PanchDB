// Package kv is the replicated state machine, its command codec and the client
// sessions.
//
// # Determinism
//
// Apply is a pure function of the state and the entry. Anything that affects
// its output is in the entry or is a compile-time constant such as MaxSessions.
// It never depends on per-node configuration, a clock, a random number or map
// iteration order. In particular Apply does not check Limits, because two nodes
// may be configured differently.
package kv

import (
	"errors"
	"fmt"
)

// CommandType is part of the log format. Values must never be reused.
//
// The leader's no-op is not a command. The consensus core creates it and cannot
// encode commands, so it is raft.EntryNoOp.
type CommandType uint8

const (
	// CmdBarrier changes nothing. It gives a log-consistency read its place.
	CmdBarrier CommandType = 1
	// CmdRegisterSession creates a session with the entry's index as its ID.
	CmdRegisterSession CommandType = 2
	CmdPut             CommandType = 3
	CmdDelete          CommandType = 4
	CmdCAS             CommandType = 5
	CmdBatch           CommandType = 6
)

// Command is a decoded log entry. Fields not listed for a type are zero.
//
//	Barrier, RegisterSession: none
//	Put:                      Session, Sequence, Key, Value
//	Delete:                   Session, Sequence, Key
//	CAS:                      Session, Sequence, Key, Value (the new value),
//	                          ExpectAbsent or Expected
//	Batch:                    Session, Sequence, Ops
type Command struct {
	Type CommandType
	// Session and Sequence identify the write. Sequence starts at 1.
	Session  uint64
	Sequence uint64
	Key      []byte
	Value    []byte
	// ExpectAbsent makes a CAS succeed only if the key is missing. Otherwise
	// the current value must equal Expected, which may be empty.
	ExpectAbsent bool
	Expected     []byte
	Ops          []Op
}

// Op is one operation of a batch: a put, or a delete when Delete is set.
type Op struct {
	Delete bool
	Key    []byte
	Value  []byte
}

// Codec turns commands into log entry data. It is versioned and deterministic.
type Codec interface {
	// Encode fails on a malformed command, such as an unknown type.
	Encode(Command) ([]byte, error)
	// Decode bounds every length before allocating and rejects trailing bytes.
	// The result may share memory with data. For every command c that Encode
	// accepts, Decode(Encode(c)) equals c, with empty and nil slices equal.
	Decode(data []byte) (Command, error)
}

// ErrNotImplemented marks the parts that the state machine lane still has to
// add.
var ErrNotImplemented = errors.New("kv: not implemented yet")

// ErrInvalid is matched by every error of Limits.Check.
var ErrInvalid = errors.New("invalid request")

// Limits are checked by the leader before it proposes, and never at apply time.
type Limits struct {
	MaxKeyBytes   int
	MaxValueBytes int
	MaxBatchOps   int
	// MaxBatchBytes bounds the sum of all keys and values of a batch.
	MaxBatchBytes int
}

// DefaultLimits returns the limits of SPEC section 8.
func DefaultLimits() Limits {
	return Limits{MaxKeyBytes: 1 << 10, MaxValueBytes: 1 << 20, MaxBatchOps: 128, MaxBatchBytes: 1 << 20}
}

// Scan limits are part of the API and are not configurable.
const (
	DefaultScanLimit = 100
	MaxScanLimit     = 1000
	// MaxScanBytes caps the keys plus values of one scan reply. The first pair
	// is returned even if it is larger, so that a scan always makes progress.
	MaxScanBytes = 2 << 20
)

// CheckKey reports whether key is acceptable. Empty keys are not.
func (l Limits) CheckKey(key []byte) error {
	if len(key) == 0 {
		return fmt.Errorf("%w: key is empty", ErrInvalid)
	}
	if len(key) > l.MaxKeyBytes {
		return fmt.Errorf("%w: key has %d bytes, the limit is %d", ErrInvalid, len(key), l.MaxKeyBytes)
	}
	return nil
}

func (l Limits) checkValue(name string, v []byte) error {
	if len(v) > l.MaxValueBytes {
		return fmt.Errorf("%w: %s has %d bytes, the limit is %d", ErrInvalid, name, len(v), l.MaxValueBytes)
	}
	return nil
}

// Check reports whether a command may be proposed. Errors match ErrInvalid and
// contain no keys or values.
func (l Limits) Check(c Command) error {
	switch c.Type {
	case CmdBarrier, CmdRegisterSession:
		return nil
	case CmdPut, CmdDelete, CmdCAS, CmdBatch:
	default:
		return fmt.Errorf("%w: unknown command type %d", ErrInvalid, c.Type)
	}
	if c.Session == 0 || c.Sequence == 0 {
		return fmt.Errorf("%w: a write needs a session and a sequence of at least 1", ErrInvalid)
	}
	if c.Type != CmdBatch {
		if err := l.CheckKey(c.Key); err != nil {
			return err
		}
		if err := l.checkValue("expected value", c.Expected); err != nil {
			return err
		}
		return l.checkValue("value", c.Value)
	}
	if len(c.Ops) == 0 {
		return fmt.Errorf("%w: batch is empty", ErrInvalid)
	}
	if len(c.Ops) > l.MaxBatchOps {
		return fmt.Errorf("%w: batch has %d operations, the limit is %d", ErrInvalid, len(c.Ops), l.MaxBatchOps)
	}
	total := 0
	for i, op := range c.Ops {
		if err := l.CheckKey(op.Key); err != nil {
			return fmt.Errorf("operation %d: %w", i, err)
		}
		if err := l.checkValue("value", op.Value); err != nil {
			return fmt.Errorf("operation %d: %w", i, err)
		}
		total += len(op.Key) + len(op.Value)
	}
	if total > l.MaxBatchBytes {
		return fmt.Errorf("%w: batch has %d bytes, the limit is %d", ErrInvalid, total, l.MaxBatchBytes)
	}
	return nil
}
