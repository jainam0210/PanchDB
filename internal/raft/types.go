package raft

import "fmt"

// NodeID identifies a cluster member. 0 is never valid and means "none".
type NodeID uint64

// RequestID is chosen by the caller for a Propose or Read and echoed in the
// result. IDs must be unique within one run of a node. The core never compares
// them for anything but equality.
type RequestID uint64

// EntryType says who gives an entry its meaning.
type EntryType uint8

const (
	// EntryCommand holds an encoded state-machine command in Data. The core
	// never looks inside.
	EntryCommand EntryType = 1
	// EntryNoOp is appended by a new leader. Data is empty. The applier must
	// still advance its applied index over it.
	EntryNoOp EntryType = 2
)

// Entry is one log entry. The first entry of a log has index 1. The numeric
// values of EntryType and the fields here are part of the disk format.
//
// Data is immutable from the moment the entry is created. The core, the log,
// the transport and the state machine share the same bytes without copying.
type Entry struct {
	Index uint64
	Term  uint64
	Type  EntryType
	Data  []byte
}

// Meta is the consensus metadata that must survive a restart. The zero value is
// the state of a node that has never taken part in an election.
type Meta struct {
	Term uint64
	// VotedFor is the candidate voted for in Term, or 0.
	VotedFor NodeID
}

// Role is the role of a node in its current term.
type Role uint8

const (
	// Follower is the initial role.
	Follower Role = iota + 1
	// PreCandidate is collecting PreVotes and has changed no durable state.
	PreCandidate
	// Candidate has voted for itself in its current term.
	Candidate
	// Leader won the election of its current term.
	Leader
)

// String returns a stable lower-case name, used in logs and metrics.
func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case PreCandidate:
		return "pre_candidate"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return fmt.Sprintf("role(%d)", uint8(r))
	}
}

// AssertionError is the panic value for a broken invariant.
type AssertionError struct {
	Msg string
}

func (e *AssertionError) Error() string { return "raft: assertion failed: " + e.Msg }
