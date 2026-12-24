package raft

// PeerMode is a leader's replication mode for one peer.
type PeerMode uint8

const (
	// ModeProbe looks for the point where the logs match.
	ModeProbe PeerMode = iota + 1
	// ModeReplicate sends batches from NextIndex.
	ModeReplicate
	// ModeSnapshot waits for a snapshot transfer to end.
	ModeSnapshot
)

// PeerProgress is a leader's view of one peer.
type PeerProgress struct {
	ID         NodeID
	Mode       PeerMode
	MatchIndex uint64
	NextIndex  uint64
	// Reachable is whether the peer answered within the CheckQuorum window.
	Reachable bool
}

// Status is a copy of the core's state for status, metrics and the simulator's
// invariant checks. It shares no memory with the core.
type Status struct {
	ID            NodeID
	Role          Role
	Meta          Meta
	Leader        NodeID
	CommitIndex   uint64
	LastIndex     uint64
	LastTerm      uint64
	SnapshotIndex uint64
	SnapshotTerm  uint64
	// Peers is set on a leader only, in ascending ID order.
	Peers []PeerProgress
}
