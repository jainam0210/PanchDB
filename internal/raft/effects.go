package raft

// Effects is the output of one Step. Zero fields mean nothing to do. The order
// in which they must be carried out is in the package documentation.
type Effects struct {
	// Meta, when set, replaces the durable term and vote. It is synced before
	// any log change of the same Step.
	Meta *Meta

	// Install, when set, makes a staged snapshot current and adjusts the log.
	Install *Install
	// TruncateFrom, when not 0, removes the entries at this index and after. It
	// is always above the commit index.
	TruncateFrom uint64
	// Append adds entries directly after the end of the log, as it stands after
	// Install and TruncateFrom.
	Append []Entry

	// Send holds messages to release after the effects above are synced. Their
	// order is significant per destination.
	Send []Send
	// Commit, when not 0, is the new commit index. It only increases within one
	// run. An Install always comes with a Commit of at least its Index. The
	// snapshot is applied first, then any entries after it up to Commit.
	Commit uint64
	// Proposals answers the Propose event of this Step.
	Proposals []ProposalResult
	// Reads holds reads that became ready or failed.
	Reads []ReadResult
	// RoleChange is set when the role, term or known leader changed. It holds
	// the state at the end of the Step.
	RoleChange *RoleChange

	// CompactTo, when not 0, allows the log to drop entries at this index and
	// before. It never exceeds the index of a durable local snapshot. The core
	// has already dropped them from memory.
	CompactTo uint64
}

// Install replaces the local state with a staged snapshot.
//
// The driver first makes the staged file the current snapshot, durably, and
// then changes the log. A crash between the two is repaired at recovery (SPEC
// section 6.5, step 5). The other order would leave a gap that recovery must
// refuse.
type Install struct {
	Index uint64
	Term  uint64
	// Staged is copied from the SnapshotRequest.
	Staged uint64
	// KeepSuffix is true when the log holds an entry with this index and term.
	// The entries after it are then kept, and the log itself needs no change.
	// Otherwise the whole log is discarded and restarts after Index.
	KeepSuffix bool
}

// Send is one message to release to a peer.
type Send struct {
	To NodeID
	// Call is the token of the Recv this answers, or 0 for a request.
	Call uint64
	Msg  Message
}

// ProposalResult answers a Propose. Accepted means only that the entry was
// appended at (Index, Term). It is committed when an entry with that index and
// term is applied. If another term is applied at Index, it never will be.
type ProposalResult struct {
	ID       RequestID
	Accepted bool
	Index    uint64
	Term     uint64
	// Leader is the known leader or 0, when not accepted.
	Leader NodeID
}

// ReadResult answers a Read. When OK, the read may be served once the local
// applied index is at least Index. A failed read is always safe to retry.
type ReadResult struct {
	ID    RequestID
	OK    bool
	Index uint64
	// Leader is the known leader or 0, when not OK.
	Leader NodeID
}

// RoleChange describes the node after a change. ElectionStarted is true when
// this Step began a real election, for metrics.
type RoleChange struct {
	Role            Role
	Term            uint64
	Leader          NodeID
	ElectionStarted bool
}
