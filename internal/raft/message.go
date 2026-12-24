package raft

// Message is a request or response between peers. The set is closed.
//
// Seq rules, for every request type:
//
//   - The sender gives each request a Seq that increases within one run of the
//     node. It restarts after a crash, so Seq alone does not identify a request.
//   - A response echoes the Seq of its request.
//   - The Term of a response is the responder's, so a refusal of an old request
//     can carry the current term. Responses to a leader's requests therefore
//     also echo the request's term, as RequestTerm. A leader ignores a response
//     whose RequestTerm is not its current term, after it has checked Term for a
//     higher one.
//
// A core answers every request it receives with exactly one response, in the
// Effects of the same Step. This includes stale, duplicate and rejected
// requests. The transport relies on it to finish the peer's call.
type Message interface {
	// Sequence returns the Seq field.
	Sequence() uint64
	// IsRequest separates requests from responses.
	IsRequest() bool
	isMessage()
}

// PreVoteRequest asks whether a real election could succeed. Handling it never
// changes the receiver's term, vote or timer, whatever Term says.
type PreVoteRequest struct {
	Seq uint64
	// Term is the sender's current term + 1. It is hypothetical.
	Term         uint64
	LastLogIndex uint64
	LastLogTerm  uint64
}

// PreVoteResponse answers a PreVoteRequest.
type PreVoteResponse struct {
	Seq uint64
	// Term is the proposed term when Granted, and is then hypothetical: it must
	// not make the receiver step down. Otherwise it is the responder's own
	// term, and a higher one does.
	Term    uint64
	Granted bool
}

// VoteRequest is RequestVote of Figure 2 of the Raft paper. It may be sent only
// after the sender's new term and self-vote are synced.
type VoteRequest struct {
	Seq          uint64
	Term         uint64
	LastLogIndex uint64
	LastLogTerm  uint64
}

// VoteResponse may be sent only after the term and vote it reports are synced.
type VoteResponse struct {
	Seq     uint64
	Term    uint64
	Granted bool
}

// AppendRequest replicates entries, or is a heartbeat when Entries is empty.
// At most one request with entries is in flight per peer. Heartbeats may
// overlap it. The receiver must not modify Entries.
type AppendRequest struct {
	Seq          uint64
	Term         uint64
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []Entry
	LeaderCommit uint64
	// ReadRound is the newest read round when this was sent. A response
	// confirms this round and earlier ones, never a later one.
	ReadRound uint64
}

// AppendResponse answers an AppendRequest. Success may be sent only after every
// entry of the request is synced in the responder's log.
type AppendResponse struct {
	Seq uint64
	// Term is the responder's current term, and RequestTerm echoes the request.
	// They differ when the responder refuses a stale request.
	Term        uint64
	RequestTerm uint64
	Success     bool

	// Echoes of the request. On success, the responder's log matches the
	// leader's through PrevLogIndex + EntryCount.
	PrevLogIndex uint64
	EntryCount   uint64
	ReadRound    uint64

	// Set on a log mismatch at the same term. If the responder has an entry at
	// PrevLogIndex, ConflictTerm is its term and ConflictIndex the first index
	// of that term the responder still holds. If its log is too short,
	// ConflictTerm is 0. LastLogIndex is the end of its log in both cases.
	ConflictTerm  uint64
	ConflictIndex uint64
	LastLogIndex  uint64
}

// SnapshotRequest offers a snapshot in place of entries that were compacted.
//
// On the sender the core names the snapshot only, and the transport streams the
// file from the snapshot store. If that snapshot is gone, because a newer one
// replaced it, the transport reports SendFailed and the core offers the newest.
//
// On the receiver the transport first stores the whole file as a staged
// snapshot, synced and verified, and only then delivers this one message with
// Staged set.
type SnapshotRequest struct {
	Seq               uint64
	Term              uint64
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	// Staged identifies the received file in the receiver's own store. It is
	// local: never sent, 0 on the sender, and opaque to the core, which copies
	// it into Install.
	Staged uint64
}

// SnapshotResponse may be sent only after the installation is durable. Success
// also covers a snapshot the responder ignored because it had already committed
// past it: either way its log matches through LastIncludedIndex.
type SnapshotResponse struct {
	Seq uint64
	// Term and RequestTerm are as in AppendResponse.
	Term              uint64
	RequestTerm       uint64
	Success           bool
	LastIncludedIndex uint64
}

// Sequence implements Message.
func (m PreVoteRequest) Sequence() uint64 { return m.Seq }

// Sequence implements Message.
func (m PreVoteResponse) Sequence() uint64 { return m.Seq }

// Sequence implements Message.
func (m VoteRequest) Sequence() uint64 { return m.Seq }

// Sequence implements Message.
func (m VoteResponse) Sequence() uint64 { return m.Seq }

// Sequence implements Message.
func (m AppendRequest) Sequence() uint64 { return m.Seq }

// Sequence implements Message.
func (m AppendResponse) Sequence() uint64 { return m.Seq }

// Sequence implements Message.
func (m SnapshotRequest) Sequence() uint64 { return m.Seq }

// Sequence implements Message.
func (m SnapshotResponse) Sequence() uint64 { return m.Seq }

// IsRequest implements Message.
func (PreVoteRequest) IsRequest() bool { return true }

// IsRequest implements Message.
func (PreVoteResponse) IsRequest() bool { return false }

// IsRequest implements Message.
func (VoteRequest) IsRequest() bool { return true }

// IsRequest implements Message.
func (VoteResponse) IsRequest() bool { return false }

// IsRequest implements Message.
func (AppendRequest) IsRequest() bool { return true }

// IsRequest implements Message.
func (AppendResponse) IsRequest() bool { return false }

// IsRequest implements Message.
func (SnapshotRequest) IsRequest() bool { return true }

// IsRequest implements Message.
func (SnapshotResponse) IsRequest() bool { return false }

func (PreVoteRequest) isMessage()   {}
func (PreVoteResponse) isMessage()  {}
func (VoteRequest) isMessage()      {}
func (VoteResponse) isMessage()     {}
func (AppendRequest) isMessage()    {}
func (AppendResponse) isMessage()   {}
func (SnapshotRequest) isMessage()  {}
func (SnapshotResponse) isMessage() {}
