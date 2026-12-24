package raft

// Event is an input to Core.Step. The set is closed.
type Event interface{ isEvent() }

// Tick is one step of logical time. The caller collapses ticks it missed during
// a stall into one.
type Tick struct{}

// Recv delivers a message from a peer. Messages may be lost, delayed,
// duplicated and reordered.
type Recv struct {
	From NodeID
	// Call is an opaque token for a request, copied into the Send that answers
	// it, so that the runtime can match a reply to the waiting peer call. It is
	// needed because Seq alone is not unique across restarts of the peer. The
	// core never interprets it. It is 0 for a response.
	Call uint64
	Msg  Message
}

// SendFailed reports that a request to a peer failed or timed out. The peer may
// still have received and handled it, and a response may still arrive later.
//
// The runtime ends every request it releases with a response or a SendFailed,
// including requests it drops itself. Without one, the peer's only append slot
// would stay occupied.
type SendFailed struct {
	To  NodeID
	Seq uint64
}

// Propose asks to append a command. It gets exactly one ProposalResult in the
// Effects of the same Step. Data must not be modified afterwards.
type Propose struct {
	ID   RequestID
	Data []byte
}

// Read asks for a linearizable read index. It gets exactly one ReadResult, in
// this Step or a later one.
type Read struct {
	ID RequestID
}

// Persisted reports that the log is durable through this entry. The driver
// sends it after each sync that covered an append, in every role. The core
// ignores it if its log no longer holds Term at Index.
//
// A leader counts itself towards a majority only through this event.
type Persisted struct {
	Index uint64
	Term  uint64
}

// SnapshotTaken reports that a local snapshot of the applied state is durable
// and was read back and verified. The core answers with CompactTo. It ignores
// the event if it already knows a snapshot at or after Index.
type SnapshotTaken struct {
	Index uint64
	Term  uint64
}

func (Tick) isEvent()          {}
func (Recv) isEvent()          {}
func (SendFailed) isEvent()    {}
func (Propose) isEvent()       {}
func (Read) isEvent()          {}
func (Persisted) isEvent()     {}
func (SnapshotTaken) isEvent() {}
