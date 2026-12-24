package raft

import (
	"cmp"
	"slices"
)

// Core is the consensus state machine of one node.
type Core struct {
	cfg    Config
	quorum int
	// peers is in ascending ID order and holds everything known per peer. The
	// core uses no maps, so iteration order cannot reach the output.
	peers []*peer

	// Persistent state of Figure 2. The driver syncs every change of it.
	meta Meta
	log  raftLog

	// The newest durable snapshot. It is never past commit.
	snapIndex uint64
	snapTerm  uint64

	role   Role
	leader NodeID
	commit uint64
	// persisted is the last entry known to be synced in the local log.
	persisted uint64

	// The election timer runs in every role but Leader.
	electionElapsed int
	electionTimeout int
	// sinceLeader counts ticks since a leader was last heard. It decides about
	// PreVotes only.
	sinceLeader int

	// lastSeq is the sequence number of the last request sent.
	lastSeq uint64
	// preVoteSeq is the first sequence number of the current PreVote round.
	preVoteSeq uint64

	// Leader only.

	heartbeatElapsed int
	// round is the newest read round sent. Every append carries it.
	round uint64
	// reads wait for a round. readsWaiting wait for the first commit of the
	// term, and have no index yet.
	reads        []pendingRead
	readsWaiting []RequestID

	// Effects of the Step in progress.
	fx              Effects
	electionStarted bool
}

// peer is what the node knows about one other member.
type peer struct {
	id NodeID
	// voted is whether the peer granted the current PreVote or vote round. A
	// flag per peer means that a duplicate reply cannot count twice.
	voted bool

	// Leader only.

	mode PeerMode
	// match is the last entry known to be synced on the peer and equal to ours.
	// It never decreases. next is the first entry to send, always above match.
	match uint64
	next  uint64
	// inflight is the sequence number of the request that occupies the peer's
	// only slot for entries, or 0. Heartbeats do not use the slot.
	inflight uint64
	// paused holds back entries until the next heartbeat, after a failure. A
	// peer that refuses connections would otherwise cause a tight loop.
	paused bool
	// sinceContact counts ticks since the last reply of the current term.
	sinceContact int
	// round is the newest read round the peer answered.
	round uint64
}

// New builds a follower from its configuration and durable state. It panics if
// either is invalid: the caller validates the configuration, and recovery
// guarantees the rest.
func New(cfg Config, r Restored) *Core {
	if err := cfg.Validate(); err != nil {
		panic(err)
	}
	c := &Core{
		cfg:       cfg,
		quorum:    (len(cfg.Peers)+1)/2 + 1,
		meta:      r.Meta,
		log:       raftLog{prevIndex: r.PrevIndex, prevTerm: r.PrevTerm},
		snapIndex: r.SnapshotIndex,
		snapTerm:  r.SnapshotTerm,
		role:      Follower,
		// The commit index is not persistent. Entries after the snapshot may
		// be uncommitted, so only a leader can move it further.
		commit: r.SnapshotIndex,
		// No leader has been heard in this run.
		sinceLeader: cfg.ElectionTicksMin,
	}
	c.log.append(r.Entries...)
	c.persisted = c.log.lastIndex()
	assertf(c.log.matches(r.SnapshotIndex, r.SnapshotTerm),
		"snapshot (%d, %d) does not fit the restored log", r.SnapshotIndex, r.SnapshotTerm)
	assertf(c.log.lastTerm() <= r.Meta.Term,
		"log ends in term %d, after the current term %d", c.log.lastTerm(), r.Meta.Term)
	for _, id := range cfg.Peers {
		c.peers = append(c.peers, &peer{id: id})
	}
	slices.SortFunc(c.peers, func(a, b *peer) int { return cmp.Compare(a.id, b.id) })
	c.cfg.Peers = nil // c.peers replaces it, and the caller owns the slice
	c.resetElectionTimer()
	return c
}

// Step handles one event and returns the effects to carry out. It never blocks
// and keeps no reference to the returned Effects. See the package documentation
// for the order the caller must follow.
func (c *Core) Step(ev Event) Effects {
	c.fx = Effects{}
	c.electionStarted = false
	meta, commit, role, leader := c.meta, c.commit, c.role, c.leader

	switch ev := ev.(type) {
	case Tick:
		c.tick()
	case Recv:
		c.receive(ev)
	case SendFailed:
		c.onSendFailed(ev)
	case Propose:
		c.onPropose(ev)
	case Read:
		c.onRead(ev)
	case Persisted:
		c.onPersisted(ev)
	case SnapshotTaken:
		c.onSnapshotTaken(ev)
	default:
		assertf(false, "unknown event %T", ev)
	}

	// These effects are the difference made by the Step, so that no code path
	// can change the state and forget to report it.
	if c.meta != meta {
		m := c.meta
		c.fx.Meta = &m
	}
	assertf(c.commit >= commit, "commit index went from %d to %d", commit, c.commit)
	if c.commit != commit {
		c.fx.Commit = c.commit
	}
	if c.role != role || c.meta.Term != meta.Term || c.leader != leader {
		c.fx.RoleChange = &RoleChange{
			Role: c.role, Term: c.meta.Term, Leader: c.leader, ElectionStarted: c.electionStarted,
		}
	}
	for i := range c.fx.Reads {
		if !c.fx.Reads[i].OK {
			c.fx.Reads[i].Leader = c.leader
		}
	}
	fx := c.fx
	c.fx = Effects{}
	return fx
}

// receive dispatches a message. Request handlers return the response, so every
// request is answered exactly once.
func (c *Core) receive(ev Recv) {
	p := c.peer(ev.From)
	var reply Message
	switch m := ev.Msg.(type) {
	case PreVoteRequest:
		reply = c.onPreVoteRequest(m)
	case VoteRequest:
		reply = c.onVoteRequest(p.id, m)
	case AppendRequest:
		reply = c.onAppendRequest(p.id, m)
	case SnapshotRequest:
		reply = c.onSnapshotRequest(p.id, m)
	case PreVoteResponse:
		c.onPreVoteResponse(p, m)
	case VoteResponse:
		c.onVoteResponse(p, m)
	case AppendResponse:
		c.onAppendResponse(p, m)
	case SnapshotResponse:
		c.onSnapshotResponse(p, m)
	default:
		assertf(false, "unknown message %T", m)
	}
	if reply != nil {
		c.fx.Send = append(c.fx.Send, Send{To: p.id, Call: ev.Call, Msg: reply})
	}
}

func (c *Core) peer(id NodeID) *peer {
	i, ok := slices.BinarySearchFunc(c.peers, id, func(p *peer, id NodeID) int { return cmp.Compare(p.id, id) })
	assertf(ok, "node %d is not a peer", id)
	return c.peers[i]
}

// nextSeq returns the sequence number for a new request.
func (c *Core) nextSeq() uint64 {
	c.lastSeq++
	return c.lastSeq
}

func (c *Core) request(p *peer, m Message) {
	c.fx.Send = append(c.fx.Send, Send{To: p.id, Msg: m})
}

// Status returns a copy of the current state. It has no side effects.
func (c *Core) Status() Status {
	s := Status{
		ID: c.cfg.ID, Role: c.role, Meta: c.meta, Leader: c.leader,
		CommitIndex: c.commit, LastIndex: c.log.lastIndex(), LastTerm: c.log.lastTerm(),
		SnapshotIndex: c.snapIndex, SnapshotTerm: c.snapTerm,
	}
	if c.role == Leader {
		for _, p := range c.peers {
			s.Peers = append(s.Peers, PeerProgress{
				ID: p.id, Mode: p.mode, MatchIndex: p.match, NextIndex: p.next, Reachable: c.reachable(p),
			})
		}
	}
	return s
}
