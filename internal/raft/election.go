package raft

// tick advances logical time by one step.
func (c *Core) tick() {
	c.sinceLeader++
	if c.role == Leader {
		c.leaderTick()
		return
	}
	c.electionElapsed++
	if c.electionElapsed >= c.electionTimeout {
		c.startPreVote()
	}
}

// leaderTick checks the quorum and sends heartbeats.
func (c *Core) leaderTick() {
	reachable := 1
	for _, p := range c.peers {
		p.sinceContact++
		if c.reachable(p) {
			reachable++
		}
	}
	// CheckQuorum: a leader that cannot reach a majority makes room for one
	// that can. It keeps its term.
	if reachable < c.quorum {
		c.becomeFollower(c.meta.Term, 0)
		return
	}
	c.heartbeatElapsed++
	if c.heartbeatElapsed >= c.cfg.HeartbeatTicks {
		c.heartbeatElapsed = 0
		c.startRoundForHeartbeat()
		for _, p := range c.peers {
			// Always an empty one first: entries may be blocked by a request
			// that is lost, and a snapshot takes long to arrive.
			c.sendAppend(p, nil)
			p.paused = false
			c.replicate(p)
		}
	}
}

func (c *Core) reachable(p *peer) bool { return p.sinceContact < c.cfg.ElectionTicksMax }

// resetElectionTimer starts a new randomised timeout. There are exactly three
// reasons to call it: granting a real vote, accepting a message from the leader
// of the current term, and starting an election or PreVote round. A rejected or
// stale message must not, or a node that cannot win could keep others from
// trying. The timer is paused while leading, so stepping down does not reset it.
func (c *Core) resetElectionTimer() {
	c.electionElapsed = 0
	c.electionTimeout = c.cfg.ElectionTicksMin + c.cfg.Rand.IntN(c.cfg.ElectionTicksMax-c.cfg.ElectionTicksMin+1)
}

// becomeFollower enters term, which is the current one or later, as a follower.
// leader is 0 if it is not known.
func (c *Core) becomeFollower(term uint64, leader NodeID) {
	assertf(term >= c.meta.Term, "term went from %d to %d", c.meta.Term, term)
	if term > c.meta.Term {
		c.meta = Meta{Term: term}
	}
	if c.role == Leader {
		c.failAllReads()
	}
	c.role = Follower
	c.leader = leader
}

// followLeader accepts from as the leader of term, on a request that only a
// leader sends. The caller has rejected a stale term.
func (c *Core) followLeader(term uint64, from NodeID) {
	assertf(term > c.meta.Term || (c.role != Leader && (c.leader == 0 || c.leader == from)),
		"node %d also leads term %d", from, term)
	c.becomeFollower(term, from)
	c.resetElectionTimer()
	c.sinceLeader = 0
}

// startPreVote asks whether an election could succeed. It changes no durable
// state, so a node that is cut off does not push its term up.
func (c *Core) startPreVote() {
	c.role = PreCandidate
	c.leader = 0
	c.resetElectionTimer()
	c.clearVotes()
	c.preVoteSeq = c.lastSeq + 1
	if c.votes() >= c.quorum {
		c.startElection()
		return
	}
	for _, p := range c.peers {
		c.request(p, PreVoteRequest{
			Seq: c.nextSeq(), Term: c.meta.Term + 1,
			LastLogIndex: c.log.lastIndex(), LastLogTerm: c.log.lastTerm(),
		})
	}
}

// startElection begins a real election: new term, vote for itself, ask the
// others. The driver syncs Meta before it releases the requests.
func (c *Core) startElection() {
	c.meta = Meta{Term: c.meta.Term + 1, VotedFor: c.cfg.ID}
	c.role = Candidate
	c.leader = 0
	c.electionStarted = true
	c.resetElectionTimer()
	c.clearVotes()
	if c.votes() >= c.quorum {
		c.becomeLeader()
		return
	}
	for _, p := range c.peers {
		c.request(p, VoteRequest{
			Seq: c.nextSeq(), Term: c.meta.Term,
			LastLogIndex: c.log.lastIndex(), LastLogTerm: c.log.lastTerm(),
		})
	}
}

func (c *Core) clearVotes() {
	for _, p := range c.peers {
		p.voted = false
	}
}

// votes counts the peers that granted the current round, and the node itself.
func (c *Core) votes() int {
	n := 1
	for _, p := range c.peers {
		if p.voted {
			n++
		}
	}
	return n
}

// upToDate is the freshness rule of section 5.4.1 of the paper: the candidate's
// log ends in a later term, or in the same term and is at least as long.
func (c *Core) upToDate(lastIndex, lastTerm uint64) bool {
	if lastTerm != c.log.lastTerm() {
		return lastTerm > c.log.lastTerm()
	}
	return lastIndex >= c.log.lastIndex()
}

func (c *Core) onPreVoteRequest(m PreVoteRequest) Message {
	granted := c.role != Leader &&
		m.Term > c.meta.Term &&
		c.upToDate(m.LastLogIndex, m.LastLogTerm) &&
		c.sinceLeader >= c.cfg.ElectionTicksMin
	if !granted {
		return PreVoteResponse{Seq: m.Seq, Term: c.meta.Term}
	}
	return PreVoteResponse{Seq: m.Seq, Term: m.Term, Granted: true}
}

func (c *Core) onPreVoteResponse(p *peer, m PreVoteResponse) {
	if !m.Granted {
		// The term of a refusal is real. The term of a grant is not.
		if m.Term > c.meta.Term {
			c.becomeFollower(m.Term, 0)
		}
		return
	}
	// A grant of an earlier round says nothing about now: the peer may have
	// heard from a leader since.
	if c.role != PreCandidate || m.Term != c.meta.Term+1 || m.Seq < c.preVoteSeq {
		return
	}
	p.voted = true
	if c.votes() >= c.quorum {
		c.startElection()
	}
}

func (c *Core) onVoteRequest(from NodeID, m VoteRequest) Message {
	if m.Term > c.meta.Term {
		c.becomeFollower(m.Term, 0)
	}
	granted := m.Term == c.meta.Term &&
		(c.meta.VotedFor == 0 || c.meta.VotedFor == from) &&
		c.upToDate(m.LastLogIndex, m.LastLogTerm)
	if granted {
		// A candidate or leader voted for itself, so this node is a follower,
		// or a pre-candidate, which gives up its attempt.
		c.meta.VotedFor = from
		c.role = Follower
		c.resetElectionTimer()
	}
	return VoteResponse{Seq: m.Seq, Term: c.meta.Term, Granted: granted}
}

func (c *Core) onVoteResponse(p *peer, m VoteResponse) {
	if m.Term > c.meta.Term {
		c.becomeFollower(m.Term, 0)
		return
	}
	if c.role != Candidate || m.Term != c.meta.Term || !m.Granted {
		return
	}
	p.voted = true
	if c.votes() >= c.quorum {
		c.becomeLeader()
	}
}

// becomeLeader takes over the current term. It announces itself with heartbeats
// and appends a no-op, without which entries of earlier terms could not commit.
// The no-op is sent once it is persisted.
func (c *Core) becomeLeader() {
	c.role = Leader
	c.leader = c.cfg.ID
	c.heartbeatElapsed = 0
	c.round = 0
	for _, p := range c.peers {
		*p = peer{id: p.id, mode: ModeProbe, next: c.log.lastIndex() + 1}
		c.sendAppend(p, nil)
	}
	c.appendNew(EntryNoOp, nil)
}
