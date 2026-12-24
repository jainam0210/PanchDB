package raft

import "slices"

// --- leader -----------------------------------------------------------------

func (c *Core) onPropose(ev Propose) {
	if c.role != Leader {
		c.fx.Proposals = append(c.fx.Proposals, ProposalResult{ID: ev.ID, Leader: c.leader})
		return
	}
	e := c.appendNew(EntryCommand, ev.Data)
	c.fx.Proposals = append(c.fx.Proposals, ProposalResult{ID: ev.ID, Accepted: true, Index: e.Index, Term: e.Term})
}

// appendNew appends an entry of the current term. It is sent to the peers when
// the Persisted event arrives, not here. So the leader syncs before it sends,
// and all proposals that share a sync also share one request per peer.
func (c *Core) appendNew(typ EntryType, data []byte) Entry {
	e := Entry{Index: c.log.lastIndex() + 1, Term: c.meta.Term, Type: typ, Data: data}
	c.log.append(e)
	c.fx.Append = append(c.fx.Append, e)
	return e
}

func (c *Core) onPersisted(ev Persisted) {
	// The entry may have been truncated or compacted since.
	if !c.log.matches(ev.Index, ev.Term) {
		return
	}
	c.persisted = max(c.persisted, ev.Index)
	if c.role != Leader {
		return
	}
	c.advanceCommit()
	for _, p := range c.peers {
		c.replicate(p)
	}
}

// advanceCommit applies the commitment rule of Figure 2: the largest N above the
// commit index that a majority holds, if its term is the current one. An entry
// of an earlier term can still be replaced even if a majority holds it (Figure
// 8), so it commits only together with a later entry of this term.
//
// The leader counts itself through c.persisted, that is, after its own sync.
func (c *Core) advanceCommit() {
	held := []uint64{c.persisted}
	for _, p := range c.peers {
		held = append(held, p.match)
	}
	slices.Sort(held)
	n := held[len(held)-c.quorum]
	if n > c.commit && c.log.term(n) == c.meta.Term {
		c.commit = n
		c.releaseWaitingReads()
	}
}

// replicate sends the next batch to a peer, if its slot is free and there is
// something to send.
func (c *Core) replicate(p *peer) {
	if p.inflight != 0 || p.paused {
		return
	}
	if p.next <= c.log.prevIndex {
		c.sendSnapshot(p) // the entry was compacted
		return
	}
	if p.mode == ModeSnapshot {
		p.mode = ModeProbe // a transfer failed, but is not needed any more
	}
	if p.next <= c.persisted {
		p.inflight = c.sendAppend(p, c.log.batch(p.next, c.persisted, c.cfg.MaxBatchEntries, c.cfg.MaxBatchBytes))
	}
}

// sendAppend sends entries that start at p.next, or a heartbeat without any.
// The entry before p.next may be compacted while a snapshot is under way. Then
// the heartbeat asks about the start of the log instead.
func (c *Core) sendAppend(p *peer, entries []Entry) uint64 {
	prev := max(p.next-1, c.log.prevIndex)
	seq := c.nextSeq()
	c.request(p, AppendRequest{
		Seq: seq, Term: c.meta.Term,
		PrevLogIndex: prev, PrevLogTerm: c.log.term(prev),
		Entries: entries, LeaderCommit: c.commit, ReadRound: c.round,
	})
	return seq
}

// answersThisLeader reports whether a reply is for a request that this node sent
// as the leader of its current term. The caller has checked the reply's own term
// for a higher one. That term is no substitute: a peer refuses a delayed request
// of an earlier term with the current term, which this node may lead again. Such
// a refusal says nothing about the present, not even that the peer is reachable.
func (c *Core) answersThisLeader(requestTerm uint64) bool {
	return c.role == Leader && requestTerm == c.meta.Term
}

func (c *Core) onAppendResponse(p *peer, m AppendResponse) {
	if m.Term > c.meta.Term {
		c.becomeFollower(m.Term, 0)
		return
	}
	if !c.answersThisLeader(m.RequestTerm) {
		return
	}
	p.sinceContact = 0
	// Success or mismatch, the peer has recognised this leader at that round.
	assertf(m.ReadRound <= c.round, "node %d answered round %d, but the newest is %d", p.id, m.ReadRound, c.round)
	p.round = max(p.round, m.ReadRound)
	answersSlot := p.inflight != 0 && m.Seq == p.inflight
	if answersSlot {
		p.inflight = 0
	}
	switch {
	case m.Success:
		// True at any time later, however old the reply is.
		c.matched(p, m.PrevLogIndex+m.EntryCount)
		c.advanceCommit()
	case !answersSlot:
		// A stale or duplicate failure, or one for a heartbeat. It must not
		// move next.
	case m.PrevLogIndex <= p.match:
		// The peer refuses entries it once confirmed. It lost its disk, which
		// cannot be repaired from here. Do not retry in a tight loop.
		p.paused = true
	default:
		p.next = c.nextAfterConflict(p, m)
		p.mode = ModeProbe
	}
	c.advanceReads()
	c.replicate(p)
}

// matched records that the peer's log equals ours through index.
func (c *Core) matched(p *peer, index uint64) {
	assertf(index <= c.log.lastIndex(), "node %d confirmed %d, but the log ends at %d", p.id, index, c.log.lastIndex())
	p.match = max(p.match, index)
	p.next = max(p.next, p.match+1)
	transfer := p.mode == ModeSnapshot && p.inflight != 0
	if p.next == p.match+1 && !transfer {
		p.mode = ModeReplicate
	}
}

// nextAfterConflict chooses the next index to try after a mismatch at
// m.PrevLogIndex. It skips a whole term at a time (end of section 5.3 of the
// paper). The result is above match and at most m.PrevLogIndex, so every
// mismatch makes progress.
func (c *Core) nextAfterConflict(p *peer, m AppendResponse) uint64 {
	next := m.LastLogIndex + 1
	if m.ConflictTerm != 0 {
		next = m.ConflictIndex
		// If we have entries of that term too, the logs may agree on some of
		// them, so try after our last one.
		last := min(c.log.firstOfTerm(m.ConflictTerm+1)-1, m.PrevLogIndex)
		if c.log.matches(last, m.ConflictTerm) {
			next = last + 1
		}
	}
	return min(max(next, p.match+1), m.PrevLogIndex)
}

func (c *Core) onSendFailed(ev SendFailed) {
	p := c.peer(ev.To)
	if c.role != Leader || p.inflight == 0 || ev.Seq != p.inflight {
		return
	}
	p.inflight = 0
	p.paused = true
}

// --- receiver ---------------------------------------------------------------

func (c *Core) onAppendRequest(from NodeID, m AppendRequest) Message {
	resp := AppendResponse{
		Seq: m.Seq, Term: c.meta.Term, RequestTerm: m.Term,
		PrevLogIndex: m.PrevLogIndex, EntryCount: uint64(len(m.Entries)), ReadRound: m.ReadRound,
	}
	if m.Term < c.meta.Term {
		return resp
	}
	c.followLeader(m.Term, from)
	resp.Term = c.meta.Term

	// Everything through the snapshot is committed and so equal to the leader's
	// log. Below it our entries may be gone, so there is nothing to compare.
	if m.PrevLogIndex >= c.snapIndex && !c.log.matches(m.PrevLogIndex, m.PrevLogTerm) {
		assertf(m.PrevLogIndex > c.commit, "leader %d of term %d has term %d at committed index %d",
			from, m.Term, m.PrevLogTerm, m.PrevLogIndex)
		resp.LastLogIndex = c.log.lastIndex()
		if m.PrevLogIndex <= c.log.lastIndex() {
			resp.ConflictTerm = c.log.term(m.PrevLogIndex)
			resp.ConflictIndex = c.log.firstOfTerm(resp.ConflictTerm)
		}
		return resp
	}

	for i, e := range m.Entries {
		assertf(e.Index == m.PrevLogIndex+1+uint64(i), "entry %d in place %d after %d", e.Index, i, m.PrevLogIndex)
		// Entries we already have stay, and so does everything after them. A
		// delayed shorter request must not shorten the log.
		if e.Index <= c.log.prevIndex || c.log.matches(e.Index, e.Term) {
			continue
		}
		if e.Index <= c.log.lastIndex() {
			c.truncateFrom(e.Index)
		}
		c.log.append(m.Entries[i:]...)
		c.fx.Append = slices.Clone(m.Entries[i:])
		break
	}
	// The log is known to equal the leader's only through the last entry of
	// this request. What follows may be a leftover that the leader will replace.
	c.commit = max(c.commit, min(m.LeaderCommit, m.PrevLogIndex+uint64(len(m.Entries))))
	resp.Success = true
	return resp
}

// truncateFrom removes a conflicting suffix.
func (c *Core) truncateFrom(index uint64) {
	assertf(index > c.commit, "truncate from %d, but %d is committed", index, c.commit)
	c.log.truncate(index)
	c.persisted = min(c.persisted, index-1)
	c.fx.TruncateFrom = index
}
