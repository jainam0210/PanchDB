package raft

// --- local snapshots --------------------------------------------------------

// onSnapshotTaken drops the entries the snapshot covers, except for a tail that
// lets slightly slow followers catch up without a transfer.
func (c *Core) onSnapshotTaken(ev SnapshotTaken) {
	if ev.Index <= c.snapIndex {
		return
	}
	assertf(ev.Index <= c.commit && c.log.matches(ev.Index, ev.Term),
		"snapshot of (%d, %d), which is not committed here", ev.Index, ev.Term)
	c.snapIndex, c.snapTerm = ev.Index, ev.Term
	if ev.Index > c.log.prevIndex+c.cfg.SnapshotTail {
		to := ev.Index - c.cfg.SnapshotTail
		c.log.compact(to)
		c.fx.CompactTo = to
	}
}

// --- leader -----------------------------------------------------------------

// sendSnapshot offers the newest snapshot in place of compacted entries. It
// takes the peer's slot, so there is one transfer per peer at a time.
func (c *Core) sendSnapshot(p *peer) {
	p.mode = ModeSnapshot
	p.inflight = c.nextSeq()
	c.request(p, SnapshotRequest{
		Seq: p.inflight, Term: c.meta.Term,
		LastIncludedIndex: c.snapIndex, LastIncludedTerm: c.snapTerm,
	})
}

func (c *Core) onSnapshotResponse(p *peer, m SnapshotResponse) {
	if m.Term > c.meta.Term {
		c.becomeFollower(m.Term, 0)
		return
	}
	if !c.answersThisLeader(m.RequestTerm) {
		return
	}
	p.sinceContact = 0
	if p.inflight != 0 && m.Seq == p.inflight {
		p.inflight = 0
		p.paused = !m.Success
	}
	if m.Success {
		c.matched(p, m.LastIncludedIndex)
		c.advanceCommit()
	}
	c.replicate(p)
}

// --- receiver ---------------------------------------------------------------

func (c *Core) onSnapshotRequest(from NodeID, m SnapshotRequest) Message {
	resp := SnapshotResponse{
		Seq: m.Seq, Term: c.meta.Term, RequestTerm: m.Term, LastIncludedIndex: m.LastIncludedIndex,
	}
	if m.Term < c.meta.Term {
		return resp
	}
	c.followLeader(m.Term, from)
	resp.Term = c.meta.Term
	resp.Success = true
	if m.LastIncludedIndex <= c.commit {
		// Nothing new. Installing it would move the state machine back.
		return resp
	}

	keep := c.log.matches(m.LastIncludedIndex, m.LastIncludedTerm)
	if !keep {
		// Nothing after the snapshot can be trusted either.
		c.log = raftLog{prevIndex: m.LastIncludedIndex, prevTerm: m.LastIncludedTerm}
		c.persisted = m.LastIncludedIndex
	}
	c.persisted = max(c.persisted, m.LastIncludedIndex)
	c.snapIndex, c.snapTerm = m.LastIncludedIndex, m.LastIncludedTerm
	c.commit = m.LastIncludedIndex
	c.fx.Install = &Install{
		Index: m.LastIncludedIndex, Term: m.LastIncludedTerm, Staged: m.Staged, KeepSuffix: keep,
	}
	return resp
}
