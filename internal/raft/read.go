package raft

import "slices"

// pendingRead waits until a majority answers its round or a later one. Reads
// are queued in the order of their rounds.
type pendingRead struct {
	id    RequestID
	index uint64
	round uint64
}

// onRead starts a linearizable read (section 8 of the paper, and section 6.4 of
// Ongaro's dissertation). Two things must be known: the commit index is not
// behind that of an earlier leader, and no later leader existed when the read
// arrived.
func (c *Core) onRead(ev Read) {
	if c.role != Leader || len(c.reads)+len(c.readsWaiting) >= c.cfg.MaxPendingReads {
		c.failRead(ev.ID)
		return
	}
	if !c.committedInTerm() {
		c.readsWaiting = append(c.readsWaiting, ev.ID)
		return
	}
	c.queueRead(ev.ID)
	c.advanceReads()
}

// committedInTerm reports whether an entry of the current term is committed.
// Before that, a new leader may not know the newest committed entries.
func (c *Core) committedInTerm() bool { return c.log.term(c.commit) == c.meta.Term }

// queueRead records the read index and assigns the next round. A round that was
// already sent is no use: its answers may be older than the read.
func (c *Core) queueRead(id RequestID) {
	c.reads = append(c.reads, pendingRead{id: id, index: c.commit, round: c.round + 1})
}

// releaseWaitingReads runs when the commit index moves.
func (c *Core) releaseWaitingReads() {
	if len(c.readsWaiting) == 0 || !c.committedInTerm() {
		return
	}
	for _, id := range c.readsWaiting {
		c.queueRead(id)
	}
	c.readsWaiting = nil
	c.advanceReads()
}

// advanceReads answers the reads that are confirmed. When no round is under way
// it starts one for the rest, so reads that arrive during a round share the next.
func (c *Core) advanceReads() {
	for {
		done := c.confirmedRound()
		for len(c.reads) > 0 && c.reads[0].round <= done {
			c.fx.Reads = append(c.fx.Reads, ReadResult{ID: c.reads[0].id, OK: true, Index: c.reads[0].index})
			c.reads = c.reads[1:]
		}
		if len(c.reads) == 0 || done < c.round {
			return
		}
		c.round++
		for _, p := range c.peers {
			c.sendAppend(p, nil)
		}
	}
}

// startRoundForHeartbeat lets a heartbeat carry the next round if reads need it,
// so that they do not wait for a round whose messages were lost.
func (c *Core) startRoundForHeartbeat() {
	if n := len(c.reads); n > 0 && c.reads[n-1].round > c.round {
		c.round++
	}
}

// confirmedRound returns the newest round that a majority answered, counting
// this node itself.
func (c *Core) confirmedRound() uint64 {
	rounds := []uint64{c.round}
	for _, p := range c.peers {
		rounds = append(rounds, p.round)
	}
	slices.Sort(rounds)
	return rounds[len(rounds)-c.quorum]
}

// failRead rejects a read. Step fills in the leader.
func (c *Core) failRead(id RequestID) {
	c.fx.Reads = append(c.fx.Reads, ReadResult{ID: id})
}

func (c *Core) failAllReads() {
	for _, r := range c.reads {
		c.failRead(r.id)
	}
	for _, id := range c.readsWaiting {
		c.failRead(id)
	}
	c.reads, c.readsWaiting = nil, nil
}
