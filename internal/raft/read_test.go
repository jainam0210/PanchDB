package raft

import "testing"

// readyLeader returns a leader that has committed its no-op at index 1.
func readyLeader(t *testing.T, size int) *tn {
	t.Helper()
	n, _ := newLeader(t, size, 1)
	for p := NodeID(2); int(p) <= size; p++ {
		n.confirm(p, 1)
	}
	equal(t, "commit index", n.Status().CommitIndex, uint64(1))
	return n
}

// answer acknowledges a read round without confirming any entry.
func (n *tn) answer(from NodeID, round uint64) []ReadResult {
	return n.tell(from, AppendResponse{Term: n.Status().Meta.Term, RequestTerm: n.Status().Meta.Term, Success: true, ReadRound: round}).Reads
}

func TestReadNeedsARound(t *testing.T) {
	n := readyLeader(t, 5)
	fx := n.Step(Read{ID: 7})
	equal(t, "result before the round", len(fx.Reads), 0)
	for p := NodeID(2); p <= 5; p++ {
		equal(t, "heartbeats", len(sent[AppendRequest](fx)[p]), 1)
		equal(t, "round", sent[AppendRequest](fx)[p][0].ReadRound, uint64(1))
	}
	equal(t, "one answer", len(n.answer(2, 1)), 0)
	equal(t, "the same peer again", len(n.answer(2, 1)), 0)
	equal(t, "an answer of an earlier term", len(n.tell(3, AppendResponse{Term: 0, RequestTerm: 0, Success: true, ReadRound: 1}).Reads), 0)
	equal(t, "majority", n.answer(3, 1), []ReadResult{{ID: 7, OK: true, Index: 1}})
	equal(t, "late answer", len(n.answer(4, 1)), 0)
}

// TestRoundAlreadySentConfirmsNothing: answers to a round that was sent before
// the read arrived may be older than a newer leader's write.
func TestRoundAlreadySentConfirmsNothing(t *testing.T) {
	n := readyLeader(t, 3)
	n.Step(Read{ID: 1})       // sends round 1
	fx := n.Step(Read{ID: 2}) // round 1 is out already
	equal(t, "sends while a round is under way", len(fx.Send), 0)
	fx = n.tell(2, AppendResponse{Term: 1, RequestTerm: 1, Success: true, ReadRound: 1})
	equal(t, "reads of round 1", fx.Reads, []ReadResult{{ID: 1, OK: true, Index: 1}})
	equal(t, "next round", sent[AppendRequest](fx)[3][0].ReadRound, uint64(2))
	equal(t, "round 1 from the other peer", len(n.answer(3, 1)), 0)
	equal(t, "round 2", n.answer(3, 2), []ReadResult{{ID: 2, OK: true, Index: 1}})
}

func TestReadsShareARound(t *testing.T) {
	n := readyLeader(t, 3)
	n.Step(Read{ID: 1})
	for id := RequestID(2); id <= 9; id++ {
		equal(t, "sends", len(n.Step(Read{ID: id}).Send), 0)
	}
	n.answer(2, 1)
	equal(t, "results of round 2", len(n.answer(2, 2)), 8)
}

func TestReadIndexIsTakenOnArrival(t *testing.T) {
	n := readyLeader(t, 3)
	n.propose(1, 1)
	n.Step(Read{ID: 1})
	n.confirm(2, 2)
	n.Step(Read{ID: 2})
	equal(t, "first read", n.answer(2, 1), []ReadResult{{ID: 1, OK: true, Index: 1}})
	equal(t, "second read", n.answer(2, 2), []ReadResult{{ID: 2, OK: true, Index: 2}})
}

func TestReadWaitsForTheNoOp(t *testing.T) {
	// The leader holds entries that may be committed, and does not know it.
	n, _ := newLeader(t, 3, 3, 1, 2)
	fx := n.Step(Read{ID: 1})
	equal(t, "sends", len(fx.Send), 0)
	equal(t, "answer to a heartbeat", len(n.answer(2, 0)), 0)
	equal(t, "commit of older entries only", len(n.confirm(2, 2).Reads), 0)

	fx = n.confirm(2, 3)
	equal(t, "commit", fx.Commit, uint64(3))
	equal(t, "results", len(fx.Reads), 0)
	equal(t, "round", sent[AppendRequest](fx)[3][0].ReadRound, uint64(1))
	equal(t, "result", n.answer(3, 1), []ReadResult{{ID: 1, OK: true, Index: 3}})
}

func TestMismatchConfirmsARound(t *testing.T) {
	for name, last := range map[string]uint64{"short log": 1, "empty log": 0} {
		t.Run(name, func(t *testing.T) {
			n := readyLeader(t, 3)
			n.Step(Read{ID: 1})
			fx := n.tell(3, AppendResponse{Term: 1, RequestTerm: 1, ReadRound: 1, PrevLogIndex: 4, LastLogIndex: last})
			equal(t, "result", fx.Reads, []ReadResult{{ID: 1, OK: true, Index: 1}})
		})
	}
}

func TestHeartbeatReplacesALostRound(t *testing.T) {
	n := readyLeader(t, 3)
	n.Step(Read{ID: 1})
	n.Step(Read{ID: 2}) // round 1 is lost, so round 2 would never start
	n.Step(Tick{})
	hb := sent[AppendRequest](n.Step(Tick{}))[2][0]
	equal(t, "round", hb.ReadRound, uint64(2))
	equal(t, "results", n.answer(2, 2), []ReadResult{{ID: 1, OK: true, Index: 1}, {ID: 2, OK: true, Index: 1}})
	n.Step(Tick{})
	equal(t, "round without reads", sent[AppendRequest](n.Step(Tick{}))[2][0].ReadRound, uint64(2))
}

func TestIsolatedLeaderServesNoRead(t *testing.T) {
	n := readyLeader(t, 3)
	n.Step(Read{ID: 1})
	var got []ReadResult
	for range testElectionMax {
		got = append(got, n.Step(Tick{}).Reads...)
	}
	equal(t, "results", got, []ReadResult{{ID: 1}})
	equal(t, "role", n.Status().Role, Follower)
}

func TestReadsFailWithLeadership(t *testing.T) {
	n := readyLeader(t, 3)
	n.Step(Read{ID: 1})
	n.Step(Read{ID: 2})
	_, fx := n.ask(3, AppendRequest{Term: 2, PrevLogIndex: 1, PrevLogTerm: 1})
	equal(t, "results", fx.Reads, []ReadResult{{ID: 1, Leader: 3}, {ID: 2, Leader: 3}})
	equal(t, "read on a follower", n.Step(Read{ID: 3}).Reads, []ReadResult{{ID: 3, Leader: 3}})

	w, _ := newLeader(t, 3, 1)
	w.Step(Read{ID: 4}) // waits for the no-op
	equal(t, "waiting read", w.tell(2, VoteResponse{Term: 2}).Reads, []ReadResult{{ID: 4}})

	// A new term starts clean.
	w.lead()
	w.persist()
	equal(t, "old reads", len(w.confirm(2, 2).Reads), 0)
}

func TestReadQueueIsBounded(t *testing.T) {
	cfg := testConfig(1, 3)
	cfg.MaxPendingReads = 2
	n := newNode(t, cfg, Restored{})
	n.lead()
	n.persist()
	n.Step(Read{ID: 1})
	n.Step(Read{ID: 2})
	equal(t, "waiting for the no-op", n.Step(Read{ID: 3}).Reads, []ReadResult{{ID: 3, Leader: 1}})
	n.confirm(2, 1)
	equal(t, "waiting for a round", n.Step(Read{ID: 4}).Reads, []ReadResult{{ID: 4, Leader: 1}})
	equal(t, "results", len(n.answer(2, 1)), 2)
	equal(t, "after the queue is empty", len(n.Step(Read{ID: 5}).Reads), 0)
}

func TestSingleNodeReads(t *testing.T) {
	n := newNode(t, testConfig(1, 1), Restored{})
	n.tickUntilRole(Leader)
	equal(t, "read before the no-op", len(n.Step(Read{ID: 1}).Reads), 0)
	equal(t, "waiting read", n.persist().Reads, []ReadResult{{ID: 1, OK: true, Index: 1}})
	equal(t, "read", n.Step(Read{ID: 2}).Reads, []ReadResult{{ID: 2, OK: true, Index: 1}})
}

// TestRefusedOldAppendConfirmsNothing: a peer refuses a delayed append of an
// earlier term with its current term, and echoes the old round. If the same node
// leads again, in this run or after a restart, the refusal looks current. It may
// be older than the read, so it must not confirm it.
func TestRefusedOldAppendConfirmsNothing(t *testing.T) {
	for name, restart := range map[string]bool{"same run": false, "after a restart": true} {
		t.Run(name, func(t *testing.T) {
			n := readyLeader(t, 3)
			for id := RequestID(1); id <= 3; id++ { // three rounds in term 1
				n.Step(Read{ID: id})
				n.answer(2, uint64(id))
			}
			delayed := sent[AppendRequest](n.Step(Read{ID: 4}))[3][0]
			equal(t, "round of the delayed append", delayed.ReadRound, uint64(4))

			if restart {
				n = newNode(t, testConfig(1, 3), Restored{Meta: n.meta, Entries: n.log.entries})
			} else {
				n.tell(2, VoteResponse{Term: 2})
			}
			n.lead()
			n.persist()
			n.confirm(2, 2)
			term := n.Status().Meta.Term

			f := newNode(t, testConfig(3, 3), restoredLog(term, 1))
			refusal, _ := f.ask(1, delayed)
			equal(t, "refusal", refusal, AppendResponse{Seq: delayed.Seq, Term: term, RequestTerm: 1, PrevLogIndex: 1, ReadRound: 4})

			equal(t, "read before its round", len(n.Step(Read{ID: 5}).Reads), 0)
			equal(t, "read after the refusal", len(n.tell(3, refusal).Reads), 0)
			equal(t, "read after a real answer", n.answer(2, 1), []ReadResult{{ID: 5, OK: true, Index: 2}})
		})
	}
}
