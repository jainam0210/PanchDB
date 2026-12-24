package raft

import "testing"

// The snapshot tail of the test configuration is 2.

// followerAt returns a follower in term 5 with log terms 1, 1, 2, 2, 2, 4 and a
// commit index.
func followerAt(t *testing.T, commit uint64) *tn {
	t.Helper()
	n := newNode(t, testConfig(1, 3), restoredLog(5, 1, 1, 2, 2, 2, 4))
	n.ask(2, AppendRequest{Term: 5, PrevLogIndex: 6, PrevLogTerm: 4, LeaderCommit: commit})
	equal(t, "commit index", n.Status().CommitIndex, commit)
	return n
}

func TestSnapshotTaken(t *testing.T) {
	n := followerAt(t, 6)
	equal(t, "within the tail", n.Step(SnapshotTaken{Index: 2, Term: 1}), Effects{})
	equal(t, "effects", n.Step(SnapshotTaken{Index: 5, Term: 2}), Effects{CompactTo: 3})
	equal(t, "log", n.log, raftLog{prevIndex: 3, prevTerm: 2, entries: ents(4, 2, 2, 4)})
	equal(t, "older snapshot", n.Step(SnapshotTaken{Index: 4, Term: 2}), Effects{})
	equal(t, "same snapshot", n.Step(SnapshotTaken{Index: 5, Term: 2}), Effects{})
	s := n.Status()
	equal(t, "snapshot", [2]uint64{s.SnapshotIndex, s.SnapshotTerm}, [2]uint64{5, 2})
	equal(t, "end of the log", [2]uint64{s.LastIndex, s.LastTerm}, [2]uint64{6, 4})

	mustAssert(t, func() { followerAt(t, 3).Step(SnapshotTaken{Index: 4, Term: 2}) })
	mustAssert(t, func() { followerAt(t, 6).Step(SnapshotTaken{Index: 4, Term: 1}) })
}

func TestInstallSnapshot(t *testing.T) {
	for name, tc := range map[string]struct {
		commit      uint64
		index, term uint64
		install     *Install
		wantCommit  uint64
		log         raftLog
	}{
		"beyond the log": {
			commit: 2, index: 9, term: 5, wantCommit: 9,
			install: &Install{Index: 9, Term: 5, Staged: 44},
			log:     raftLog{prevIndex: 9, prevTerm: 5},
		},
		"entry differs, all of the log goes": {
			commit: 2, index: 4, term: 3, wantCommit: 4,
			install: &Install{Index: 4, Term: 3, Staged: 44},
			log:     raftLog{prevIndex: 4, prevTerm: 3},
		},
		"entry matches, the suffix stays": {
			commit: 2, index: 4, term: 2, wantCommit: 4,
			install: &Install{Index: 4, Term: 2, Staged: 44, KeepSuffix: true},
			log:     raftLog{entries: ents(1, 1, 1, 2, 2, 2, 4)},
		},
		"at the commit index": {
			commit: 4, index: 4, term: 2, wantCommit: 4,
			log: raftLog{entries: ents(1, 1, 1, 2, 2, 2, 4)},
		},
		"below the commit index": {
			commit: 5, index: 4, term: 2, wantCommit: 5,
			log: raftLog{entries: ents(1, 1, 1, 2, 2, 2, 4)},
		},
	} {
		t.Run(name, func(t *testing.T) {
			n := followerAt(t, tc.commit)
			reply, fx := n.ask(2, SnapshotRequest{Seq: 3, Term: 5, LastIncludedIndex: tc.index, LastIncludedTerm: tc.term, Staged: 44})
			equal(t, "reply", reply, SnapshotResponse{Seq: 3, Term: 5, RequestTerm: 5, Success: true, LastIncludedIndex: tc.index})
			equal(t, "install", fx.Install, tc.install)
			equal(t, "log", n.log, tc.log)
			equal(t, "commit index", n.Status().CommitIndex, tc.wantCommit)
			if tc.install != nil {
				equal(t, "commit effect", fx.Commit, tc.wantCommit)
				equal(t, "snapshot index", n.Status().SnapshotIndex, tc.index)
				// The log continues right after the snapshot.
				if !tc.install.KeepSuffix {
					reply, fx = n.ask(2, AppendRequest{Term: 5, PrevLogIndex: tc.index, PrevLogTerm: tc.term, Entries: ents(tc.index+1, 5)})
					equal(t, "append", reply.(AppendResponse).Success, true)
					equal(t, "append effect", fx.Append, ents(tc.index+1, 5))
				}
			}
		})
	}
}

// TestAppendBelowSnapshot: the entries through the snapshot are gone or
// committed, and match by definition.
func TestAppendBelowSnapshot(t *testing.T) {
	setup := func() *tn {
		return newNode(t, testConfig(1, 3), Restored{
			Meta: Meta{Term: 5}, SnapshotIndex: 6, SnapshotTerm: 3, PrevIndex: 4, PrevTerm: 2, Entries: ents(5, 2, 3, 3),
		})
	}
	for name, tc := range map[string]struct {
		req      AppendRequest
		appended []Entry
		last     uint64
	}{
		"overlaps the snapshot":      {AppendRequest{PrevLogIndex: 2, PrevLogTerm: 1, Entries: ents(3, 2, 2, 2, 3, 3, 5)}, ents(8, 5), 8},
		"ends before our log starts": {AppendRequest{PrevLogIndex: 1, PrevLogTerm: 1, Entries: ents(2, 1)}, nil, 7},
		"prev at the log start":      {AppendRequest{PrevLogIndex: 4, PrevLogTerm: 2, Entries: ents(5, 2, 3, 3, 5)}, ents(8, 5), 8},
		"heartbeat from zero":        {AppendRequest{}, nil, 7},
	} {
		t.Run(name, func(t *testing.T) {
			n := setup()
			tc.req.Term, tc.req.LeaderCommit = 5, 2
			reply, fx := n.ask(2, tc.req)
			equal(t, "reply", reply, AppendResponse{
				Term: 5, RequestTerm: 5, Success: true, PrevLogIndex: tc.req.PrevLogIndex, EntryCount: uint64(len(tc.req.Entries)),
			})
			equal(t, "append", fx.Append, tc.appended)
			equal(t, "truncate", fx.TruncateFrom, uint64(0))
			equal(t, "end of the log", n.Status().LastIndex, tc.last)
			equal(t, "commit index", n.Status().CommitIndex, uint64(6))
		})
	}
	t.Run("a conflict above the snapshot is found", func(t *testing.T) {
		reply, _ := setup().ask(2, AppendRequest{Term: 5, PrevLogIndex: 7, PrevLogTerm: 4})
		equal(t, "reply", reply, AppendResponse{Term: 5, RequestTerm: 5, PrevLogIndex: 7, ConflictTerm: 3, ConflictIndex: 6, LastLogIndex: 7})
	})
	t.Run("a conflict inside the snapshot is fatal", func(t *testing.T) {
		mustAssert(t, func() {
			setup().Step(Recv{From: 2, Msg: AppendRequest{Term: 5, PrevLogIndex: 4, PrevLogTerm: 2, Entries: ents(5, 4)}})
		})
	})
}

// compactedLeader returns a leader of term 6 whose log starts after index 5. The
// snapshot is at 7, and the no-op, at 9, is committed through node 2.
func compactedLeader(t *testing.T) (*tn, Effects) {
	t.Helper()
	n := newNode(t, testConfig(1, 3), Restored{
		Meta: Meta{Term: 5}, SnapshotIndex: 7, SnapshotTerm: 4, PrevIndex: 5, PrevTerm: 3, Entries: ents(6, 4, 4, 5),
	})
	n.lead()
	fx := n.persist()
	n.confirm(2, 9)
	return n, fx
}

func TestSnapshotMode(t *testing.T) {
	n, fx := compactedLeader(t)
	m := n.data(fx, 3)
	equal(t, "prev", m.PrevLogIndex, uint64(8))
	fx = n.tell(3, AppendResponse{Seq: m.Seq, Term: 6, RequestTerm: 6, PrevLogIndex: 8, EntryCount: 1, LastLogIndex: 2})
	snap := sent[SnapshotRequest](fx)[3]
	equal(t, "snapshot requests", snap, []SnapshotRequest{{Seq: n.lastSeq, Term: 6, LastIncludedIndex: 7, LastIncludedTerm: 4}})
	equal(t, "progress", n.progress(3), PeerProgress{ID: 3, Mode: ModeSnapshot, NextIndex: 3, Reachable: true})

	// One transfer at a time. Heartbeats go on, from the start of the log.
	equal(t, "sends on a proposal", len(sent[SnapshotRequest](n.propose(1, 1))), 0)
	n.Step(Tick{})
	fx = n.Step(Tick{})
	equal(t, "snapshot requests on a heartbeat", len(sent[SnapshotRequest](fx)), 0)
	hb := sent[AppendRequest](fx)[3]
	equal(t, "heartbeats", len(hb), 1)
	equal(t, "heartbeat prev", [2]uint64{hb[0].PrevLogIndex, hb[0].PrevLogTerm}, [2]uint64{5, 3})
	n.tell(3, AppendResponse{Seq: hb[0].Seq, Term: 6, RequestTerm: 6, PrevLogIndex: 5, LastLogIndex: 2})
	equal(t, "next after the heartbeat was refused", n.progress(3).NextIndex, uint64(3))

	// Success continues right after the snapshot.
	fx = n.tell(3, SnapshotResponse{Seq: snap[0].Seq, Term: 6, RequestTerm: 6, Success: true, LastIncludedIndex: 7})
	equal(t, "prev after the snapshot", n.data(fx, 3).PrevLogIndex, uint64(7))
	equal(t, "progress", n.progress(3), PeerProgress{ID: 3, Mode: ModeReplicate, MatchIndex: 7, NextIndex: 8, Reachable: true})
}

func TestSnapshotTransferFails(t *testing.T) {
	setup := func() (*tn, SnapshotRequest) {
		n, fx := compactedLeader(t)
		fx = n.tell(3, AppendResponse{Seq: n.data(fx, 3).Seq, Term: 6, RequestTerm: 6, PrevLogIndex: 8, EntryCount: 1, LastLogIndex: 2})
		return n, sent[SnapshotRequest](fx)[3][0]
	}
	t.Run("the newest snapshot is offered at the next heartbeat", func(t *testing.T) {
		n, req := setup()
		n.Step(SnapshotTaken{Index: 9, Term: 6})
		equal(t, "sends at once", len(n.Step(SendFailed{To: 3, Seq: req.Seq}).Send), 0)
		n.Step(Tick{})
		again := sent[SnapshotRequest](n.Step(Tick{}))[3]
		equal(t, "requests", again, []SnapshotRequest{{Seq: n.lastSeq, Term: 6, LastIncludedIndex: 9, LastIncludedTerm: 6}})
	})
	t.Run("the peer caught up meanwhile", func(t *testing.T) {
		n, req := setup()
		n.confirm(3, 8)
		equal(t, "mode during the transfer", n.progress(3).Mode, ModeSnapshot)
		n.Step(SendFailed{To: 3, Seq: req.Seq})
		n.Step(Tick{})
		equal(t, "prev", n.data(n.Step(Tick{}), 3).PrevLogIndex, uint64(8))
	})
	t.Run("a late success still counts", func(t *testing.T) {
		n, req := setup()
		n.Step(SendFailed{To: 3, Seq: req.Seq})
		n.tell(3, SnapshotResponse{Seq: req.Seq, Term: 6, RequestTerm: 6, Success: true, LastIncludedIndex: 7})
		equal(t, "match", n.progress(3).MatchIndex, uint64(7))
	})
}

// TestCompactionWhileAnAppendIsInFlight: the reply refers to entries that the
// leader no longer has.
func TestCompactionWhileAnAppendIsInFlight(t *testing.T) {
	n, fx := newLeader(t, 3, 3, 1, 1, 1, 2)
	m := n.data(fx, 3) // prev = 4
	n.confirm(2, 5)
	n.propose(4, 1)
	n.confirm(2, 9)
	equal(t, "compact to", n.Step(SnapshotTaken{Index: 9, Term: 3}).CompactTo, uint64(7))
	fx = n.tell(3, AppendResponse{Seq: m.Seq, Term: 3, RequestTerm: 3, PrevLogIndex: 4, EntryCount: 1, ConflictTerm: 1, ConflictIndex: 1, LastLogIndex: 4})
	equal(t, "snapshot requests", len(sent[SnapshotRequest](fx)[3]), 1)
}

// TestFollowerCatchesUpThroughSnapshot passes real messages both ways.
func TestFollowerCatchesUpThroughSnapshot(t *testing.T) {
	l, fx := compactedLeader(t)
	f := newNode(t, testConfig(3, 3), restoredLog(3, 1, 3))
	var queue []Message
	take := func(fx Effects) {
		for _, s := range fx.Send {
			if s.To == 3 {
				queue = append(queue, s.Msg)
			}
		}
	}
	for take(fx); len(queue) > 0; queue = queue[1:] {
		reply, _ := f.ask(1, queue[0])
		take(l.tell(3, reply))
	}
	equal(t, "follower log", f.log, raftLog{prevIndex: 7, prevTerm: 4, entries: l.log.entries[2:]})
	equal(t, "match", l.progress(3).MatchIndex, uint64(9))
}

// TestRefusedOldSnapshotChangesNothing: a peer refuses a delayed snapshot of an
// earlier term with its current term, which the same node leads again.
func TestRefusedOldSnapshotChangesNothing(t *testing.T) {
	// transfer makes node 3 ask for entries that are compacted.
	transfer := func(n *tn, fx Effects) SnapshotRequest {
		m := n.data(fx, 3)
		fx = n.tell(3, AppendResponse{
			Seq: m.Seq, Term: m.Term, RequestTerm: m.Term, PrevLogIndex: m.PrevLogIndex, EntryCount: 1, LastLogIndex: 2,
		})
		return sent[SnapshotRequest](fx)[3][0]
	}
	for name, restart := range map[string]bool{"same run": false, "after a restart": true} {
		t.Run(name, func(t *testing.T) {
			n, fx := compactedLeader(t)
			delayed := transfer(n, fx)
			if restart {
				n = newNode(t, testConfig(1, 3), Restored{
					Meta: n.meta, SnapshotIndex: 7, SnapshotTerm: 4,
					PrevIndex: n.log.prevIndex, PrevTerm: n.log.prevTerm, Entries: n.log.entries,
				})
			} else {
				n.tell(2, VoteResponse{Term: 7})
			}
			n.lead()
			fx = n.persist()
			n.confirm(2, n.Status().LastIndex)
			current := transfer(n, fx)
			// Sequence numbers restart, so the old request looks like the new one.
			equal(t, "same sequence number", current.Seq == delayed.Seq, restart)

			f := newNode(t, testConfig(3, 3), restoredLog(current.Term, 1, 3))
			delayed.Staged = 44
			refusal, fx := f.ask(1, delayed)
			equal(t, "refusal", refusal, SnapshotResponse{
				Seq: delayed.Seq, Term: current.Term, RequestTerm: 6, LastIncludedIndex: 7,
			})
			equal(t, "install", fx.Install, (*Install)(nil))

			equal(t, "read before its round", len(n.Step(Read{ID: 1}).Reads), 0)
			n.Step(Tick{})
			before := *n.peer(3)
			equal(t, "effects of the refusal", n.tell(3, refusal), Effects{})
			equal(t, "progress", *n.peer(3), before)
			equal(t, "slot", before.inflight, current.Seq)

			reply, _ := f.ask(1, current)
			n.tell(3, reply)
			equal(t, "match after the current transfer", n.progress(3).MatchIndex, uint64(7))
		})
	}
}
