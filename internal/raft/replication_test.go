package raft

import "testing"

// newLeader returns a leader whose log, no-op included, is persisted. Its term
// is the given one, and its log holds logTerms and then the no-op.
func newLeader(t *testing.T, size int, term uint64, logTerms ...uint64) (*tn, Effects) {
	t.Helper()
	n := newNode(t, testConfig(1, size), restoredLog(term-1, logTerms...))
	n.lead()
	return n, n.persist()
}

// persist reports the whole log as synced.
func (n *tn) persist() Effects {
	s := n.Status()
	return n.Step(Persisted{Index: s.LastIndex, Term: s.LastTerm})
}

// propose proposes and persists count commands of the given size.
func (n *tn) propose(count, size int) Effects {
	n.t.Helper()
	for range count {
		fx := n.Step(Propose{ID: 1, Data: make([]byte, size)})
		if !fx.Proposals[0].Accepted {
			n.t.Fatal("proposal rejected")
		}
	}
	return n.persist()
}

// ackOf builds the success reply to an append.
func ackOf(m AppendRequest) AppendResponse {
	return AppendResponse{
		Seq: m.Seq, Term: m.Term, RequestTerm: m.Term, Success: true,
		PrevLogIndex: m.PrevLogIndex, EntryCount: uint64(len(m.Entries)), ReadRound: m.ReadRound,
	}
}

// data returns the only request with entries to a peer, or fails.
func (n *tn) data(fx Effects, to NodeID) AppendRequest {
	n.t.Helper()
	ms := dataTo(fx, to)
	if len(ms) != 1 {
		n.t.Fatalf("got %d appends with entries to %d, want 1: %+v", len(ms), to, fx.Send)
	}
	return ms[0]
}

func dataTo(fx Effects, to NodeID) []AppendRequest {
	var out []AppendRequest
	for _, m := range sent[AppendRequest](fx)[to] {
		if len(m.Entries) > 0 {
			out = append(out, m)
		}
	}
	return out
}

func (n *tn) progress(id NodeID) PeerProgress {
	n.t.Helper()
	for _, p := range n.Status().Peers {
		if p.ID == id {
			return p
		}
	}
	n.t.Fatalf("no progress for %d", id)
	return PeerProgress{}
}

func (n *tn) logTerms() []uint64 {
	var terms []uint64
	for _, e := range n.log.entries {
		terms = append(terms, e.Term)
	}
	return terms
}

func TestNewLeaderAppendsNoOp(t *testing.T) {
	n := newNode(t, testConfig(1, 3), restoredLog(3, 1, 3))
	fx := n.lead()
	noOp := Entry{Index: 3, Term: 4, Type: EntryNoOp}
	equal(t, "append", fx.Append, []Entry{noOp})
	if len(dataTo(fx, 2)) != 0 {
		t.Fatal("the no-op was sent before it was persisted")
	}
	fx = n.persist()
	equal(t, "request", n.data(fx, 2), AppendRequest{Seq: 7, Term: 4, PrevLogIndex: 2, PrevLogTerm: 3, Entries: []Entry{noOp}})
	equal(t, "progress", n.progress(2), PeerProgress{ID: 2, Mode: ModeProbe, NextIndex: 3, Reachable: true})
}

func TestPropose(t *testing.T) {
	n, _ := newLeader(t, 3, 2)
	fx := n.Step(Propose{ID: 9, Data: []byte("x")})
	equal(t, "result", fx.Proposals, []ProposalResult{{ID: 9, Accepted: true, Index: 2, Term: 2}})
	equal(t, "append", fx.Append, []Entry{{Index: 2, Term: 2, Type: EntryCommand, Data: []byte("x")}})
	equal(t, "sends before the sync", len(fx.Send), 0)

	f := newNode(t, testConfig(1, 3), Restored{})
	f.ask(3, AppendRequest{Term: 1})
	fx = f.Step(Propose{ID: 10})
	equal(t, "result on a follower", fx.Proposals, []ProposalResult{{ID: 10, Leader: 3}})
	equal(t, "append on a follower", len(fx.Append), 0)
}

// TestAppendRequest covers the receiver rules of Figure 2.
func TestAppendRequest(t *testing.T) {
	// The receiver is in term 5 with log terms 1, 1, 2, 2, 2, 4.
	for name, tc := range map[string]struct {
		req      AppendRequest
		want     AppendResponse
		truncate uint64
		appended []Entry
		commit   uint64
	}{
		"heartbeat at the end": {
			req:    AppendRequest{PrevLogIndex: 6, PrevLogTerm: 4, LeaderCommit: 3},
			want:   AppendResponse{Success: true},
			commit: 3,
		},
		"append at the end": {
			req:      AppendRequest{PrevLogIndex: 6, PrevLogTerm: 4, Entries: ents(7, 5, 5)},
			want:     AppendResponse{Success: true},
			appended: ents(7, 5, 5),
		},
		"commit through the new entries": {
			req:      AppendRequest{PrevLogIndex: 6, PrevLogTerm: 4, Entries: ents(7, 5), LeaderCommit: 9},
			want:     AppendResponse{Success: true},
			appended: ents(7, 5),
			commit:   7,
		},
		"duplicate": {
			req:  AppendRequest{PrevLogIndex: 1, PrevLogTerm: 1, Entries: ents(2, 1, 2)},
			want: AppendResponse{Success: true},
		},
		"overlap, only the rest is appended": {
			req:      AppendRequest{PrevLogIndex: 4, PrevLogTerm: 2, Entries: ents(5, 2, 4, 5)},
			want:     AppendResponse{Success: true},
			appended: ents(7, 5),
		},
		"conflict, truncated there and not earlier": {
			req:      AppendRequest{PrevLogIndex: 3, PrevLogTerm: 2, Entries: ents(4, 2, 5)},
			want:     AppendResponse{Success: true},
			truncate: 5,
			appended: ents(5, 5),
		},
		"from the very start": {
			req:      AppendRequest{Entries: ents(1, 3)},
			want:     AppendResponse{Success: true},
			truncate: 1,
			appended: ents(1, 3),
		},
		// Entries 4 to 6 may be leftovers, so the commit index stops at 3.
		"commit bounded by the request": {
			req:    AppendRequest{PrevLogIndex: 2, PrevLogTerm: 1, Entries: ents(3, 2), LeaderCommit: 6},
			want:   AppendResponse{Success: true},
			commit: 3,
		},
		"commit bounded by prev of a heartbeat": {
			req:    AppendRequest{PrevLogIndex: 2, PrevLogTerm: 1, LeaderCommit: 6},
			want:   AppendResponse{Success: true},
			commit: 2,
		},
		"too short": {
			req:  AppendRequest{PrevLogIndex: 8, PrevLogTerm: 5, Entries: ents(9, 5), LeaderCommit: 8},
			want: AppendResponse{LastLogIndex: 6},
		},
		"term differs at prev": {
			req:  AppendRequest{PrevLogIndex: 5, PrevLogTerm: 3, Entries: ents(6, 5), LeaderCommit: 5},
			want: AppendResponse{ConflictTerm: 2, ConflictIndex: 3, LastLogIndex: 6},
		},
	} {
		t.Run(name, func(t *testing.T) {
			n := newNode(t, testConfig(1, 3), restoredLog(5, 1, 1, 2, 2, 2, 4))
			tc.req.Term, tc.req.Seq, tc.req.ReadRound = 5, 3, 8
			tc.want.Term, tc.want.RequestTerm, tc.want.Seq, tc.want.ReadRound = 5, 5, 3, 8
			tc.want.PrevLogIndex, tc.want.EntryCount = tc.req.PrevLogIndex, uint64(len(tc.req.Entries))
			reply, fx := n.ask(2, tc.req)
			equal(t, "reply", reply, tc.want)
			equal(t, "truncate", fx.TruncateFrom, tc.truncate)
			equal(t, "append", fx.Append, tc.appended)
			equal(t, "commit", fx.Commit, tc.commit)
			if tc.appended != nil {
				equal(t, "end of the log", n.Status().LastIndex, tc.appended[len(tc.appended)-1].Index)
			} else {
				equal(t, "log", n.logTerms(), []uint64{1, 1, 2, 2, 2, 4})
			}
		})
	}
}

func TestDelayedShorterAppend(t *testing.T) {
	n := newNode(t, testConfig(1, 3), Restored{})
	short := AppendRequest{Term: 1, Entries: ents(1, 1)}
	long := AppendRequest{Term: 1, Entries: ents(1, 1, 1, 1), LeaderCommit: 3}
	n.ask(2, long)
	reply, fx := n.ask(2, short)
	equal(t, "reply", reply, AppendResponse{Term: 1, RequestTerm: 1, Success: true, EntryCount: 1})
	equal(t, "truncate", fx.TruncateFrom, uint64(0))
	equal(t, "commit effect", fx.Commit, uint64(0))
	s := n.Status()
	equal(t, "last and commit index", [2]uint64{s.LastIndex, s.CommitIndex}, [2]uint64{3, 3})
}

func TestConflictBelowCommitIsFatal(t *testing.T) {
	setup := func() *tn {
		n := newNode(t, testConfig(1, 3), Restored{})
		n.ask(2, AppendRequest{Term: 1, Entries: ents(1, 1, 1, 1), LeaderCommit: 2})
		return n
	}
	mustAssert(t, func() {
		setup().Step(Recv{From: 3, Msg: AppendRequest{Term: 2, PrevLogIndex: 1, PrevLogTerm: 1, Entries: ents(2, 2)}})
	})
	mustAssert(t, func() {
		setup().Step(Recv{From: 3, Msg: AppendRequest{Term: 3, PrevLogIndex: 2, PrevLogTerm: 2}})
	})
	setup().ask(3, AppendRequest{Term: 2, PrevLogIndex: 2, PrevLogTerm: 1, Entries: ents(3, 2)})
}

func TestEffectsDoNotAliasTheLog(t *testing.T) {
	n := newNode(t, testConfig(1, 3), Restored{})
	in := ents(1, 1, 1, 1)
	_, fx := n.ask(2, AppendRequest{Term: 1, Entries: in})
	n.ask(3, AppendRequest{Term: 2, PrevLogIndex: 1, PrevLogTerm: 1, Entries: ents(2, 2, 2)})
	equal(t, "request", in, ents(1, 1, 1, 1))
	equal(t, "earlier effect", fx.Append, ents(1, 1, 1, 1))

	l, fx := newLeader(t, 3, 3, 1, 2)
	m := l.data(fx, 2)
	l.ask(2, AppendRequest{Term: 4, PrevLogIndex: 1, PrevLogTerm: 1, Entries: ents(2, 4, 4)})
	equal(t, "queued request", m.Entries, []Entry{{Index: 3, Term: 3, Type: EntryNoOp}})
}

func TestOneBatchInFlight(t *testing.T) {
	n, fx := newLeader(t, 3, 1)
	first := n.data(fx, 2)
	if fx = n.propose(3, 1); len(fx.Send) != 0 {
		t.Fatalf("sent while the slot is taken: %+v", fx.Send)
	}
	// Heartbeats overlap the batch.
	n.Step(Tick{})
	fx = n.Step(Tick{})
	equal(t, "heartbeats", len(sent[AppendRequest](fx)[2]), 1)
	equal(t, "entries", len(dataTo(fx, 2)), 0)

	fx = n.tell(2, ackOf(first))
	second := n.data(fx, 2)
	equal(t, "batch", len(second.Entries), 3)
	equal(t, "prev", second.PrevLogIndex, uint64(1))
	equal(t, "progress", n.progress(2), PeerProgress{ID: 2, Mode: ModeReplicate, MatchIndex: 1, NextIndex: 2, Reachable: true})

	// A duplicate of the old reply neither frees the slot nor moves anything.
	equal(t, "after a duplicate", len(n.tell(2, ackOf(first)).Send), 0)
	n.tell(2, ackOf(second))
	equal(t, "match", n.progress(2).MatchIndex, uint64(4))
}

func TestBatchLimits(t *testing.T) {
	for name, tc := range map[string]struct {
		entries, bytes int
		sizes          []int
		want           int
	}{
		"entry limit":      {2, 100, []int{1, 1, 1}, 2},
		"byte limit":       {10, 100, []int{50, 50, 1}, 2},
		"big entry, alone": {10, 100, []int{500, 1}, 1},
		"everything":       {10, 100, []int{1, 1, 1}, 3},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := testConfig(1, 3)
			cfg.MaxBatchEntries, cfg.MaxBatchBytes = tc.entries, tc.bytes
			n := newNode(t, cfg, Restored{})
			n.lead()
			noOp := n.data(n.persist(), 2)
			for _, size := range tc.sizes {
				n.propose(1, size)
			}
			equal(t, "batch", len(n.data(n.tell(2, ackOf(noOp)), 2).Entries), tc.want)
		})
	}
}

// TestConflictSkipsTerms checks how the leader uses a mismatch.
func TestConflictSkipsTerms(t *testing.T) {
	// The leader's log: terms 1 1 1 4 4 5 5 6 6 6, and the no-op of term 8 at
	// 11. The first request has prev = 10.
	for name, tc := range map[string]struct {
		reply AppendResponse
		next  uint64
	}{
		"short log":                     {AppendResponse{LastLogIndex: 4}, 5},
		"empty log":                     {AppendResponse{}, 1},
		"term the leader has":           {AppendResponse{ConflictTerm: 5, ConflictIndex: 7, LastLogIndex: 12}, 8},
		"term the leader does not have": {AppendResponse{ConflictTerm: 3, ConflictIndex: 6, LastLogIndex: 12}, 6},
		"term after the leader's":       {AppendResponse{ConflictTerm: 7, ConflictIndex: 9, LastLogIndex: 12}, 9},
		"term the leader has later":     {AppendResponse{ConflictTerm: 8, ConflictIndex: 10, LastLogIndex: 12}, 10},
	} {
		t.Run(name, func(t *testing.T) {
			n, fx := newLeader(t, 3, 8, 1, 1, 1, 4, 4, 5, 5, 6, 6, 6)
			m := n.data(fx, 2)
			equal(t, "prev", m.PrevLogIndex, uint64(10))
			tc.reply.Seq, tc.reply.Term, tc.reply.RequestTerm = m.Seq, 8, 8
			tc.reply.PrevLogIndex, tc.reply.EntryCount = 10, 1
			retry := n.data(n.tell(2, tc.reply), 2)
			equal(t, "prev of the retry", retry.PrevLogIndex, tc.next-1)
			equal(t, "entries of the retry", len(retry.Entries), 12-int(tc.next))
			equal(t, "progress", n.progress(2), PeerProgress{ID: 2, Mode: ModeProbe, NextIndex: tc.next, Reachable: true})
		})
	}
}

// TestStaleFailures: only a reply to the request in the slot may lower next, and
// never to match or below.
func TestStaleFailures(t *testing.T) {
	setup := func(t *testing.T) (*tn, AppendRequest, AppendRequest) {
		n, fx := newLeader(t, 3, 2, 1, 1, 1)
		first := n.data(fx, 2) // prev = 3
		fx = n.tell(2, AppendResponse{Seq: first.Seq, Term: 2, RequestTerm: 2, PrevLogIndex: 3, EntryCount: 1, LastLogIndex: 1})
		return n, first, n.data(fx, 2) // prev = 1
	}
	t.Run("delayed failure after a newer success", func(t *testing.T) {
		n, first, second := setup(t)
		n.tell(2, ackOf(second))
		before := n.Status()
		equal(t, "match", n.progress(2).MatchIndex, uint64(4))
		n.tell(2, AppendResponse{Seq: first.Seq, Term: 2, RequestTerm: 2, PrevLogIndex: 3, EntryCount: 1})
		equal(t, "status", n.Status(), before)
	})
	t.Run("duplicate failure while the retry is in flight", func(t *testing.T) {
		n, first, second := setup(t)
		equal(t, "next", n.progress(2).NextIndex, uint64(2))
		fx := n.tell(2, AppendResponse{Seq: first.Seq, Term: 2, RequestTerm: 2, PrevLogIndex: 3, EntryCount: 1})
		equal(t, "sends", len(fx.Send), 0)
		equal(t, "next", n.progress(2).NextIndex, uint64(2))
		n.tell(2, ackOf(second))
		equal(t, "match", n.progress(2).MatchIndex, uint64(4))
	})
	t.Run("failure after the request was given up", func(t *testing.T) {
		n, _, second := setup(t)
		n.Step(SendFailed{To: 2, Seq: second.Seq})
		n.tell(2, AppendResponse{Seq: second.Seq, Term: 2, RequestTerm: 2, PrevLogIndex: 1, EntryCount: 3})
		equal(t, "next", n.progress(2).NextIndex, uint64(2))
	})
	t.Run("mismatch at or below match", func(t *testing.T) {
		// Only a peer that lost its disk does this.
		n, _, second := setup(t)
		n.tell(2, ackOf(second))
		m := n.data(n.propose(1, 1), 2)
		fail := AppendResponse{Seq: m.Seq, Term: 2, RequestTerm: 2, PrevLogIndex: m.PrevLogIndex, EntryCount: 1}
		equal(t, "sends", len(n.tell(2, fail).Send), 0) // no tight loop
		equal(t, "progress", n.progress(2), PeerProgress{ID: 2, Mode: ModeReplicate, MatchIndex: 4, NextIndex: 5, Reachable: true})
	})
	t.Run("reply of an earlier term", func(t *testing.T) {
		n, _, _ := setup(t)
		before := n.Status()
		n.tell(2, AppendResponse{Seq: 1, Term: 1, RequestTerm: 1, Success: true, PrevLogIndex: 3, EntryCount: 1})
		equal(t, "status", n.Status(), before)
	})
	t.Run("old success after a newer one", func(t *testing.T) {
		n, _, second := setup(t)
		n.tell(2, ackOf(second))
		n.tell(2, AppendResponse{Seq: 1, Term: 2, RequestTerm: 2, Success: true, PrevLogIndex: 1})
		equal(t, "match", n.progress(2).MatchIndex, uint64(4))
	})
}

func TestAckPastTheLogIsFatal(t *testing.T) {
	n, _ := newLeader(t, 3, 1)
	mustAssert(t, func() { n.tell(2, AppendResponse{Term: 1, RequestTerm: 1, Success: true, PrevLogIndex: 2}) })
}

func TestSendFailed(t *testing.T) {
	n, fx := newLeader(t, 3, 1)
	m := n.data(fx, 2)
	// Failures of other requests do not free the slot.
	n.Step(SendFailed{To: 2, Seq: m.Seq - 1})
	equal(t, "sends", len(dataTo(n.propose(1, 1), 2)), 0)

	// The slot is free, but the retry waits for the next heartbeat.
	fx = n.Step(SendFailed{To: 2, Seq: m.Seq})
	equal(t, "sends at once", len(fx.Send), 0)
	equal(t, "sends on a proposal", len(dataTo(n.propose(1, 1), 2)), 0)
	n.Step(Tick{})
	retry := n.data(n.Step(Tick{}), 2)
	equal(t, "prev", retry.PrevLogIndex, uint64(0))
	equal(t, "entries", len(retry.Entries), 3)

	// The first request did arrive after all.
	n.tell(2, ackOf(m))
	equal(t, "match", n.progress(2).MatchIndex, uint64(1))
	equal(t, "sends while the retry is in flight", len(dataTo(n.propose(1, 1), 2)), 0)
}

func TestPersistedOfAReplacedEntryIsIgnored(t *testing.T) {
	n := newNode(t, testConfig(1, 3), Restored{})
	n.ask(2, AppendRequest{Term: 1, Entries: ents(1, 1, 1)})
	n.ask(3, AppendRequest{Term: 2, PrevLogIndex: 1, PrevLogTerm: 1, Entries: ents(2, 2)})
	n.Step(Persisted{Index: 2, Term: 1})
	equal(t, "persisted", n.persisted, uint64(0))
	n.Step(Persisted{Index: 2, Term: 2})
	equal(t, "persisted", n.persisted, uint64(2))
	n.ask(2, AppendRequest{Term: 3, PrevLogIndex: 1, PrevLogTerm: 1, Entries: ents(2, 3)})
	equal(t, "persisted after a truncation", n.persisted, uint64(1))
}

// exchange passes messages between a leader and one follower until neither has
// more to say, and returns how many requests the follower rejected.
func exchange(l, f *tn, fx Effects) (rejected int) {
	l.t.Helper()
	queue := sent[AppendRequest](fx)[f.cfg.ID]
	for step := 0; len(queue) > 0; step++ {
		if step > 100 {
			l.t.Fatal("the logs do not converge")
		}
		m := queue[0]
		reply, _ := f.ask(l.cfg.ID, m)
		f.persist()
		if !reply.(AppendResponse).Success {
			rejected++
		}
		queue = append(queue[1:], sent[AppendRequest](l.tell(f.cfg.ID, reply))[f.cfg.ID]...)
	}
	return rejected
}

func TestOutputIsDeterministic(t *testing.T) {
	run := func(peers []NodeID) []Effects {
		cfg := testConfig(1, 5)
		cfg.Peers = peers
		n := newNode(t, cfg, Restored{})
		return []Effects{n.lead(), n.persist()}
	}
	want := run([]NodeID{2, 3, 4, 5})
	for range 20 {
		equal(t, "output", run([]NodeID{5, 3, 2, 4}), want)
	}
}

func TestLeaderSendsOnlyPersistedEntries(t *testing.T) {
	n, fx := newLeader(t, 3, 1)
	n.Step(Propose{ID: 1})
	n.Step(Propose{ID: 2})
	// The slot is free again, but entries 2 and 3 are not synced.
	equal(t, "sends before the sync", len(n.tell(2, ackOf(n.data(fx, 2))).Send), 0)
	equal(t, "entries after the sync", len(n.data(n.persist(), 2).Entries), 2)
}

// TestRepliesToOldRequestsAreIgnored: whatever a reply claims, and even if its
// sequence number is that of the request in the slot, it has no effect when it
// answers a request of another term.
func TestRepliesToOldRequestsAreIgnored(t *testing.T) {
	n, fx := newLeader(t, 3, 5, 1, 1, 1)
	slot := n.data(fx, 2)
	n.confirm(3, 4)
	n.Step(Read{ID: 1})
	n.Step(Tick{})
	before := *n.peer(2)
	equal(t, "ticks since contact", before.sinceContact, 1)
	for name, m := range map[string]Message{
		"refused append":     AppendResponse{Seq: slot.Seq, Term: 5, RequestTerm: 4, PrevLogIndex: 3, EntryCount: 1, ReadRound: 9},
		"mismatch":           AppendResponse{Seq: slot.Seq, Term: 5, RequestTerm: 4, PrevLogIndex: 3, EntryCount: 1, ReadRound: 1, LastLogIndex: 1},
		"successful append":  AppendResponse{Seq: slot.Seq, Term: 5, RequestTerm: 4, Success: true, PrevLogIndex: 3, EntryCount: 1, ReadRound: 1},
		"refused snapshot":   SnapshotResponse{Seq: slot.Seq, Term: 5, RequestTerm: 4, LastIncludedIndex: 3},
		"installed snapshot": SnapshotResponse{Seq: slot.Seq, Term: 5, RequestTerm: 4, Success: true, LastIncludedIndex: 3},
	} {
		t.Run(name, func(t *testing.T) {
			equal(t, "effects", n.tell(2, m), Effects{})
			equal(t, "progress", *n.peer(2), before)
		})
	}
	// A higher own term counts, whatever request the reply is for.
	n.tell(2, AppendResponse{Term: 7, RequestTerm: 4})
	equal(t, "meta", n.Status().Meta, Meta{Term: 7})
}
