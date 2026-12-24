package raft

import (
	"slices"
	"testing"
)

func TestRestoredIsChecked(t *testing.T) {
	ok := Restored{Meta: Meta{Term: 3}, SnapshotIndex: 5, SnapshotTerm: 2, PrevIndex: 3, PrevTerm: 1, Entries: ents(4, 1, 2, 3)}
	s := New(testConfig(1, 3), ok).Status()
	equal(t, "status", s, Status{
		ID: 1, Role: Follower, Meta: Meta{Term: 3}, CommitIndex: 5,
		LastIndex: 6, LastTerm: 3, SnapshotIndex: 5, SnapshotTerm: 2,
	})
	for name, change := range map[string]func(*Restored){
		"gap after snapshot":        func(r *Restored) { r.PrevIndex, r.Entries = 6, ents(7, 3) },
		"log ends before snapshot":  func(r *Restored) { r.SnapshotIndex = 7 },
		"snapshot term differs":     func(r *Restored) { r.SnapshotTerm = 1 },
		"empty log, prev differs":   func(r *Restored) { r.PrevIndex, r.PrevTerm, r.Entries = 5, 1, nil },
		"entries not contiguous":    func(r *Restored) { r.Entries = ents(5, 2, 3) },
		"terms go backwards":        func(r *Restored) { r.Entries = ents(4, 1, 2, 1) },
		"log ahead of current term": func(r *Restored) { r.Meta.Term = 2 },
	} {
		t.Run(name, func(t *testing.T) {
			r := ok
			change(&r)
			mustAssert(t, func() { New(testConfig(1, 3), r) })
		})
	}
}

func TestElectionHappyPath(t *testing.T) {
	n := newNode(t, testConfig(1, 3), restoredLog(4, 1, 4))

	// PreVote: nothing durable changes, and the proposed term is hypothetical.
	n.ticks(testElectionMin - 1)
	equal(t, "role before the timeout", n.Status().Role, Follower)
	fx := n.Step(Tick{})
	if fx.Meta != nil || n.Status().Meta != (Meta{Term: 4}) {
		t.Fatalf("PreVote changed the metadata: %+v", n.Status())
	}
	equal(t, "role change", *fx.RoleChange, RoleChange{Role: PreCandidate, Term: 4})
	equal(t, "requests", fx.Send, []Send{
		{To: 2, Msg: PreVoteRequest{Seq: 1, Term: 5, LastLogIndex: 2, LastLogTerm: 4}},
		{To: 3, Msg: PreVoteRequest{Seq: 2, Term: 5, LastLogIndex: 2, LastLogTerm: 4}},
	})

	// Real election: the term and the vote for itself come out in the same Step
	// as the requests, so that the driver syncs them first.
	fx = n.tell(3, PreVoteResponse{Seq: 2, Term: 5, Granted: true})
	equal(t, "meta", fx.Meta, &Meta{Term: 5, VotedFor: 1})
	equal(t, "role change", *fx.RoleChange, RoleChange{Role: Candidate, Term: 5, ElectionStarted: true})
	equal(t, "requests", fx.Send, []Send{
		{To: 2, Msg: VoteRequest{Seq: 3, Term: 5, LastLogIndex: 2, LastLogTerm: 4}},
		{To: 3, Msg: VoteRequest{Seq: 4, Term: 5, LastLogIndex: 2, LastLogTerm: 4}},
	})

	fx = n.tell(2, VoteResponse{Seq: 3, Term: 5, Granted: true})
	equal(t, "role change", *fx.RoleChange, RoleChange{Role: Leader, Term: 5, Leader: 1})
	if hb := sent[AppendRequest](fx); len(hb[2]) != 1 || len(hb[3]) != 1 {
		t.Fatalf("a new leader must send heartbeats at once, got %+v", fx.Send)
	}
}

func TestSingleNodeLeadsAlone(t *testing.T) {
	n := newNode(t, testConfig(1, 1), Restored{})
	fx := n.tickUntilRole(Leader)
	equal(t, "meta", fx.Meta, &Meta{Term: 1, VotedFor: 1})
	equal(t, "role change", *fx.RoleChange, RoleChange{Role: Leader, Term: 1, Leader: 1, ElectionStarted: true})
	n.ticks(5 * testElectionMax)
	equal(t, "role", n.Status().Role, Leader)
}

func TestVoteRequest(t *testing.T) {
	// The voter is in term 5 with log terms 1, 3, 3.
	for name, tc := range map[string]struct {
		votedFor NodeID
		req      VoteRequest
		granted  bool
		meta     Meta // afterwards
	}{
		"same log":                {0, VoteRequest{Term: 5, LastLogIndex: 3, LastLogTerm: 3}, true, Meta{5, 2}},
		"longer log":              {0, VoteRequest{Term: 5, LastLogIndex: 4, LastLogTerm: 3}, true, Meta{5, 2}},
		"shorter log, later term": {0, VoteRequest{Term: 5, LastLogIndex: 1, LastLogTerm: 4}, true, Meta{5, 2}},
		"shorter log, same term":  {0, VoteRequest{Term: 5, LastLogIndex: 2, LastLogTerm: 3}, false, Meta{5, 0}},
		"longer log, older term":  {0, VoteRequest{Term: 5, LastLogIndex: 9, LastLogTerm: 2}, false, Meta{5, 0}},
		"stale term":              {0, VoteRequest{Term: 4, LastLogIndex: 9, LastLogTerm: 4}, false, Meta{5, 0}},
		"already voted for other": {3, VoteRequest{Term: 5, LastLogIndex: 3, LastLogTerm: 3}, false, Meta{5, 3}},
		"same candidate again":    {2, VoteRequest{Term: 5, LastLogIndex: 3, LastLogTerm: 3}, true, Meta{5, 2}},
		"new term clears vote":    {3, VoteRequest{Term: 6, LastLogIndex: 3, LastLogTerm: 3}, true, Meta{6, 2}},
		"new term, old log":       {3, VoteRequest{Term: 6, LastLogIndex: 1, LastLogTerm: 1}, false, Meta{6, 0}},
	} {
		t.Run(name, func(t *testing.T) {
			r := restoredLog(5, 1, 3, 3)
			before := Meta{Term: 5, VotedFor: tc.votedFor}
			r.Meta = before
			n := newNode(t, testConfig(1, 3), r)
			tc.req.Seq = 7
			reply, fx := n.ask(2, tc.req)
			equal(t, "reply", reply, VoteResponse{Seq: 7, Term: tc.meta.Term, Granted: tc.granted})
			equal(t, "meta", n.Status().Meta, tc.meta)
			// The change comes out in the same Step as the reply that needs it.
			if tc.meta == before {
				equal(t, "meta effect", fx.Meta, (*Meta)(nil))
			} else {
				equal(t, "meta effect", fx.Meta, &tc.meta)
			}
		})
	}
}

// TestVoteUsesSnapshotPosition covers a log whose entries were all compacted.
func TestVoteUsesSnapshotPosition(t *testing.T) {
	r := Restored{Meta: Meta{Term: 5}, SnapshotIndex: 8, SnapshotTerm: 4, PrevIndex: 8, PrevTerm: 4}
	n := newNode(t, testConfig(1, 3), r)
	reply, _ := n.ask(2, VoteRequest{Term: 6, LastLogIndex: 7, LastLogTerm: 4})
	equal(t, "vote for an older log", reply.(VoteResponse).Granted, false)
	reply, _ = n.ask(3, VoteRequest{Term: 6, LastLogIndex: 8, LastLogTerm: 4})
	equal(t, "vote for an equal log", reply.(VoteResponse).Granted, true)
	fx := newNode(t, testConfig(1, 3), r).tickUntilRole(PreCandidate)
	equal(t, "own position", sent[PreVoteRequest](fx)[2][0], PreVoteRequest{Seq: 1, Term: 6, LastLogIndex: 8, LastLogTerm: 4})
}

func TestRestartAfterVoting(t *testing.T) {
	n := newNode(t, testConfig(1, 3), Restored{Meta: Meta{Term: 1}})
	reply, fx := n.ask(2, VoteRequest{Term: 2})
	equal(t, "first vote", reply.(VoteResponse).Granted, true)

	n = newNode(t, testConfig(1, 3), Restored{Meta: *fx.Meta})
	reply, _ = n.ask(3, VoteRequest{Term: 2})
	equal(t, "vote for another candidate after a restart", reply.(VoteResponse).Granted, false)
	reply, _ = n.ask(2, VoteRequest{Term: 2})
	equal(t, "repeated vote for the same candidate", reply.(VoteResponse).Granted, true)
}

func TestPreVoteRequest(t *testing.T) {
	const live = testElectionMin - 1 // ticks since a leader was heard
	for name, tc := range map[string]struct {
		sinceLeader int // 0 means never heard
		req         PreVoteRequest
		granted     bool
	}{
		"fresh":              {0, PreVoteRequest{Term: 6, LastLogIndex: 2, LastLogTerm: 5}, true},
		"same term":          {0, PreVoteRequest{Term: 5, LastLogIndex: 2, LastLogTerm: 5}, false},
		"older term":         {0, PreVoteRequest{Term: 3, LastLogIndex: 2, LastLogTerm: 5}, false},
		"old log":            {0, PreVoteRequest{Term: 9, LastLogIndex: 1, LastLogTerm: 5}, false},
		"leader heard":       {live, PreVoteRequest{Term: 9, LastLogIndex: 2, LastLogTerm: 5}, false},
		"leader silent long": {live + 1, PreVoteRequest{Term: 6, LastLogIndex: 2, LastLogTerm: 5}, true},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := testConfig(1, 3)
			cfg.Rand = &scriptedRand{next: []int{10, 10, 10}} // keep it a follower
			n := newNode(t, cfg, restoredLog(5, 1, 5))
			if tc.sinceLeader > 0 {
				n.ask(3, AppendRequest{Term: 5})
				n.ticks(tc.sinceLeader)
			}
			before, elapsed := n.Status(), n.electionElapsed
			reply, fx := n.ask(2, tc.req)
			want := PreVoteResponse{Term: 5}
			if tc.granted {
				want = PreVoteResponse{Term: tc.req.Term, Granted: true}
			}
			equal(t, "reply", reply, want)
			equal(t, "status", n.Status(), before)
			equal(t, "election timer", n.electionElapsed, elapsed)
			if fx.Meta != nil || fx.RoleChange != nil {
				t.Fatalf("a PreVote request changed state: %+v", fx)
			}
		})
	}
	t.Run("leader refuses", func(t *testing.T) {
		n := newNode(t, testConfig(1, 3), restoredLog(5, 1, 5))
		n.lead()
		n.sinceLeader = 1000 // it must not depend on this
		reply, _ := n.ask(2, PreVoteRequest{Term: 9, LastLogIndex: 99, LastLogTerm: 8})
		equal(t, "reply", reply, PreVoteResponse{Term: 6})
	})
}

// TestTimerReset lists which messages reset the election timer.
func TestTimerReset(t *testing.T) {
	// The node is in term 5 with log terms 1, 5, and 4 ticks into its timeout.
	for name, tc := range map[string]struct {
		msg   Message
		reset bool
	}{
		"granted vote":                 {VoteRequest{Term: 5, LastLogIndex: 2, LastLogTerm: 5}, true},
		"granted vote in a new term":   {VoteRequest{Term: 6, LastLogIndex: 2, LastLogTerm: 5}, true},
		"refused vote":                 {VoteRequest{Term: 5, LastLogIndex: 1, LastLogTerm: 1}, false},
		"refused vote in a new term":   {VoteRequest{Term: 6, LastLogIndex: 1, LastLogTerm: 1}, false},
		"stale vote request":           {VoteRequest{Term: 4, LastLogIndex: 9, LastLogTerm: 4}, false},
		"granted PreVote":              {PreVoteRequest{Term: 6, LastLogIndex: 2, LastLogTerm: 5}, false},
		"refused PreVote":              {PreVoteRequest{Term: 6}, false},
		"heartbeat":                    {AppendRequest{Term: 5, PrevLogIndex: 2, PrevLogTerm: 5}, true},
		"log mismatch, current leader": {AppendRequest{Term: 5, PrevLogIndex: 9, PrevLogTerm: 5}, true},
		"stale append":                 {AppendRequest{Term: 4}, false},
		"snapshot":                     {SnapshotRequest{Term: 5, LastIncludedIndex: 9, LastIncludedTerm: 5}, true},
		"stale snapshot":               {SnapshotRequest{Term: 4, LastIncludedIndex: 9, LastIncludedTerm: 4}, false},
		"higher term in a response":    {VoteResponse{Term: 7}, false},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := testConfig(1, 3)
			cfg.Rand = &scriptedRand{next: []int{3, 7}}
			n := newNode(t, cfg, restoredLog(5, 1, 5))
			n.ticks(4)
			n.Step(Recv{From: 2, Msg: tc.msg})
			wantElapsed, wantTimeout := 4, testElectionMin+3
			if tc.reset {
				wantElapsed, wantTimeout = 0, testElectionMin+7 // drawn again
			}
			equal(t, "elapsed", n.electionElapsed, wantElapsed)
			equal(t, "timeout", n.electionTimeout, wantTimeout)
		})
	}
}

func TestTimeoutIsRandomInRange(t *testing.T) {
	for _, tc := range []struct{ random, ticks int }{{0, testElectionMin}, {10, testElectionMax}} {
		cfg := testConfig(1, 3)
		cfg.Rand = &scriptedRand{next: []int{tc.random}}
		n := newNode(t, cfg, Restored{})
		n.ticks(tc.ticks - 1)
		equal(t, "role one tick early", n.Status().Role, Follower)
		n.ticks(1)
		equal(t, "role", n.Status().Role, PreCandidate)
	}
}

func TestDuplicateVotesCountOnce(t *testing.T) {
	n := newNode(t, testConfig(1, 5), Restored{})
	n.tickUntilRole(PreCandidate)
	for range 5 {
		n.tell(2, PreVoteResponse{Seq: n.lastSeq, Term: 1, Granted: true})
	}
	equal(t, "role after one PreVote, five times", n.Status().Role, PreCandidate)
	n.tell(3, PreVoteResponse{Seq: n.lastSeq, Term: 1, Granted: true})
	equal(t, "role", n.Status().Role, Candidate)
	for range 5 {
		n.tell(2, VoteResponse{Term: 1, Granted: true})
	}
	equal(t, "role after one vote, five times", n.Status().Role, Candidate)
	n.tell(3, VoteResponse{Term: 1, Granted: true})
	equal(t, "role", n.Status().Role, Leader)
}

func TestDelayedVoteReplies(t *testing.T) {
	t.Run("vote of an earlier term", func(t *testing.T) {
		n := newNode(t, testConfig(1, 3), Restored{})
		n.campaign()
		n.campaign()
		equal(t, "term", n.Status().Meta.Term, uint64(2))
		n.tell(2, VoteResponse{Term: 1, Granted: true})
		equal(t, "role", n.Status().Role, Candidate)
	})
	t.Run("vote after the candidate gave up", func(t *testing.T) {
		n := newNode(t, testConfig(1, 3), Restored{})
		n.campaign()
		n.ask(3, AppendRequest{Term: 1})
		n.tell(2, VoteResponse{Term: 1, Granted: true})
		equal(t, "role", n.Status().Role, Follower)
	})
	t.Run("PreVote grant of an earlier round", func(t *testing.T) {
		// Term and role fit, but the peer answered before it heard the leader.
		n := newNode(t, testConfig(1, 3), Restored{Meta: Meta{Term: 1}})
		old := sent[PreVoteRequest](n.tickUntilRole(PreCandidate))[2][0]
		n.ask(3, AppendRequest{Term: 1})
		n.tickUntilRole(PreCandidate)
		n.tell(2, PreVoteResponse{Seq: old.Seq, Term: 2, Granted: true})
		equal(t, "role", n.Status().Role, PreCandidate)
	})
	t.Run("granted PreVote has no real term", func(t *testing.T) {
		n := newNode(t, testConfig(1, 3), Restored{Meta: Meta{Term: 1}})
		n.tell(2, PreVoteResponse{Term: 9, Granted: true})
		equal(t, "meta", n.Status().Meta, Meta{Term: 1})
	})
}

func TestSplitVote(t *testing.T) {
	n := newNode(t, testConfig(1, 3), Restored{})
	n.campaign()
	n.tell(2, VoteResponse{Term: 1})
	n.tell(3, VoteResponse{Term: 1})
	equal(t, "role", n.Status().Role, Candidate)
	// The next attempt starts with a PreVote again, in the same term.
	n.tickUntilRole(PreCandidate)
	equal(t, "meta", n.Status().Meta, Meta{Term: 1, VotedFor: 1})
	n.lead()
	equal(t, "meta", n.Status().Meta, Meta{Term: 2, VotedFor: 1})
}

// TestStaleCandidate: a candidate that cannot win raises the term, but gets no
// vote and does not delay the others.
func TestStaleCandidate(t *testing.T) {
	n := newNode(t, testConfig(1, 3), restoredLog(2, 1, 2))
	for term := uint64(3); term < 3+testElectionMin-1; term++ {
		n.Step(Tick{})
		reply, _ := n.ask(2, VoteRequest{Term: term, LastLogIndex: 1, LastLogTerm: 1})
		equal(t, "vote", reply.(VoteResponse).Granted, false)
	}
	n.Step(Tick{})
	equal(t, "role", n.Status().Role, PreCandidate)
}

func TestHigherTerm(t *testing.T) {
	msgs := map[string]struct {
		msg    Message
		leader NodeID
		stays  bool
	}{
		"PreVoteRequest":           {msg: PreVoteRequest{Term: 9, LastLogIndex: 99, LastLogTerm: 9}, stays: true},
		"PreVoteResponse, granted": {msg: PreVoteResponse{Term: 9, Granted: true}, stays: true},
		"PreVoteResponse, refused": {msg: PreVoteResponse{Term: 9}},
		"VoteRequest, old log":     {msg: VoteRequest{Term: 9}},
		"VoteResponse":             {msg: VoteResponse{Term: 9}},
		"AppendRequest":            {msg: AppendRequest{Term: 9}, leader: 2},
		"AppendResponse":           {msg: AppendResponse{Term: 9}},
		"SnapshotRequest, old":     {msg: SnapshotRequest{Term: 9}, leader: 2},
		"SnapshotResponse":         {msg: SnapshotResponse{Term: 9}},
	}
	roles := map[Role]func(*tn){
		Follower:     func(n *tn) {},
		PreCandidate: func(n *tn) { n.tickUntilRole(PreCandidate) },
		Candidate:    func(n *tn) { n.campaign() },
		Leader:       func(n *tn) { n.lead() },
	}
	for name, tc := range msgs {
		for role, enter := range roles {
			t.Run(name+"/"+role.String(), func(t *testing.T) {
				n := newNode(t, testConfig(1, 3), restoredLog(3, 1, 3))
				enter(n)
				before := n.Status()
				fx := n.Step(Recv{From: 2, Msg: tc.msg})
				after := n.Status()
				if tc.stays {
					equal(t, "status", after, before)
					return
				}
				equal(t, "role", after.Role, Follower)
				equal(t, "meta", after.Meta, Meta{Term: 9})
				equal(t, "meta effect", fx.Meta, &Meta{Term: 9})
				equal(t, "role change", *fx.RoleChange, RoleChange{Role: Follower, Term: 9, Leader: tc.leader})
			})
		}
	}
}

func TestStaleRequestsAreAnsweredWithTheCurrentTerm(t *testing.T) {
	n := newNode(t, testConfig(1, 3), restoredLog(5, 1, 5))
	for _, tc := range []struct{ req, want Message }{
		{PreVoteRequest{Seq: 1, Term: 4, LastLogIndex: 9, LastLogTerm: 4}, PreVoteResponse{Seq: 1, Term: 5}},
		{VoteRequest{Seq: 2, Term: 4, LastLogIndex: 9, LastLogTerm: 4}, VoteResponse{Seq: 2, Term: 5}},
		{
			AppendRequest{Seq: 3, Term: 4, PrevLogIndex: 1, PrevLogTerm: 1, Entries: ents(2, 4), LeaderCommit: 2, ReadRound: 6},
			AppendResponse{Seq: 3, Term: 5, RequestTerm: 4, PrevLogIndex: 1, EntryCount: 1, ReadRound: 6},
		},
		{SnapshotRequest{Seq: 4, Term: 4, LastIncludedIndex: 9, LastIncludedTerm: 4}, SnapshotResponse{Seq: 4, Term: 5, RequestTerm: 4, LastIncludedIndex: 9}},
	} {
		before := n.Status()
		reply, _ := n.ask(2, tc.req)
		equal(t, "reply", reply, tc.want)
		equal(t, "status", n.Status(), before)
	}
}

func TestCandidateFollowsLeaderOfItsTerm(t *testing.T) {
	for _, enter := range []func(*tn){
		func(n *tn) { n.tickUntilRole(PreCandidate) },
		func(n *tn) { n.campaign() },
	} {
		n := newNode(t, testConfig(1, 3), restoredLog(3, 1))
		enter(n)
		term := n.Status().Meta.Term
		_, fx := n.ask(2, AppendRequest{Term: term})
		equal(t, "role change", *fx.RoleChange, RoleChange{Role: Follower, Term: term, Leader: 2})
	}
}

// TestPreCandidateGrantsVote: a pre-candidate has not voted, so it may still.
func TestPreCandidateGrantsVote(t *testing.T) {
	n := newNode(t, testConfig(1, 3), restoredLog(3, 1))
	n.tickUntilRole(PreCandidate)
	reply, _ := n.ask(2, VoteRequest{Term: 3, LastLogIndex: 1, LastLogTerm: 1})
	equal(t, "reply", reply, VoteResponse{Term: 3, Granted: true})
	equal(t, "role", n.Status().Role, Follower)
}

func TestTwoLeadersInOneTermIsFatal(t *testing.T) {
	n := newNode(t, testConfig(1, 3), Restored{})
	n.lead()
	mustAssert(t, func() { n.Step(Recv{From: 2, Msg: AppendRequest{Term: 1}}) })
	f := newNode(t, testConfig(1, 3), Restored{})
	f.ask(2, AppendRequest{Term: 1})
	mustAssert(t, func() { f.Step(Recv{From: 3, Msg: AppendRequest{Term: 1}}) })
}

func TestCheckQuorum(t *testing.T) {
	contact := func(n *tn, from NodeID) {
		n.tell(from, AppendResponse{Term: n.Status().Meta.Term, RequestTerm: n.Status().Meta.Term})
	}

	t.Run("silent peers", func(t *testing.T) {
		n := newNode(t, testConfig(1, 5), Restored{})
		n.lead()
		n.ticks(testElectionMax - 1)
		equal(t, "role within the window", n.Status().Role, Leader)
		fx := n.Step(Tick{})
		equal(t, "role after the window", n.Status().Role, Follower)
		equal(t, "role change", *fx.RoleChange, RoleChange{Role: Follower, Term: 1})
		if fx.Meta != nil {
			t.Fatal("stepping down must keep the term and the vote")
		}
		// It keeps its vote for itself, so nobody else can win the same term.
		reply, _ := n.ask(2, VoteRequest{Term: 1, LastLogIndex: 99, LastLogTerm: 1})
		equal(t, "vote", reply.(VoteResponse).Granted, false)
	})
	t.Run("a majority is enough", func(t *testing.T) {
		n := newNode(t, testConfig(1, 5), Restored{})
		n.lead()
		for range 5 * testElectionMax {
			n.Step(Tick{})
			contact(n, 2)
			contact(n, 3)
		}
		equal(t, "role", n.Status().Role, Leader)
	})
	t.Run("one peer of four is not", func(t *testing.T) {
		n := newNode(t, testConfig(1, 5), Restored{})
		n.lead()
		for range testElectionMax {
			n.Step(Tick{})
			contact(n, 2)
			n.tell(3, AppendResponse{Term: 0, RequestTerm: 0}) // an old term is no contact
		}
		equal(t, "role", n.Status().Role, Follower)
	})
}

func TestTimerIsPausedWhileLeading(t *testing.T) {
	cfg := testConfig(1, 3)
	cfg.Rand = &scriptedRand{next: []int{0, 0, 5}} // the last is for the election
	n := newNode(t, cfg, Restored{})
	n.campaign()
	n.ticks(4)
	n.tell(2, VoteResponse{Term: 1, Granted: true})
	n.ticks(8)
	n.tell(2, VoteResponse{Term: 2})
	equal(t, "elapsed", n.electionElapsed, 4)
	equal(t, "timeout", n.electionTimeout, testElectionMin+5)
}

func TestHeartbeatInterval(t *testing.T) {
	n := newNode(t, testConfig(1, 3), Restored{})
	n.lead()
	for i := 1; i <= 6; i++ {
		want := 0
		if i%testHeartbeat == 0 {
			want = 1
		}
		hb := sent[AppendRequest](n.Step(Tick{}))
		if len(hb[2]) != want || len(hb[3]) != want {
			t.Fatalf("tick %d: got %d and %d heartbeats, want %d", i, len(hb[2]), len(hb[3]), want)
		}
	}
}

func TestUnknownSenderIsFatal(t *testing.T) {
	n := newNode(t, testConfig(1, 3), Restored{})
	mustAssert(t, func() { n.Step(Recv{From: 4, Msg: AppendRequest{Term: 1}}) })
}

// TestOneWayLinks cuts one direction only. Heartbeats alone would keep such a
// cluster without a usable leader.
func TestOneWayLinks(t *testing.T) {
	type link struct{ from, to NodeID }
	// run ticks all nodes in lockstep and delivers every message at once, except
	// over a cut link.
	run := func(nodes []*tn, ticks int, cut func(link) bool) {
		type packet struct {
			from NodeID
			s    Send
		}
		for range ticks {
			var queue []packet
			take := func(n *tn, fx Effects) {
				for _, s := range fx.Send {
					queue = append(queue, packet{n.cfg.ID, s})
				}
			}
			for _, n := range nodes {
				take(n, n.Step(Tick{}))
			}
			for ; len(queue) > 0; queue = queue[1:] {
				p := queue[0]
				if cut(link{p.from, p.s.To}) {
					if p.s.Msg.IsRequest() {
						nodes[p.from-1].Step(SendFailed{To: p.s.To, Seq: p.s.Msg.Sequence()})
					} else {
						nodes[p.s.To-1].Step(SendFailed{To: p.from, Seq: p.s.Msg.Sequence()})
					}
					continue
				}
				n := nodes[p.s.To-1]
				take(n, n.Step(Recv{From: p.from, Call: uint64(p.from), Msg: p.s.Msg}))
				take(n, n.persist())
			}
		}
	}
	setup := func(t *testing.T) []*tn {
		var nodes []*tn
		for id := NodeID(1); id <= 3; id++ {
			cfg := testConfig(id, 3)
			cfg.Rand = &scriptedRand{next: slices.Repeat([]int{3 * int(id-1)}, 1000)}
			nodes = append(nodes, newNode(t, cfg, Restored{}))
		}
		run(nodes, 2*testElectionMax, func(link) bool { return false })
		equal(t, "role of node 1", nodes[0].Status().Role, Leader)
		return nodes
	}
	t.Run("a follower that hears nobody disturbs nobody", func(t *testing.T) {
		nodes := setup(t)
		run(nodes, 10*testElectionMax, func(l link) bool { return l.to == 3 })
		for _, n := range nodes {
			equal(t, "meta term", n.Status().Meta.Term, uint64(1))
		}
		equal(t, "role of node 1", nodes[0].Status().Role, Leader)
	})
	t.Run("a leader that hears nobody is replaced", func(t *testing.T) {
		nodes := setup(t)
		run(nodes, 10*testElectionMax, func(l link) bool { return l.to == 1 })
		if nodes[0].Status().Role == Leader || nodes[1].Status().Role != Leader {
			t.Fatalf("roles: %v, %v", nodes[0].Status().Role, nodes[1].Status().Role)
		}
	})
}
