package raft

import "testing"

// TestFigure7 is the figure of the paper: a leader for term 8 meets followers
// with missing, extra, or both kinds of entries.
func TestFigure7(t *testing.T) {
	leaderLog := []uint64{1, 1, 1, 4, 4, 5, 5, 6, 6, 6}
	for name, terms := range map[string][]uint64{
		"a": {1, 1, 1, 4, 4, 5, 5, 6, 6},
		"b": {1, 1, 1, 4},
		"c": {1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 6},
		"d": {1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 7, 7},
		"e": {1, 1, 1, 4, 4, 4, 4},
		"f": {1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3},
	} {
		t.Run(name, func(t *testing.T) {
			l, fx := newLeader(t, 3, 8, leaderLog...)
			f := newNode(t, testConfig(2, 3), restoredLog(7, terms...))
			rejected := exchange(l, f, fx)
			equal(t, "log", f.log, l.log)
			equal(t, "match", l.progress(2).MatchIndex, uint64(11))
			// One rejection per differing term, not one per entry.
			if rejected > 2 {
				t.Fatalf("%d rejections", rejected)
			}
		})
	}
}

// TestFigure8 is the figure of the paper: an entry of an earlier term is on a
// majority, and must still not count as committed.
func TestFigure8(t *testing.T) {
	// S1 led term 2 and put index 2 on S2. S5 led term 3 and has another entry
	// there. Now S1 leads term 4, and copies its index 2 to S3.
	setup := func(t *testing.T) (s1, s2, s3, s5 *tn, noOp map[NodeID]AppendRequest) {
		cfg := testConfig(1, 5)
		cfg.MaxBatchEntries = 1
		s1 = newNode(t, cfg, restoredLog(3, 1, 2))
		s2 = newNode(t, testConfig(2, 5), restoredLog(3, 1, 2))
		s3 = newNode(t, testConfig(3, 5), restoredLog(3, 1))
		s5 = newNode(t, testConfig(5, 5), restoredLog(3, 1, 3))
		noOp = map[NodeID]AppendRequest{}

		heartbeat := sent[AppendRequest](s1.lead())
		first := s1.persist()
		reply, _ := s2.ask(1, heartbeat[2][0]) // confirms index 2
		s1.tell(2, reply)
		noOp[2] = s1.data(first, 2)

		reply, _ = s3.ask(1, s1.data(first, 3)) // too short
		old := s1.data(s1.tell(3, reply), 3)
		equal(t, "entry copied to S3", old.Entries, ents(2, 2))
		reply, _ = s3.ask(1, old)
		noOp[3] = s1.data(s1.tell(3, reply), 3)

		equal(t, "match of S2", s1.progress(2).MatchIndex, uint64(2))
		equal(t, "match of S3", s1.progress(3).MatchIndex, uint64(2))
		equal(t, "commit index of S1", s1.Status().CommitIndex, uint64(0))
		return s1, s2, s3, s5, noOp
	}

	t.Run("d: the entry is overwritten", func(t *testing.T) {
		_, s2, s3, s5, _ := setup(t)
		s5.meta.Term = 4 // it has heard of term 4
		for _, s := range s5.campaign().Send {
			if voter := map[NodeID]*tn{2: s2, 3: s3}[s.To]; voter != nil {
				reply, _ := voter.ask(5, s.Msg)
				s5.tell(s.To, reply)
			}
		}
		equal(t, "role of S5", s5.Status().Role, Leader)
		exchange(s5, s2, s5.persist())
		equal(t, "log of S2", s2.logTerms(), []uint64{1, 3, 5})
	})
	t.Run("e: an entry of term 4 commits both", func(t *testing.T) {
		s1, s2, s3, s5, noOp := setup(t)
		reply, _ := s2.ask(1, noOp[2])
		s1.tell(2, reply)
		equal(t, "commit index with two of five", s1.Status().CommitIndex, uint64(0))
		reply, _ = s3.ask(1, noOp[3])
		equal(t, "commit", s1.tell(3, reply).Commit, uint64(3))

		s5.meta.Term = 4
		for _, s := range s5.campaign().Send {
			if voter := map[NodeID]*tn{2: s2, 3: s3}[s.To]; voter != nil {
				reply, _ := voter.ask(5, s.Msg)
				equal(t, "vote for S5", reply.(VoteResponse).Granted, false)
			}
		}
	})
}
