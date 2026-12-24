package raft

import "testing"

// confirm makes a peer acknowledge the leader's log through index.
func (n *tn) confirm(from NodeID, index uint64) Effects {
	return n.tell(from, AppendResponse{Term: n.Status().Meta.Term, RequestTerm: n.Status().Meta.Term, Success: true, PrevLogIndex: index})
}

func TestCommitNeedsAMajority(t *testing.T) {
	n, _ := newLeader(t, 5, 1)
	n.propose(2, 1) // the log ends at 3
	for _, step := range []struct {
		from          NodeID
		index, commit uint64
	}{
		{2, 3, 0}, // two of five
		{2, 3, 0}, // the same peer again
		{3, 1, 1},
		{4, 2, 2},
		{4, 3, 3},
		{5, 3, 0}, // no change
	} {
		equal(t, "commit effect", n.confirm(step.from, step.index).Commit, step.commit)
	}
}

func TestCommitOnlyInTheCurrentTerm(t *testing.T) {
	n, _ := newLeader(t, 3, 5, 1, 2, 2) // the no-op is 4
	equal(t, "commit of older entries", n.confirm(2, 3).Commit, uint64(0))
	equal(t, "commit with the no-op", n.confirm(2, 4).Commit, uint64(4))
}

func TestLeaderCountsItselfOnlyAfterItsSync(t *testing.T) {
	n, _ := newLeader(t, 3, 1)
	n.confirm(2, 1)
	n.Step(Propose{ID: 1})
	// The peer cannot have index 2 yet, but even if it had, one copy that is
	// synced is no majority.
	equal(t, "commit before the sync", n.confirm(2, 2).Commit, uint64(0))
	equal(t, "commit after the sync", n.persist().Commit, uint64(2))
}

func TestFollowersCanCommitWithoutTheSlowPeer(t *testing.T) {
	n, fx := newLeader(t, 3, 1)
	n.Step(SendFailed{To: 3, Seq: n.data(fx, 3).Seq})
	equal(t, "commit", n.tell(2, ackOf(n.data(fx, 2))).Commit, uint64(1))
	// The follower learns it from the next heartbeat.
	n.Step(Tick{})
	equal(t, "commit in the heartbeat", sent[AppendRequest](n.Step(Tick{}))[2][0].LeaderCommit, uint64(1))
}

func TestSingleNodeCommits(t *testing.T) {
	n := newNode(t, testConfig(1, 1), restoredLog(1, 1, 1))
	fx := n.tickUntilRole(Leader)
	equal(t, "append", fx.Append, []Entry{{Index: 3, Term: 2, Type: EntryNoOp}})
	equal(t, "commit before the sync", fx.Commit, uint64(0))
	equal(t, "commit after the sync", n.persist().Commit, uint64(3))
}

// TestRestartExposesNothing: entries after the snapshot may be uncommitted.
func TestRestartExposesNothing(t *testing.T) {
	n := newNode(t, testConfig(1, 3), restoredLog(2, 1, 2, 2))
	equal(t, "commit index", n.Status().CommitIndex, uint64(0))
	equal(t, "commit effect", n.Step(Tick{}).Commit, uint64(0))
	_, fx := n.ask(2, AppendRequest{Term: 2, PrevLogIndex: 3, PrevLogTerm: 2, LeaderCommit: 2})
	equal(t, "commit effect", fx.Commit, uint64(2))
}
