package sim

import (
	"fmt"
	"strings"
	"testing"

	"github.com/jainam0210/PanchDB/internal/node"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/vfs"
)

// Fixtures describe prehistories, not implementation internals. Seed them
// through the durable interfaces and reopen exactly as after a restart.
func history(t *testing.T, term uint64, logs ...[]raft.Entry) *cluster {
	t.Helper()
	c := newCluster(73, len(logs), func(fs vfs.CrashFS, cfg raft.Config, opts node.StorageOptions) (backend, error) {
		if opts.Init == node.InitNew {
			st, err := node.OpenStorage(fs, opts)
			if err != nil {
				return nil, err
			}
			if err = st.Meta.Save(raft.Meta{Term: term}); err != nil {
				return nil, err
			}
			if log := logs[cfg.ID-1]; len(log) > 0 {
				if err = st.Log.Append(log); err != nil {
					return nil, err
				}
			}
			if err = st.Close(); err != nil {
				return nil, err
			}
			opts.Init = node.InitNever
		}
		cfg.MaxBatchEntries = 1
		return boot(fs, cfg, opts)
	})
	track(t, c)
	require(t, c.until(0, nil))
	return c
}
func campaign(candidate id, from id, msg raft.Message) bool {
	switch msg.(type) {
	case raft.PreVoteRequest, raft.VoteRequest:
		return from == candidate
	}
	return true
}
func electOnly(candidate id) func(id, id, raft.Message) []int {
	return func(from, _ id, msg raft.Message) []int {
		if campaign(candidate, from, msg) {
			return []int{1}
		}
		return nil
	}
}
func act(t *testing.T, c *cluster, name string, run func() error) {
	t.Helper()
	c.after(0, name, run)
	require(t, c.until(c.now, nil))
}

// Deliver a scripted peer request and inspect the real reply. Consume the
// reply here because the sender is a fixture, not a participating candidate.
func probe(t *testing.T, c *cluster, from, to id, msg raft.Message) raft.Message {
	t.Helper()
	old := c.route
	defer func() { c.route = old }()
	var reply raft.Message
	c.route = func(src, dst id, m raft.Message) []int {
		if src == to && dst == from && !m.IsRequest() && m.Sequence() == msg.Sequence() {
			reply = m
			return nil
		}
		if old != nil {
			return old(src, dst, m)
		}
		return []int{1}
	}
	act(t, c, fmt.Sprintf("probe %d->%d %T", from, to, msg), func() error {
		c.token++
		c.calls[c.token] = &rpc{origin: c.node(from), run: c.node(from).run, to: to, seq: msg.Sequence()}
		return c.step(c.node(to), raft.Recv{From: from, Call: c.token, Msg: msg})
	})
	if reply == nil {
		t.Fatal("missing probe reply")
	}
	return reply
}

// Figure 7 (a–f), Ongaro and Ousterhout, https://raft.github.io/raft.pdf.
// A new term-8 no-op supplies a real conflict even for excess suffixes.
func TestFigure7(t *testing.T) {
	leader := entries(1, 1, 1, 4, 4, 5, 5, 6, 6, 6)
	for i, other := range [][]raft.Entry{
		leader[:9], leader[:4], entries(1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 6),
		entries(1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 7, 7), entries(1, 1, 1, 4, 4, 4, 4), entries(1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3),
	} {
		t.Run(string(rune('a'+i)), func(t *testing.T) {
			c := history(t, 7, leader, other, leader)
			c.route = electOnly(1)
			require(t, c.until(2000, c.converged))
			if c.leader().id != 1 || !prefix(leader, c.node(2).state.log) || c.node(2).state.LastTerm != 8 {
				t.Fatal("wrong repaired follower log")
			}
		})
	}
}

// Figure 8(c) starts with S1 back, S5 down. Split batches let S3
// acknowledge index 2 without receiving the term-4 no-op at index 3.
func TestFigure8(t *testing.T) {
	for _, branch := range []string{"d", "e"} {
		t.Run(branch, func(t *testing.T) {
			c := history(t, 3, entries(1, 2), entries(1, 2), entries(1), entries(1), entries(1, 3))
			act(t, c, "S5 down", func() error { c.stop(c.node(5)); return nil })
			c.route = func(from, to id, msg raft.Message) []int {
				if !campaign(1, from, msg) {
					return nil
				}
				if a, ok := msg.(raft.AppendRequest); ok && a.PrevLogIndex+uint64(len(a.Entries)) > 2 && a.PrevLogIndex <= c.node(to).state.LastIndex {
					return nil
				}
				return []int{1}
			}
			s1 := c.node(1)
			require(t, c.until(1500, func() bool {
				// S2 may have index 2 without having answered a probe.
				// Require two real peer acknowledgements including S3.
				matched := 0
				var s3 bool
				for _, p := range s1.state.Peers {
					if p.MatchIndex >= 2 {
						matched++
						s3 = s3 || p.ID == 3
					}
				}
				return s3 && matched >= 2
			}))
			copies := 0
			for _, m := range c.nodes {
				if m.live == nil {
					continue
				}
				if contains(m.state.log, raft.Entry{Index: 2, Term: 2, Type: raft.EntryNoOp}) {
					copies++
				}
				if m != s1 && m.state.LastTerm == 4 {
					t.Fatal("fixture replicated the term-4 no-op")
				}
			}
			if copies < 3 {
				t.Fatal("old entry did not reach a majority")
			}
			if s1.state.CommitIndex >= 2 || s1.state.Meta.Term != 4 {
				t.Fatal("counted old-term replicas or missed term 4")
			}
			if branch == "d" {
				act(t, c, "S1 down, S5 returns", func() error { c.stop(s1); return c.start(c.node(5), false) })
				c.route = electOnly(5)
				// S5 must learn the new term before asking for votes in term 5.
				probe(t, c, 2, 5, raft.VoteRequest{Term: 4, Seq: 900})
				require(t, c.until(c.now+1500, func() bool { return c.node(5).state.CommitIndex >= 3 }))
				if c.node(3).state.LastIndex >= 2 && c.node(3).state.log[1].Term != 3 {
					require(t, c.until(c.now+500, func() bool { return c.node(3).state.log[1].Term == 3 }))
				}
			} else {
				c.route = electOnly(1)
				require(t, c.until(c.now+1500, func() bool { return s1.state.CommitIndex >= 3 }))
				if s1.state.log[1].Term != 2 {
					t.Fatal("lost indirectly committed entry")
				}
			}
			require(t, c.heal(3000))
			want := uint64(2)
			if branch == "d" {
				want = 3
			}
			if c.node(5).state.log[1].Term != want {
				t.Fatal("incorrect Figure 8 outcome")
			}
		})
	}
}

func TestSplitVote(t *testing.T) {
	c := real(t, 102, 5)
	c.route = func(from, to id, msg raft.Message) []int {
		switch msg.(type) {
		case raft.PreVoteRequest:
			if from > 2 {
				return nil
			}
		case raft.VoteRequest:
			if (from != 1 || to != 3) && (from != 2 || to != 4) {
				return nil
			}
		case raft.VoteResponse:
			return []int{1, 2, 3}
		}
		return []int{1}
	}
	// With PreVote, a node that loses the race learns the new term before it can
	// ask for real votes. So both timeouts must expire at the same moment.
	for _, i := range []id{1, 2} {
		act(t, c, fmt.Sprintf("election timeout %d", i), func() error {
			for m := c.node(i); m.state.Role != raft.PreCandidate; {
				if err := c.step(m, raft.Tick{}); err != nil {
					return err
				}
			}
			return nil
		})
	}
	require(t, c.until(1500, func() bool {
		a, b := c.node(1).state, c.node(2).state
		return a.Role == raft.Candidate && b.Role == raft.Candidate && a.Meta.Term == b.Meta.Term && c.node(3).state.Meta.VotedFor == 1 && c.node(4).state.Meta.VotedFor == 2
	}))
	require(t, c.until(c.now+5, nil))
	if c.leader() != nil {
		t.Fatal("duplicate votes made a majority")
	}
	require(t, c.heal(3000))
}

// Self and one grant in a five-member cluster remain two votes even
// when the same grant is delivered three times. Exercise both rounds.
func TestDuplicateVote(t *testing.T) {
	for _, round := range []string{"pre-vote", "vote"} {
		t.Run(round, func(t *testing.T) {
			c := real(t, 112, 5)
			deliveredBy := 0
			c.route = func(from, to id, msg raft.Message) []int {
				if !campaign(1, from, msg) {
					return nil
				}
				switch v := msg.(type) {
				case raft.PreVoteRequest:
					if round == "pre-vote" && to != 2 {
						return nil
					}
				case raft.VoteRequest:
					if to != 2 {
						return nil
					}
				case raft.PreVoteResponse:
					if round == "pre-vote" && v.Granted {
						deliveredBy = c.now + 3
						return []int{1, 2, 3}
					}
				case raft.VoteResponse:
					if round == "vote" && v.Granted {
						deliveredBy = c.now + 3
						return []int{1, 2, 3}
					}
				}
				return []int{1}
			}
			require(t, c.until(1000, func() bool { return deliveredBy != 0 }))
			require(t, c.until(deliveredBy, nil))
			want := raft.Candidate
			if round == "pre-vote" {
				want = raft.PreCandidate
			}
			if c.node(1).state.Role != want || c.leader() != nil {
				t.Fatalf("one peer's repeated %s grant advanced the election", round)
			}
		})
	}
}

func TestStaleCandidate(t *testing.T) {
	c := history(t, 3, entries(1, 3), entries(1, 2, 2), entries(1, 3))
	// A longer log with an older last term and a shorter log in the
	// same last term are both stale. A fresh candidate must be eligible.
	for _, req := range []raft.VoteRequest{{Term: 4, Seq: 1, LastLogTerm: 2, LastLogIndex: 3}, {Term: 5, Seq: 2, LastLogTerm: 3, LastLogIndex: 1}, {Term: 6, Seq: 3, LastLogTerm: 3, LastLogIndex: 2}} {
		want := req.Seq == 3
		req.Seq *= 2
		pre := raft.PreVoteRequest(req)
		pre.Seq--
		if probe(t, c, 2, 1, pre).(raft.PreVoteResponse).Granted != want {
			t.Fatalf("incorrect pre-vote for request %d", req.Seq)
		}
		if probe(t, c, 2, 1, req).(raft.VoteResponse).Granted != want {
			t.Fatalf("incorrect real vote for request %d", req.Seq)
		}
	}
}
func TestDelayedVoteReplies(t *testing.T) {
	c := real(t, 103, 3)
	pending := false
	c.route = func(from, to id, msg raft.Message) []int {
		if !campaign(1, from, msg) {
			return nil
		}
		if v, ok := msg.(raft.VoteResponse); ok && to == 1 && v.Granted {
			pending = true
			return []int{60}
		}
		return []int{1}
	}
	require(t, c.until(1000, func() bool { return pending }))
	term := c.node(1).state.Meta.Term + 1
	probe(t, c, 3, 1, raft.VoteRequest{Seq: 999, Term: term})
	require(t, c.until(c.now+65, nil))
	if c.leader() != nil || c.node(1).state.Meta.Term != term {
		t.Fatal("late votes elected a stale candidate")
	}
	require(t, c.heal(3000))
}
func TestDelayedAppendFailure(t *testing.T) {
	c := history(t, 2, entries(1, 2), entries(1), entries(1, 2))
	late := 0
	c.route = func(from, _ id, msg raft.Message) []int {
		if !campaign(1, from, msg) {
			return nil
		}
		if a, ok := msg.(raft.AppendResponse); ok && from == 2 && !a.Success && late == 0 {
			late = c.now + 70
			return []int{1, 70}
		}
		return []int{1}
	}
	progress := func() raft.PeerProgress {
		for _, p := range c.node(1).state.Peers {
			if p.ID == 2 {
				return p
			}
		}
		return raft.PeerProgress{}
	}
	require(t, c.until(1500, func() bool { return late > c.now && progress().MatchIndex >= 3 }))
	before := progress()
	require(t, c.until(late, nil))
	if p := progress(); p.NextIndex < before.NextIndex || p.MatchIndex < before.MatchIndex || p.NextIndex <= p.MatchIndex {
		t.Fatal("late failure lowered progress")
	}
}
func TestDelayedShorterAppend(t *testing.T) {
	c := real(t, 104, 3)
	// The one of two entries overlaps the uncommitted part of the log. The one of
	// a single entry repeats only what is committed.
	for _, n := range []int{3, 2, 1} {
		a := raft.AppendRequest{Seq: uint64(n), Term: 2, Entries: entries(2, 2, 2)[:n], LeaderCommit: 1}
		if !probe(t, c, 1, 2, a).(raft.AppendResponse).Success {
			t.Fatal("append rejected")
		}
		if c.node(2).state.LastIndex != 3 {
			t.Fatalf("append of %d entries truncated the matching suffix", n)
		}
	}
	// A heartbeat cannot commit an unverified tail.
	if !probe(t, c, 3, 2, raft.AppendRequest{Term: 3, Seq: 4, PrevLogIndex: 1, PrevLogTerm: 2, LeaderCommit: 3}).(raft.AppendResponse).Success {
		t.Fatal("matching heartbeat rejected")
	}
	if c.node(2).state.CommitIndex != 1 {
		t.Fatal("committed beyond verified prefix")
	}
}
func TestIsolatedLeaderRead(t *testing.T) {
	c := real(t, 105, 3)
	require(t, c.until(1500, c.converged))
	l := c.leader()
	c.isolate(l.id, false)
	submitRead(t, c, l)
	require(t, c.until(c.now+300, nil))
	if c.clients.reads != 0 || l.state.Role == raft.Leader {
		t.Fatal("isolated leader served read or failed CheckQuorum")
	}
	require(t, c.heal(3000))
}
func TestRestartAfterVoting(t *testing.T) {
	c := real(t, 106, 3)
	if !probe(t, c, 1, 2, raft.VoteRequest{Term: 1, Seq: 1}).(raft.VoteResponse).Granted {
		t.Fatal("first vote denied")
	}
	act(t, c, "power loss after vote", func() error { m := c.node(2); c.stop(m); return c.start(m, false) })
	if probe(t, c, 3, 2, raft.VoteRequest{Term: 1, Seq: 1}).(raft.VoteResponse).Granted || c.node(2).state.Meta.VotedFor != 1 {
		t.Fatal("forgot vote")
	}
}
func TestSnapshotDuringPartition(t *testing.T) { snapshotScenario(t, false) }
func TestCrashDuringInstall(t *testing.T)      { snapshotScenario(t, true) }
func snapshotScenario(t *testing.T, crash bool) {
	c := real(t, 107, 3)
	require(t, c.until(1500, c.converged))
	l := c.leader()
	lag := c.node(l.id%3 + 1)
	c.isolate(lag.id, false)
	for range 24 {
		act(t, c, "write while partitioned", func() error { return c.clients.submit(c, l, 2, false) })
		require(t, c.until(c.now+200, func() bool { return c.clients.clients[0].pending == 0 && c.clients.clients[1].pending == 0 }))
	}
	act(t, c, "compact", func() error { return c.snapshot(l) })
	if l.state.prev.Index <= lag.state.LastIndex {
		t.Fatal("fixture did not force snapshot transfer")
	}
	clear(c.blocked)
	if crash {
		lag.fault = func(op vfs.Op) vfs.Fault {
			if op.Kind == vfs.OpRename && strings.HasSuffix(op.NewName, ".snap") {
				return vfs.FaultCrashAfter
			}
			return vfs.FaultNone
		}
		require(t, c.until(c.now+2000, func() bool { return lag.live == nil }))
	}
	require(t, c.heal(3000))
	if lag.state.SnapshotIndex == 0 {
		t.Fatal("no snapshot installed")
	}
}
func TestOneWayLinkFailure(t *testing.T) {
	c := real(t, 108, 3)
	require(t, c.until(1500, c.converged))
	old := c.leader()
	c.isolate(old.id, true)
	require(t, c.until(c.now+1500, func() bool { return c.leader() != nil && c.leader() != old && old.state.Role != raft.Leader }))
	require(t, c.heal(3000))
}

// Measure a real, fault-free trajectory, then replay from the same seed at
// each call. Stop driving the old process immediately after the cut. Include
// recovery itself, since the in-memory WAL index must also be rebuilt safely.
func TestPowerLossAtEveryCall(t *testing.T) {
	const seed = 109
	run := func(t *testing.T, cut int) int {
		c := newCluster(seed, 1, boot)
		track(t, c)
		m := c.node(1)
		calls := 0
		var reference []vfs.Op
		m.fault = func(op vfs.Op) vfs.Fault {
			if cut == 0 {
				reference = append(reference, op)
			}
			calls++
			if calls == cut {
				return vfs.FaultCrashDuring
			}
			return vfs.FaultNone
		}
		require(t, c.until(0, nil))
		if m.live != nil {
			require(t, c.until(1000, func() bool { return m.live == nil || c.converged() }))
		}
		for range 16 {
			if m.live == nil {
				break
			}
			act(t, c, "submit before snapshot", func() error { return c.clients.submit(c, m, 2, false) })
		}
		if m.live != nil {
			act(t, c, "save and compact", func() error { return c.snapshot(m) })
		}
		if m.live != nil {
			act(t, c, "restart after snapshot", func() error { c.stop(m); return c.start(m, false) })
		}
		if cut == 0 {
			require(t, checkCompaction(reference))
			if m.live == nil || len(c.clients.acks) == 0 || m.state.SnapshotIndex == 0 {
				t.Fatal("incomplete reference run")
			}
		} else if m.live != nil || calls != cut {
			t.Fatalf("cut %d missed after %d calls", cut, calls)
		}
		m.fault = nil
		require(t, c.heal(1500))
		return calls
	}
	total := run(t, 0)
	for i := 1; i <= total; i++ {
		t.Run(fmt.Sprint(i), func(t *testing.T) { run(t, i) })
	}
}

// The old replies can still arrive at an isolated leader. A read queued
// after their requests were sent has no quorum evidence from them.
func TestReadNeedsFreshRound(t *testing.T) {
	for _, priorRead := range []bool{false, true} {
		t.Run(fmt.Sprintf("prior-read=%t", priorRead), func(t *testing.T) {
			c := real(t, 110, 3)
			require(t, c.until(1500, c.converged))
			l := c.leader()
			previous := false
			c.route = func(_, to id, msg raft.Message) []int {
				if a, ok := msg.(raft.AppendResponse); ok && to == l.id {
					if !priorRead || a.ReadRound != 0 {
						previous = true
					}
					return []int{30}
				}
				return []int{1}
			}
			// Also test a tagged heartbeat for a real prior read. Its replies
			// must confirm that read alone, even if the next read is waiting.
			if priorRead {
				submitRead(t, c, l)
			}
			require(t, c.until(c.now+50, func() bool { return previous }))
			c.route = func(from, _ id, msg raft.Message) []int {
				if from == l.id && msg.IsRequest() {
					return nil
				}
				return []int{1}
			}
			submitRead(t, c, l)
			expected := 0
			if priorRead {
				expected = 1
			}
			require(t, c.until(c.now+40, nil))
			if c.clients.reads != expected || c.clients.clients[expected].read == 0 {
				t.Fatal("already-sent round failed to confirm exactly the earlier reads")
			}
			c.route = nil
			require(t, c.until(c.now+150, func() bool { return c.clients.reads == expected+1 }))
		})
	}
}

// A request of an earlier term can reach a peer after the same node has won a
// later term. The peer refuses it with the current term and echoes a read round
// of the old one. That refusal is no evidence that anyone follows the leader now,
// so it must not confirm a read (SPEC section 5.4).
func TestOldTermReplies(t *testing.T) {
	c := real(t, 119, 3)
	require(t, c.until(1500, c.converged))
	l := c.leader()
	peer, other := c.node(l.id%3+1), c.node((l.id+1)%3+1)
	var held raft.Message
	c.route = func(from, to id, msg raft.Message) []int {
		if a, ok := msg.(raft.AppendRequest); ok && from == l.id && to == peer.id && a.ReadRound >= 3 && held == nil {
			held = a
			return nil // lost for now
		}
		return []int{1}
	}
	for i := range 4 {
		submitRead(t, c, l)
		require(t, c.until(c.now+100, func() bool { return c.clients.reads == i+1 }))
	}
	if held == nil {
		t.Fatal("no request of a late round to hold back")
	}
	// Depose the leader with a later term and let it win again.
	old := l.state.Meta.Term
	probe(t, c, other.id, l.id, raft.VoteRequest{Term: old + 1, Seq: 900})
	if l.state.Role == raft.Leader {
		t.Fatal("still leader")
	}
	c.route = electOnly(l.id)
	require(t, c.until(c.now+2500, func() bool { return c.leader() == l && c.converged() }))

	// Nothing that it sends now arrives. Only the old request does.
	refused := false
	c.route = func(from, _ id, msg raft.Message) []int {
		if from == l.id && msg.IsRequest() {
			return nil
		}
		if a, ok := msg.(raft.AppendResponse); ok && a.RequestTerm == old && a.Term == l.state.Meta.Term {
			refused = true
		}
		return []int{1}
	}
	submitRead(t, c, l)
	act(t, c, "late request of the earlier term", func() error {
		c.token++
		c.calls[c.token] = &rpc{origin: l, run: l.run, to: peer.id, seq: held.Sequence()}
		return c.step(peer, raft.Recv{From: l.id, Call: c.token, Msg: held})
	})
	require(t, c.until(c.now+400, nil))
	if !refused {
		t.Fatal("the peer did not refuse the old request with the current term")
	}
	if c.clients.reads != 4 {
		t.Fatal("a refusal of an earlier term confirmed a read")
	}
	if l.state.Role == raft.Leader {
		t.Fatal("isolated leader did not step down")
	}
	require(t, c.heal(3000))
}

func TestReadWaitsForNoOp(t *testing.T) {
	c := real(t, 111, 3)
	c.route = func(from, _ id, msg raft.Message) []int {
		if !campaign(1, from, msg) {
			return nil
		}
		if a, ok := msg.(raft.AppendRequest); ok && len(a.Entries) > 0 {
			return nil
		}
		return []int{1}
	}
	require(t, c.until(1500, func() bool { return c.leader() != nil }))
	l := c.leader()
	submitRead(t, c, l)
	require(t, c.until(c.now+60, nil))
	if c.clients.reads != 0 || l.state.CommitIndex != 0 {
		t.Fatal("premature read or unexpected no-op commit")
	}
	c.route = electOnly(1)
	require(t, c.until(c.now+500, func() bool { return c.clients.reads == 1 }))
}
func submitRead(t *testing.T, c *cluster, l *member) {
	t.Helper()
	act(t, c, "read", func() error {
		c.clients.next++
		c.clients.clients = append(c.clients.clients, &client{node: l, read: c.clients.next})
		return c.step(l, raft.Read{ID: c.clients.next})
	})
}
