package sim

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/node"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/snapshot"
	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/internal/wal"
	"github.com/jainam0210/PanchDB/tests/linear"
)

func entries(terms ...uint64) []raft.Entry {
	var log []raft.Entry
	for i, t := range terms {
		log = append(log, raft.Entry{Index: uint64(i + 1), Term: t, Type: raft.EntryNoOp})
	}
	return log
}
func observation(n id, role raft.Role, term, commit, applied uint64, terms ...uint64) view {
	return view{Status: raft.Status{ID: n, Role: role, Meta: raft.Meta{Term: term}, CommitIndex: commit, LastIndex: uint64(len(terms))}, run: 1, log: entries(terms...), applied: applied}
}

func TestInvariants(t *testing.T) {
	l := observation(1, raft.Leader, 2, 0, 0, 1, 2)
	f := observation(2, raft.Follower, 2, 2, 2, 1, 2)
	low := l
	low.Peers = []raft.PeerProgress{{ID: 2, MatchIndex: 1, NextIndex: 2}, {ID: 3, MatchIndex: 2, NextIndex: 2}}
	for _, tc := range []struct {
		rule          string
		first, second view
		acks          []ack
	}{
		{"election safety", l, observation(2, raft.Leader, 2, 0, 0, 1, 2), nil},
		{"leader append-only", l, observation(1, raft.Leader, 2, 0, 0, 1), nil},
		{"leader progress", l, low, nil},
		{"log matching", l, observation(2, raft.Follower, 2, 0, 0, 2, 2), nil},
		{"leader completeness", f, observation(1, raft.Leader, 3, 0, 0, 1, 3), nil},
		{"state-machine safety", f, observation(3, raft.Follower, 3, 2, 2, 1, 3), nil},
		{"commit regression", f, observation(2, raft.Follower, 3, 1, 1, 1, 2), nil},
		{"applied regression", f, observation(2, raft.Follower, 2, 2, 1, 1, 2), nil},
		{"acknowledged write", l, observation(2, raft.Leader, 3, 0, 0, 1, 3), []ack{{2, l.log[1]}}},
	} {
		t.Run(tc.rule, func(t *testing.T) {
			var k checker
			require(t, k.observe(tc.first, nil))
			if err := k.observe(tc.second, tc.acks); err == nil || !strings.Contains(err.Error(), tc.rule) {
				t.Fatalf("wanted %s, got %v", tc.rule, err)
			}
		})
	}
}
func TestSnapshotAndRestart(t *testing.T) {
	var k checker
	f := observation(2, raft.Follower, 2, 2, 2, 1, 2)
	require(t, k.observe(f, nil))
	f.run++
	f.applied = 0
	f.CommitIndex = 0
	require(t, k.observe(f, nil))
	v := observation(1, raft.Leader, 3, 2, 2, 1, 2, 3)
	v.prev = wal.Position{Index: 2, Term: 2}
	v.SnapshotIndex = 2
	v.SnapshotTerm = 2
	v.log = v.log[2:]
	require(t, k.observe(v, []ack{{2, f.log[1]}}))
	v.image[0] = 1
	if err := k.observe(v, nil); err == nil || !strings.Contains(err.Error(), "state-machine safety") {
		t.Fatal(err)
	}
}
func TestSameTermDifferentCommand(t *testing.T) {
	var k checker
	a := observation(1, raft.Follower, 1, 0, 0, 1)
	b := observation(2, raft.Follower, 1, 0, 0, 1)
	a.log[0].Type = raft.EntryCommand
	b.log[0].Type = raft.EntryCommand
	b.log[0].Data = []byte{1}
	require(t, k.observe(a, nil))
	if err := k.observe(b, nil); err == nil || !strings.Contains(err.Error(), "log matching") {
		t.Fatal(err)
	}
}
func TestCommitBeforeLeaderLearns(t *testing.T) {
	c := newCluster(16, 3, scripted(func(s *script, _ vfs.CrashFS) {
		switch s.v.ID {
		case 1:
			s.v = observation(1, raft.Leader, 2, 0, 0, 1, 2)
		case 2:
			s.v = observation(2, raft.Follower, 2, 0, 0, 1, 2)
		case 3:
			s.v = observation(3, raft.Leader, 3, 0, 0, 1, 3)
		}
	}))
	track(t, c)
	if err := c.until(0, nil); err == nil || !strings.Contains(err.Error(), "leader completeness") {
		t.Fatal(err)
	}
}

func TestHealing(t *testing.T) {
	for _, missing := range []string{"election", "write", "convergence", ""} {
		t.Run("missing_"+missing, func(t *testing.T) {
			count := 1
			if missing == "convergence" {
				count = 3
			}
			c := newCluster(12, count, scripted(func(s *script, _ vfs.CrashFS) {
				if missing == "election" || s.v.ID != 1 {
					return
				}
				s.v = observation(1, raft.Leader, 1, 1, 1, 1)
				s.v.Leader = 1
				if missing == "write" {
					return
				}
				s.acceptWrites()
			}))
			track(t, c)
			err := c.heal(100)
			if missing == "" {
				require(t, err)
				if len(c.clients.acks) != 1 {
					t.Fatal("no fresh acknowledgement")
				}
			} else if err == nil || !strings.Contains(err.Error(), "post-heal "+missing) {
				t.Fatalf("wanted missing %s, got %v", missing, err)
			}
		})
	}
}

func TestWrongApplyItem(t *testing.T) {
	c := newCluster(17, 1, scripted(func(s *script, _ vfs.CrashFS) {
		s.v = observation(1, raft.Follower, 1, 0, 0, 1)
		s.handle = func(...raft.Event) (node.Output, []node.Applied, error) {
			s.v.CommitIndex = 1
			s.v.applied = 1
			wrong := entries(1)
			wrong[0].Type = raft.EntryCommand
			return node.Output{Apply: []node.ApplyItem{{Entries: wrong}}}, nil, nil
		}
	}))
	track(t, c)
	if err := c.until(10, nil); err == nil || !strings.Contains(err.Error(), "state-machine safety") {
		t.Fatalf("wrong command reached applier: %v", err)
	}
}

func TestAckAtReply(t *testing.T) {
	c := newCluster(23, 1, scripted(func(s *script, _ vfs.CrashFS) {
		s.v = observation(1, raft.Leader, 1, 1, 1, 1)
		s.v.Leader = 1
		s.acceptWrites()
	}))
	track(t, c)
	require(t, c.until(0, nil))
	m := c.node(1)
	act(t, c, "register", func() error { return c.clients.submit(c, m, 1, false) })
	cl := c.clients.clients[0]
	cl.pending = 2
	cl.data = []byte{3, 1}
	observed := false
	cl.finishWrite = func(out linear.Reply) {
		observed = true
		if out.Outcome != linear.Confirmed || len(c.clients.acks) != 1 {
			t.Error("ack missing when write reply became visible")
		}
	}
	act(t, c, "commit and reply", func() error { return c.step(m, raft.Propose{ID: 2, Data: cl.data}) })
	if !observed {
		t.Fatal("no visible write reply")
	}
	c.stop(m)
	// The next leader is observed only after the reply and the crash.
	newer := observation(2, raft.Leader, 2, 0, 0, 1, 1)
	if err := c.safety.observe(newer, c.clients.acks); err == nil || !strings.Contains(err.Error(), "acknowledged write") {
		t.Fatalf("lost ack after restart: %v", err)
	}
}

func TestCheckerOwnsHistory(t *testing.T) {
	var k checker
	v := observation(1, raft.Follower, 1, 0, 0, 1)
	v.log[0].Type = raft.EntryCommand
	v.log[0].Data = []byte{1}
	require(t, k.observe(v, nil))
	// Deliberately simulate a producer overwriting a previously returned view.
	v.log[0].Data[0] = 2
	v.ID = 2
	if err := k.observe(v, nil); err == nil || !strings.Contains(err.Error(), "log matching") {
		t.Fatalf("overwritten witness: %v", err)
	}
}

func TestNoAckBeforeApply(t *testing.T) {
	c := newCluster(24, 1, scripted(func(s *script, _ vfs.CrashFS) {
		s.v = observation(1, raft.Leader, 1, 0, 0, 1)
		s.v.Leader = 1
		s.handle = func(...raft.Event) (node.Output, []node.Applied, error) {
			return node.Output{Proposals: []raft.ProposalResult{{ID: 1, Accepted: true, Index: 1, Term: 1}}},
				[]node.Applied{{Position: wal.Position{Index: 1, Term: 1}, Result: kv.Result{Status: kv.ResultOK}}}, nil
		}
	}))
	track(t, c)
	require(t, c.until(0, nil))
	c.clients.clients = []*client{{session: 1}}
	c.after(0, "fabricated applied result", func() error { return c.clients.submit(c, c.node(1), 1, false) })
	err := c.until(0, nil)
	if err == nil || len(c.clients.acks) != 0 {
		t.Fatalf("uncommitted ack accepted: %v", err)
	}
}

// If the checker lost a prefix, it must say so and not skip the check.
func TestMissingPrefixIsAnError(t *testing.T) {
	k := checker{members: 3}
	require(t, k.observe(observation(1, raft.Follower, 1, 0, 0, 1), nil))
	delete(k.prefixes, wal.Position{Index: 1, Term: 1})
	if err := k.hold(observation(2, raft.Follower, 1, 0, 0, 1)); err == nil || !strings.Contains(err.Error(), "no prefix") {
		t.Fatal(err)
	}
}

// A node may stay down only if a removed segment really came back. Without that,
// or with any other error, a refusal to start fails the run.
func TestOnlyAReturnedSegmentExcusesARefusal(t *testing.T) {
	// removed deletes a file, and the sync of its directory fails.
	removed := func(name string) vfs.CrashFS {
		fs := vfs.NewMemory()
		require(t, fs.MkdirAll("wal"))
		require(t, fs.SyncDir("."))
		f, err := fs.Create(name)
		require(t, err)
		require(t, errors.Join(f.Sync(), f.Close(), fs.SyncDir("wal"), fs.Remove(name)))
		fs.SetInjector(func(vfs.Op) vfs.Fault { return vfs.FaultErrorKept })
		if fs.SyncDir("wal") == nil {
			t.Fatal("no fault")
		}
		return fs
	}
	back := func(fs vfs.CrashFS) vfs.CrashFS {
		for seed := range uint64(100) {
			fs.Crash()
			next, err := fs.Restart(rand.New(rand.NewPCG(seed, 0)))
			require(t, err)
			if len(next.Undead()) > 0 {
				return next
			}
			fs = next
		}
		t.Fatal("the file never came back")
		return nil
	}
	corrupt := fmt.Errorf("scan: %w", wal.ErrCorrupt)
	if !refused(back(removed("wal/1.seg")), corrupt) {
		t.Error("a segment came back, but the refusal was not excused")
	}
	for name, excused := range map[string]bool{
		"nothing came back":  refused(removed("wal/1.seg"), corrupt),
		"another file":       refused(back(removed("wal/1.snap")), corrupt),
		"another error":      refused(back(removed("wal/1.seg")), errors.New("no space")),
		"a damaged snapshot": refused(back(removed("wal/1.seg")), snapshot.ErrCorrupt),
	} {
		if excused {
			t.Errorf("%s: the refusal was excused", name)
		}
	}
}

func TestDelayedOlderElection(t *testing.T) {
	// Term 1 grants were sent before term 2. Their delayed arrival can
	// leave an isolated node believing it leads term 1 after a term 2 ACK.
	var k checker
	recent := observation(2, raft.Leader, 2, 1, 1, 2)
	acks := []ack{{2, recent.log[0]}}
	require(t, k.observe(recent, acks))
	require(t, k.observe(observation(1, raft.Leader, 1, 0, 0, 1), acks))
}

// play shows the checker a history of a cluster and returns the first error with
// the number of the view that caused it.
func play(members int, history ...view) (int, error) {
	k := checker{members: members}
	for i, v := range history {
		if err := k.observe(v, nil); err != nil {
			return i, err
		}
	}
	return len(history), nil
}

// terms gives the terms of a log: count entries of term 1, then the rest.
func terms(count int, rest ...uint64) []uint64 {
	log := slices.Repeat([]uint64{1}, count)
	return append(log, rest...)
}

// Seed 70017 of the fault schedule. Entry 12 of term 1 reached nodes 5 and 1 in
// term 1. The leader of term 3 then copied it to node 2, so three of five nodes
// had it, while node 5 still led term 1 behind a partition. It was not committed:
// node 3, which never had it, could win term 4 with nodes 4 and 5 and replace it.
// This is Figure 8 of the paper.
func TestOldEntrySpreadByLaterLeader(t *testing.T) {
	copied := observation(2, raft.Follower, 3, 10, 10, terms(12, 3)...)
	before := []view{
		observation(5, raft.Leader, 1, 11, 11, terms(12)...),
		observation(1, raft.Follower, 1, 10, 10, terms(12)...),
		observation(4, raft.Follower, 1, 10, 10, terms(11)...),
		observation(3, raft.Leader, 2, 10, 10, terms(11, 2)...),
		observation(1, raft.Leader, 3, 10, 10, terms(12, 3)...),
		observation(3, raft.Follower, 3, 10, 10, terms(11, 2)...),
	}
	after := []view{
		observation(5, raft.Leader, 1, 11, 11, terms(14)...),
		observation(3, raft.Leader, 4, 10, 10, terms(11, 2, 4)...),
		observation(4, raft.Follower, 4, 10, 10, terms(11, 2, 4)...),
		observation(5, raft.Follower, 4, 13, 13, terms(11, 2, 4)...),
		observation(3, raft.Leader, 4, 13, 13, terms(11, 2, 4)...),
	}
	if i, err := play(5, slices.Concat(before, []view{copied}, after)...); err != nil {
		t.Fatalf("legal history refused at view %d: %v", i, err)
	}
	// The same copy, received in term 1, does commit the entry.
	copied = observation(2, raft.Follower, 1, 10, 10, terms(12)...)
	if i, err := play(5, slices.Concat(before, []view{copied}, after)...); i != len(before) || err == nil || !strings.Contains(err.Error(), "leader in term 2 lacked 12") {
		t.Fatalf("stopped at view %d: %v", i, err)
	}
}

func TestMajorityInOwnTerm(t *testing.T) {
	leader := observation(1, raft.Leader, 2, 0, 0, 1, 2)
	copy2 := observation(2, raft.Follower, 2, 0, 0, 1, 2)
	copy3 := observation(3, raft.Follower, 2, 0, 0, 1, 2)
	moved := observation(2, raft.Follower, 3, 0, 0, 1, 2)
	lost := observation(2, raft.Follower, 3, 0, 0, 1, 3)
	later := observation(5, raft.Leader, 3, 0, 0, 1, 3)
	good := observation(5, raft.Leader, 3, 0, 0, 1, 2, 3)
	for _, tc := range []struct {
		name    string
		history []view
		want    string // of the last view; the others must pass
	}{
		{"later leader without the entry", []view{leader, copy2, copy3, later}, "missing committed index 2 in term 3"},
		{"later leader with the entry", []view{leader, copy2, copy3, good}, ""},
		{"minority", []view{leader, copy2, later}, ""},
		{"later leader seen before the last copy", []view{leader, copy2, later, copy3}, "leader in term 3 lacked 2"},
		{"a holder moved to a later term", []view{leader, copy2, moved, later, copy3}, "leader in term 3 lacked 2"},
		{"a holder lost the entry", []view{leader, copy2, later, lost, copy3}, "leader in term 3 lacked 2"},
		{"one holder seen again", []view{leader, copy2, copy2, leader, later}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			i, err := play(5, tc.history...)
			if tc.want == "" {
				require(t, err)
			} else if i != len(tc.history)-1 || err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("wanted %q at the last view, stopped at %d: %v", tc.want, i, err)
			}
		})
	}
}

// The leader of the term is down before the last copy is stored. Nobody learns
// of the commit, and no leader of that term is left to look at.
func TestMajorityAfterLeaderCrash(t *testing.T) {
	c := newCluster(120, 3, scripted(func(s *script, _ vfs.CrashFS) {
		switch s.v.ID {
		case 1:
			s.v = observation(1, raft.Leader, 2, 0, 0, 1, 2)
		case 2:
			s.v = observation(2, raft.Follower, 2, 0, 0, 1)
			s.handle = func(...raft.Event) (node.Output, []node.Applied, error) {
				s.v = observation(2, raft.Follower, 2, 0, 0, 1, 2)
				return node.Output{}, nil, nil
			}
		case 3:
			s.v = observation(3, raft.Follower, 1, 0, 0, 1)
			s.handle = func(...raft.Event) (node.Output, []node.Applied, error) {
				s.v = observation(3, raft.Leader, 3, 0, 0, 1, 3)
				return node.Output{}, nil, nil
			}
		}
	}))
	track(t, c)
	require(t, c.until(0, nil))
	c.stop(c.node(1))
	act(t, c, "last copy", func() error { return c.step(c.node(2), raft.Tick{}) })
	c.stop(c.node(2))
	c.after(0, "later leader", func() error { return c.step(c.node(3), raft.Tick{}) })
	if err := c.until(c.now, nil); err == nil || !strings.Contains(err.Error(), "missing committed index 2 in term 3") {
		t.Fatalf("lost commit accepted: %v", err)
	}
}

// A copy whose sync was interrupted is not evidence. It is once recovery has
// found it in the page cache and written it to a new, synced file.
func TestUnsyncedCopyDoesNotCount(t *testing.T) {
	c := real(t, 121, 3)
	m := c.node(2)
	m.fault = func(op vfs.Op) vfs.Fault {
		if op.Kind == vfs.OpSync && strings.HasSuffix(op.Name, ".seg") {
			return vfs.FaultCrashBefore
		}
		return vfs.FaultNone
	}
	require(t, c.send(c.node(1), raft.Send{To: 2, Msg: raft.AppendRequest{Seq: 1, Term: 1, Entries: entries(1)}}))
	require(t, c.until(4, nil))
	if m.live != nil || c.safety.held[1][2] != 0 {
		t.Fatalf("stopped=%t, unsynced copy counted through %d", m.live == nil, c.safety.held[1][2])
	}
	m.fault = nil
	act(t, c, "restart", func() error { return c.start(m, true) })
	if c.safety.held[1][2] != 1 {
		t.Fatalf("recovered copy counted through %d", c.safety.held[1][2])
	}
}

type zeroes struct{}

func (zeroes) Uint64() uint64 { return 0 }

// The checker takes every view it sees as durable. So stop all nodes at some
// moment, lose whatever is not synced, and look for it again.
func TestObservedStateIsDurable(t *testing.T) {
	compared := 0
	for seed := range uint64(40) {
		c := newCluster(seed, 3+2*int(seed%2), boot)
		schedule(c, faultTime)
		require(t, c.until(200+int(seed)*90, nil))
		for _, m := range c.nodes {
			if m.live == nil {
				continue
			}
			before := m.state
			m.fault = nil
			c.stop(m)
			fs, err := m.fs.Restart(rand.New(zeroes{}))
			require(t, err)
			cfg := raft.Config{ID: m.id, ElectionTicksMin: 10, ElectionTicksMax: 20, HeartbeatTicks: 2, MaxBatchBytes: 1 << 20, MaxBatchEntries: 16, MaxPendingReads: 64, Rand: rand.New(rand.NewPCG(seed, 9))}
			for _, p := range c.nodes {
				if p != m {
					cfg.Peers = append(cfg.Peers, p.id)
				}
			}
			live, err := boot(fs, cfg, node.StorageOptions{Dir: "data", ClusterID: "sim", NodeID: m.id, SegmentBytes: c.settings.segment, MaxSnapshotBytes: 64 << 20})
			if err != nil {
				t.Fatalf("seed=%d node %d: %v", seed, m.id, err)
			}
			after, err := live.view()
			require(t, err)
			// A snapshot may be on disk before the core has heard of it.
			if after.Meta != before.Meta || after.LastIndex != before.LastIndex || after.LastTerm != before.LastTerm || after.SnapshotIndex < before.SnapshotIndex {
				t.Fatalf("seed=%d node %d: seen %+v, after power loss %+v", seed, m.id, before.Status, after.Status)
			}
			for _, e := range before.log {
				if !holds(after, e) {
					t.Fatalf("seed=%d node %d: entry %d lost", seed, m.id, e.Index)
				}
			}
			compared++
		}
	}
	if compared < 80 {
		t.Fatalf("only %d nodes compared", compared)
	}
}
