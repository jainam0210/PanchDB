package sim

import (
	"strings"
	"testing"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/node"
	"github.com/jainam0210/PanchDB/internal/raft"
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
	for _, tc := range []struct {
		rule          string
		first, second view
		acks          []ack
	}{
		{"election safety", l, observation(2, raft.Leader, 2, 0, 0, 1, 2), nil},
		{"leader append-only", l, observation(1, raft.Leader, 2, 0, 0, 1), nil},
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

func TestDelayedOlderElection(t *testing.T) {
	// Term 1 grants were sent before term 2. Their delayed arrival can
	// leave an isolated node believing it leads term 1 after a term 2 ACK.
	var k checker
	recent := observation(2, raft.Leader, 2, 1, 1, 2)
	acks := []ack{{2, recent.log[0]}}
	require(t, k.observe(recent, acks))
	require(t, k.observe(observation(1, raft.Leader, 1, 0, 0, 1), acks))
}
