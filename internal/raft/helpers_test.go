package raft

import (
	"errors"
	"reflect"
	"testing"
)

// The helpers drive cores through Step only. In these tests an election timeout
// is 10 ticks, plus whatever the scripted random source returns.

const (
	testElectionMin = 10
	testElectionMax = 20
	testHeartbeat   = 2
)

// scriptedRand returns the values of its list in turn, and then 0.
type scriptedRand struct{ next []int }

func (r *scriptedRand) IntN(n int) int {
	if len(r.next) == 0 {
		return 0
	}
	v := r.next[0]
	r.next = r.next[1:]
	if v >= n {
		panic("scripted random value out of range")
	}
	return v
}

func testConfig(id NodeID, size int) Config {
	cfg := Config{
		ID:               id,
		ElectionTicksMin: testElectionMin, ElectionTicksMax: testElectionMax, HeartbeatTicks: testHeartbeat,
		MaxBatchBytes: 1 << 20, MaxBatchEntries: 1024, MaxPendingReads: 100, SnapshotTail: 2,
		Rand: &scriptedRand{},
	}
	for p := NodeID(1); p <= NodeID(size); p++ {
		if p != id {
			cfg.Peers = append(cfg.Peers, p)
		}
	}
	return cfg
}

// ents builds entries with the given terms. The first has index first.
func ents(first uint64, terms ...uint64) []Entry {
	var es []Entry
	for i, term := range terms {
		es = append(es, Entry{Index: first + uint64(i), Term: term, Type: EntryCommand})
	}
	return es
}

// restoredLog is the durable state of a node in a term, with an uncompacted log.
func restoredLog(term uint64, logTerms ...uint64) Restored {
	return Restored{Meta: Meta{Term: term}, Entries: ents(1, logTerms...)}
}

// tn wraps a core under test. nextCall gives each request its own token.
type tn struct {
	*Core
	t        *testing.T
	nextCall uint64
}

func newNode(t *testing.T, cfg Config, r Restored) *tn {
	return &tn{Core: New(cfg, r), t: t, nextCall: 100}
}

// ask delivers a request and returns the only reply, after checking the rules
// that hold for every request, and all effects.
func (n *tn) ask(from NodeID, m Message) (Message, Effects) {
	n.t.Helper()
	n.nextCall++
	fx := n.Step(Recv{From: from, Call: n.nextCall, Msg: m})
	var reply Message
	for _, s := range fx.Send {
		if s.Call == 0 {
			continue
		}
		if reply != nil || s.Call != n.nextCall || s.To != from || s.Msg.Sequence() != m.Sequence() || s.Msg.IsRequest() {
			n.t.Fatalf("bad reply %+v to %+v", s, m)
		}
		reply = s.Msg
	}
	if reply == nil {
		n.t.Fatalf("no reply to %+v", m)
	}
	return reply, fx
}

// tell delivers a response.
func (n *tn) tell(from NodeID, m Message) Effects {
	return n.Step(Recv{From: from, Msg: m})
}

func (n *tn) ticks(count int) {
	for range count {
		n.Step(Tick{})
	}
}

// sent returns the requests of type M in the effects, by destination.
func sent[M Message](fx Effects) map[NodeID][]M {
	out := map[NodeID][]M{}
	for _, s := range fx.Send {
		if m, ok := s.Msg.(M); ok {
			out[s.To] = append(out[s.To], m)
		}
	}
	return out
}

// tickUntilRole ticks until the node takes the role, or takes it again, and
// returns those effects.
func (n *tn) tickUntilRole(role Role) Effects {
	n.t.Helper()
	for range 2 * testElectionMax {
		fx := n.Step(Tick{})
		if n.Status().Role == role && (fx.RoleChange != nil || len(fx.Send) > 0) {
			return fx
		}
	}
	n.t.Fatalf("role is %v, want %v", n.Status().Role, role)
	return Effects{}
}

// campaign brings the node into a real election, and returns its effects.
func (n *tn) campaign() Effects {
	n.t.Helper()
	fx := n.tickUntilRole(PreCandidate)
	for _, s := range fx.Send {
		m := s.Msg.(PreVoteRequest)
		if fx = n.tell(s.To, PreVoteResponse{Seq: m.Seq, Term: m.Term, Granted: true}); n.Status().Role == Candidate {
			return fx
		}
	}
	n.t.Fatalf("role is %v, want candidate", n.Status().Role)
	return Effects{}
}

// lead makes the node win an election, and returns the effects of the winning
// vote. The no-op is not persisted yet.
func (n *tn) lead() Effects {
	n.t.Helper()
	fx := n.campaign()
	for _, s := range fx.Send {
		m := s.Msg.(VoteRequest)
		if fx = n.tell(s.To, VoteResponse{Seq: m.Seq, Term: m.Term, Granted: true}); n.Status().Role == Leader {
			return fx
		}
	}
	n.t.Fatalf("role is %v, want leader", n.Status().Role)
	return Effects{}
}

func equal(t *testing.T, what string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s:\n got %+v\nwant %+v", what, got, want)
	}
}

func mustAssert(t *testing.T, f func()) {
	t.Helper()
	defer func() {
		t.Helper()
		err, _ := recover().(error)
		var ae *AssertionError
		if !errors.As(err, &ae) {
			t.Fatalf("got panic %v, want an AssertionError", err)
		}
	}()
	f()
}
