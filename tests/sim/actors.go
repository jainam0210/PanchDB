package sim

import (
	"fmt"
	"math/rand/v2"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/node"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/wal"
	"github.com/jainam0210/PanchDB/tests/linear"
)

// Actors are the clients of the fault schedule. Unlike the simple workload they
// behave as the client library must: one operation at a time, retried on other
// nodes with the same session and sequence until it is answered or given up. An
// attempt that was given up can still commit, so retries test deduplication.
type actors struct {
	c       *cluster
	rng     *rand.Rand
	list    []*actor
	multi   bool // also batches and scans, which the checker cannot partition
	keys    int
	stopped bool
	budget  int // operations still to start
	values  int
}

type actor struct {
	index        int
	session, seq uint64
	op           *operation
	// The attempt in progress. A lost one leaves op in place.
	node    *member
	attempt raft.RequestID
	pos     wal.Position
	since   int
	// seen is the last value read or written per key, for CAS.
	seen map[string]string
}

type operation struct {
	register bool
	cmd      kv.Command // zero Type for a read through ReadIndex
	data     []byte
	req      linear.Request
	finish   func(linear.Reply)
	attempts int
	// exposed means that an attempt may have reached the log.
	exposed bool
}

func startActors(c *cluster, count, budget int, multi bool) {
	a := &actors{c: c, rng: rand.New(rand.NewPCG(c.rng.Uint64(), 2)), multi: multi, budget: budget, keys: 1 + c.rng.IntN(4)}
	c.actors = a
	for i := range count {
		x := &actor{index: i, seen: map[string]string{}}
		a.list = append(a.list, x)
		a.wake(x)
	}
}

func (a *actors) wake(x *actor) {
	a.c.after(2+a.rng.IntN(40), fmt.Sprintf("actor %d", x.index), func() error {
		if a.stopped {
			return nil
		}
		a.wake(x)
		return a.turn(x)
	})
}

func (a *actors) turn(x *actor) error {
	if x.attempt != 0 {
		if a.c.now-x.since < 150 {
			return nil
		}
		x.attempt = 0 // the client stops waiting, but the attempt goes on
	}
	if x.op == nil {
		if a.budget == 0 {
			return nil
		}
		a.budget--
		x.op = a.next(x)
	}
	if x.op.attempts >= 12 {
		a.giveUp(x)
		return nil
	}
	m := a.target()
	if m == nil {
		return nil
	}
	op := x.op
	op.attempts++
	a.c.clients.next++
	x.node, x.attempt, x.pos, x.since = m, a.c.clients.next, wal.Position{}, a.c.now
	a.c.log("actor %d attempt %d at node %d type=%d seq=%d", x.index, op.attempts, m.id, op.cmd.Type, x.seq)
	if op.cmd.Type == 0 {
		return a.c.deliver(m, raft.Read{ID: x.attempt})
	}
	if op.data == nil {
		data, err := m.live.encode(op.cmd)
		if err != nil {
			return err
		}
		op.data = data
	}
	op.exposed = true
	return a.c.deliver(m, raft.Propose{ID: x.attempt, Data: op.data})
}

// target picks a node that believes it leads, also a deposed one, or any node.
func (a *actors) target() *member {
	var leaders, live []*member
	for _, m := range a.c.nodes {
		if m.live == nil {
			continue
		}
		live = append(live, m)
		if m.state.Role == raft.Leader {
			leaders = append(leaders, m)
		}
	}
	if len(leaders) > 0 && a.rng.IntN(10) != 0 {
		return leaders[a.rng.IntN(len(leaders))]
	}
	if len(live) == 0 {
		return nil
	}
	return live[a.rng.IntN(len(live))]
}

func (a *actors) key() string { return fmt.Sprintf("a%d", a.rng.IntN(a.keys)) }
func (a *actors) value() string {
	a.values++
	size := 8
	if a.rng.IntN(12) == 0 {
		size = kv.MaxCASCurrentBytes + 1 // too long for a CAS mismatch to return
	}
	return fmt.Sprintf("%0*d", size, a.values)
}

func (a *actors) next(x *actor) *operation {
	if x.session == 0 {
		return &operation{register: true, cmd: kv.Command{Type: kv.CmdRegisterSession}}
	}
	op := &operation{}
	key := a.key()
	draw := a.rng.IntN(100)
	if a.multi && draw >= 75 {
		op.multi(a, draw < 90)
	} else {
		op.req = linear.Request{Kind: linear.Get, Key: key}
		switch {
		case draw < 25:
		case draw < 30: // the same read through a barrier in the log
			op.cmd.Type = kv.CmdBarrier
		case draw < 55:
			v := a.value()
			op.req = linear.Request{Kind: linear.Put, Key: key, Value: v}
			op.cmd = kv.Command{Type: kv.CmdPut, Value: []byte(v)}
		case draw < 65:
			op.req.Kind = linear.Delete
			op.cmd.Type = kv.CmdDelete
		default:
			v := a.value()
			expected, known := x.seen[key]
			op.req = linear.Request{Kind: linear.CAS, Key: key, Value: v, Expected: expected, ExpectAbsent: !known}
			op.cmd = kv.Command{Type: kv.CmdCAS, Value: []byte(v), Expected: []byte(expected), ExpectAbsent: !known}
		}
	}
	switch op.cmd.Type {
	case 0, kv.CmdBarrier:
	default:
		x.seq++
		op.cmd.Session, op.cmd.Sequence = x.session, x.seq
		if op.cmd.Type != kv.CmdBatch {
			op.cmd.Key = []byte(key)
		}
	}
	op.finish = a.c.clients.history.Begin(100+x.index, op.req)
	return op
}

func (op *operation) multi(a *actors, batch bool) {
	if !batch {
		op.req = linear.Request{Kind: linear.Scan, Prefix: "a", Limit: 1 + a.rng.IntN(4)}
		return
	}
	op.req.Kind = linear.Batch
	op.cmd.Type = kv.CmdBatch
	for range 1 + a.rng.IntN(3) {
		m := linear.Mutation{Key: a.key(), Delete: a.rng.IntN(3) == 0}
		if !m.Delete {
			m.Value = a.value()
		}
		op.req.Ops = append(op.req.Ops, m)
		op.cmd.Ops = append(op.cmd.Ops, kv.Op{Delete: m.Delete, Key: []byte(m.Key), Value: []byte(m.Value)})
	}
}

// giveUp ends an operation without an answer. Its session has an outstanding
// write now, so it is not used again.
func (a *actors) giveUp(x *actor) {
	op := x.op
	x.op, x.attempt = nil, 0
	if op.register {
		return
	}
	if op.exposed && op.cmd.Type != kv.CmdBarrier {
		x.session = 0
		op.finish(linear.Reply{Outcome: linear.Uncertain})
		return
	}
	op.finish(linear.Reply{Outcome: linear.Failed})
}

// cancel loses the attempts at a node that stopped or no longer leads.
func (a *actors) cancel(m *member) {
	if a == nil {
		return
	}
	for _, x := range a.list {
		if x.node == m {
			x.attempt = 0
		}
	}
}

func (a *actors) finish(c *cluster, m *member, out node.Output, applied []node.Applied) error {
	if a == nil || a.stopped {
		return nil
	}
	for _, x := range a.list {
		if x.node != m || x.attempt == 0 {
			continue
		}
		for _, p := range out.Proposals {
			if p.ID != x.attempt {
				continue
			}
			if !p.Accepted {
				x.attempt = 0
				break
			}
			x.pos = wal.Position{Index: p.Index, Term: p.Term}
		}
		for _, r := range out.Reads {
			if r.ID != x.attempt {
				continue
			}
			if !r.OK {
				c.totals.FailedReads++
				x.attempt = 0
				break
			}
			if m.state.applied < r.Index {
				return fmt.Errorf("read before apply at %d", r.Index)
			}
			a.answerRead(x)
			break
		}
		for _, r := range applied {
			if x.attempt == 0 || r.Position.Index != x.pos.Index {
				continue
			}
			if r.Position != x.pos {
				x.attempt = 0 // another entry took the place, so try again
				break
			}
			if err := a.answerWrite(x, r); err != nil {
				return err
			}
			break
		}
	}
	if m.state.Role != raft.Leader {
		a.cancel(m)
	}
	return nil
}

func (a *actors) answerRead(x *actor) {
	op, live := x.op, x.node.live
	x.op, x.attempt = nil, 0
	a.c.totals.Reads++
	if op.req.Kind == linear.Scan {
		pairs, more := live.scan([]byte(op.req.Prefix), nil, op.req.Limit)
		reply := linear.Reply{More: more}
		for _, p := range pairs {
			reply.Pairs = append(reply.Pairs, linear.Pair{Key: string(p.Key), Value: string(p.Value)})
		}
		op.finish(reply)
		return
	}
	value, found := live.get([]byte(op.req.Key))
	x.learn(op.req.Key, string(value), found)
	op.finish(linear.Reply{Value: string(value), Found: found})
}

func (x *actor) learn(key, value string, found bool) {
	if found {
		x.seen[key] = value
	} else {
		delete(x.seen, key)
	}
}

func (a *actors) answerWrite(x *actor, r node.Applied) error {
	op, res, m := x.op, r.Result, x.node
	if r.Position.Index > m.state.applied || r.Position.Index > m.state.CommitIndex {
		return fmt.Errorf("client result before commit and apply at %d", r.Position.Index)
	}
	// The table is far from full and a session has one write at a time, so an
	// expired session or a stale request means that the state machine lost one.
	if res.Status != kv.ResultOK {
		return fmt.Errorf("actor %d: session %d sequence %d answered with status %d at %d", x.index, x.session, x.seq, res.Status, r.Position.Index)
	}
	entry := raft.Entry{Index: r.Position.Index, Term: r.Position.Term, Type: raft.EntryCommand, Data: op.data}
	a.c.clients.acks = append(a.c.clients.acks, ack{term: m.state.Meta.Term, entry: entry})
	a.c.log("ack actor=%d node=%d index=%d term=%d", x.index, m.id, r.Position.Index, r.Position.Term)
	if op.cmd.Type == kv.CmdBarrier {
		a.answerRead(x)
		return nil
	}
	x.op, x.attempt = nil, 0
	if op.register {
		if res.SessionID != r.Position.Index {
			return fmt.Errorf("invalid session at %d", r.Position.Index)
		}
		x.session, x.seq = res.SessionID, 0
		return nil
	}
	a.c.totals.Writes++
	if op.attempts > 1 {
		a.c.totals.Retried++
	}
	switch op.cmd.Type {
	case kv.CmdPut:
		x.learn(op.req.Key, op.req.Value, true)
	case kv.CmdDelete:
		x.learn(op.req.Key, "", false)
	case kv.CmdCAS:
		if res.Swapped {
			x.learn(op.req.Key, op.req.Value, true)
		} else if res.Current != kv.CurrentOmitted {
			x.learn(op.req.Key, string(res.CurrentValue), res.Current == kv.CurrentReturned)
		}
	}
	op.finish(linear.Reply{Existed: res.Existed, Swapped: res.Swapped, Current: res.Current, Value: string(res.CurrentValue), BatchExisted: res.BatchExisted})
	return nil
}
