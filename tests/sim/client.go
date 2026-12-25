package sim

import (
	"bytes"
	"fmt"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/node"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/wal"
	"github.com/jainam0210/PanchDB/tests/linear"
)

// One outstanding write per session. A lost waiter retires the session.
// Only a successful applied Put counts as a post-healing write.
type client struct {
	node                    *member
	session, seq            uint64
	pending, read           raft.RequestID
	pos                     wal.Position
	data                    []byte
	writes                  int
	finishWrite, finishRead func(linear.Reply)
}
type workload struct {
	history linear.Recorder
	next    raft.RequestID
	clients []*client
	acks    []ack
	reads   int
}

func (cl *client) endWrite(reply linear.Reply) {
	if cl.finishWrite != nil {
		cl.finishWrite(reply)
		cl.finishWrite = nil
	}
}
func (cl *client) endRead(reply linear.Reply) {
	if cl.finishRead != nil {
		cl.finishRead(reply)
		cl.finishRead = nil
	}
}
func (w *workload) cancel(m *member) {
	for _, cl := range w.clients {
		if cl.node == m {
			cl.endWrite(linear.Reply{Outcome: linear.Uncertain})
			cl.endRead(linear.Reply{Outcome: linear.Failed})
			cl.pending = 0
			cl.read = 0
			cl.session = 0
			cl.pos = wal.Position{}
		}
	}
}
func (w *workload) submit(c *cluster, m *member, n int, read bool) error {
	if m.live == nil {
		return nil
	}
	for len(w.clients) < n {
		w.clients = append(w.clients, &client{})
	}
	var events []raft.Event
	for i, cl := range w.clients[:n] {
		if cl.pending != 0 || cl.read != 0 {
			continue
		}
		cl.node = m
		w.next++
		cl.pending = w.next
		cmd := kv.Command{Type: kv.CmdRegisterSession}
		if cl.session != 0 {
			cl.seq++
			cmd = kv.Command{Type: kv.CmdPut, Key: []byte(fmt.Sprintf("k%d", i)), Value: []byte(fmt.Sprintf("%064d", w.next)), Session: cl.session, Sequence: cl.seq}
		}
		data, err := m.live.encode(cmd)
		if err != nil {
			return err
		}
		cl.data = data
		if cmd.Type == kv.CmdPut {
			cl.finishWrite = w.history.Begin(i, linear.Request{Kind: linear.Put, Key: string(cmd.Key), Value: string(cmd.Value)})
		}
		events = append(events, raft.Propose{ID: w.next, Data: data})
		if read {
			w.next++
			cl.read = w.next
			cl.finishRead = w.history.Begin(i, linear.Request{Kind: linear.Get, Key: fmt.Sprintf("k%d", i)})
			events = append(events, raft.Read{ID: w.next})
		}
	}
	if len(events) == 0 {
		return nil
	}
	c.log("client node=%d batch=%d last=%d", m.id, len(events), w.next)
	return c.step(m, events...)
}
func (w *workload) finish(c *cluster, m *member, out node.Output, applied []node.Applied) error {
	for i, cl := range w.clients {
		if cl.node != m {
			continue
		}
		for _, p := range out.Proposals {
			if p.ID != cl.pending {
				continue
			}
			if !p.Accepted {
				cl.endWrite(linear.Reply{Outcome: linear.Failed})
				cl.pending = 0
				continue
			}
			cl.pos = wal.Position{Index: p.Index, Term: p.Term}
		}
		for _, a := range applied {
			if cl.pending == 0 || a.Position.Index != cl.pos.Index {
				continue
			}
			cl.pending = 0
			expected := cl.pos
			cl.pos = wal.Position{}
			if a.Position != expected {
				cl.endWrite(linear.Reply{Outcome: linear.Failed})
				cl.session = 0
				continue
			}
			if a.Position.Index == 0 || a.Position.Index > m.state.applied || a.Position.Index > m.state.CommitIndex {
				return fmt.Errorf("client result before commit and apply at %d", a.Position.Index)
			}
			if a.Result.Status != kv.ResultOK {
				return fmt.Errorf("unexpected client result %d", a.Result.Status)
			}
			if cl.session == 0 {
				if a.Result.SessionID != a.Position.Index {
					return fmt.Errorf("invalid session at %d", a.Position.Index)
				}
				cl.session = a.Result.SessionID
				cl.seq = 0
			} else {
				// The result callback is the client visibility boundary. Record
				// the original proposal before crossing it, even on step-down.
				entry := raft.Entry{Index: a.Position.Index, Term: a.Position.Term, Type: raft.EntryCommand, Data: bytes.Clone(cl.data)}
				w.acks = append(w.acks, ack{term: m.state.Meta.Term, entry: entry})
				cl.writes++
				cl.endWrite(linear.Reply{Existed: a.Result.Existed})
				c.log("ack node=%d index=%d term=%d", m.id, a.Position.Index, a.Position.Term)
			}
		}
		for _, r := range out.Reads {
			if r.ID != cl.read {
				continue
			}
			cl.read = 0
			if r.OK {
				if m.state.applied < r.Index {
					return fmt.Errorf("read before apply at %d", r.Index)
				}
				value, found := m.live.get([]byte(fmt.Sprintf("k%d", i)))
				cl.endRead(linear.Reply{Value: string(value), Found: found})
				w.reads++
			} else {
				cl.endRead(linear.Reply{Outcome: linear.Failed})
			}
		}
	}
	if m.state.Role != raft.Leader {
		w.cancel(m)
	}
	return nil
}

func (c *cluster) leader() *member {
	var leader *member
	for _, m := range c.nodes {
		if m.live != nil && m.state.Role == raft.Leader && (leader == nil || m.state.Meta.Term > leader.state.Meta.Term) {
			leader = m
		}
	}
	return leader
}
func (c *cluster) converged() bool {
	l := c.leader()
	if l == nil {
		return false
	}
	for _, m := range c.nodes {
		if m.lost {
			continue
		}
		if m.live == nil {
			return false
		}
		v := m.state
		if v.Leader != l.id || v.Meta.Term != l.state.Meta.Term || v.applied != l.state.LastIndex || v.CommitIndex != v.applied || v.LastIndex != v.applied || v.image != l.state.image {
			return false
		}
	}
	return true
}

// stuck reports that a majority refused to start, see refused. Such a cluster
// cannot elect a leader. It has not acknowledged anything wrongly either, and the
// checks up to here hold.
func (c *cluster) stuck() bool {
	down := 0
	for _, m := range c.nodes {
		if m.lost {
			down++
		}
	}
	return down > len(c.nodes)/2
}

// heal starts a fresh client, so no pre-healing request can discharge the
// obligation to commit a new write. One deadline covers all three checks.
func (c *cluster) heal(budget int) error {
	end := c.now + budget
	c.after(0, "heal", func() error {
		clear(c.blocked)
		c.route = nil
		c.noisy = false
		if c.actors != nil {
			c.actors.stopped = true
		}
		for _, m := range c.nodes {
			m.tick = 10
			m.fault = nil
			if err := c.resume(m); err != nil {
				return err
			}
			if m.live == nil {
				if err := c.start(m, false); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err := c.until(end, func() bool { return c.leader() != nil || c.stuck() }); err != nil {
		return fmt.Errorf("post-heal election: %w", err)
	}
	if c.stuck() {
		c.log("a majority stays down")
		return nil
	}
	cl := &client{}
	c.clients.clients = append(c.clients.clients, cl)
	for cl.writes == 0 && c.now < end {
		c.after(0, "fresh write", func() error {
			if m := c.leader(); m != nil {
				return c.clients.submit(c, m, len(c.clients.clients), false)
			}
			return nil
		})
		if err := c.until(min(end, c.now+25), nil); err != nil {
			return err
		}
	}
	if cl.writes == 0 {
		return fmt.Errorf("post-heal write missing at %d", end)
	}
	if err := c.until(end, c.converged); err != nil {
		return fmt.Errorf("post-heal convergence: %w", err)
	}
	return nil
}
