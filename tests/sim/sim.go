// Package sim drives PanchDB synchronously with a seeded virtual clock.
// The only substitutes in a cluster run are the clock, links and filesystem.
package sim

import (
	"container/heap"
	"crypto/sha256"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/node"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/snapshot"
	"github.com/jainam0210/PanchDB/internal/vfs"
)

type id = raft.NodeID
type backend interface {
	process(...raft.Event) (node.Output, []node.Applied, error)
	view() (view, error)
	encode(kv.Command) ([]byte, error)
	get([]byte) ([]byte, bool)
	takeSnapshot() (raft.Event, error)
	raw(raft.SnapshotRequest) ([]byte, error)
	receiveSnapshot(id, uint64, raft.SnapshotRequest, []byte) (raft.Event, error)
}
type factory func(vfs.CrashFS, raft.Config, node.StorageOptions) (backend, error)
type event struct {
	at, order int
	label     string
	run       func() error
}
type queue []event

func (q queue) Len() int { return len(q) }
func (q queue) Less(i, j int) bool {
	return q[i].at < q[j].at || q[i].at == q[j].at && q[i].order < q[j].order
}
func (q queue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *queue) Push(x any)   { *q = append(*q, x.(event)) }
func (q *queue) Pop() any {
	last := len(*q) - 1
	e := (*q)[last]
	(*q)[last] = event{}
	*q = (*q)[:last]
	return e
}

type member struct {
	id          id
	fs          vfs.CrashFS
	run         uint64
	tick        int
	live        backend
	state       view
	failed      bool
	initialized bool
	fault       vfs.Injector
}
type cluster struct {
	seed        uint64
	rng         *rand.Rand
	open        factory
	nodes       []*member
	now, serial int
	events      queue
	trace       strings.Builder
	blocked     map[[2]id]bool
	noisy       bool
	route       func(id, id, raft.Message) []int
	calls       map[uint64]*rpc
	token       uint64
	clients     workload
	safety      checker
}

func newCluster(seed uint64, count int, open factory) *cluster {
	c := &cluster{seed: seed, rng: rand.New(rand.NewPCG(seed, 1)), open: open, blocked: make(map[[2]id]bool), calls: make(map[uint64]*rpc)}
	c.log("seed=%d members=%d", seed, count)
	for i := range count {
		m := &member{id: id(i + 1), fs: vfs.NewMemory(), tick: 10}
		c.nodes = append(c.nodes, m)
		c.after(0, fmt.Sprintf("boot %d", m.id), func() error { return c.start(m, false) })
	}
	return c
}
func (c *cluster) node(i id) *member { return c.nodes[i-1] }
func (c *cluster) log(format string, args ...any) {
	fmt.Fprintf(&c.trace, "%d ", c.now)
	fmt.Fprintf(&c.trace, format, args...)
	c.trace.WriteByte('\n')
}
func (c *cluster) hash() string { return fmt.Sprintf("%x", sha256.Sum256([]byte(c.trace.String()))) }
func (c *cluster) after(delay int, label string, run func() error) {
	c.serial++
	heap.Push(&c.events, event{c.now + delay, c.serial, label, run})
}
func (c *cluster) until(end int, done func() bool) error {
	// An assertion is fatal. Preserve its trace even when the test panics
	// before its cleanup sees t.Failed().
	defer func() {
		if p := recover(); p != nil {
			panic(fmt.Sprintf("seed=%d: %v\n%s", c.seed, p, c.trace.String()))
		}
	}()

	for len(c.events) > 0 && c.events[0].at <= end {
		e := heap.Pop(&c.events).(event)
		c.now = e.at
		c.log("#%d %s", e.order, e.label)
		if err := e.run(); err != nil {
			return fmt.Errorf("%s: %w", e.label, err)
		}
		if err := c.check(); err != nil {
			return err
		}
		if done != nil && done() {
			return nil
		}
	}
	c.now = end
	if done != nil && !done() {
		return fmt.Errorf("condition unmet at virtual time %d", end)
	}
	return nil
}
func (c *cluster) start(m *member, keep bool) error {
	if m.live != nil {
		return fmt.Errorf("restart of live node %d", m.id)
	}
	opts := node.StorageOptions{Dir: "data", ClusterID: "sim", NodeID: m.id, SegmentBytes: 1024, MaxSnapshotBytes: 64 << 20}
	if m.run == 0 {
		opts.Init = node.InitNew
	} else {
		var err error
		// Only a first boot known to have been interrupted may initialize.
		if !m.initialized {
			opts.Init = node.InitIfEmpty
		}
		if keep {
			m.fs, err = m.fs.RestartKeepAll()
		} else {
			m.fs, err = m.fs.Restart(c.rng)
		}
		if err != nil {
			return err
		}
	}
	m.run++
	m.failed = false
	m.fs.SetInjector(func(op vfs.Op) vfs.Fault {
		var f vfs.Fault
		if m.fault != nil {
			f = m.fault(op)
		}
		if f == vfs.FaultError {
			m.failed = true
		}
		c.log("fs %d/%d #%d kind=%d %s %s len=%d fault=%d", m.id, m.run, op.N, op.Kind, op.Name, op.NewName, op.Len, f)
		return f
	})
	cfg := raft.Config{ID: m.id, ElectionTicksMin: 10, ElectionTicksMax: 20, HeartbeatTicks: 2, MaxBatchBytes: 1 << 20, MaxBatchEntries: 16, MaxPendingReads: 64, Rand: rand.New(rand.NewPCG(c.rng.Uint64(), uint64(m.id)))}
	for _, p := range c.nodes {
		if p != m {
			cfg.Peers = append(cfg.Peers, p.id)
		}
	}
	var err error
	m.live, err = c.open(m.fs, cfg, opts)
	if err != nil {
		return c.failure(m, err)
	}
	m.initialized = true
	if err = c.observe(m); err != nil {
		return err
	}
	c.tick(m, m.run)
	return nil
}
func (c *cluster) tick(m *member, run uint64) {
	c.after(m.tick, fmt.Sprintf("tick %d/%d", m.id, run), func() error {
		if m.run != run || m.live == nil {
			return nil
		}
		c.tick(m, run)
		return c.step(m, raft.Tick{})
	})
}
func (c *cluster) stop(m *member) {
	c.log("stop %d/%d", m.id, m.run)
	m.fs.Crash()
	m.live = nil
	m.state = view{}
	c.clients.cancel(m)
}
func (c *cluster) failure(m *member, err error) error {
	if !m.fs.Crashed() && !m.failed {
		return fmt.Errorf("node %d: %w", m.id, err)
	}
	c.stop(m)
	return nil
}
func (c *cluster) observe(m *member) error {
	v, err := m.live.view()
	if err != nil {
		return err
	}
	v.run = m.run
	m.state = v
	c.log("state %d/%d %s term=%d vote=%d end=%d/%d commit=%d applied=%d snap=%d image=%x", m.id, m.run, v.Role, v.Meta.Term, v.Meta.VotedFor, v.LastIndex, v.LastTerm, v.CommitIndex, v.applied, v.SnapshotIndex, v.image)
	return nil
}
func (c *cluster) step(m *member, events ...raft.Event) error {
	if m.live == nil {
		return nil
	}
	prior := m.state.applied
	out, applied, err := m.live.process(events...)
	if err != nil {
		failure := c.failure(m, err)
		// Discard the whole batch and surface a broken driver contract even
		// when the crash itself was intentional.
		if len(out.Send)+len(out.Reads)+len(out.RoleChanges)+len(out.Proposals)+len(out.Apply)+len(applied) != 0 {
			return fmt.Errorf("node %d: driver returned output on error: %w", m.id, err)
		}
		return failure
	}
	if m.fs.Crashed() || m.failed {
		c.stop(m)
		return fmt.Errorf("node %d released output after disk failure", m.id)
	}
	if err = c.observe(m); err != nil {
		return err
	}
	if err = c.safety.verifyApply(m.state, prior, out.Apply); err != nil {
		return err
	}
	if err = c.clients.finish(c, m, out, applied); err != nil {
		return err
	}
	for _, s := range out.Send {
		if err = c.send(m, s); err != nil {
			return err
		}
		if m.live == nil {
			break
		}
	}
	return nil
}
func (c *cluster) snapshot(m *member) error {
	if m.live == nil || m.state.applied == 0 {
		return nil
	}
	ev, err := m.live.takeSnapshot()
	if err != nil {
		return c.failure(m, err)
	}
	if ev == nil {
		return nil
	}
	return c.step(m, ev)
}

type rpc struct {
	origin   *member
	run, seq uint64
	to       id
	replied  bool
}

func (c *cluster) isolate(i id, oneWay bool) {
	for _, p := range c.nodes {
		if p.id == i {
			continue
		}
		c.blocked[[2]id{i, p.id}] = true
		if !oneWay {
			c.blocked[[2]id{p.id, i}] = true
		}
	}
}
func (c *cluster) delays(from, to id, msg raft.Message) []int {
	if c.blocked[[2]id{from, to}] {
		return nil
	}
	if c.route != nil {
		return c.route(from, to, msg)
	}
	if !c.noisy {
		return []int{1 + c.rng.IntN(3)}
	}
	switch c.rng.IntN(10) {
	case 0, 1:
		return nil
	case 2:
		return []int{1, 5 + c.rng.IntN(90)}
	default:
		return []int{1 + c.rng.IntN(45)}
	}
}
func (c *cluster) send(m *member, s raft.Send) error {
	var call *rpc
	var raw []byte
	if s.Msg.IsRequest() {
		if s.Call != 0 {
			return errors.New("request carries reply token")
		}
		call = &rpc{origin: m, run: m.run, seq: s.Msg.Sequence(), to: s.To}
		c.after(80, fmt.Sprintf("deadline %d->%d seq=%d", m.id, s.To, call.seq), func() error {
			if call.replied || m.live == nil || m.run != call.run {
				return nil
			}
			return c.step(m, raft.SendFailed{To: s.To, Seq: call.seq})
		})
		if req, ok := s.Msg.(raft.SnapshotRequest); ok {
			var err error
			raw, err = m.live.raw(req)
			if errors.Is(err, snapshot.ErrNotFound) {
				return nil
			}
			if err != nil {
				return c.failure(m, err)
			}
		}
	} else {
		call = c.calls[s.Call]
		if call == nil || call.origin.id != s.To || call.to != m.id || call.seq != s.Msg.Sequence() {
			return fmt.Errorf("unmatched reply call=%d", s.Call)
		}
		delete(c.calls, s.Call)
	}
	delays := c.delays(m.id, s.To, s.Msg)
	c.log("send %d->%d %T seq=%d call=%d delays=%v", m.id, s.To, s.Msg, call.seq, s.Call, delays)
	for _, delay := range delays {
		c.after(delay, fmt.Sprintf("recv %d->%d %T seq=%d", m.id, s.To, s.Msg, call.seq), func() error {
			dest := c.node(s.To)
			if dest.live == nil || c.blocked[[2]id{m.id, s.To}] {
				return nil
			}
			recv := raft.Recv{From: m.id, Msg: s.Msg}
			if !s.Msg.IsRequest() {
				if dest.run != call.run {
					return nil
				}
				call.replied = true
				return c.step(dest, recv)
			}
			c.token++
			recv.Call = c.token
			var event raft.Event = recv
			if req, ok := s.Msg.(raft.SnapshotRequest); ok {
				var err error
				event, err = dest.live.receiveSnapshot(m.id, recv.Call, req, raw)
				if err != nil {
					return c.failure(dest, err)
				}
			}
			c.calls[recv.Call] = call
			if err := c.step(dest, event); err != nil {
				return err
			}
			if _, pending := c.calls[recv.Call]; pending {
				delete(c.calls, recv.Call)
				if dest.live != nil {
					return fmt.Errorf("request %d unanswered", recv.Call)
				}
			}
			return nil
		})
	}
	return nil
}
