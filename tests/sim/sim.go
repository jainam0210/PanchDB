// Package sim drives PanchDB synchronously with a seeded virtual clock.
// The only substitutes in a cluster run are the clock, links and filesystem.
package sim

import (
	"container/heap"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/node"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/snapshot"
	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/internal/wal"
)

type id = raft.NodeID
type backend interface {
	process(...raft.Event) (node.Output, []node.Applied, error)
	view() (view, error)
	encode(kv.Command) ([]byte, error)
	get([]byte) ([]byte, bool)
	scan(prefix, after []byte, limit int) ([]kv.KeyValue, bool)
	image() kv.Image
	save(kv.Image) (raft.Event, error)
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
	// recovering is true while the node opens its storage.
	recovering bool
	// lost is set for the one refusal to start that is not a bug: see refused.
	lost  bool
	fault vfs.Injector
	// A stalled node gets nothing until it resumes. Then the driver gets all
	// that arrived as one batch, with the missed ticks collapsed into one.
	stalled bool
	ticked  bool
	inbox   []raft.Event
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
	actors      *actors
	safety      checker
	settings    settings
	totals      totals
	// cut is false until the current partition has dropped a message.
	cut bool
}

// settings vary per seed in the fault schedule.
type settings struct {
	segment int64
	tail    uint64
	batch   int
	// Noise on the links while it is on: chances in percent, and the longest
	// delay.
	drop, double, delay int
	// Chance in percent that a message, or a second copy of it, arrives much
	// later, and the longest such delay.
	late, latest int
}

// totals count what happened, not what was scheduled.
type totals struct {
	Events, Elections, Partitions                         int
	PowerLosses, ProcessCrashes, DiskErrors               int
	Restarts, TornTails, Truncations, Snapshots, Installs int
	Batches, Reads, FailedReads, Writes, Retried          int
	// Faults that hit a truncation, and faults in recovery by the kind of call.
	TruncateFaults, RecoveryCreates, RecoveryWrites, RecoveryRenames int
	// Refusals counts the nodes that stay down, see refused.
	Refusals int
	// Returns counts elections won by a node that had led before, with another
	// leader in between. LateReplies counts replies to a request of an earlier
	// term that reached a node which leads again.
	Returns, LateReplies int
}

func newCluster(seed uint64, count int, open factory) *cluster {
	c := &cluster{settings: settings{segment: 1024, batch: 16, drop: 20, double: 10, delay: 45}, seed: seed, rng: rand.New(rand.NewPCG(seed, 1)), open: open, blocked: make(map[[2]id]bool), calls: make(map[uint64]*rpc), safety: checker{members: count}}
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
		c.totals.Events++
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
	if m.lost {
		return nil
	}
	opts := node.StorageOptions{Dir: "data", ClusterID: "sim", NodeID: m.id, SegmentBytes: c.settings.segment, MaxSnapshotBytes: 64 << 20}
	if m.run == 0 {
		opts.Init = node.InitNew
	} else {
		var err error
		// Only a first boot known to have been interrupted may initialize.
		if !m.initialized {
			opts.Init = node.InitIfEmpty
		}
		if keep {
			c.totals.ProcessCrashes++
			m.fs, err = m.fs.RestartKeepAll()
		} else {
			c.totals.PowerLosses++
			m.fs, err = m.fs.Restart(c.rng)
		}
		if err != nil {
			return err
		}
	}
	m.run++
	m.failed = false
	m.recovering = true
	m.fs.SetInjector(func(op vfs.Op) vfs.Fault {
		var f vfs.Fault
		if m.fault != nil {
			f = m.fault(op)
		}
		if f == vfs.FaultError || f == vfs.FaultErrorKept {
			m.failed = true
			c.totals.DiskErrors++
		}
		if f != vfs.FaultNone {
			c.totals.hit(op.Kind, m.recovering)
		}
		c.log("fs %d/%d #%d kind=%d %s %s len=%d fault=%d", m.id, m.run, op.N, op.Kind, op.Name, op.NewName, op.Len, f)
		return f
	})
	cfg := raft.Config{ID: m.id, ElectionTicksMin: 10, ElectionTicksMax: 20, HeartbeatTicks: 2, MaxBatchBytes: 1 << 20, MaxBatchEntries: c.settings.batch, MaxPendingReads: 64, SnapshotTail: c.settings.tail, Rand: rand.New(rand.NewPCG(c.rng.Uint64(), uint64(m.id)))}
	for _, p := range c.nodes {
		if p != m {
			cfg.Peers = append(cfg.Peers, p.id)
		}
	}
	var err error
	m.live, err = c.open(m.fs, cfg, opts)
	m.recovering = false
	if err != nil {
		if refused(m.fs, err) {
			c.log("node %d stays down: %v", m.id, err)
			c.totals.Refusals++
			m.lost = true
			c.stop(m)
			return nil
		}
		return c.failure(m, err)
	}
	m.initialized = true
	if m.run > 1 {
		c.totals.Restarts++
	}
	if n, ok := m.live.(*simNode); ok && n.storage.Recovery.TornFile != "" {
		c.totals.TornTails++
	}
	if err = c.observe(m); err != nil {
		return err
	}
	c.tick(m, m.run)
	return nil
}

// refused reports whether a node may refuse to start for good. If the directory
// sync after the removal of a truncated segment fails, a later power loss can bring
// the segment back, where it contradicts the log. Recovery cannot tell this from
// corruption (SPEC section 6.6). The filesystem has to confirm that a segment came
// back. Every other refusal is a bug.
func refused(fs vfs.CrashFS, err error) bool {
	return errors.Is(err, wal.ErrCorrupt) &&
		slices.ContainsFunc(fs.Undead(), func(name string) bool { return strings.HasSuffix(name, ".seg") })
}

// hit counts a fault by what it interrupted.
func (t *totals) hit(kind vfs.OpKind, recovering bool) {
	switch {
	case kind == vfs.OpTruncate:
		t.TruncateFaults++
	case !recovering:
	case kind == vfs.OpCreate:
		t.RecoveryCreates++
	case kind == vfs.OpWrite:
		t.RecoveryWrites++
	case kind == vfs.OpRename:
		t.RecoveryRenames++
	}
}

func (c *cluster) tick(m *member, run uint64) {
	c.after(m.tick, fmt.Sprintf("tick %d/%d", m.id, run), func() error {
		if m.run != run || m.live == nil {
			return nil
		}
		c.tick(m, run)
		return c.deliver(m, raft.Tick{})
	})
}
func (c *cluster) stop(m *member) {
	c.log("stop %d/%d", m.id, m.run)
	m.fs.Crash()
	m.live = nil
	m.state = view{}
	m.stalled, m.ticked, m.inbox = false, false, nil
	c.clients.cancel(m)
	c.actors.cancel(m)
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
	// Check now and not only after the event, which may contain more steps. The
	// history then misses only what happened inside one driver batch.
	if err := c.safety.observe(v, c.clients.acks); err != nil {
		return fmt.Errorf("node %d: %w", m.id, err)
	}
	return nil
}
func (c *cluster) step(m *member, events ...raft.Event) error {
	if m.live == nil {
		return nil
	}
	before := m.state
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
	if err = c.safety.verifyApply(m.state, before.applied, out.Apply); err != nil {
		return err
	}
	if n := len(before.log); n > 0 && !holds(m.state, before.log[n-1]) {
		c.totals.Truncations++
	}
	for _, item := range out.Apply {
		if item.Restore != nil {
			c.totals.Installs++
		}
	}
	if err = c.clients.finish(c, m, out, applied); err != nil {
		return err
	}
	if err = c.actors.finish(c, m, out, applied); err != nil {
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

// deliver hands events to a node, or keeps them while it is stalled.
func (c *cluster) deliver(m *member, events ...raft.Event) error {
	if !m.stalled {
		return c.step(m, events...)
	}
	for _, ev := range events {
		if _, ok := ev.(raft.Tick); ok {
			m.ticked = true
		} else {
			m.inbox = append(m.inbox, ev)
		}
	}
	return nil
}
func (c *cluster) resume(m *member) error {
	if !m.stalled {
		return nil
	}
	events := m.inbox
	if m.ticked {
		events = append(events, raft.Tick{})
	}
	m.stalled, m.ticked, m.inbox = false, false, nil
	if len(events) == 0 {
		return nil
	}
	if len(events) > 1 {
		c.totals.Batches++
	}
	if err := c.step(m, events...); err != nil {
		return err
	}
	for _, ev := range events {
		if r, ok := ev.(raft.Recv); ok && r.Call != 0 {
			if err := c.answered(m, r.Call); err != nil {
				return err
			}
		}
	}
	return nil
}

// answered checks that the core answered a request in the same Step.
func (c *cluster) answered(m *member, call uint64) error {
	if _, pending := c.calls[call]; !pending {
		return nil
	}
	delete(c.calls, call)
	if m.live != nil {
		return fmt.Errorf("request %d unanswered", call)
	}
	return nil
}

// holds reports whether the log still has an entry, or a snapshot replaced it.
func holds(v view, e raft.Entry) bool {
	if e.Index <= v.prev.Index {
		return true
	}
	i := e.Index - v.prev.Index - 1
	return i < uint64(len(v.log)) && v.log[i].Term == e.Term
}

func (c *cluster) snapshot(m *member) error {
	if m.live == nil || m.state.applied == 0 {
		return nil
	}
	return c.saveSnapshot(m, m.live.image(), 0)
}

// saveSnapshot stores an image that may be older than the state. The core hears
// about it after the delay, as if a worker had written it.
func (c *cluster) saveSnapshot(m *member, img kv.Image, delay int) error {
	ev, err := m.live.save(img)
	if err != nil {
		return c.failure(m, err)
	}
	if ev == nil {
		return nil
	}
	c.totals.Snapshots++
	if delay == 0 {
		return c.step(m, ev)
	}
	run := m.run
	c.after(delay, fmt.Sprintf("snapshot taken %d/%d", m.id, run), func() error {
		if m.run != run || m.live == nil {
			return nil
		}
		return c.deliver(m, ev)
	})
	return nil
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

// drops counts a partition once it has stopped a message.
func (c *cluster) drops(from, to id) bool {
	if !c.blocked[[2]id{from, to}] {
		return false
	}
	if !c.cut {
		c.cut = true
		c.totals.Partitions++
	}
	return true
}
func (c *cluster) delays(from, to id, msg raft.Message) []int {
	if c.drops(from, to) {
		return nil
	}
	if c.route != nil {
		return c.route(from, to, msg)
	}
	if !c.noisy {
		return []int{1 + c.rng.IntN(3)}
	}
	n := c.settings
	if n.late > 0 && c.rng.IntN(100) < n.late {
		late := 100 + c.rng.IntN(n.latest)
		if c.rng.IntN(3) == 0 {
			return []int{late}
		}
		return []int{1 + c.rng.IntN(n.delay), late}
	}
	switch draw := c.rng.IntN(100); {
	case draw < n.drop:
		return nil
	case draw < n.drop+n.double:
		return []int{1, 5 + c.rng.IntN(2*n.delay)}
	default:
		return []int{1 + c.rng.IntN(n.delay)}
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
			return c.deliver(m, raft.SendFailed{To: s.To, Seq: call.seq})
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
			if dest.live == nil || c.drops(m.id, s.To) {
				return nil
			}
			recv := raft.Recv{From: m.id, Msg: s.Msg}
			if !s.Msg.IsRequest() {
				if dest.run != call.run {
					return nil
				}
				call.replied = true
				if dest.state.Role == raft.Leader && ownTerm(s.Msg) == dest.state.Meta.Term && requestTerm(s.Msg) < dest.state.Meta.Term && requestTerm(s.Msg) != 0 {
					c.totals.LateReplies++
				}
				return c.deliver(dest, recv)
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
			if err := c.deliver(dest, event); err != nil || dest.stalled {
				return err
			}
			return c.answered(dest, recv.Call)
		})
	}
	return nil
}

// requestTerm is the term that a reply to a leader's request echoes, or 0.
func requestTerm(msg raft.Message) uint64 {
	switch m := msg.(type) {
	case raft.AppendResponse:
		return m.RequestTerm
	case raft.SnapshotResponse:
		return m.RequestTerm
	}
	return 0
}

func ownTerm(msg raft.Message) uint64 {
	switch m := msg.(type) {
	case raft.AppendResponse:
		return m.Term
	case raft.SnapshotResponse:
		return m.Term
	}
	return 0
}

// returns counts how often a node won an election after somebody else had led
// since its last time in office.
func (k *checker) returns() int {
	n := 0
	var last id
	led := map[id]bool{}
	for _, term := range slices.Sorted(maps.Keys(k.elected)) {
		l := k.elected[term].ID
		if led[l] && l != last {
			n++
		}
		led[l], last = true, l
	}
	return n
}
