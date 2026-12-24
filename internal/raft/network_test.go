package raft

import (
	"flag"
	"fmt"
	"hash"
	"hash/fnv"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
)

// This file runs a small cluster in one goroutine. Every choice comes from one
// seed. The harness plays the driver, the disk and the network. It is not the
// simulator of SPEC section 13: there are no files, only their contents.

var (
	seedFlag  = flag.Uint64("seed", 0, "run TestRandomNetwork with this seed only")
	seedsFlag = flag.Uint64("seeds", 100, "number of seeds for each cluster size in TestRandomNetwork")
)

const netSteps = 8000

func TestRandomNetwork(t *testing.T) {
	first, last := uint64(1), *seedsFlag
	if *seedFlag != 0 {
		first, last = *seedFlag, *seedFlag
	}
	for _, size := range []int{1, 3, 5} {
		t.Run(fmt.Sprintf("%d nodes", size), func(t *testing.T) {
			t.Parallel()
			var mu sync.Mutex
			total := map[string]int{}
			t.Run("seeds", func(t *testing.T) {
				// Each worker takes every eighth seed. The runs share nothing.
				const workers = 8
				for i := range uint64(workers) {
					t.Run(fmt.Sprint(i), func(t *testing.T) {
						t.Parallel()
						for seed := first + i; seed <= last; seed += workers {
							w := runNetwork(t, size, seed, false)
							mu.Lock()
							for k, v := range w.seen {
								total[k] += v
							}
							mu.Unlock()
						}
					})
				}
			})
			t.Logf("seeds %d to %d: %v", first, last, total)
			// A run in which nothing happens proves nothing.
			want := []string{"commit", "read ok", "crash", "crash in a batch", "snapshot", "elected"}
			if size > 1 {
				want = append(want, "truncate", "read failed", "install", "install, suffix kept", "duplicate", "drop", "timeout", "partition", "stale leader")
			}
			for _, k := range want {
				if last-first >= 99 && total[k] == 0 {
					t.Errorf("no %q in any run", k)
				}
			}
		})
	}
}

func TestSameSeedSameTrace(t *testing.T) {
	t.Parallel()
	for seed := uint64(1); seed <= 3; seed++ {
		a, b := runNetwork(t, 5, seed, true), runNetwork(t, 5, seed, true)
		equal(t, "trace hash", a.hash.Sum64(), b.hash.Sum64())
		if c := runNetwork(t, 5, seed+100, true); c.hash.Sum64() == a.hash.Sum64() {
			t.Fatal("two seeds gave the same trace")
		}
	}
}

type packetKind uint8

const (
	pktRequest packetKind = iota
	pktResponse
	pktFailed // tells the sender that its call failed
)

type packet struct {
	kind     packetKind
	from, to NodeID
	msg      Message
	seq      uint64
	run      int // of the node that made the request
}

// netCall is a request that was delivered and not answered yet.
type netCall struct {
	from, to NodeID
	seq      uint64
	run      int
}

// netNode is a node and its disk. disk is what survives a crash.
type netNode struct {
	id      NodeID
	core    *Core // nil while down
	run     int
	disk    Restored
	inbox   []Event
	applied uint64
	reads   map[RequestID]uint64 // the commit index each result must reach
}

type network struct {
	t       *testing.T
	seed    uint64
	size    int
	rng     *rand.Rand
	nodes   []*netNode // nodes[i] has ID i + 1
	packets []packet
	calls   map[uint64]netCall
	blocked map[[2]NodeID]bool
	healed  bool
	slow    NodeID // its clock runs at a fifth of the speed

	nextID uint64 // calls, proposals, reads, staged files

	// Global history for the checks. committed[i] is the entry at index i + 1,
	// and committedIn the term of the leader that committed it.
	committed   []Entry
	committedIn []uint64
	leaders     map[uint64]NodeID
	leading     map[NodeID]uint64

	// trace holds the last events. They are only formatted on a failure, or for
	// the hash, because that takes most of the time of a run.
	trace []func() string
	hash  hash.Hash64 // nil if not wanted
	seen  map[string]int
}

func runNetwork(t *testing.T, size int, seed uint64, hashed bool) *network {
	w := &network{
		t: t, seed: seed, size: size, rng: rand.New(rand.NewPCG(seed, uint64(size))),
		calls: map[uint64]netCall{}, blocked: map[[2]NodeID]bool{},
		leaders: map[uint64]NodeID{}, leading: map[NodeID]uint64{},
		seen: map[string]int{},
	}
	if hashed {
		w.hash = fnv.New64a()
	}
	w.slow = NodeID(w.rng.IntN(size + 1))
	defer func() {
		if p := recover(); p != nil {
			w.fail("panic: %v", p)
		}
	}()
	for id := NodeID(1); id <= NodeID(size); id++ {
		w.nodes = append(w.nodes, &netNode{id: id})
		w.start(w.nodes[id-1])
	}
	for range netSteps {
		w.randomStep()
	}
	w.checkLogs()
	w.heal()
	return w
}

func (w *network) fail(format string, args ...any) {
	w.t.Helper()
	var lines []string
	for _, f := range w.trace {
		lines = append(lines, f())
	}
	w.t.Fatalf("seed %d, %d nodes: %s\nlast events:\n%s\nreplay: go test ./internal/raft -run TestRandomNetwork -seed=%d",
		w.seed, w.size, fmt.Sprintf(format, args...), strings.Join(lines, "\n"), w.seed)
}

func (w *network) log(format string, args ...any) {
	w.event(func() string { return fmt.Sprintf(format, args...) })
}

func (w *network) event(f func() string) {
	if w.hash != nil {
		w.hash.Write([]byte(f()))
	}
	w.trace = append(w.trace, f)
	if len(w.trace) > 40 {
		w.trace = w.trace[1:]
	}
}

func (w *network) chance(percent float64) bool { return w.rng.Float64()*100 < percent }

func (w *network) id() uint64 {
	w.nextID++
	return w.nextID
}

// --- the schedule -------------------------------------------------------------

func (w *network) randomStep() {
	n := w.nodes[w.rng.IntN(w.size)]
	switch r := w.rng.Float64() * 100; {
	case r < 40:
		if n.id != w.slow || w.chance(20) {
			w.give(n, Tick{})
		}
	case r < 85:
		w.deliverOne()
	case r < 91:
		w.propose(n)
	case r < 95:
		w.read(n)
	case r < 97:
		w.snapshot(n)
	case r < 97.15:
		w.changeLinks()
	case r < 97.35:
		w.crash(n)
	case r < 97.8:
		w.offerSnapshot(n)
	default:
		if n.core == nil {
			w.start(n)
		}
	}
	if w.chance(2) {
		w.checkLogs()
	}
}

// give queues an event. Often the node handles its queue at once, and sometimes
// events collect, and share a sync.
func (w *network) give(n *netNode, ev Event) {
	if n.core == nil {
		return
	}
	n.inbox = append(n.inbox, ev)
	if w.chance(60) {
		w.process(n)
	}
}

func (w *network) propose(n *netNode) {
	id := w.id()
	w.give(n, Propose{ID: RequestID(id), Data: fmt.Appendf(nil, "%d", id)})
}

func (w *network) read(n *netNode) {
	if n.core == nil {
		return
	}
	id := RequestID(w.id())
	// Whatever was committed anywhere before the read began must be visible.
	n.reads[id] = uint64(len(w.committed))
	w.give(n, Read{ID: id})
}

func (w *network) snapshot(n *netNode) {
	if n.core == nil || n.applied <= n.disk.SnapshotIndex {
		return
	}
	index := n.disk.SnapshotIndex + 1 + w.rng.Uint64N(n.applied-n.disk.SnapshotIndex)
	n.disk.SnapshotIndex, n.disk.SnapshotTerm = index, w.committed[index-1].Term
	w.seen["snapshot"]++
	w.give(n, SnapshotTaken{Index: index, Term: n.disk.SnapshotTerm})
}

// offerSnapshot sends a leader's snapshot to a peer that may not need it. The
// core asks for a transfer only when entries are gone, so a peer that has the
// entries but does not know that they are committed is too rare to wait for.
func (w *network) offerSnapshot(n *netNode) {
	term, ok := w.leading[n.id]
	if to := NodeID(w.rng.IntN(w.size) + 1); ok && to != n.id && n.disk.SnapshotIndex > 0 {
		w.packets = append(w.packets, packet{kind: pktRequest, from: n.id, to: to, run: n.run, msg: SnapshotRequest{
			Term: term, LastIncludedIndex: n.disk.SnapshotIndex, LastIncludedTerm: n.disk.SnapshotTerm,
		}})
	}
}

// changeLinks heals the network, cuts single directions, or splits it.
func (w *network) changeLinks() {
	clear(w.blocked)
	kind := w.rng.IntN(3)
	side := w.rng.IntN(1 << w.size)
	for a := range w.size {
		for b := range w.size {
			cut := kind == 1 && w.chance(30) || kind == 2 && side>>a&1 != side>>b&1
			if a != b && cut {
				w.blocked[[2]NodeID{NodeID(a + 1), NodeID(b + 1)}] = true
				w.seen["partition"]++
			}
		}
	}
	w.log("links: kind %d, side %b", kind, side)
}

func (w *network) crash(n *netNode) {
	if n.core == nil {
		return
	}
	w.log("%d crashes", n.id)
	w.seen["crash"]++
	n.core, n.inbox = nil, nil
	delete(w.leading, n.id)
	// The peers see their calls to this node fail.
	for _, id := range slices.Sorted(maps.Keys(w.calls)) {
		if c := w.calls[id]; c.to == n.id {
			w.packets = append(w.packets, packet{kind: pktFailed, from: n.id, to: c.from, seq: c.seq, run: c.run})
			delete(w.calls, id)
		}
	}
}

func (w *network) start(n *netNode) {
	d := &n.disk
	// SPEC section 6.5, step 5: a crash during an installation leaves the old
	// log next to the new snapshot.
	l := raftLog{prevIndex: d.PrevIndex, prevTerm: d.PrevTerm, entries: d.Entries}
	if !l.matches(d.SnapshotIndex, d.SnapshotTerm) {
		w.seen["log discarded at restart"]++
		d.PrevIndex, d.PrevTerm, d.Entries = d.SnapshotIndex, d.SnapshotTerm, nil
	}
	n.run++
	cfg := testConfig(n.id, w.size)
	cfg.MaxBatchEntries, cfg.SnapshotTail = 3, 3
	cfg.Rand = rand.New(rand.NewPCG(w.seed<<8|uint64(n.id), uint64(n.run)))
	n.core = New(cfg, *d)
	n.applied = d.SnapshotIndex
	n.reads = map[RequestID]uint64{}
	w.log("%d starts: %+v", n.id, n.core.Status())
}

func (w *network) deliverOne() {
	if len(w.packets) == 0 {
		return
	}
	i := w.rng.IntN(len(w.packets))
	p := w.packets[i]
	if p.kind == pktRequest && !w.healed {
		_, transfer := p.msg.(SnapshotRequest)
		late := w.chance(3)
		if transfer {
			late = w.chance(20)
		}
		if late {
			// The caller gives up, but the request still arrives later.
			w.seen["timeout"]++
			w.packets = append(w.packets, packet{kind: pktFailed, from: p.to, to: p.from, seq: p.seq, run: p.run})
			return
		}
		if transfer && w.chance(80) {
			return // transfers take long
		}
	}
	if p.kind != pktFailed && !w.healed && w.chance(5) {
		w.seen["duplicate"]++ // deliver it, and keep it
	} else {
		w.packets[i] = w.packets[len(w.packets)-1]
		w.packets = w.packets[:len(w.packets)-1]
	}
	to := w.nodes[p.to-1]
	if p.kind == pktFailed {
		if to.run == p.run {
			w.give(to, SendFailed{To: p.from, Seq: p.seq})
		}
		return
	}
	if to.core == nil || w.blocked[[2]NodeID{p.from, p.to}] || !w.healed && w.chance(5) {
		w.seen["drop"]++
		// Either way the call failed, for the node that made the request.
		if p.kind == pktRequest {
			p.from, p.to = p.to, p.from
		}
		p.kind = pktFailed
		w.packets = append(w.packets, p)
		return
	}
	if p.kind == pktResponse {
		// It may even reach a later run of the node.
		w.give(to, Recv{From: p.from, Msg: p.msg})
		return
	}
	call := w.id()
	if m, ok := p.msg.(SnapshotRequest); ok {
		if !w.healed && w.chance(20) {
			// It restarted while the transfer was on its way. Its commit index
			// is lower again, but its log is not.
			w.crash(to)
			w.start(to)
		}
		m.Staged = call
		p.msg = m
	}
	w.calls[call] = netCall{from: p.from, to: p.to, seq: p.seq, run: p.run}
	w.give(to, Recv{From: p.from, Call: call, Msg: p.msg})
}

// --- the driver ---------------------------------------------------------------

// process does what node.Driver.Process must do, with disk changes in the same
// order. A crash can happen before any of them, and then nothing is released.
func (w *network) process(n *netNode) {
	events := n.inbox
	n.inbox = nil
	crashAt := -1
	if !w.healed && w.chance(0.5) {
		crashAt = w.rng.IntN(4)
	}
	ops := 0
	change := func(f func()) bool {
		if ops == crashAt {
			return false
		}
		ops++
		f()
		return true
	}
	var merged []Entry
	appended := false
	flush := func() bool {
		if len(merged) == 0 {
			return true
		}
		ok := change(func() { n.disk.Entries = append(slices.Clone(n.disk.Entries), merged...) })
		if !ok {
			// A long append may take several frames.
			kept := merged[:w.rng.IntN(len(merged)+1)]
			n.disk.Entries = append(slices.Clone(n.disk.Entries), kept...)
		}
		merged = nil
		appended = true
		return ok
	}
	crashed := func() {
		w.seen["crash in a batch"]++
		w.crash(n)
	}

	var held []Effects
	var states []Status
	var compactTo uint64
	for _, ev := range events {
		fx := w.step(n, ev)
		held, states = append(held, fx), append(states, n.core.Status())
		if fx.Meta != nil || fx.Install != nil || fx.TruncateFrom != 0 {
			if !flush() {
				crashed()
				return
			}
		}
		ok := true
		if fx.Meta != nil {
			ok = change(func() { n.disk.Meta = *fx.Meta })
		}
		if in := fx.Install; ok && in != nil {
			ok = change(func() { n.disk.SnapshotIndex, n.disk.SnapshotTerm = in.Index, in.Term })
			if ok && !in.KeepSuffix {
				ok = change(func() { n.disk.PrevIndex, n.disk.PrevTerm, n.disk.Entries = in.Index, in.Term, nil })
			}
		}
		if ok && fx.TruncateFrom != 0 {
			ok = change(func() { n.disk.Entries = n.disk.Entries[:fx.TruncateFrom-n.disk.PrevIndex-1] })
		}
		if !ok {
			crashed()
			return
		}
		merged = append(merged, fx.Append...)
		compactTo = max(compactTo, fx.CompactTo)
	}
	if !flush() {
		crashed()
		return
	}
	// Also if a later event of the batch forced the append out earlier.
	if appended {
		s := n.core.Status()
		fx := w.step(n, Persisted{Index: s.LastIndex, Term: s.LastTerm})
		if fx.Meta != nil || fx.Install != nil || fx.TruncateFrom != 0 || fx.Append != nil || fx.CompactTo != 0 {
			w.fail("Persisted caused a disk change: %+v", fx)
		}
		held, states = append(held, fx), append(states, n.core.Status())
	}
	if d := &n.disk; compactTo > d.PrevIndex {
		// Only whole segments go, so the disk may keep more than the core.
		drop := w.rng.Uint64N(compactTo - d.PrevIndex + 1)
		if drop > 0 {
			d.PrevTerm = d.Entries[drop-1].Term
			d.PrevIndex += drop
			d.Entries = slices.Clone(d.Entries[drop:])
		}
	}
	w.checkDisk(n)
	for i, fx := range held {
		w.release(n, fx, states[i])
	}
}

// step runs one event and checks what must hold for each Step alone.
func (w *network) step(n *netNode, ev Event) Effects {
	before := n.core.Status()
	w.log("%d <- %T%+v", n.id, ev, ev)
	fx := n.core.Step(ev)
	after := n.core.Status()
	w.event(func() string { return fmt.Sprintf("%d -> %s, %+v", n.id, describe(fx), after) })

	replies := 0
	for _, s := range fx.Send {
		if s.Call == 0 {
			if !s.Msg.IsRequest() {
				w.fail("a response without a call: %+v", s)
			}
			continue
		}
		replies++
		r, ok := ev.(Recv)
		if !ok || s.Call != r.Call || s.To != r.From || s.Msg.IsRequest() || s.Msg.Sequence() != r.Msg.Sequence() {
			w.fail("reply %+v does not answer %+v", s, ev)
		}
	}
	if r, ok := ev.(Recv); ok {
		w.checkEcho(r.Msg, fx.Send)
	}
	if r, ok := ev.(Recv); ok && r.Msg.IsRequest() != (replies == 1) || replies > 1 {
		w.fail("%d replies to %+v", replies, ev)
	}
	if _, ok := ev.(Propose); ok != (len(fx.Proposals) == 1) {
		w.fail("%d proposal results for %+v", len(fx.Proposals), ev)
	}
	if after.Meta.Term < before.Meta.Term || after.CommitIndex < before.CommitIndex {
		w.fail("term or commit index went back: %+v, then %+v", before, after)
	}
	if after.Meta.Term == before.Meta.Term && before.Meta.VotedFor != 0 && after.Meta.VotedFor != before.Meta.VotedFor {
		w.fail("the vote changed within a term: %+v, then %+v", before, after)
	}
	if before.Role == Leader && after.Role == Leader && (fx.TruncateFrom != 0 || fx.Install != nil) {
		w.fail("a leader changed its own log: %+v", fx)
	}
	if fx.TruncateFrom != 0 {
		w.seen["truncate"]++
	}
	if fx.Install != nil {
		w.seen["install"]++
		if fx.Install.KeepSuffix {
			w.seen["install, suffix kept"]++
		}
	}
	return fx
}

// checkEcho: a reply to a leader's request names the term of that request.
func (w *network) checkEcho(req Message, sends []Send) {
	for _, s := range sends {
		switch m := s.Msg.(type) {
		case AppendResponse:
			if m.RequestTerm != req.(AppendRequest).Term {
				w.fail("reply %+v to %+v", m, req)
			}
		case SnapshotResponse:
			if m.RequestTerm != req.(SnapshotRequest).Term {
				w.fail("reply %+v to %+v", m, req)
			}
		}
	}
}

// describe prints effects without pointers, which differ between runs.
func describe(fx Effects) string {
	var b strings.Builder
	if fx.Meta != nil {
		fmt.Fprintf(&b, "meta%+v ", *fx.Meta)
	}
	if fx.Install != nil {
		fmt.Fprintf(&b, "install%+v ", *fx.Install)
	}
	if fx.RoleChange != nil {
		fmt.Fprintf(&b, "role%+v ", *fx.RoleChange)
	}
	fmt.Fprintf(&b, "truncate %d append %+v commit %d proposals %+v reads %+v compact %d send",
		fx.TruncateFrom, fx.Append, fx.Commit, fx.Proposals, fx.Reads, fx.CompactTo)
	for _, s := range fx.Send {
		fmt.Fprintf(&b, " %d/%d:%T%+v", s.To, s.Call, s.Msg, s.Msg)
	}
	return b.String()
}

// release makes the effects of one Step visible. s is the state after it.
func (w *network) release(n *netNode, fx Effects, s Status) {
	if fx.RoleChange != nil {
		w.checkLeadership(n, *fx.RoleChange)
	}
	if fx.Commit != 0 {
		w.checkCommit(n, fx, s)
	}
	for _, r := range fx.Reads {
		floor, ok := n.reads[r.ID]
		if !ok {
			w.fail("node %d answered read %d twice, or never got it", n.id, r.ID)
		}
		delete(n.reads, r.ID)
		if !r.OK {
			w.seen["read failed"]++
			continue
		}
		w.seen["read ok"]++
		if r.Index < floor {
			w.fail("node %d answers read %d at index %d, but %d was committed before it began", n.id, r.ID, r.Index, floor)
		}
	}
	for _, snd := range fx.Send {
		p := packet{kind: pktRequest, from: n.id, to: snd.To, msg: snd.Msg, seq: snd.Msg.Sequence(), run: n.run}
		if snd.Call != 0 {
			p.kind, p.run = pktResponse, w.calls[snd.Call].run
			delete(w.calls, snd.Call)
		}
		w.packets = append(w.packets, p)
	}
}

// --- the checks ---------------------------------------------------------------

func (w *network) checkLeadership(n *netNode, rc RoleChange) {
	if rc.Role != Leader {
		delete(w.leading, n.id)
		return
	}
	// Election safety.
	if other, ok := w.leaders[rc.Term]; ok && other != n.id {
		w.fail("nodes %d and %d both lead term %d", other, n.id, rc.Term)
	}
	w.leaders[rc.Term] = n.id
	w.leading[n.id] = rc.Term
	w.seen["elected"]++
	if len(w.leading) > 1 {
		w.seen["stale leader"]++
	}
	// Leader completeness: whatever an earlier leader committed is here.
	d := n.disk
	for i, e := range w.committed {
		if w.committedIn[i] >= rc.Term || e.Index <= d.PrevIndex {
			continue
		}
		if e.Index > d.PrevIndex+uint64(len(d.Entries)) || !sameEntry(d.Entries[e.Index-d.PrevIndex-1], e) {
			w.fail("node %d leads term %d without the committed entry %+v", n.id, rc.Term, e)
		}
	}
}

// checkCommit is state-machine safety: every node applies the same entries.
func (w *network) checkCommit(n *netNode, fx Effects, s Status) {
	if fx.Commit <= n.applied {
		w.fail("node %d: commit %d, but %d is applied", n.id, fx.Commit, n.applied)
	}
	if in := fx.Install; in != nil {
		if in.Index > uint64(len(w.committed)) || w.committed[in.Index-1].Term != in.Term {
			w.fail("node %d installs %+v, which was not committed", n.id, *in)
		}
		n.applied = in.Index
	}
	for n.applied < fx.Commit {
		n.applied++
		if n.applied <= n.disk.PrevIndex {
			continue // compacted or replaced later in the same batch
		}
		e := n.disk.Entries[n.applied-n.disk.PrevIndex-1]
		if n.applied > uint64(len(w.committed)) {
			w.committed = append(w.committed, e)
			w.committedIn = append(w.committedIn, s.Meta.Term)
			w.seen["commit"]++
		} else if !sameEntry(w.committed[n.applied-1], e) {
			w.fail("node %d applies %+v, but %+v was applied there", n.id, e, w.committed[n.applied-1])
		}
	}
}

func sameEntry(a, b Entry) bool {
	return a.Index == b.Index && a.Term == b.Term && a.Type == b.Type && string(a.Data) == string(b.Data)
}

// checkDisk compares the core's memory with what its effects did to the disk.
func (w *network) checkDisk(n *netNode) {
	c, d := n.core, n.disk
	if c.meta != d.Meta {
		w.fail("node %d has %+v, but %+v on disk", n.id, c.meta, d.Meta)
	}
	last := d.PrevIndex + uint64(len(d.Entries))
	if c.log.prevIndex < d.PrevIndex || c.log.lastIndex() != last || c.persisted != last {
		w.fail("node %d holds %d to %d, persisted %d, but %d to %d on disk",
			n.id, c.log.prevIndex, c.log.lastIndex(), c.persisted, d.PrevIndex, last)
	}
	for i, e := range d.Entries[c.log.prevIndex-d.PrevIndex:] {
		if !sameEntry(e, c.log.entries[i]) {
			w.fail("node %d holds %+v, but %+v on disk", n.id, c.log.entries[i], e)
		}
	}
}

// checkLogs is log matching: if two logs share an entry, they are equal up to
// it, as far as both still hold the entries.
func (w *network) checkLogs() {
	for i, a := range w.nodes {
		for _, b := range w.nodes[:i] {
			lo := max(a.disk.PrevIndex, b.disk.PrevIndex)
			hi := min(a.disk.PrevIndex+uint64(len(a.disk.Entries)), b.disk.PrevIndex+uint64(len(b.disk.Entries)))
			shared := false
			for x := hi; x > lo; x-- {
				ea, eb := a.disk.Entries[x-a.disk.PrevIndex-1], b.disk.Entries[x-b.disk.PrevIndex-1]
				if ea.Term == eb.Term {
					shared = true
				}
				if shared && !sameEntry(ea, eb) {
					w.fail("logs of %d and %d share a later entry, but differ at %d: %+v, %+v", a.id, b.id, x, ea, eb)
				}
			}
		}
	}
}

// heal ends all faults. The cluster must then elect a leader, commit a new entry
// and converge.
func (w *network) heal() {
	w.healed = true
	clear(w.blocked)
	for _, n := range w.nodes {
		if n.core == nil {
			w.start(n)
		}
	}
	const bound = 20 * testElectionMax
	proposed := uint64(0)
	for tick := range bound {
		for _, n := range w.nodes {
			n.inbox = append(n.inbox, Tick{})
			w.process(n)
		}
		for i := len(w.packets) * 3; i > 0 && len(w.packets) > 0; i-- {
			w.deliverOne()
		}
		for _, n := range w.nodes {
			if len(n.inbox) > 0 {
				w.process(n)
			}
		}
		if proposed == 0 {
			// Wait until the last faults have settled.
			for _, n := range w.nodes {
				if s := n.core.Status(); tick > bound/2 && s.Role == Leader && proposed == 0 {
					proposed = s.LastIndex + 1
					n.inbox = append(n.inbox, Propose{ID: RequestID(w.id()), Data: []byte("last")})
					w.process(n)
				}
			}
			continue
		}
		if w.converged(proposed) {
			w.checkLogs()
			return
		}
	}
	var states []string
	for _, n := range w.nodes {
		states = append(states, fmt.Sprintf("%+v, %d reads open", n.core.Status(), len(n.reads)))
	}
	w.fail("not converged %d ticks after the faults ended:\n%s", bound, strings.Join(states, "\n"))
}

func (w *network) converged(through uint64) bool {
	for _, n := range w.nodes {
		s := n.core.Status()
		if n.applied < through || s.CommitIndex != s.LastIndex || s.LastIndex != uint64(len(w.committed)) || len(n.reads) > 0 {
			return false
		}
	}
	return true
}
