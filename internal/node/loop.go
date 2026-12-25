package node

import (
	"context"
	"errors"
	"time"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/snapshot"
)

// maxGroupBytes ends a batch early. Without it, a batch of large values could
// keep the disk busy for longer than an election timeout.
const maxGroupBytes = 4 << 20

// maxBacklogBytes is how much a follower lets the applier fall behind before it
// refuses more entries. Heartbeats still pass, so it keeps its leader.
const maxBacklogBytes = 64 << 20

// peerEvent is a message or failure from the transport. reply is set for a
// request.
type peerEvent struct {
	event raft.Event
	call  uint64
	reply chan raft.Message
}

// loop is the state of the event-loop goroutine.
type loop struct {
	n      *Node
	lastID raft.RequestID
	// reads are the ones that the core has not answered yet.
	reads map[raft.RequestID]*readRequest
	// ledTerm is the term this node leads, or 0.
	ledTerm uint64
	// last is the state after the last role change.
	last    raft.RoleChange
	started uint64
	won     uint64

	// The current batch.
	events    []raft.Event // from peers and the snapshot worker
	tick      bool
	proposals []*proposal
	newReads  []*readRequest
	calls     map[uint64]chan raft.Message
	bytes     int
}

func (n *Node) runLoop() {
	defer close(n.loopDone)
	l := &loop{
		n: n, reads: map[raft.RequestID]*readRequest{},
		last: raft.RoleChange{Role: raft.Follower, Term: n.Status().Meta.Term},
	}
	defer func() {
		for _, r := range l.reads {
			r.done <- readOutcome{err: ErrReadFailed}
		}
	}()
	n.metrics.Role(l.last.Role.String(), l.last.Term, 0)
	// A Ticker holds one tick at most, so the ticks missed during a stall
	// collapse into one.
	ticker := time.NewTicker(n.opts.Tick)
	defer ticker.Stop()
	for {
		l.reset()
		select {
		case <-n.stopping:
			return
		case <-ticker.C:
			l.tick = true
		case e := <-n.fromPeers:
			l.addPeer(e)
		case s := <-n.taken:
			l.events = append(l.events, s)
		case p := <-n.proposals:
			l.addProposal(p)
		case r := <-n.reads:
			l.newReads = append(l.newReads, r)
		}
		l.gather(ticker.C)
		if err := l.process(); err != nil {
			n.stop(err)
			return
		}
	}
}

func (l *loop) reset() {
	*l = loop{
		n: l.n, lastID: l.lastID, reads: l.reads, ledTerm: l.ledTerm, last: l.last, started: l.started, won: l.won,
		calls: map[uint64]chan raft.Message{},
	}
}

func (l *loop) addPeer(e peerEvent) {
	l.events = append(l.events, e.event)
	if e.reply != nil {
		l.calls[e.call] = e.reply
	}
}

func (l *loop) addProposal(p *proposal) {
	l.proposals = append(l.proposals, p)
	l.bytes += len(p.data)
}

// gather adds what is waiting already, to share one fsync. select picks among
// the ready channels at random, so none of them can starve another.
func (l *loop) gather(ticks <-chan time.Time) {
	n := l.n
	for count := 1; count < n.opts.GroupCommitEvents && l.bytes < maxGroupBytes; count++ {
		select {
		case e := <-n.fromPeers:
			l.addPeer(e)
		case p := <-n.proposals:
			l.addProposal(p)
		case r := <-n.reads:
			l.newReads = append(l.newReads, r)
		case s := <-n.taken:
			l.events = append(l.events, s)
		case <-ticks:
			l.tick = true
		default:
			return
		}
	}
}

// process runs one batch through the driver and hands out the results.
func (l *loop) process() error {
	n := l.n
	// Messages go before the tick: after a stall, a heartbeat that is already
	// here must reset the election timer before the timer moves.
	events := l.events
	if l.tick {
		events = append(events, raft.Tick{})
	}
	firstProposal := l.lastID + 1
	for _, p := range l.proposals {
		l.lastID++
		events = append(events, raft.Propose{ID: l.lastID, Data: p.data})
	}
	firstRead := l.lastID + 1
	for _, r := range l.newReads {
		l.lastID++
		l.reads[l.lastID] = r
		events = append(events, raft.Read{ID: l.lastID})
	}

	out, err := n.driver.Process(events)
	if err != nil {
		// Some of them may be on disk, and could commit after a restart.
		for _, p := range l.proposals {
			p.finish(kv.Result{}, ErrOutcomeUnknown)
		}
		return err
	}
	for _, rc := range out.RoleChanges {
		if rc.ElectionStarted {
			l.started++
		}
		if rc.Role == raft.Leader && rc.Term != l.ledTerm {
			l.won++
		}
	}
	// Published first, so that the answers below carry the state behind them.
	status := &Status{
		Status: n.driver.Status(), LogBytes: n.driver.LogBytes(), ElectionsStarted: l.started, ElectionsWon: l.won,
	}
	if commit := n.Status().CommitIndex; status.CommitIndex != commit {
		n.log.Debug("commit advanced", "from", commit, "to", status.CommitIndex)
	}
	n.status.Store(status)

	// The order here is the one that Output prescribes.
	for _, r := range out.Proposals {
		p := l.proposals[r.ID-firstProposal]
		if r.Accepted {
			n.waiters.add(r.Index, r.Term, p)
		} else {
			p.finish(kv.Result{}, ErrNotLeader)
		}
	}
	if len(out.Apply) > 0 {
		n.queue.push(applyStep{items: out.Apply})
	}
	for _, rc := range out.RoleChanges {
		l.roleChanged(rc)
	}
	for _, r := range out.Reads {
		o := readOutcome{index: r.Index}
		switch {
		case r.OK:
		case r.ID < firstRead:
			o.err = ErrReadFailed // it was accepted, and then the leader was lost
		case r.Leader == n.opts.Raft.ID:
			o.err = ErrOverloaded
		default:
			o.err = ErrNotLeader
		}
		l.reads[r.ID].done <- o
		delete(l.reads, r.ID)
	}
	var requests []raft.Send
	for _, s := range out.Send {
		if s.Call == 0 {
			requests = append(requests, s)
			continue
		}
		l.calls[s.Call] <- s.Msg // has room for the one reply
	}
	if len(requests) > 0 {
		n.peers.Send(requests)
	}
	if l.tick {
		l.report(status)
	}
	return nil
}

// roleChanged logs a change, one line for each kind of event, and tells the
// applier when leadership ended.
func (l *loop) roleChanged(rc raft.RoleChange) {
	n, last := l.n, l.last
	if last.Role == raft.Candidate && rc.Role != raft.Leader {
		n.log.Info("election lost", "term", last.Term)
	}
	if rc.Term != last.Term {
		n.log.Info("term changed", "from", last.Term, "to", rc.Term)
	}
	if rc.ElectionStarted {
		n.log.Info("election started", "term", rc.Term)
		n.metrics.ElectionStarted()
	}
	if rc.Role != last.Role {
		n.log.Info("role changed", "from", last.Role.String(), "to", rc.Role.String(), "term", rc.Term)
	}
	if rc.Role == raft.Leader && rc.Term != l.ledTerm {
		n.log.Info("election won", "term", rc.Term)
		n.metrics.ElectionWon()
	}
	if rc.Leader != last.Leader {
		n.log.Info("leader changed", "from", uint64(last.Leader), "to", uint64(rc.Leader), "term", rc.Term)
	}
	n.metrics.Role(rc.Role.String(), rc.Term, uint64(rc.Leader))
	if l.ledTerm != 0 && (rc.Role != raft.Leader || rc.Term != l.ledTerm) {
		n.queue.push(applyStep{lostTerm: l.ledTerm})
		l.ledTerm = 0
	}
	if rc.Role == raft.Leader {
		l.ledTerm = rc.Term
	}
	l.last = rc
}

func (l *loop) report(s *Status) {
	m := l.n.metrics
	m.Progress(s.CommitIndex, l.n.sm.Applied().Index, s.LastIndex, s.LogBytes)
	st := l.n.sm.Stats()
	m.State(st.Keys, st.Bytes, st.Sessions)
	for _, p := range s.Peers {
		if p.MatchIndex == 0 {
			continue // not known yet, and the whole log would be a wrong guess
		}
		m.Peer(uint64(p.ID), s.LastIndex-min(p.MatchIndex, s.LastIndex), p.Reachable)
	}
}

// HandleRequest implements transport.Handler.
func (n *Node) HandleRequest(ctx context.Context, from raft.NodeID, req raft.Message) (raft.Message, error) {
	if a, ok := req.(raft.AppendRequest); ok && len(a.Entries) > 0 && n.queue.backlog() > maxBacklogBytes {
		return nil, errBacklog
	}
	e := peerEvent{call: n.lastCall.Add(1), reply: make(chan raft.Message, 1)}
	e.event = raft.Recv{From: from, Call: e.call, Msg: req}
	if err := n.fromPeer(ctx, e); err != nil {
		// The core never saw it, so nobody else will remove a staged file.
		if s, ok := req.(raft.SnapshotRequest); ok {
			err = errors.Join(err, n.storage.Snapshots.Discard(snapshot.StagedID(s.Staged)))
		}
		return nil, err
	}
	select {
	case m := <-e.reply:
		return m, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-n.stopping:
		return nil, ErrShuttingDown
	}
}

func (n *Node) fromPeer(ctx context.Context, e peerEvent) error {
	select {
	case n.fromPeers <- e:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-n.stopping:
		return ErrShuttingDown
	}
}

// HandleResponse implements transport.Handler.
func (n *Node) HandleResponse(from raft.NodeID, resp raft.Message) {
	_ = n.fromPeer(context.Background(), peerEvent{event: raft.Recv{From: from, Msg: resp}}) // fails only when stopping
}

// HandleSendFailed implements transport.Handler.
func (n *Node) HandleSendFailed(to raft.NodeID, seq uint64) {
	n.metrics.PeerFailed(uint64(to))
	_ = n.fromPeer(context.Background(), peerEvent{event: raft.SendFailed{To: to, Seq: seq}}) // fails only when stopping
}
