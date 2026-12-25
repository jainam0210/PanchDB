package transport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/wal"
)

const (
	maxQueued = 64
	// maxCalls bounds the calls in flight to one peer, transfers apart. One call
	// at a time would not do: a request with entries waits for the peer's fsync,
	// and the heartbeats behind it would come too late.
	maxCalls = 16
	// Every transfer gets this much time, plus its size at a rate that a slow
	// disk can keep up with.
	transferTime = 30 * time.Second
	transferRate = 4 << 20 // bytes per second
)

// peer sends to one other member. The sender goroutine takes requests from the
// queue in order and starts one call for each.
type peer struct {
	t      *GRPC
	id     raft.NodeID
	conn   *grpc.ClientConn
	client pb.RaftPeerClient
	wg     sync.WaitGroup // the sender and its calls
	calls  chan struct{}  // one element per call in flight
	wake   chan struct{}

	mu    sync.Mutex
	queue []raft.Message
	// failed has the sequence numbers of dropped requests. Send must not report
	// them itself: it runs on the event loop, which is also who listens.
	failed []uint64
	// cancelTransfer ends the snapshot transfer in progress.
	cancelTransfer context.CancelFunc

	transfer sync.Mutex // held during a transfer
	// reported is true from the warning about an outage until the peer answers.
	reported atomic.Bool
}

func newPeer(t *GRPC, id raft.NodeID, conn *grpc.ClientConn) *peer {
	return &peer{
		t: t, id: id, conn: conn, client: pb.NewRaftPeerClient(conn),
		calls: make(chan struct{}, maxCalls), wake: make(chan struct{}, 1), cancelTransfer: func() {},
	}
}

func isHeartbeat(m raft.Message) bool {
	a, ok := m.(raft.AppendRequest)
	return ok && len(a.Entries) == 0
}

// enqueue adds a request without waiting. A heartbeat takes the place of one
// that is still queued, because it says the same and more. A request that finds
// the queue full is dropped.
func (p *peer) enqueue(m raft.Message) {
	p.mu.Lock()
	if isHeartbeat(m) {
		if i := slices.IndexFunc(p.queue, isHeartbeat); i >= 0 {
			p.failed = append(p.failed, p.queue[i].Sequence())
			p.queue = slices.Delete(p.queue, i, i+1)
		}
	}
	if len(p.queue) < maxQueued {
		p.queue = append(p.queue, m)
	} else {
		p.failed = append(p.failed, m.Sequence())
	}
	p.mu.Unlock()
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

func (p *peer) takeFailed() (failed []uint64, queued bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	failed, p.failed = p.failed, nil
	return failed, len(p.queue) > 0
}

// pop is called by the sender only, after takeFailed saw a queued request.
func (p *peer) pop() raft.Message {
	p.mu.Lock()
	defer p.mu.Unlock()
	m := p.queue[0]
	p.queue = slices.Delete(p.queue, 0, 1)
	return m
}

func (p *peer) run() {
	for {
		failed, queued := p.takeFailed()
		for _, seq := range failed {
			p.t.opts.Handler.HandleSendFailed(p.id, seq)
		}
		var free chan<- struct{} // nil, and so never ready, if nothing is queued
		if queued {
			free = p.calls
		}
		select {
		case free <- struct{}{}:
			m := p.pop()
			if s, ok := m.(raft.SnapshotRequest); ok {
				<-p.calls // a long transfer must not take a place from the others
				p.startTransfer(s)
				continue
			}
			p.wg.Go(func() {
				defer func() { <-p.calls }()
				p.call(m)
			})
		case <-p.wake:
		case <-p.t.ctx.Done():
			return
		}
	}
}

// failRest ends what is left when the sender and all calls have ended.
func (p *peer) failRest() {
	failed, _ := p.takeFailed()
	for _, m := range p.queue {
		failed = append(failed, m.Sequence())
	}
	p.queue = nil
	for _, seq := range failed {
		p.t.opts.Handler.HandleSendFailed(p.id, seq)
	}
}

// finish ends a request. Every request comes here once, or through takeFailed.
func (p *peer) finish(seq uint64, resp raft.Message, err error) {
	if err != nil {
		// Loud once per outage. While it lasts, every heartbeat fails too. A peer
		// that answers only some requests would begin a new outage each time, so
		// the warnings are also limited.
		level := slog.LevelDebug
		if p.t.ctx.Err() == nil && !p.reported.Load() && p.t.warnings.allow(p.id, "outage") {
			p.reported.Store(true)
			level = slog.LevelWarn
		}
		p.t.log.Log(context.Background(), level, "replication failed: a request to a peer got no response", "peer", uint64(p.id), "error", err)
		p.t.opts.Handler.HandleSendFailed(p.id, seq)
		return
	}
	if p.reported.Swap(false) {
		p.t.log.Info("the peer answers again", "peer", uint64(p.id))
	}
	p.t.opts.Handler.HandleResponse(p.id, resp)
}

func (p *peer) call(m raft.Message) {
	resp, err := p.exchange(m)
	p.finish(m.Sequence(), resp, err)
}

func (p *peer) exchange(m raft.Message) (raft.Message, error) {
	t := p.t
	if err := t.outbound(t.ctx, p.id); err != nil {
		return nil, err
	}
	timeout := t.opts.CallTimeout
	if a, ok := m.(raft.AppendRequest); ok && len(a.Entries) > 0 {
		timeout = t.opts.EntriesTimeout
	} else if ok {
		t.log.Debug("heartbeat", "peer", uint64(p.id), "term", a.Term)
	}
	ctx, cancel := context.WithTimeout(t.ctx, timeout)
	defer cancel()

	var header *pb.PeerHeader
	var resp raft.Message
	var err error
	switch m := m.(type) {
	case raft.PreVoteRequest:
		var r *pb.PreVoteResponse
		r, err = p.client.PreVote(ctx, &pb.PreVoteRequest{
			Header: t.header(p.id), Seq: m.Seq, Term: m.Term, LastLogIndex: m.LastLogIndex, LastLogTerm: m.LastLogTerm,
		})
		header, resp = r.GetHeader(), raft.PreVoteResponse{Seq: r.GetSeq(), Term: r.GetTerm(), Granted: r.GetGranted()}
	case raft.VoteRequest:
		var r *pb.RequestVoteResponse
		r, err = p.client.RequestVote(ctx, &pb.RequestVoteRequest{
			Header: t.header(p.id), Seq: m.Seq, Term: m.Term, LastLogIndex: m.LastLogIndex, LastLogTerm: m.LastLogTerm,
		})
		header, resp = r.GetHeader(), raft.VoteResponse{Seq: r.GetSeq(), Term: r.GetTerm(), Granted: r.GetGranted()}
	case raft.AppendRequest:
		var r *pb.AppendEntriesResponse
		r, err = p.client.AppendEntries(ctx, appendRequestToPB(t.header(p.id), m))
		header, resp = r.GetHeader(), appendResponseFromPB(r)
	default:
		return nil, fmt.Errorf("transport: cannot send %T", m)
	}
	if err != nil {
		return nil, err
	}
	return resp, p.accept(header, m, resp)
}

// accept checks where a reply comes from and that it answers the request. The
// request fails otherwise, and the core never sees the reply.
func (p *peer) accept(h *pb.PeerHeader, req, reply raft.Message) error {
	if err := p.t.check(h); err != nil {
		return err
	}
	if from := raft.NodeID(h.GetFrom()); from != p.id {
		return fmt.Errorf("node %d answered for node %d", from, p.id)
	}
	if err := checkReply(req, reply); err != nil {
		return err
	}
	return p.t.inbound(p.id)
}

// startTransfer sends a snapshot in the background, one at a time. The core asks
// for a second one only after it lost and won leadership, and then the answer to
// the first is of no use any more. So the first is cancelled.
func (p *peer) startTransfer(m raft.SnapshotRequest) {
	ctx, cancel := context.WithCancel(p.t.ctx)
	p.mu.Lock()
	p.cancelTransfer()
	p.cancelTransfer = cancel
	p.mu.Unlock()
	p.wg.Go(func() {
		defer cancel()
		p.transfer.Lock()
		defer p.transfer.Unlock()
		start := time.Now()
		resp, err := p.sendSnapshot(ctx, m)
		if err == nil {
			p.t.log.Info("snapshot sent", "peer", uint64(p.id), "index", m.LastIncludedIndex, "duration", time.Since(start))
		}
		p.finish(m.Seq, resp, err)
	})
}

func (p *peer) sendSnapshot(ctx context.Context, m raft.SnapshotRequest) (resp raft.Message, err error) {
	t := p.t
	if err := t.outbound(ctx, p.id); err != nil {
		return nil, err
	}
	file, info, err := t.opts.Snapshots.OpenRaw(wal.Position{Index: m.LastIncludedIndex, Term: m.LastIncludedTerm})
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	ctx, cancel := context.WithTimeout(ctx, transferTime+time.Duration(info.Size/transferRate)*time.Second)
	defer cancel()
	stream, err := p.client.InstallSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	send := func(part *pb.InstallSnapshotRequest) error {
		if err := t.cutOutbound(p.id); err != nil {
			return err
		}
		return stream.Send(part)
	}
	err = send(&pb.InstallSnapshotRequest{Part: &pb.InstallSnapshotRequest_Header{Header: &pb.SnapshotHeader{
		Header: t.header(p.id), Seq: m.Seq, Term: m.Term, Size: uint64(info.Size),
		LastIncludedIndex: m.LastIncludedIndex, LastIncludedTerm: m.LastIncludedTerm,
	}}})
	var offset uint64
	for err == nil {
		// A new buffer each time, because gRPC may still use the last one.
		chunk := make([]byte, chunkBytes)
		n, readErr := io.ReadFull(file, chunk)
		if n > 0 {
			err = send(&pb.InstallSnapshotRequest{Part: &pb.InstallSnapshotRequest_Chunk{Chunk: &pb.SnapshotChunk{Offset: offset, Data: chunk[:n]}}})
			offset += uint64(n)
		}
		if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
			break
		}
		err = errors.Join(err, readErr)
	}
	// io.EOF means that the peer ended the call, and the reason comes next.
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	r, err := stream.CloseAndRecv()
	if err != nil {
		return nil, err
	}
	resp = snapshotResponseFromPB(r)
	return resp, p.accept(r.GetHeader(), m, resp)
}
