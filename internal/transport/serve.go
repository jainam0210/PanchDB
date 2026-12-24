package transport

import (
	"context"
	"errors"
	"io"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/snapshot"
	"github.com/jainam0210/PanchDB/internal/wal"
)

// admit does what every request needs before the core may see it.
func (t *GRPC) admit(h *pb.PeerHeader) (raft.NodeID, error) {
	from, err := t.check(h)
	if err != nil {
		t.log.Warn("refused a peer message", "error", err)
		return 0, status.Error(codes.FailedPrecondition, err.Error())
	}
	if err := t.inbound(from); err != nil {
		return 0, status.Error(codes.Unavailable, err.Error())
	}
	return from, nil
}

// answer gives a request to the core and returns the reply, if the fault wrapper
// lets it out.
func answer[M raft.Message](ctx context.Context, t *GRPC, from raft.NodeID, req raft.Message) (M, error) {
	var none M
	reply, err := t.opts.Handler.HandleRequest(ctx, from, req)
	if err != nil {
		return none, status.Error(codes.Unavailable, err.Error())
	}
	if err := t.outbound(ctx, from); err != nil {
		return none, status.Error(codes.Unavailable, err.Error())
	}
	m, ok := reply.(M)
	if !ok {
		return none, status.Errorf(codes.Internal, "the core answered %T with %T", req, reply)
	}
	return m, nil
}

// PreVote implements pb.RaftPeerServer.
func (t *GRPC) PreVote(ctx context.Context, q *pb.PreVoteRequest) (*pb.PreVoteResponse, error) {
	from, err := t.admit(q.GetHeader())
	if err != nil {
		return nil, err
	}
	m, err := answer[raft.PreVoteResponse](ctx, t, from, raft.PreVoteRequest{
		Seq: q.GetSeq(), Term: q.GetTerm(), LastLogIndex: q.GetLastLogIndex(), LastLogTerm: q.GetLastLogTerm(),
	})
	if err != nil {
		return nil, err
	}
	return &pb.PreVoteResponse{Header: t.header(from), Seq: m.Seq, Term: m.Term, Granted: m.Granted}, nil
}

// RequestVote implements pb.RaftPeerServer.
func (t *GRPC) RequestVote(ctx context.Context, q *pb.RequestVoteRequest) (*pb.RequestVoteResponse, error) {
	from, err := t.admit(q.GetHeader())
	if err != nil {
		return nil, err
	}
	m, err := answer[raft.VoteResponse](ctx, t, from, raft.VoteRequest{
		Seq: q.GetSeq(), Term: q.GetTerm(), LastLogIndex: q.GetLastLogIndex(), LastLogTerm: q.GetLastLogTerm(),
	})
	if err != nil {
		return nil, err
	}
	return &pb.RequestVoteResponse{Header: t.header(from), Seq: m.Seq, Term: m.Term, Granted: m.Granted}, nil
}

// AppendEntries implements pb.RaftPeerServer.
func (t *GRPC) AppendEntries(ctx context.Context, q *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	from, err := t.admit(q.GetHeader())
	if err != nil {
		return nil, err
	}
	req := appendRequestFromPB(q)
	if err := checkAppend(req); err != nil {
		t.log.Error("refused a peer message", "from", uint64(from), "error", err)
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	m, err := answer[raft.AppendResponse](ctx, t, from, req)
	if err != nil {
		return nil, err
	}
	return appendResponseToPB(t.header(from), m), nil
}

// InstallSnapshot implements pb.RaftPeerServer. It stores and verifies the whole
// file before the core hears of it.
func (t *GRPC) InstallSnapshot(stream grpc.ClientStreamingServer[pb.InstallSnapshotRequest, pb.InstallSnapshotResponse]) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	h := first.GetHeader()
	from, err := t.admit(h.GetHeader())
	if err != nil {
		return err
	}
	if h.GetLastIncludedIndex() == 0 || h.GetLastIncludedTerm() == 0 || h.GetLastIncludedTerm() > h.GetTerm() || h.GetSize() > 1<<62 {
		return status.Error(codes.InvalidArgument, "malformed snapshot header")
	}
	t.mu.Lock()
	busy := t.receiving[from]
	t.receiving[from] = true
	t.mu.Unlock()
	if busy {
		return status.Error(codes.Unavailable, "an earlier transfer has not ended yet")
	}
	id, err := t.receive(stream, from, h)
	t.mu.Lock()
	delete(t.receiving, from)
	t.mu.Unlock()
	if errors.Is(err, snapshot.ErrTooLarge) {
		t.tooLarge(from, h)
		return status.Error(codes.ResourceExhausted, err.Error())
	}
	if err != nil {
		t.log.Warn("receiving a snapshot failed", "from", uint64(from), "index", h.GetLastIncludedIndex(), "error", err)
		return status.Error(codes.Unavailable, err.Error())
	}
	m, err := answer[raft.SnapshotResponse](stream.Context(), t, from, raft.SnapshotRequest{
		Seq: h.GetSeq(), Term: h.GetTerm(), Staged: uint64(id),
		LastIncludedIndex: h.GetLastIncludedIndex(), LastIncludedTerm: h.GetLastIncludedTerm(),
	})
	if err != nil {
		return err
	}
	return stream.SendAndClose(snapshotResponseToPB(t.header(from), m))
}

func (t *GRPC) receive(stream grpc.ClientStreamingServer[pb.InstallSnapshotRequest, pb.InstallSnapshotResponse], from raft.NodeID, h *pb.SnapshotHeader) (snapshot.StagedID, error) {
	pos := wal.Position{Index: h.GetLastIncludedIndex(), Term: h.GetLastIncludedTerm()}
	file, err := t.opts.Snapshots.Stage(pos, int64(h.GetSize()))
	if err != nil {
		return 0, err
	}
	var written uint64
	for {
		part, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return file.Finish()
		}
		if err == nil {
			err = t.inbound(from)
		}
		if err == nil && (part.GetChunk() == nil || part.GetChunk().GetOffset() != written) {
			err = errors.New("snapshot chunk out of order")
		}
		if err == nil {
			_, err = file.Write(part.GetChunk().GetData())
			written += uint64(len(part.GetChunk().GetData()))
		}
		if err != nil {
			return 0, errors.Join(err, file.Abort())
		}
	}
}
