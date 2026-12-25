package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/node"
	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/internal/server/apierr"
)

// The handlers only translate. A write is checked against the limits, proposed,
// and answered with what applying it gave. In particular, no handler may look at
// the state to decide about a write: another write may be ahead of it in the log.

// header describes this node. applied is the state behind the reply.
func (s *Server) header(applied uint64) *pb.ResponseHeader {
	return s.headerOf(s.node.Status(), applied)
}

func (s *Server) headerOf(st node.Status, applied uint64) *pb.ResponseHeader {
	return &pb.ResponseHeader{NodeId: s.cfg.NodeID, Term: st.Meta.Term, AppliedIndex: applied, LeaderHint: uint64(st.Leader)}
}

func (s *Server) headerNow() *pb.ResponseHeader { return s.header(s.node.Machine().Applied().Index) }

func (s *Server) fail(r pb.ErrorReason, msg string) error { return apierr.New(r, s.headerNow(), msg) }

func (s *Server) invalid(err error) error {
	return s.fail(pb.ErrorReason_ERROR_REASON_INVALID, err.Error())
}

var reasons = []struct {
	err    error
	reason pb.ErrorReason
}{
	{node.ErrNotLeader, pb.ErrorReason_ERROR_REASON_NOT_LEADER},
	{node.ErrOverloaded, pb.ErrorReason_ERROR_REASON_OVERLOADED},
	{node.ErrProposalDropped, pb.ErrorReason_ERROR_REASON_PROPOSAL_DROPPED},
	{node.ErrOutcomeUnknown, pb.ErrorReason_ERROR_REASON_OUTCOME_UNKNOWN},
	{node.ErrReadFailed, pb.ErrorReason_ERROR_REASON_READ_FAILED},
	{node.ErrShuttingDown, pb.ErrorReason_ERROR_REASON_SHUTTING_DOWN},
	{kv.ErrInvalid, pb.ErrorReason_ERROR_REASON_INVALID},
}

// failed translates an error of the node. An error without a reason, such as an
// ended context, has no ErrorDetail, and so counts as an unknown outcome.
func (s *Server) failed(err error) error {
	for _, r := range reasons {
		if errors.Is(err, r.err) {
			return s.fail(r.reason, err.Error())
		}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err).Err()
	}
	return status.Error(codes.Internal, err.Error())
}

func (s *Server) write(ctx context.Context, c kv.Command) (kv.Result, error) {
	if err := s.cfg.Limits.KVLimits().Check(c); err != nil {
		return kv.Result{}, s.invalid(err)
	}
	r, err := s.node.Propose(ctx, c)
	if err != nil {
		return kv.Result{}, s.failed(err)
	}
	switch r.Status {
	case kv.ResultOK:
		return r, nil
	case kv.ResultSessionExpired:
		return kv.Result{}, s.fail(pb.ErrorReason_ERROR_REASON_SESSION_EXPIRED, "session is unknown or was evicted")
	case kv.ResultStaleRequest:
		return kv.Result{}, s.fail(pb.ErrorReason_ERROR_REASON_STALE_REQUEST, "a later write was already applied in this session")
	default:
		return kv.Result{}, status.Errorf(codes.Internal, "unknown result status %d", r.Status)
	}
}

// RegisterSession implements pb.KVServer.
func (s *Server) RegisterSession(ctx context.Context, _ *pb.RegisterSessionRequest) (*pb.RegisterSessionResponse, error) {
	r, err := s.write(ctx, kv.Command{Type: kv.CmdRegisterSession})
	if err != nil {
		return nil, err
	}
	return &pb.RegisterSessionResponse{Header: s.headerNow(), SessionId: r.SessionID}, nil
}

// Put implements pb.KVServer.
func (s *Server) Put(ctx context.Context, q *pb.PutRequest) (*pb.PutResponse, error) {
	r, err := s.write(ctx, kv.Command{
		Type: kv.CmdPut, Session: q.GetId().GetSessionId(), Sequence: q.GetId().GetSequence(),
		Key: q.GetKey(), Value: q.GetValue(),
	})
	if err != nil {
		return nil, err
	}
	return &pb.PutResponse{Header: s.headerNow(), Existed: r.Existed}, nil
}

// Delete implements pb.KVServer.
func (s *Server) Delete(ctx context.Context, q *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	r, err := s.write(ctx, kv.Command{
		Type: kv.CmdDelete, Session: q.GetId().GetSessionId(), Sequence: q.GetId().GetSequence(), Key: q.GetKey(),
	})
	if err != nil {
		return nil, err
	}
	return &pb.DeleteResponse{Header: s.headerNow(), Existed: r.Existed}, nil
}

var currentState = map[kv.CurrentState]pb.CurrentState{
	kv.CurrentNone:     pb.CurrentState_CURRENT_STATE_UNSPECIFIED,
	kv.CurrentAbsent:   pb.CurrentState_CURRENT_STATE_ABSENT,
	kv.CurrentReturned: pb.CurrentState_CURRENT_STATE_RETURNED,
	kv.CurrentOmitted:  pb.CurrentState_CURRENT_STATE_OMITTED,
}

// CompareAndSwap implements pb.KVServer. The comparison happens when the entry is
// applied, never here.
func (s *Server) CompareAndSwap(ctx context.Context, q *pb.CompareAndSwapRequest) (*pb.CompareAndSwapResponse, error) {
	c := kv.Command{
		Type: kv.CmdCAS, Session: q.GetId().GetSessionId(), Sequence: q.GetId().GetSequence(),
		Key: q.GetKey(), Value: q.GetNewValue(),
	}
	switch e := q.GetExpectation().(type) {
	case *pb.CompareAndSwapRequest_ExpectedValue:
		c.Expected = e.ExpectedValue
	case *pb.CompareAndSwapRequest_ExpectAbsent:
		c.ExpectAbsent = e.ExpectAbsent
		if !e.ExpectAbsent {
			return nil, s.invalid(errors.New("invalid request: expect_absent must be true when set"))
		}
	default:
		return nil, s.invalid(errors.New("invalid request: an expected value or expect_absent is required"))
	}
	r, err := s.write(ctx, c)
	if err != nil {
		return nil, err
	}
	return &pb.CompareAndSwapResponse{
		Header: s.headerNow(), Swapped: r.Swapped, CurrentState: currentState[r.Current], CurrentValue: r.CurrentValue,
	}, nil
}

// Batch implements pb.KVServer.
func (s *Server) Batch(ctx context.Context, q *pb.BatchRequest) (*pb.BatchResponse, error) {
	if limit := s.cfg.Limits.BatchOps; len(q.GetOps()) > limit {
		return nil, s.invalid(fmt.Errorf("invalid request: batch has more than %d operations", limit)) // see codec
	}
	c := kv.Command{Type: kv.CmdBatch, Session: q.GetId().GetSessionId(), Sequence: q.GetId().GetSequence()}
	for i, op := range q.GetOps() {
		switch o := op.GetOp().(type) {
		case *pb.BatchOp_Put:
			c.Ops = append(c.Ops, kv.Op{Key: o.Put.GetKey(), Value: o.Put.GetValue()})
		case *pb.BatchOp_Delete:
			c.Ops = append(c.Ops, kv.Op{Key: o.Delete.GetKey(), Delete: true})
		default:
			return nil, s.invalid(fmt.Errorf("invalid request: operation %d is empty", i))
		}
	}
	r, err := s.write(ctx, c)
	if err != nil {
		return nil, err
	}
	return &pb.BatchResponse{Header: s.headerNow(), Existed: r.BatchExisted}, nil
}

// prepareRead returns once the local state may be read with the consistency.
func (s *Server) prepareRead(ctx context.Context, c pb.Consistency) (stale bool, err error) {
	switch c {
	case pb.Consistency_CONSISTENCY_STALE:
		return true, nil
	case pb.Consistency_CONSISTENCY_LOG:
		// The barrier is applied here, so everything before it is too. That
		// includes every write that was acknowledged before the read began.
		_, err = s.node.Propose(ctx, kv.Command{Type: kv.CmdBarrier})
		if errors.Is(err, node.ErrOutcomeUnknown) || errors.Is(err, node.ErrProposalDropped) {
			err = node.ErrReadFailed // the barrier changes nothing, so a retry is safe
		}
	case pb.Consistency_CONSISTENCY_UNSPECIFIED, pb.Consistency_CONSISTENCY_LINEARIZABLE:
		err = s.node.Barrier(ctx)
	default:
		return false, s.invalid(errors.New("invalid request: unknown consistency"))
	}
	if err != nil {
		return false, s.failed(err)
	}
	return false, nil
}

// Get implements pb.KVServer.
func (s *Server) Get(ctx context.Context, q *pb.GetRequest) (*pb.GetResponse, error) {
	if err := s.cfg.Limits.KVLimits().CheckKey(q.GetKey()); err != nil {
		return nil, s.invalid(err)
	}
	stale, err := s.prepareRead(ctx, q.GetConsistency())
	if err != nil {
		return nil, err
	}
	v, found, at := s.node.Machine().Get(q.GetKey())
	return &pb.GetResponse{Header: s.header(at.Index), Found: found, Value: v, Stale: stale}, nil
}

// Scan implements pb.KVServer.
func (s *Server) Scan(ctx context.Context, q *pb.ScanRequest) (*pb.ScanResponse, error) {
	if q.GetLimit() > kv.MaxScanLimit {
		return nil, s.invalid(fmt.Errorf("invalid request: scan limit is above %d", kv.MaxScanLimit))
	}
	stale, err := s.prepareRead(ctx, q.GetConsistency())
	if err != nil {
		return nil, err
	}
	pairs, more, at := s.node.Machine().Scan(q.GetPrefix(), q.GetStartAfter(), int(q.GetLimit()))
	resp := &pb.ScanResponse{Header: s.header(at.Index), More: more, Stale: stale, Pairs: make([]*pb.KeyValue, len(pairs))}
	for i, p := range pairs {
		resp.Pairs[i] = &pb.KeyValue{Key: p.Key, Value: p.Value}
	}
	return resp, nil
}

const kvPrefix = "/panchdb.v1.KV/"

var operations = map[string]string{
	"RegisterSession": "register_session", "Put": "put", "Delete": "delete", "CompareAndSwap": "cas",
	"Batch": "batch", "Get": "get", "Scan": "scan",
}

// measure counts and times the calls of the KV service.
func (s *Server) measure(ctx context.Context, req any, info *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
	op, ok := operations[strings.TrimPrefix(info.FullMethod, kvPrefix)]
	if !ok {
		return handle(ctx, req)
	}
	start := time.Now()
	resp, err := handle(ctx, req)
	switch {
	case err == nil:
		s.requestsOK.Add(1)
	case apierr.Detail(err).GetReason() == pb.ErrorReason_ERROR_REASON_NOT_LEADER:
		s.requestsRedirected.Add(1)
	default:
		s.requestsFailed.Add(1)
	}
	s.metrics.Request(op, resultName(err), time.Since(start))
	return resp, err
}

// resultName is "ok", the error reason, or the gRPC code of other errors.
func resultName(err error) string {
	if err == nil {
		return "ok"
	}
	if d := apierr.Detail(err); d != nil {
		return strings.ToLower(strings.TrimPrefix(d.GetReason().String(), "ERROR_REASON_"))
	}
	switch status.Code(err) {
	case codes.Canceled:
		return "canceled"
	case codes.DeadlineExceeded:
		return "deadline_exceeded"
	default:
		return "internal"
	}
}
