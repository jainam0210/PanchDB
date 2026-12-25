// Package fake is an in-memory server for the KV and Cluster services of one
// node, for client and CLI work. It has no consensus, no log and no disk, and
// it loses everything when it stops. It must never be linked into panchd.
//
// Its behaviour follows the API contract in proto/, including sessions, and it
// can be scripted to fail in the ways a real cluster does. It has its own small
// state machine, so it is not evidence about the real one.
package fake

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"net"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/internal/server/apierr"
)

// Method names a KV call for a Rule.
type Method string

// The methods a Rule can match. AnyMethod matches all of them.
const (
	AnyMethod       Method = ""
	RegisterSession Method = "RegisterSession"
	Put             Method = "Put"
	Delete          Method = "Delete"
	CompareAndSwap  Method = "CompareAndSwap"
	Batch           Method = "Batch"
	Get             Method = "Get"
	Scan            Method = "Scan"
)

// Action is what a Rule does to a call.
type Action uint8

const (
	// Pass handles the call normally, after the rule's Delay.
	Pass Action = iota
	// NotLeader refuses the call with the rule's LeaderHint. A stale read is
	// served anyway, as any node may serve it.
	NotLeader
	// Overloaded refuses the call before it has any effect.
	Overloaded
	// ExpireSession evicts the session of a write first, so the write fails
	// with SESSION_EXPIRED. Other calls are handled normally.
	ExpireSession
	// DropRequest fails like a broken connection before the call has an effect.
	DropRequest
	// LoseReply handles the call and then fails like a broken connection. The
	// client cannot tell it from DropRequest.
	LoseReply
	// OutcomeUnknown handles the call and then returns OUTCOME_UNKNOWN, or
	// READ_FAILED for a read.
	OutcomeUnknown
)

// Rule changes the next Count calls that match Method. The first rule that
// matches a call is used, and only that one.
type Rule struct {
	Method Method
	Action Action
	// Count is how many calls to affect. 0 means one, and a negative number
	// means all.
	Count int
	// Delay is waited before anything else. The call ends early, without an
	// effect, if its context does.
	Delay      time.Duration
	LeaderHint uint64
}

// Options configures a Server.
type Options struct {
	// NodeID defaults to 1.
	NodeID uint64
	// ClusterID defaults to "fake".
	ClusterID string
	// Limits default to kv.DefaultLimits.
	Limits kv.Limits
	// Members is returned by the Members call. By default it lists this node.
	Members []*pb.Member
	// DataFilesystem is reported by Status. By default it says that this is a
	// fake, which has no data directory.
	DataFilesystem string
}

// Server implements the KV and Cluster services.
type Server struct {
	pb.UnimplementedKVServer
	pb.UnimplementedClusterServer

	opts  Options
	start time.Time

	mu       sync.Mutex
	rules    []Rule
	index    uint64 // of the last "log entry"
	data     map[string][]byte
	sessions map[uint64]*session
	ok       uint64
	failed   uint64
	// redirected are the calls refused because this node is not the leader.
	redirected uint64
}

type session struct {
	sequence uint64
	result   kv.Result
	lastUsed uint64
}

const term = 1

var currentState = map[kv.CurrentState]pb.CurrentState{
	kv.CurrentNone:     pb.CurrentState_CURRENT_STATE_UNSPECIFIED,
	kv.CurrentAbsent:   pb.CurrentState_CURRENT_STATE_ABSENT,
	kv.CurrentReturned: pb.CurrentState_CURRENT_STATE_RETURNED,
	kv.CurrentOmitted:  pb.CurrentState_CURRENT_STATE_OMITTED,
}

// New returns a server that is not listening. Register adds it to a gRPC server,
// and Start does both.
func New(opts Options) *Server {
	if opts.NodeID == 0 {
		opts.NodeID = 1
	}
	if opts.ClusterID == "" {
		opts.ClusterID = "fake"
	}
	if opts.Limits == (kv.Limits{}) {
		opts.Limits = kv.DefaultLimits()
	}
	return &Server{
		opts: opts, start: time.Now(),
		index: 1, // the leader's no-op
		data:  map[string][]byte{}, sessions: map[uint64]*session{},
	}
}

// Register adds the services to a gRPC server.
func (s *Server) Register(g grpc.ServiceRegistrar) {
	pb.RegisterKVServer(g, s)
	pb.RegisterClusterServer(g, s)
}

// Start serves on addr, such as "127.0.0.1:0", and returns the actual address.
// stop ends every call and waits until serving has ended.
func (s *Server) Start(addr string) (actual string, stop func(), err error) {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return "", nil, err
	}
	g := grpc.NewServer(grpc.MaxRecvMsgSize(apierr.MaxRequestBytes(s.opts.Limits)), grpc.MaxSendMsgSize(apierr.MaxMessageBytes))
	s.Register(g)
	done := make(chan struct{})
	go func() {
		defer close(done)
		// Serve only returns an error here if Accept fails, and calls then fail.
		_ = g.Serve(l)
	}()
	return l.Addr().String(), func() { g.Stop(); <-done }, nil
}

// Script appends rules.
func (s *Server) Script(rules ...Rule) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range rules {
		if r.Count == 0 {
			r.Count = 1
		}
		s.rules = append(s.rules, r)
	}
}

// ClearScript removes the rules that are left.
func (s *Server) ClearScript() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rules = nil
}

// ExpireSessions evicts every session.
func (s *Server) ExpireSessions() {
	s.mu.Lock()
	defer s.mu.Unlock()
	clear(s.sessions)
}

// Value returns the stored value of a key without going through the API, so a
// test can check what really happened.
func (s *Server) Value(key string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.data[key]
	return bytes.Clone(v), ok
}

func (s *Server) takeRule(m Method) Rule {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, r := range s.rules {
		if r.Method != AnyMethod && r.Method != m {
			continue
		}
		if r.Count > 0 {
			s.rules[i].Count--
			if s.rules[i].Count == 0 {
				s.rules = slices.Delete(s.rules, i, i+1)
			}
		}
		return r
	}
	return Rule{}
}

// call runs handle under the lock, surrounded by whatever the script asks for.
func call[T any](ctx context.Context, s *Server, m Method, stale bool, sessionID uint64, handle func() (T, error)) (T, error) {
	var zero T
	r := s.takeRule(m)
	if r.Delay > 0 {
		t := time.NewTimer(r.Delay)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
		}
	}
	if err := ctx.Err(); err != nil {
		return zero, status.FromContextError(err).Err()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	fail := func(err error) (T, error) {
		s.failed++
		return zero, err
	}
	broken := status.Error(codes.Unavailable, "fake: connection lost")

	switch r.Action {
	case NotLeader:
		if !stale {
			h := s.header()
			h.LeaderHint = r.LeaderHint
			s.redirected++
			return zero, apierr.New(pb.ErrorReason_ERROR_REASON_NOT_LEADER, h, "this node is not the leader")
		}
	case Overloaded:
		return fail(s.err(pb.ErrorReason_ERROR_REASON_OVERLOADED, "too many pending proposals"))
	case DropRequest:
		return fail(broken)
	case ExpireSession:
		delete(s.sessions, sessionID)
	}
	resp, err := handle()
	if err != nil {
		return fail(err)
	}
	switch r.Action {
	case LoseReply:
		return fail(broken)
	case OutcomeUnknown:
		if m == Get || m == Scan {
			return fail(s.err(pb.ErrorReason_ERROR_REASON_READ_FAILED, "read was not confirmed"))
		}
		return fail(s.err(pb.ErrorReason_ERROR_REASON_OUTCOME_UNKNOWN, "leadership was lost"))
	}
	s.ok++
	return resp, nil
}

func (s *Server) header() *pb.ResponseHeader {
	return &pb.ResponseHeader{NodeId: s.opts.NodeID, Term: term, AppliedIndex: s.index, LeaderHint: s.opts.NodeID}
}

func (s *Server) err(r pb.ErrorReason, msg string) error { return apierr.New(r, s.header(), msg) }

func (s *Server) invalid(err error) error {
	return s.err(pb.ErrorReason_ERROR_REASON_INVALID, err.Error())
}

// write checks and applies a command with session deduplication.
func (s *Server) write(c kv.Command) (kv.Result, error) {
	if err := s.opts.Limits.Check(c); err != nil {
		return kv.Result{}, s.invalid(err)
	}
	s.index++ // the entry commits whatever its result is
	sess := s.sessions[c.Session]
	if sess == nil {
		return kv.Result{}, s.err(pb.ErrorReason_ERROR_REASON_SESSION_EXPIRED, "session is unknown or was evicted")
	}
	sess.lastUsed = s.index
	switch {
	case c.Sequence < sess.sequence:
		return kv.Result{}, s.err(pb.ErrorReason_ERROR_REASON_STALE_REQUEST, "a later write was already applied in this session")
	case c.Sequence > sess.sequence:
		sess.sequence, sess.result = c.Sequence, s.apply(c)
	}
	return sess.result, nil
}

func (s *Server) apply(c kv.Command) kv.Result {
	r := kv.Result{Status: kv.ResultOK}
	one := func(op kv.Op) bool {
		_, existed := s.data[string(op.Key)]
		if op.Delete {
			delete(s.data, string(op.Key))
		} else {
			s.data[string(op.Key)] = bytes.Clone(op.Value)
		}
		return existed
	}
	switch c.Type {
	case kv.CmdPut:
		r.Existed = one(kv.Op{Key: c.Key, Value: c.Value})
	case kv.CmdDelete:
		r.Existed = one(kv.Op{Key: c.Key, Delete: true})
	case kv.CmdCAS:
		cur, exists := s.data[string(c.Key)]
		if c.ExpectAbsent {
			r.Swapped = !exists
		} else {
			r.Swapped = exists && bytes.Equal(cur, c.Expected)
		}
		if r.Swapped {
			one(kv.Op{Key: c.Key, Value: c.Value})
		} else {
			r.Current, r.CurrentValue = kv.CASCurrent(cur, exists)
		}
	case kv.CmdBatch:
		for _, op := range c.Ops {
			r.BatchExisted = append(r.BatchExisted, one(op))
		}
	}
	return r
}

// RegisterSession implements pb.KVServer.
func (s *Server) RegisterSession(ctx context.Context, _ *pb.RegisterSessionRequest) (*pb.RegisterSessionResponse, error) {
	return call(ctx, s, RegisterSession, false, 0, func() (*pb.RegisterSessionResponse, error) {
		s.index++
		if len(s.sessions) >= kv.MaxSessions {
			var oldest uint64
			for id, x := range s.sessions {
				if oldest == 0 || x.lastUsed < s.sessions[oldest].lastUsed {
					oldest = id
				}
			}
			delete(s.sessions, oldest)
		}
		s.sessions[s.index] = &session{lastUsed: s.index}
		return &pb.RegisterSessionResponse{Header: s.header(), SessionId: s.index}, nil
	})
}

// Put implements pb.KVServer.
func (s *Server) Put(ctx context.Context, q *pb.PutRequest) (*pb.PutResponse, error) {
	return call(ctx, s, Put, false, q.GetId().GetSessionId(), func() (*pb.PutResponse, error) {
		r, err := s.write(kv.Command{
			Type: kv.CmdPut, Session: q.GetId().GetSessionId(), Sequence: q.GetId().GetSequence(),
			Key: q.GetKey(), Value: q.GetValue(),
		})
		if err != nil {
			return nil, err
		}
		return &pb.PutResponse{Header: s.header(), Existed: r.Existed}, nil
	})
}

// Delete implements pb.KVServer.
func (s *Server) Delete(ctx context.Context, q *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	return call(ctx, s, Delete, false, q.GetId().GetSessionId(), func() (*pb.DeleteResponse, error) {
		r, err := s.write(kv.Command{
			Type: kv.CmdDelete, Session: q.GetId().GetSessionId(), Sequence: q.GetId().GetSequence(), Key: q.GetKey(),
		})
		if err != nil {
			return nil, err
		}
		return &pb.DeleteResponse{Header: s.header(), Existed: r.Existed}, nil
	})
}

// CompareAndSwap implements pb.KVServer.
func (s *Server) CompareAndSwap(ctx context.Context, q *pb.CompareAndSwapRequest) (*pb.CompareAndSwapResponse, error) {
	return call(ctx, s, CompareAndSwap, false, q.GetId().GetSessionId(), func() (*pb.CompareAndSwapResponse, error) {
		c := kv.Command{
			Type: kv.CmdCAS, Session: q.GetId().GetSessionId(), Sequence: q.GetId().GetSequence(),
			Key: q.GetKey(), Value: q.GetNewValue(),
		}
		switch e := q.GetExpectation().(type) {
		case *pb.CompareAndSwapRequest_ExpectedValue:
			c.Expected = e.ExpectedValue
		case *pb.CompareAndSwapRequest_ExpectAbsent:
			c.ExpectAbsent = e.ExpectAbsent
		}
		if !c.ExpectAbsent && c.Expected == nil {
			if _, ok := q.GetExpectation().(*pb.CompareAndSwapRequest_ExpectedValue); !ok {
				return nil, s.invalid(errors.New("invalid request: an expected value or expect_absent=true is required"))
			}
		}
		r, err := s.write(c)
		if err != nil {
			return nil, err
		}
		return &pb.CompareAndSwapResponse{
			Header: s.header(), Swapped: r.Swapped, CurrentState: currentState[r.Current], CurrentValue: r.CurrentValue,
		}, nil
	})
}

// Batch implements pb.KVServer.
func (s *Server) Batch(ctx context.Context, q *pb.BatchRequest) (*pb.BatchResponse, error) {
	return call(ctx, s, Batch, false, q.GetId().GetSessionId(), func() (*pb.BatchResponse, error) {
		c := kv.Command{Type: kv.CmdBatch, Session: q.GetId().GetSessionId(), Sequence: q.GetId().GetSequence()}
		for _, op := range q.GetOps() {
			switch o := op.GetOp().(type) {
			case *pb.BatchOp_Put:
				c.Ops = append(c.Ops, kv.Op{Key: o.Put.GetKey(), Value: o.Put.GetValue()})
			case *pb.BatchOp_Delete:
				c.Ops = append(c.Ops, kv.Op{Key: o.Delete.GetKey(), Delete: true})
			default:
				return nil, s.invalid(errors.New("invalid request: a batch operation is empty"))
			}
		}
		r, err := s.write(c)
		if err != nil {
			return nil, err
		}
		return &pb.BatchResponse{Header: s.header(), Existed: r.BatchExisted}, nil
	})
}

func (s *Server) checkConsistency(c pb.Consistency) error {
	if _, ok := pb.Consistency_name[int32(c)]; !ok {
		return s.invalid(errors.New("invalid request: unknown consistency"))
	}
	if c == pb.Consistency_CONSISTENCY_LOG {
		s.index++ // the barrier entry
	}
	return nil
}

// Get implements pb.KVServer.
func (s *Server) Get(ctx context.Context, q *pb.GetRequest) (*pb.GetResponse, error) {
	stale := q.GetConsistency() == pb.Consistency_CONSISTENCY_STALE
	return call(ctx, s, Get, stale, 0, func() (*pb.GetResponse, error) {
		if err := s.opts.Limits.CheckKey(q.GetKey()); err != nil {
			return nil, s.invalid(err)
		}
		if err := s.checkConsistency(q.GetConsistency()); err != nil {
			return nil, err
		}
		v, found := s.data[string(q.GetKey())]
		return &pb.GetResponse{Header: s.header(), Found: found, Value: v, Stale: stale}, nil
	})
}

// Scan implements pb.KVServer.
func (s *Server) Scan(ctx context.Context, q *pb.ScanRequest) (*pb.ScanResponse, error) {
	stale := q.GetConsistency() == pb.Consistency_CONSISTENCY_STALE
	return call(ctx, s, Scan, stale, 0, func() (*pb.ScanResponse, error) {
		limit := int(q.GetLimit())
		if limit == 0 {
			limit = kv.DefaultScanLimit
		}
		if limit > kv.MaxScanLimit {
			return nil, s.invalid(errors.New("invalid request: scan limit is above 1000"))
		}
		if err := s.checkConsistency(q.GetConsistency()); err != nil {
			return nil, err
		}
		var keys []string
		for k := range s.data {
			if bytes.HasPrefix([]byte(k), q.GetPrefix()) && k > string(q.GetStartAfter()) {
				keys = append(keys, k)
			}
		}
		slices.Sort(keys)
		resp := &pb.ScanResponse{Header: s.header(), Stale: stale}
		size := 0
		for i, k := range keys {
			size += len(k) + len(s.data[k])
			if i == limit || i > 0 && size > kv.MaxScanBytes {
				resp.More = true
				break
			}
			resp.Pairs = append(resp.Pairs, &pb.KeyValue{Key: []byte(k), Value: s.data[k]})
		}
		return resp, nil
	})
}

// Status implements pb.ClusterServer.
func (s *Server) Status(context.Context, *pb.StatusRequest) (*pb.StatusResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &pb.StatusResponse{
		Header: s.header(), ClusterId: s.opts.ClusterID, Role: pb.Role_ROLE_LEADER,
		CommitIndex: s.index, LastLogIndex: s.index, LastLogTerm: term,
		Keys: uint64(len(s.data)), Sessions: uint64(len(s.sessions)),
		UptimeMs:         uint64(time.Since(s.start).Milliseconds()),
		ElectionsStarted: 1, ElectionsWon: 1,
		RequestsOk: s.ok, RequestsFailed: s.failed, RequestsRedirected: s.redirected, SyncMode: "never",
		DataFilesystem: cmp.Or(s.opts.DataFilesystem, "none (fake server)"),
	}, nil
}

// Members implements pb.ClusterServer.
func (s *Server) Members(context.Context, *pb.MembersRequest) (*pb.MembersResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.opts.Members
	if len(m) == 0 {
		m = []*pb.Member{{NodeId: s.opts.NodeID}}
	}
	return &pb.MembersResponse{Header: s.header(), Members: m}, nil
}
