// Package client is the Go client of PanchDB.
//
// # Outcomes of a write
//
// Every write ends in one of three ways:
//
//   - A nil error: the write is committed and applied, and the result is valid.
//   - ErrUncertain: it may have been applied, or may still be applied later. The
//     caller must find out by reading, or must not depend on it.
//   - Any other error, such as ErrInvalid, ErrOverloaded or ErrUnavailable: the
//     write was definitely not applied and never will be.
//
// The client retries within the deadline. All attempts of one write carry the
// same session and sequence number, so that the servers apply a retried write at
// most once as long as the session lives. A session that expired between two
// attempts is one reason for ErrUncertain.
//
// A read changes nothing, so a failed one can always be repeated.
package client

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/internal/server/apierr"
)

var (
	// ErrInvalid means that the request breaks a limit or is malformed.
	ErrInvalid = errors.New("invalid request")
	// ErrOverloaded means that the leader refused the request until the
	// deadline, because too many were pending.
	ErrOverloaded = errors.New("the cluster is overloaded")
	// ErrUnavailable means that no leader accepted the request in time.
	ErrUnavailable = errors.New("the cluster is unavailable")
	// ErrUncertain means that a write may or may not have been applied.
	ErrUncertain = errors.New("the outcome of the write is uncertain")
	// ErrClosed means that the client was closed before the request was sent.
	ErrClosed = errors.New("the client is closed")
)

const (
	defaultTimeout        = 5 * time.Second
	defaultAttemptTimeout = 2 * time.Second
	minBackoff            = 25 * time.Millisecond
	maxBackoff            = 400 * time.Millisecond

	// idBytes is the most that a pb.WriteId adds to a request: a tag and a length,
	// and two numbers with a tag each.
	idBytes = 2 + 2*(1+10)
)

// Options configures New.
type Options struct {
	// Endpoints are the client addresses of the nodes, as host:port. The client
	// finds the leader among them.
	Endpoints []string
	// Timeout bounds a call whose context has no deadline. The default is 5 s.
	Timeout time.Duration
	// AttemptTimeout bounds one attempt, so that a node that hangs does not use
	// up the whole deadline. It must be longer than the election timeout of the
	// cluster. The default is 2 s.
	AttemptTimeout time.Duration
	// MaxBatchOps and MaxRequestBytes are the most operations in one batch and the
	// largest encoded request that the client sends. A larger one is ErrInvalid at
	// once. A node cannot say why it refuses a request that it does not even read,
	// so the client could only take that for an unknown outcome.
	//
	// The defaults are those of the servers. Set them only for a cluster with other
	// limits in its configuration: MaxBatchOps to limits.batch_ops, and
	// MaxRequestBytes to the larger of limits.key_bytes plus twice
	// limits.value_bytes, and limits.batch_bytes plus 20 bytes for each operation.
	MaxBatchOps     int
	MaxRequestBytes int
}

// Client talks to one cluster. It is safe for concurrent use.
type Client struct {
	opts  Options
	nodes []endpoint

	mu     sync.Mutex
	closed bool
	// current is the endpoint to try first: the leader, as far as is known.
	current int
	// byID maps node IDs to endpoints. Leaders are named by ID, because the
	// address that a server knows may not be reachable from here. The IDs are
	// learned from the replies.
	byID map[uint64]int
	// idle are the sessions without an outstanding write. There are as many
	// sessions as there were concurrent writes.
	idle []*session
}

type endpoint struct {
	address string
	conn    *grpc.ClientConn
	kv      pb.KVClient
}

type session struct {
	id       uint64
	sequence uint64 // of the last write
}

// New returns a client. It connects in the background, so it succeeds even when
// no node is up.
func New(opts Options) (*Client, error) {
	if len(opts.Endpoints) == 0 {
		return nil, fmt.Errorf("%w: at least one endpoint is required", ErrInvalid)
	}
	if opts.Timeout == 0 {
		opts.Timeout = defaultTimeout
	}
	if opts.AttemptTimeout == 0 {
		opts.AttemptTimeout = defaultAttemptTimeout
	}
	if opts.MaxBatchOps == 0 {
		opts.MaxBatchOps = kv.DefaultLimits().MaxBatchOps
	}
	if opts.MaxRequestBytes == 0 {
		opts.MaxRequestBytes = apierr.MaxRequestBytes(kv.DefaultLimits())
	}
	if opts.Timeout < 0 || opts.AttemptTimeout < 0 || opts.MaxBatchOps < 0 || opts.MaxRequestBytes < 0 {
		return nil, fmt.Errorf("%w: a timeout or limit is negative", ErrInvalid)
	}
	opts.MaxRequestBytes = min(opts.MaxRequestBytes, apierr.MaxMessageBytes)
	c := &Client{opts: opts, byID: map[uint64]int{}}
	for _, address := range opts.Endpoints {
		conn, err := dial(address)
		if err != nil {
			return nil, errors.Join(fmt.Errorf("%w: endpoint %q: %w", ErrInvalid, address, err), c.Close())
		}
		c.nodes = append(c.nodes, endpoint{address, conn, pb.NewKVClient(conn)})
	}
	return c, nil
}

func dial(address string) (*grpc.ClientConn, error) {
	if _, _, err := net.SplitHostPort(address); err != nil {
		return nil, err
	}
	return grpc.NewClient("passthrough:///"+address,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableRetry(), // retries are decided here, where the outcome is known
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(apierr.MaxMessageBytes), grpc.MaxCallSendMsgSize(apierr.MaxMessageBytes)),
		// Like the backoff of the attempts. The default of gRPC grows to 2
		// minutes, and a restarted node would stay unused for that long.
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: minBackoff, Multiplier: 2, Jitter: 0.2, MaxDelay: maxBackoff},
			MinConnectTimeout: time.Second,
		}),
	)
}

// Close closes the connections. Calls in progress fail. A second Close does
// nothing.
func (c *Client) Close() error {
	c.mu.Lock()
	again := c.closed
	c.closed = true
	c.mu.Unlock()
	if again {
		return nil
	}
	var err error
	for _, n := range c.nodes {
		err = errors.Join(err, n.conn.Close())
	}
	return err
}

func (c *Client) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *Client) pick() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.current
}

// learn remembers which node answers at an endpoint.
func (c *Client) learn(from int, h *pb.ResponseHeader) {
	if h.GetNodeId() == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.byID[h.GetNodeId()] = from
}

// follow moves to the leader that a refusal names. It reports false if there is
// none, or if its endpoint is not known yet.
func (c *Client) follow(from int, h *pb.ResponseHeader) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	to, ok := c.byID[h.GetLeaderHint()]
	if !ok || to == from {
		return false
	}
	c.current = to
	return true
}

// rotate moves away from an endpoint, unless another call already did.
func (c *Client) rotate(from int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.current == from {
		c.current = (from + 1) % len(c.nodes)
	}
}

// attempts runs one logical call, again and again until it succeeds, fails for
// good or runs out of time.
type attempts struct {
	c   *Client
	ctx context.Context
	// maybeSent is true once an attempt ended without saying that it had no
	// effect. From then on, no failure of a write is definite.
	maybeSent bool
	last      error
	failures  int
	followed  bool
}

// reply is what every response has.
type reply interface{ GetHeader() *pb.ResponseHeader }

// try makes attempts until call succeeds. It gives up with a nil response and
// the reason of the last attempt, which only the caller can judge.
func try[R reply](a *attempts, call func(context.Context, pb.KVClient) (R, error)) (resp R, reason pb.ErrorReason, ok bool) {
	var none R
	for a.ctx.Err() == nil && !a.c.isClosed() {
		at := a.c.pick()
		ctx, cancel := context.WithTimeout(a.ctx, a.c.opts.AttemptTimeout)
		resp, err := call(ctx, a.c.nodes[at].kv)
		cancel()
		if err == nil {
			a.c.learn(at, resp.GetHeader())
			return resp, 0, true
		}
		a.last = fmt.Errorf("%s: %w", a.c.nodes[at].address, err)
		d := apierr.Detail(err)
		a.c.learn(at, d.GetHeader())
		reason = d.GetReason()
		switch reason {
		case pb.ErrorReason_ERROR_REASON_INVALID, pb.ErrorReason_ERROR_REASON_SESSION_EXPIRED, pb.ErrorReason_ERROR_REASON_STALE_REQUEST:
			return none, reason, false
		case pb.ErrorReason_ERROR_REASON_NOT_LEADER:
			known := a.c.follow(at, d.GetHeader())
			if known && !a.followed {
				// Go there at once, but only the first time: two nodes may name
				// each other for a while.
				a.followed = true
				continue
			}
			if !known {
				a.c.rotate(at)
			}
		case pb.ErrorReason_ERROR_REASON_OVERLOADED, pb.ErrorReason_ERROR_REASON_PROPOSAL_DROPPED:
			// The node works, so stay.
		case pb.ErrorReason_ERROR_REASON_READ_FAILED, pb.ErrorReason_ERROR_REASON_SHUTTING_DOWN:
			a.c.rotate(at)
		default:
			// OUTCOME_UNKNOWN, or an error that PanchDB did not make itself, such
			// as a broken connection or a deadline.
			a.maybeSent = true
			a.c.rotate(at)
		}
		a.wait()
	}
	return none, reason, false
}

// wait sleeps for the backoff: exponential, with jitter so that clients that
// failed together do not return together.
func (a *attempts) wait() {
	d := min(minBackoff<<min(a.failures, 10), maxBackoff)
	a.failures++
	t := time.NewTimer(d/2 + rand.N(d/2+1))
	defer t.Stop()
	select {
	case <-t.C:
	case <-a.ctx.Done():
	}
}

// err is the error of a call that ran out of time or failed for good.
func (a *attempts) err(reason pb.ErrorReason) error {
	cause := a.last
	if end := a.ctx.Err(); cause == nil {
		cause = end
	} else if end != nil {
		cause = fmt.Errorf("%w (%w)", cause, end)
	}
	kind := ErrUnavailable
	switch {
	case a.maybeSent:
		kind = ErrUncertain
	case reason == pb.ErrorReason_ERROR_REASON_INVALID:
		return fmt.Errorf("%w: %w", ErrInvalid, a.last)
	case reason == pb.ErrorReason_ERROR_REASON_OVERLOADED:
		kind = ErrOverloaded
	case a.c.isClosed():
		kind = ErrClosed
	}
	if cause == nil {
		return kind
	}
	return fmt.Errorf("%w: %w", kind, cause)
}

func (c *Client) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, c.opts.Timeout)
}

// checkSize refuses a request that is too large, before anything is sent.
func (c *Client) checkSize(q proto.Message, more int) error {
	if size := proto.Size(q) + more; size > c.opts.MaxRequestBytes {
		return fmt.Errorf("%w: the request has %d bytes, the limit is %d", ErrInvalid, size, c.opts.MaxRequestBytes)
	}
	return nil
}

// read runs a call that changes nothing. Whether an attempt was received does
// not matter, so its failure is never uncertain. q is the request that call sends.
func read[R reply](ctx context.Context, c *Client, q proto.Message, call func(context.Context, pb.KVClient) (R, error)) (R, error) {
	if err := c.checkSize(q, 0); err != nil {
		var none R
		return none, err
	}
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	a := &attempts{c: c, ctx: ctx}
	resp, reason, ok := try(a, call)
	if !ok {
		a.maybeSent = false
		return resp, a.err(reason)
	}
	return resp, nil
}

// write runs a write in a session of its own. q is the request that call sends,
// before call adds the ID.
func write[R reply](ctx context.Context, c *Client, q proto.Message, call func(context.Context, pb.KVClient, *pb.WriteId) (R, error)) (R, error) {
	var none R
	if err := c.checkSize(q, idBytes); err != nil {
		return none, err
	}
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	for {
		s, err := c.session(ctx)
		if err != nil {
			return none, err
		}
		s.sequence++
		id := &pb.WriteId{SessionId: s.id, Sequence: s.sequence}
		a := &attempts{c: c, ctx: ctx}
		resp, reason, ok := try(a, func(ctx context.Context, kv pb.KVClient) (R, error) { return call(ctx, kv, id) })
		expired := reason == pb.ErrorReason_ERROR_REASON_SESSION_EXPIRED || reason == pb.ErrorReason_ERROR_REASON_STALE_REQUEST
		if !expired {
			// Also after an uncertain write. If it still arrives after the next
			// one in this session, it is refused as stale.
			c.release(s)
		}
		if ok {
			return resp, nil
		}
		if expired && !a.maybeSent {
			continue // no attempt had an effect, so start over in a new session
		}
		return none, a.err(reason)
	}
}

// session returns an idle session or registers one. Registering has no effect on
// any key, so a failure here means that the write was not applied.
func (c *Client) session(ctx context.Context) (*session, error) {
	c.mu.Lock()
	if n := len(c.idle); n > 0 {
		s := c.idle[n-1]
		c.idle = c.idle[:n-1]
		c.mu.Unlock()
		return s, nil
	}
	c.mu.Unlock()
	q := &pb.RegisterSessionRequest{}
	r, err := read(ctx, c, q, func(ctx context.Context, kv pb.KVClient) (*pb.RegisterSessionResponse, error) {
		return kv.RegisterSession(ctx, q)
	})
	if err != nil {
		return nil, err
	}
	return &session{id: r.GetSessionId()}, nil
}

func (c *Client) release(s *session) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.idle = append(c.idle, s)
}
