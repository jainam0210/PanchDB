package transport

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"

	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/snapshot"
)

// MaxMessageBytes bounds every gRPC message, between peers and with clients. It
// is set explicitly on both sides, because gRPC receives only 4 MiB by default.
//
// The largest message holds one entry of the largest size that a log frame can
// take, 16 MiB, or the same key and value on its way from or to a client. The
// rest is room for framing: at most 1,024 entries, or 1,000 pairs of a scan.
const MaxMessageBytes = 16<<20 + 1<<20

const (
	chunkBytes = 256 << 10
	// maxClusterID is the longest cluster ID that a data directory can have. A
	// longer one is not repeated in a log or a reply.
	maxClusterID = 1 << 10
	// warnEvery is the shortest time between two equal warnings about one peer.
	warnEvery = 10 * time.Second
)

// Options configures New.
type Options struct {
	ClusterID string
	ID        raft.NodeID
	// Peers maps the other members to their addresses.
	Peers map[raft.NodeID]string
	// Listener receives the calls of the peers. The transport closes it.
	Listener  net.Listener
	Snapshots Snapshots
	Handler   Handler

	// CallTimeout bounds votes and heartbeats. EntriesTimeout bounds a request
	// with entries, which the peer has to sync first.
	CallTimeout    time.Duration
	EntriesTimeout time.Duration

	Logger *slog.Logger
}

// GRPC is the Transport of production.
type GRPC struct {
	pb.UnimplementedRaftPeerServer
	*faults

	opts   Options
	log    *slog.Logger
	peers  map[raft.NodeID]*peer
	server *grpc.Server
	served chan struct{}
	ctx    context.Context
	cancel context.CancelFunc

	mu sync.Mutex
	// receiving marks the peers whose snapshot is coming in, one at a time.
	receiving map[raft.NodeID]bool
	// refused is the last snapshot refused for its size, to log each one once.
	refused uint64

	warnings warnings
}

var (
	_ Transport     = (*GRPC)(nil)
	_ FaultInjector = (*GRPC)(nil)
)

// New starts to serve the peers and to send. Connections are made in the
// background and again after a failure.
func New(opts Options) (*GRPC, error) {
	if opts.ClusterID == "" || opts.ID == 0 || opts.Listener == nil || opts.Snapshots == nil || opts.Handler == nil ||
		opts.CallTimeout <= 0 || opts.EntriesTimeout <= 0 {
		return nil, errors.New("transport: incomplete configuration")
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	t := &GRPC{
		opts: opts, log: opts.Logger, peers: map[raft.NodeID]*peer{}, served: make(chan struct{}),
		receiving: map[raft.NodeID]bool{},
	}
	t.faults = &faults{active: map[raft.NodeID]PeerFault{}, known: func(id raft.NodeID) bool { return t.peers[id] != nil }}
	t.ctx, t.cancel = context.WithCancel(context.Background())
	for id, addr := range opts.Peers {
		conn, err := grpc.NewClient("passthrough:///"+addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDisableRetry(), // the core decides what to send again
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(MaxMessageBytes), grpc.MaxCallSendMsgSize(MaxMessageBytes)),
			// By default gRPC waits up to 2 minutes before it tries a peer
			// again. A restarted node must hear its leader much sooner.
			grpc.WithConnectParams(grpc.ConnectParams{
				Backoff:           backoff.Config{BaseDelay: 50 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: 500 * time.Millisecond},
				MinConnectTimeout: opts.CallTimeout,
			}),
			// Finds a peer that vanished without closing the connection.
			grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 10 * time.Second, Timeout: 5 * time.Second}),
		)
		if err != nil {
			for _, p := range t.peers {
				err = errors.Join(err, p.conn.Close())
			}
			return nil, fmt.Errorf("transport: peer %d: %w", id, err)
		}
		t.peers[id] = newPeer(t, id, conn)
	}
	t.server = grpc.NewServer(
		grpc.MaxRecvMsgSize(MaxMessageBytes), grpc.MaxSendMsgSize(MaxMessageBytes),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 5 * time.Second}),
		grpc.WaitForHandlers(true),
	)
	pb.RegisterRaftPeerServer(t.server, t)
	for _, p := range t.peers {
		p.wg.Go(p.run)
	}
	go func() {
		defer close(t.served)
		if err := t.server.Serve(opts.Listener); err != nil {
			t.log.Error("the peer listener failed", "error", err)
		}
	}()
	return t, nil
}

// Send implements Transport.
func (t *GRPC) Send(reqs []raft.Send) {
	for _, r := range reqs {
		t.peers[r.To].enqueue(r.Msg)
	}
}

// Close implements Transport.
func (t *GRPC) Close() error {
	t.cancel()
	t.server.Stop() // cancels the handlers and waits for them
	<-t.served
	var err error
	for _, p := range t.peers {
		p.wg.Wait()
		p.failRest()
		err = errors.Join(err, p.conn.Close())
	}
	return err
}

func (t *GRPC) header(to raft.NodeID) *pb.PeerHeader {
	return &pb.PeerHeader{ClusterId: t.opts.ClusterID, From: uint64(t.opts.ID), To: uint64(to)}
}

// check refuses messages of another cluster, from strangers, and for another
// node. Such a message must not reach the core.
func (t *GRPC) check(h *pb.PeerHeader) error {
	switch {
	case len(h.GetClusterId()) > maxClusterID:
		return fmt.Errorf("message of a cluster whose ID has %d bytes, this is %q", len(h.GetClusterId()), t.opts.ClusterID)
	case h.GetClusterId() != t.opts.ClusterID:
		return fmt.Errorf("message of cluster %q, this is %q", h.GetClusterId(), t.opts.ClusterID)
	case raft.NodeID(h.GetTo()) != t.opts.ID:
		return fmt.Errorf("message for node %d, this is %d", h.GetTo(), t.opts.ID)
	case t.peers[raft.NodeID(h.GetFrom())] == nil:
		return fmt.Errorf("sender %d is not a peer", h.GetFrom())
	}
	return nil
}

// refuse logs a refused message. The sender is what the message claims.
func (t *GRPC) refuse(msg string, from uint64, args ...any) {
	level := slog.LevelDebug
	id := raft.NodeID(from)
	if t.peers[id] == nil {
		id = 0 // all strangers together: they can claim any number
	}
	if t.warnings.allow(id, msg) {
		level = slog.LevelWarn
	}
	t.log.Log(context.Background(), level, msg, append([]any{"from", from}, args...)...)
}

// warnings limits how often the same warning about the same peer is logged. A peer
// with a wrong configuration causes one with every heartbeat.
type warnings struct {
	mu   sync.Mutex
	last map[warning]time.Time
}

type warning struct {
	peer raft.NodeID // 0 for everybody who is not a peer
	what string      // a constant, so that the map stays small
}

func (w *warnings) allow(peer raft.NodeID, what string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	key := warning{peer, what}
	if last, ok := w.last[key]; ok && time.Since(last) < warnEvery {
		return false
	}
	if w.last == nil {
		w.last = map[warning]time.Time{}
	}
	w.last[key] = time.Now()
	return true
}

// tooLarge logs a refused snapshot once. The leader offers it again and again.
func (t *GRPC) tooLarge(from raft.NodeID, h *pb.SnapshotHeader) {
	t.mu.Lock()
	first := t.refused != h.GetLastIncludedIndex()
	t.refused = h.GetLastIncludedIndex()
	t.mu.Unlock()
	if first {
		t.log.Error("refused a snapshot above the limit: this node cannot catch up until snapshot.max_incoming_bytes is raised",
			"from", uint64(from), "index", h.GetLastIncludedIndex(), "bytes", h.GetSize(), "error", snapshot.ErrTooLarge)
	}
}
