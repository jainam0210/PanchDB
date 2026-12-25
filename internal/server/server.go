// Package server implements the client-facing gRPC services, KV, Cluster and
// Admin, and assembles a whole node from its parts. internal/server/apierr has
// the error format, and internal/server/fake stands in for this package in
// client tests.
package server

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"

	"github.com/jainam0210/PanchDB/internal/config"
	"github.com/jainam0210/PanchDB/internal/node"
	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/server/apierr"
	"github.com/jainam0210/PanchDB/internal/transport"
	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/internal/wal"
)

const (
	// Limits of one append (SPEC section 5.4).
	maxBatchBytes   = 1 << 20
	maxBatchEntries = 1024
	maxPendingReads = 4096

	// maxStreams bounds the calls in progress on one connection. gRPC has no limit
	// by default. More calls wait in the client.
	maxStreams = 128
	// maxHeaderBytes bounds the metadata of a call, which PanchDB does not use. The
	// default of gRPC is 16 MiB, more than any request may have.
	maxHeaderBytes = 16 << 10

	// closeTime is how long clients get to receive their last replies.
	closeTime = 2 * time.Second
)

// Options configures Start.
type Options struct {
	Config config.Config
	Init   node.InitMode
	// Peer and Client are open listeners. Start takes them over, also when it
	// fails. They need not match the listen addresses in Config.
	Peer   net.Listener
	Client net.Listener

	Logger  *slog.Logger
	Metrics node.Metrics
	// FS is the filesystem of the host if nil.
	FS vfs.FS
}

// Server is a running node with its services.
type Server struct {
	pb.UnimplementedKVServer
	pb.UnimplementedClusterServer
	pb.UnimplementedAdminServer

	cfg     config.Config
	log     *slog.Logger
	metrics node.Metrics
	node    *node.Node
	faults  transport.FaultInjector
	// filesystem is where the data directory is, or empty if that is not known.
	filesystem string
	grpc       *grpc.Server
	served     chan struct{}
	start      time.Time

	requestsOK         atomic.Uint64
	requestsFailed     atomic.Uint64
	requestsRedirected atomic.Uint64
}

// Start recovers the node, connects it to its peers and serves clients.
func Start(o Options) (*Server, error) {
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	if o.Metrics == nil {
		o.Metrics = node.NoMetrics{}
	}
	onHost := o.FS == nil
	if onHost {
		o.FS = vfs.OS{}
	}
	s := &Server{cfg: o.Config, log: o.Logger, metrics: o.Metrics, served: make(chan struct{}), start: time.Now()}
	if err := s.open(o); err != nil {
		return nil, errors.Join(err, closeListener(o.Peer), closeListener(o.Client))
	}
	if onHost {
		s.findFilesystem()
	}
	s.grpc = grpc.NewServer(
		grpc.MaxRecvMsgSize(apierr.MaxRequestBytes(o.Config.Limits.KVLimits())), grpc.MaxSendMsgSize(apierr.MaxMessageBytes),
		grpc.MaxConcurrentStreams(maxStreams), grpc.MaxHeaderListSize(maxHeaderBytes),
		grpc.ForceServerCodecV2(newCodec(o.Config.Limits.BatchOps)),
		grpc.ChainUnaryInterceptor(s.measure),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 5 * time.Second}),
		grpc.WaitForHandlers(true),
	)
	pb.RegisterKVServer(s.grpc, s)
	pb.RegisterClusterServer(s.grpc, s)
	pb.RegisterAdminServer(s.grpc, s)
	go func() {
		defer close(s.served)
		if err := s.grpc.Serve(o.Client); err != nil {
			s.log.Error("the client listener failed", "error", err)
		}
	}()
	return s, nil
}

// findFilesystem is for information only, so a failure does not stop the node.
func (s *Server) findFilesystem() {
	var err error
	if s.filesystem, err = vfs.Filesystem(s.cfg.DataDir); err != nil {
		s.log.Warn("the filesystem of the data directory is not known", "error", err)
	} else if vfs.InMemory(s.filesystem) {
		s.log.Warn("the data directory is in memory: a sync there makes nothing durable, and a restart of the machine loses it", "filesystem", s.filesystem)
	}
}

func closeListener(l net.Listener) error {
	if err := l.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}

func (s *Server) open(o Options) error {
	c := o.Config
	s.log.Info("starting", "cluster", c.ClusterID, "node", c.NodeID, "members", len(c.Members), "data_dir", c.DataDir,
		"peer_address", o.Peer.Addr().String(), "client_address", o.Client.Addr().String(), "sync", c.Sync)
	if err := checkLimits(c.Limits); err != nil {
		return err
	}
	syncMode := wal.SyncAlways
	if c.Sync == config.SyncNever {
		syncMode = wal.SyncNever
		s.log.Warn("sync is never: a crash of the machine can lose acknowledged writes; use this for benchmarks only")
	}
	if c.FaultInjection {
		s.log.Warn("fault injection is enabled: any client can cut this node off from its peers")
	}
	if o.Init == node.InitIfEmpty {
		s.log.Warn("started with --init-if-empty: if the volume of a used node is lost, the node comes back without its vote and its entries, which is unsafe")
	}
	peers := map[raft.NodeID]string{}
	rc := raft.Config{
		ID:               raft.NodeID(c.NodeID),
		ElectionTicksMin: c.Timing.Ticks(c.Timing.ElectionTimeoutMin),
		ElectionTicksMax: c.Timing.Ticks(c.Timing.ElectionTimeoutMax),
		HeartbeatTicks:   c.Timing.Ticks(c.Timing.Heartbeat),
		MaxBatchBytes:    maxBatchBytes, MaxBatchEntries: maxBatchEntries,
		MaxPendingReads: maxPendingReads, SnapshotTail: c.Snapshot.TailEntries,
	}
	for _, m := range c.Members {
		if m.ID != c.NodeID {
			peers[raft.NodeID(m.ID)] = m.PeerAddress
			rc.Peers = append(rc.Peers, raft.NodeID(m.ID))
		}
	}
	var err error
	s.node, err = node.Open(node.Options{
		FS: o.FS,
		Storage: node.StorageOptions{
			Dir: c.DataDir, ClusterID: c.ClusterID, NodeID: raft.NodeID(c.NodeID), Init: o.Init,
			Sync: syncMode, MaxSnapshotBytes: c.Snapshot.MaxIncomingBytes,
		},
		Raft: rc, Tick: time.Duration(c.Timing.Tick),
		GroupCommitEvents: c.Limits.GroupCommitEvents, PendingProposals: c.Limits.PendingProposals, PendingBytes: c.Limits.PendingBytes,
		SnapshotEntries: c.Snapshot.Entries, SnapshotBytes: c.Snapshot.LogBytes,
		Logger: s.log, Metrics: s.metrics,
	})
	if err != nil {
		return err
	}
	electionMax := time.Duration(c.Timing.ElectionTimeoutMax)
	peerTransport, err := transport.New(transport.Options{
		ClusterID: c.ClusterID, ID: raft.NodeID(c.NodeID), Peers: peers, Listener: o.Peer,
		Snapshots: s.node.Snapshots(), Handler: s.node, Logger: s.log,
		CallTimeout: electionMax, EntriesTimeout: max(2*electionMax, 2*time.Second),
	})
	if err != nil {
		return errors.Join(err, s.node.Stop())
	}
	s.faults = peerTransport
	s.node.Start(peerTransport)
	return nil
}

// checkLimits refuses limits under which a request could pass the checks and
// then not fit into a log entry.
func checkLimits(l config.Limits) error {
	// See the command codec: a CAS has two values and 31 bytes of framing, and a
	// batch 9 bytes per operation and 22 more. The first line avoids an overflow in the second.
	const most = wal.MaxEntryData // the command codec has the same limit
	if l.KeyBytes > most || l.ValueBytes > most || l.BatchBytes > most || l.BatchOps > most {
		return fmt.Errorf("limits: no single limit may exceed a log entry of %d bytes", most)
	}
	largest := max(l.KeyBytes+2*l.ValueBytes+31, l.BatchBytes+9*l.BatchOps+22)
	if largest > most {
		return fmt.Errorf("limits: the largest CAS or batch would not fit into a log entry of %d bytes", most)
	}
	// Otherwise such a request would be refused as overload for ever.
	if l.PendingBytes < int64(largest) {
		return fmt.Errorf("limits: pending_bytes is %d, but one request can take %d", l.PendingBytes, largest)
	}
	return nil
}

// Stopping is closed when the node stops, by itself after a fatal error or
// because of Stop. The caller must call Stop in both cases.
func (s *Server) Stopping() <-chan struct{} { return s.node.Stopping() }

// Stop refuses new requests, answers the pending ones, closes the files and
// joins every goroutine. It returns the error that ended the node, if any.
func (s *Server) Stop() error {
	s.log.Info("stopping")
	err := s.node.Stop()
	// Every handler has its answer by now. A client that does not read its reply
	// must not hold up the end.
	t := time.AfterFunc(closeTime, s.grpc.Stop)
	defer t.Stop()
	s.grpc.GracefulStop()
	<-s.served
	s.log.Info("stopped")
	return err
}
