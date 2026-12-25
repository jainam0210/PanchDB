package server

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jainam0210/PanchDB/internal/node"
	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/transport"
)

var roles = map[raft.Role]pb.Role{
	raft.Follower: pb.Role_ROLE_FOLLOWER, raft.PreCandidate: pb.Role_ROLE_PRE_CANDIDATE,
	raft.Candidate: pb.Role_ROLE_CANDIDATE, raft.Leader: pb.Role_ROLE_LEADER,
}

var modes = map[raft.PeerMode]pb.PeerMode{
	raft.ModeProbe: pb.PeerMode_PEER_MODE_PROBE, raft.ModeReplicate: pb.PeerMode_PEER_MODE_REPLICATE,
	raft.ModeSnapshot: pb.PeerMode_PEER_MODE_SNAPSHOT,
}

// Status implements pb.ClusterServer.
func (s *Server) Status(context.Context, *pb.StatusRequest) (*pb.StatusResponse, error) {
	// The applied index comes first and the rest from one status after it. The loop
	// publishes a commit index before the entries up to it can be applied, so the
	// status covers what was applied before.
	m := s.node.Machine()
	applied, sizes := m.Applied().Index, m.Stats()
	st := s.node.Status()
	resp := &pb.StatusResponse{
		Header: s.headerOf(st, applied), ClusterId: s.cfg.ClusterID, Role: roles[st.Role],
		CommitIndex: st.CommitIndex, LastLogIndex: st.LastIndex, LastLogTerm: st.LastTerm,
		SnapshotIndex: st.SnapshotIndex, SnapshotTerm: st.SnapshotTerm, LogBytes: uint64(st.LogBytes),
		Keys: uint64(sizes.Keys), Sessions: uint64(sizes.Sessions),
		UptimeMs:         uint64(time.Since(s.start).Milliseconds()),
		ElectionsStarted: st.ElectionsStarted, ElectionsWon: st.ElectionsWon,
		RequestsOk: s.requestsOK.Load(), RequestsFailed: s.requestsFailed.Load(), RequestsRedirected: s.requestsRedirected.Load(),
		SyncMode: s.cfg.Sync, FaultInjection: s.cfg.FaultInjection, DataFilesystem: s.filesystem,
	}
	for _, p := range st.Peers {
		resp.Peers = append(resp.Peers, &pb.PeerStatus{
			NodeId: uint64(p.ID), Mode: modes[p.Mode], MatchIndex: p.MatchIndex, NextIndex: p.NextIndex, Reachable: p.Reachable,
		})
	}
	return resp, nil
}

// Members implements pb.ClusterServer.
func (s *Server) Members(context.Context, *pb.MembersRequest) (*pb.MembersResponse, error) {
	resp := &pb.MembersResponse{Header: s.headerNow()}
	for _, m := range s.cfg.Members {
		resp.Members = append(resp.Members, &pb.Member{NodeId: m.ID, PeerAddress: m.PeerAddress, ClientAddress: m.ClientAddress})
	}
	return resp, nil
}

func (s *Server) faultsAllowed() error {
	if !s.cfg.FaultInjection {
		return status.Error(codes.FailedPrecondition, "fault injection is disabled on this node; set fault_injection: true")
	}
	return nil
}

// SetFault implements pb.AdminServer.
func (s *Server) SetFault(_ context.Context, q *pb.SetFaultRequest) (*pb.SetFaultResponse, error) {
	if err := s.faultsAllowed(); err != nil {
		return nil, err
	}
	f := q.GetFault()
	err := s.faults.SetFault(transport.PeerFault{
		Peer: raft.NodeID(f.GetPeerId()), BlockOutbound: f.GetBlockOutbound(), BlockInbound: f.GetBlockInbound(),
		DropProbability: f.GetDropProbability(), DelayMillis: f.GetDelayMs(), JitterMillis: f.GetJitterMs(),
	})
	if err != nil {
		return nil, s.invalid(err)
	}
	s.log.Warn("fault set", "peer", f.GetPeerId(), "block_outbound", f.GetBlockOutbound(), "block_inbound", f.GetBlockInbound(),
		"drop", f.GetDropProbability(), "delay_ms", f.GetDelayMs(), "jitter_ms", f.GetJitterMs())
	resp := &pb.SetFaultResponse{Header: s.headerNow()}
	for _, x := range s.faults.Faults() {
		resp.Active = append(resp.Active, &pb.PeerFault{
			PeerId: uint64(x.Peer), BlockOutbound: x.BlockOutbound, BlockInbound: x.BlockInbound,
			DropProbability: x.DropProbability, DelayMs: x.DelayMillis, JitterMs: x.JitterMillis,
		})
	}
	return resp, nil
}

// ClearFaults implements pb.AdminServer.
func (s *Server) ClearFaults(context.Context, *pb.ClearFaultsRequest) (*pb.ClearFaultsResponse, error) {
	if err := s.faultsAllowed(); err != nil {
		return nil, err
	}
	s.faults.ClearFaults()
	s.log.Warn("faults cleared")
	return &pb.ClearFaultsResponse{Header: s.headerNow()}, nil
}

// TriggerSnapshot implements pb.AdminServer.
func (s *Server) TriggerSnapshot(ctx context.Context, _ *pb.TriggerSnapshotRequest) (*pb.TriggerSnapshotResponse, error) {
	info, err := s.node.Snapshot(ctx)
	if errors.Is(err, node.ErrNothingApplied) {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	if err != nil {
		return nil, s.failed(err)
	}
	return &pb.TriggerSnapshotResponse{Header: s.headerNow(), SnapshotIndex: info.Position.Index, SnapshotTerm: info.Position.Term}, nil
}
