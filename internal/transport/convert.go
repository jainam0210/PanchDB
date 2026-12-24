package transport

import (
	"errors"
	"fmt"

	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/internal/raft"
)

// The functions here map every field of a raft message to protobuf and back.
// TestEveryFieldCrossesTheWire fails if one is forgotten.

func entriesToPB(entries []raft.Entry) []*pb.Entry {
	if len(entries) == 0 {
		return nil
	}
	out := make([]*pb.Entry, len(entries))
	for i, e := range entries {
		out[i] = &pb.Entry{Index: e.Index, Term: e.Term, Type: pb.EntryType(e.Type), Data: e.Data}
	}
	return out
}

func entriesFromPB(entries []*pb.Entry) []raft.Entry {
	if len(entries) == 0 {
		return nil
	}
	out := make([]raft.Entry, len(entries))
	for i, e := range entries {
		out[i] = raft.Entry{Index: e.GetIndex(), Term: e.GetTerm(), Type: raft.EntryType(e.GetType()), Data: e.GetData()}
	}
	return out
}

func appendRequestToPB(h *pb.PeerHeader, m raft.AppendRequest) *pb.AppendEntriesRequest {
	return &pb.AppendEntriesRequest{
		Header: h, Seq: m.Seq, Term: m.Term, PrevLogIndex: m.PrevLogIndex, PrevLogTerm: m.PrevLogTerm,
		Entries: entriesToPB(m.Entries), LeaderCommit: m.LeaderCommit, ReadRound: m.ReadRound,
	}
}

func appendRequestFromPB(m *pb.AppendEntriesRequest) raft.AppendRequest {
	return raft.AppendRequest{
		Seq: m.GetSeq(), Term: m.GetTerm(), PrevLogIndex: m.GetPrevLogIndex(), PrevLogTerm: m.GetPrevLogTerm(),
		Entries: entriesFromPB(m.GetEntries()), LeaderCommit: m.GetLeaderCommit(), ReadRound: m.GetReadRound(),
	}
}

func appendResponseToPB(h *pb.PeerHeader, m raft.AppendResponse) *pb.AppendEntriesResponse {
	return &pb.AppendEntriesResponse{
		Header: h, Seq: m.Seq, Term: m.Term, RequestTerm: m.RequestTerm, Success: m.Success,
		PrevLogIndex: m.PrevLogIndex, EntryCount: m.EntryCount, ReadRound: m.ReadRound,
		ConflictTerm: m.ConflictTerm, ConflictIndex: m.ConflictIndex, LastLogIndex: m.LastLogIndex,
	}
}

func appendResponseFromPB(m *pb.AppendEntriesResponse) raft.AppendResponse {
	return raft.AppendResponse{
		Seq: m.GetSeq(), Term: m.GetTerm(), RequestTerm: m.GetRequestTerm(), Success: m.GetSuccess(),
		PrevLogIndex: m.GetPrevLogIndex(), EntryCount: m.GetEntryCount(), ReadRound: m.GetReadRound(),
		ConflictTerm: m.GetConflictTerm(), ConflictIndex: m.GetConflictIndex(), LastLogIndex: m.GetLastLogIndex(),
	}
}

func snapshotResponseToPB(h *pb.PeerHeader, m raft.SnapshotResponse) *pb.InstallSnapshotResponse {
	return &pb.InstallSnapshotResponse{
		Header: h, Seq: m.Seq, Term: m.Term, RequestTerm: m.RequestTerm,
		Success: m.Success, LastIncludedIndex: m.LastIncludedIndex,
	}
}

func snapshotResponseFromPB(m *pb.InstallSnapshotResponse) raft.SnapshotResponse {
	return raft.SnapshotResponse{
		Seq: m.GetSeq(), Term: m.GetTerm(), RequestTerm: m.GetRequestTerm(),
		Success: m.GetSuccess(), LastIncludedIndex: m.GetLastIncludedIndex(),
	}
}

// checkAppend refuses a request that no correct leader sends. The core treats
// some of these as broken invariants and panics, and a peer must not be able to
// cause that with one bad message.
func checkAppend(m raft.AppendRequest) error {
	if m.Term == 0 || m.PrevLogTerm > m.Term || (m.PrevLogIndex == 0) != (m.PrevLogTerm == 0) {
		return errors.New("malformed append header")
	}
	index, term := m.PrevLogIndex, m.PrevLogTerm
	for i, e := range m.Entries {
		noOp := e.Type == raft.EntryNoOp && len(e.Data) == 0
		if e.Index != index+1 || e.Term < term || e.Term == 0 || e.Term > m.Term || !noOp && e.Type != raft.EntryCommand {
			return fmt.Errorf("malformed entry %d of %d", i, len(m.Entries))
		}
		index, term = e.Index, e.Term
	}
	return nil
}
