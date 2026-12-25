package transport

import (
	"errors"
	"fmt"
	"slices"

	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/wal"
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
		out[i] = raft.Entry{Index: e.GetIndex(), Term: e.GetTerm(), Type: entryTypeFromPB(e.GetType()), Data: e.GetData()}
	}
	return out
}

// entryTypeFromPB returns 0, which no entry has, for a type that is not known. A
// plain conversion would cut the number to 8 bits, and could make a valid type of it.
func entryTypeFromPB(t pb.EntryType) raft.EntryType {
	if t != pb.EntryType_ENTRY_TYPE_COMMAND && t != pb.EntryType_ENTRY_TYPE_NO_OP {
		return 0
	}
	return raft.EntryType(t)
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

// maxNumber bounds every term and index of a message. No cluster gets there by
// counting, so a larger one is damage. Close to 2^64 the next term would overflow
// to 0, and no node could be elected any more.
const maxNumber = 1 << 62

func checkNumbers(numbers ...uint64) error {
	if n := slices.Max(numbers); n > maxNumber {
		return fmt.Errorf("term or index %d is out of range", n)
	}
	return nil
}

// checkRequest refuses a request that no correct peer sends. The core treats some
// of these as broken invariants and panics, and a peer must not be able to cause
// that with one bad message.
func checkRequest(m raft.Message) error {
	switch m := m.(type) {
	case raft.PreVoteRequest:
		return checkNumbers(m.Term, m.LastLogIndex, m.LastLogTerm)
	case raft.VoteRequest:
		return checkNumbers(m.Term, m.LastLogIndex, m.LastLogTerm)
	case raft.AppendRequest:
		return checkAppend(m)
	case raft.SnapshotRequest:
		if m.LastIncludedIndex == 0 || m.LastIncludedTerm == 0 || m.LastIncludedTerm > m.Term {
			return errors.New("malformed snapshot header")
		}
		return checkNumbers(m.Term, m.LastIncludedIndex)
	default:
		return fmt.Errorf("%T is not a request", m)
	}
}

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
		if len(e.Data) > wal.MaxEntryData {
			return fmt.Errorf("entry %d of %d has %d bytes, the log takes %d", i, len(m.Entries), len(e.Data), wal.MaxEntryData)
		}
		index, term = e.Index, e.Term
	}
	// The entries have no higher term than m.Term, and index is the last of them.
	return checkNumbers(m.Term, index, m.LeaderCommit)
}

// checkReply refuses a reply that does not belong to the request, or that has a
// number out of range. The core relies on the echoed fields: they say which entries
// the peer has, and which round of reads it confirms.
func checkReply(req, reply raft.Message) error {
	matches, numbers := false, []uint64{0}
	switch q := req.(type) {
	case raft.PreVoteRequest:
		if r, ok := reply.(raft.PreVoteResponse); ok {
			matches, numbers = r.Seq == q.Seq, []uint64{r.Term}
		}
	case raft.VoteRequest:
		if r, ok := reply.(raft.VoteResponse); ok {
			matches, numbers = r.Seq == q.Seq, []uint64{r.Term}
		}
	case raft.AppendRequest:
		if r, ok := reply.(raft.AppendResponse); ok {
			matches = r.Seq == q.Seq && r.RequestTerm == q.Term && r.PrevLogIndex == q.PrevLogIndex &&
				r.EntryCount == uint64(len(q.Entries)) && r.ReadRound == q.ReadRound
			numbers = []uint64{r.Term, r.ConflictTerm, r.ConflictIndex, r.LastLogIndex}
		}
	case raft.SnapshotRequest:
		if r, ok := reply.(raft.SnapshotResponse); ok {
			matches = r.Seq == q.Seq && r.RequestTerm == q.Term && r.LastIncludedIndex == q.LastIncludedIndex
			numbers = []uint64{r.Term}
		}
	}
	if !matches {
		return errors.New("the reply does not belong to the request")
	}
	return checkNumbers(numbers...)
}
