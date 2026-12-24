// Package transport moves raft messages between nodes over gRPC, and can inject
// network faults. The simulator does not use it: it routes node.Output.Send
// itself and delivers events under the same rules.
//
// # Rules
//
//   - It sends only what the driver released in node.Output. It never creates,
//     delays past shutdown, or resends a raft message on its own.
//   - It may lose, delay, duplicate and reorder messages. The core copes.
//   - Every request given to Send ends in exactly one call of
//     Handler.HandleResponse or Handler.HandleSendFailed, also when it was
//     dropped from a queue, replaced by a newer heartbeat, hit a deadline, or
//     its snapshot no longer exists. Only Close ends this duty.
//   - It holds no lock while it calls the handler or the network.
package transport

import (
	"context"
	"errors"
	"io"

	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/snapshot"
	"github.com/jainam0210/PanchDB/internal/wal"
)

// ErrNotImplemented marks the parts that later steps still have to add.
var ErrNotImplemented = errors.New("transport: not implemented yet")

// Transport connects one node to its peers.
type Transport interface {
	// Send queues requests. It never blocks: each peer has one sender goroutine
	// and a bounded queue. A queued heartbeat may be replaced by a newer one.
	//
	// It takes requests only. A reply, which is a raft.Send with a Call, goes
	// back as the result of Handler.HandleRequest.
	Send(reqs []raft.Send)
	// Close cancels calls in progress and joins every goroutine. The handler is
	// not called after it returns.
	Close() error
}

// Handler is the node's side. Methods are called from many goroutines.
type Handler interface {
	// HandleRequest gives a request to the core and waits for its reply, which
	// is released only once everything it depends on is synced. The node
	// implements it with a fresh raft.Recv.Call for each request, and waits for
	// the raft.Send with that Call. It returns an error if ctx ends or the node
	// stops, and the peer then sees a failed call.
	//
	// The transport has already checked the cluster ID, the sender and the
	// addressee. For a raft.SnapshotRequest, the file is staged and Staged set.
	// If HandleRequest fails, the transport leaves the staged file alone: the
	// core may still be about to install it.
	HandleRequest(ctx context.Context, from raft.NodeID, req raft.Message) (raft.Message, error)
	// HandleResponse becomes a raft.Recv.
	HandleResponse(from raft.NodeID, resp raft.Message)
	// HandleSendFailed becomes a raft.SendFailed.
	HandleSendFailed(to raft.NodeID, seq uint64)
}

// Snapshots is the part of snapshot.Store the transport uses.
type Snapshots interface {
	OpenRaw(pos wal.Position) (io.ReadCloser, snapshot.Info, error)
	Stage(pos wal.Position, size int64) (snapshot.Staging, error)
}

var _ Snapshots = snapshot.Store(nil)

// PeerFault describes the faults between this node and one peer. The zero value
// is a healthy link. Blocking applies to requests and replies alike.
type PeerFault struct {
	Peer          raft.NodeID
	BlockOutbound bool
	BlockInbound  bool
	// DropProbability is in [0, 1] and applies to outbound messages.
	DropProbability float64
	DelayMillis     uint32
	JitterMillis    uint32
}

// FaultInjector is the control side of the fault wrapper. It is reachable
// through the Admin service, and only with fault_injection enabled.
type FaultInjector interface {
	// SetFault replaces the fault of one peer. An unknown peer is an error.
	SetFault(PeerFault) error
	ClearFaults()
	// Faults returns the active faults in ascending peer order.
	Faults() []PeerFault
}
