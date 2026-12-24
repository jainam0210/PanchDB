package transport

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/jainam0210/PanchDB/internal/raft"
)

var errFault = errors.New("transport: dropped by fault injection")

// faults is the fault wrapper. Every message passes it: a request and a reply
// that leave through outbound, and those that arrive through inbound.
type faults struct {
	mu     sync.Mutex
	known  func(raft.NodeID) bool
	active map[raft.NodeID]PeerFault
}

func (f *faults) get(peer raft.NodeID) PeerFault {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.active[peer]
}

// SetFault implements FaultInjector.
func (f *faults) SetFault(x PeerFault) error {
	if !f.known(x.Peer) {
		return fmt.Errorf("node %d is not a peer", x.Peer)
	}
	if !(x.DropProbability >= 0 && x.DropProbability <= 1) { // also refuses NaN
		return errors.New("the drop probability must be from 0 to 1")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if x == (PeerFault{Peer: x.Peer}) {
		delete(f.active, x.Peer)
		return nil
	}
	f.active[x.Peer] = x
	return nil
}

// ClearFaults implements FaultInjector.
func (f *faults) ClearFaults() {
	f.mu.Lock()
	defer f.mu.Unlock()
	clear(f.active)
}

// Faults implements FaultInjector.
func (f *faults) Faults() []PeerFault {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.SortedFunc(maps.Values(f.active), func(a, b PeerFault) int { return cmp.Compare(a.Peer, b.Peer) })
}

// outbound decides the fate of one message to peer. It drops it with an error,
// or returns after the delay.
func (f *faults) outbound(ctx context.Context, peer raft.NodeID) error {
	x := f.get(peer)
	if x.BlockOutbound || x.DropProbability > 0 && rand.Float64() < x.DropProbability {
		return errFault
	}
	delay := time.Duration(x.DelayMillis) * time.Millisecond
	if x.JitterMillis > 0 {
		delay += rand.N(time.Duration(x.JitterMillis)*time.Millisecond + 1)
	}
	if delay == 0 {
		return nil
	}
	t := time.NewTimer(delay)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
		return ctx.Err()
	}
	// The link may have been cut while the message was on its way.
	return f.cutOutbound(peer)
}

// cutOutbound fails if the link to peer is blocked now. A snapshot transfer asks
// for each chunk, because dropping single chunks at random would make no sense:
// the connection below never loses parts of a stream.
func (f *faults) cutOutbound(peer raft.NodeID) error {
	if f.get(peer).BlockOutbound {
		return errFault
	}
	return nil
}

func (f *faults) inbound(peer raft.NodeID) error {
	if f.get(peer).BlockInbound {
		return errFault
	}
	return nil
}
