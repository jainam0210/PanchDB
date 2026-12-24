package client

import (
	"context"
	"fmt"

	"github.com/jainam0210/PanchDB/internal/pb"
)

// Info describes the node that answered, as it saw itself.
type Info struct {
	NodeID uint64
	Term   uint64
	// AppliedIndex is the last log entry behind the reply.
	AppliedIndex uint64
}

func info(h *pb.ResponseHeader) Info {
	return Info{NodeID: h.GetNodeId(), Term: h.GetTerm(), AppliedIndex: h.GetAppliedIndex()}
}

// WriteResult is the result of a put or a delete.
type WriteResult struct {
	Info Info
	// Existed tells whether the key existed before.
	Existed bool
}

// Put stores a value.
func (c *Client) Put(ctx context.Context, key, value []byte) (WriteResult, error) {
	r, err := write(ctx, c, len(key)+len(value), func(ctx context.Context, kv pb.KVClient, id *pb.WriteId) (*pb.PutResponse, error) {
		return kv.Put(ctx, &pb.PutRequest{Id: id, Key: key, Value: value})
	})
	return WriteResult{info(r.GetHeader()), r.GetExisted()}, err
}

// Delete removes a key. A missing key is not an error.
func (c *Client) Delete(ctx context.Context, key []byte) (WriteResult, error) {
	r, err := write(ctx, c, len(key), func(ctx context.Context, kv pb.KVClient, id *pb.WriteId) (*pb.DeleteResponse, error) {
		return kv.Delete(ctx, &pb.DeleteRequest{Id: id, Key: key})
	})
	return WriteResult{info(r.GetHeader()), r.GetExisted()}, err
}

// Current says what a failed swap found.
type Current int

const (
	// CurrentNone means that the swap happened, so there is nothing to report.
	CurrentNone Current = iota
	// CurrentAbsent means that the key did not exist.
	CurrentAbsent
	// CurrentReturned means that the value found is in SwapResult.Value.
	CurrentReturned
	// CurrentOmitted means that the key exists, but its value is too long to be
	// returned here.
	CurrentOmitted
)

// SwapResult is the result of a compare-and-swap. A mismatch is not an error.
type SwapResult struct {
	Info    Info
	Swapped bool
	// Current and Value describe the key when the comparison failed.
	Current Current
	Value   []byte
}

// CompareAndSwap stores value if the key exists and holds expected, which may be
// empty. It compares values, so it does not notice that a value was changed and
// changed back in between.
func (c *Client) CompareAndSwap(ctx context.Context, key, expected, value []byte) (SwapResult, error) {
	return c.swap(ctx, len(expected), &pb.CompareAndSwapRequest{
		Key: key, NewValue: value, Expectation: &pb.CompareAndSwapRequest_ExpectedValue{ExpectedValue: expected},
	})
}

// PutIfAbsent stores value if the key does not exist.
func (c *Client) PutIfAbsent(ctx context.Context, key, value []byte) (SwapResult, error) {
	return c.swap(ctx, 0, &pb.CompareAndSwapRequest{
		Key: key, NewValue: value, Expectation: &pb.CompareAndSwapRequest_ExpectAbsent{ExpectAbsent: true},
	})
}

func (c *Client) swap(ctx context.Context, expected int, q *pb.CompareAndSwapRequest) (SwapResult, error) {
	size := len(q.GetKey()) + len(q.GetNewValue()) + expected
	r, err := write(ctx, c, size, func(ctx context.Context, kv pb.KVClient, id *pb.WriteId) (*pb.CompareAndSwapResponse, error) {
		return kv.CompareAndSwap(ctx, &pb.CompareAndSwapRequest{Id: id, Key: q.GetKey(), NewValue: q.GetNewValue(), Expectation: q.GetExpectation()})
	})
	return SwapResult{info(r.GetHeader()), r.GetSwapped(), Current(r.GetCurrentState()), r.GetCurrentValue()}, err
}

// Op is one operation of a batch: a put, or a delete when Delete is set.
type Op struct {
	Delete bool
	Key    []byte
	Value  []byte
}

// BatchResult is the result of a batch.
type BatchResult struct {
	Info Info
	// Existed tells for each operation whether its key existed just before.
	Existed []bool
}

// Batch applies puts and deletes in order and atomically: readers see all of
// them or none.
func (c *Client) Batch(ctx context.Context, ops []Op) (BatchResult, error) {
	size := 0
	list := make([]*pb.BatchOp, len(ops))
	for i, op := range ops {
		size += len(op.Key) + len(op.Value)
		if !op.Delete {
			list[i] = &pb.BatchOp{Op: &pb.BatchOp_Put{Put: &pb.BatchPut{Key: op.Key, Value: op.Value}}}
			continue
		}
		if len(op.Value) > 0 {
			return BatchResult{}, fmt.Errorf("%w: operation %d deletes a key and has a value", ErrInvalid, i)
		}
		list[i] = &pb.BatchOp{Op: &pb.BatchOp_Delete{Delete: &pb.BatchDelete{Key: op.Key}}}
	}
	r, err := write(ctx, c, size, func(ctx context.Context, kv pb.KVClient, id *pb.WriteId) (*pb.BatchResponse, error) {
		return kv.Batch(ctx, &pb.BatchRequest{Id: id, Ops: list})
	})
	return BatchResult{info(r.GetHeader()), r.GetExisted()}, err
}

// Consistency selects how a read is served.
type Consistency int

const (
	// Linearizable sees every write that was confirmed before the read began.
	// The leader asks a majority first. This is the default.
	Linearizable Consistency = iota
	// Log gives the same guarantee through an entry in the log. It is slower.
	Log
	// Stale is answered by any node from what it has applied. The result can be
	// arbitrarily old.
	Stale
)

func (c Consistency) pb() (pb.Consistency, error) {
	switch c {
	case Linearizable:
		return pb.Consistency_CONSISTENCY_LINEARIZABLE, nil
	case Log:
		return pb.Consistency_CONSISTENCY_LOG, nil
	case Stale:
		return pb.Consistency_CONSISTENCY_STALE, nil
	default:
		return 0, fmt.Errorf("%w: unknown consistency %d", ErrInvalid, c)
	}
}

// GetResult is the result of a read of one key.
type GetResult struct {
	Info  Info
	Found bool
	Value []byte
	// Stale is true if the read was asked for with Stale.
	Stale bool
}

// Get reads a key. A missing key is not an error.
func (c *Client) Get(ctx context.Context, key []byte, consistency Consistency) (GetResult, error) {
	mode, err := consistency.pb()
	if err != nil {
		return GetResult{}, err
	}
	r, err := read(ctx, c, func(ctx context.Context, kv pb.KVClient) (*pb.GetResponse, error) {
		return kv.Get(ctx, &pb.GetRequest{Key: key, Consistency: mode})
	})
	return GetResult{info(r.GetHeader()), r.GetFound(), r.GetValue(), r.GetStale()}, err
}

// Pair is a key with its value.
type Pair struct{ Key, Value []byte }

// ScanRequest selects keys.
type ScanRequest struct {
	// Prefix selects the keys that start with it. An empty one selects all.
	Prefix []byte
	// StartAfter, if not empty, skips the keys up to and including it.
	StartAfter []byte
	// Limit is at most 1000. 0 means 100.
	Limit       int
	Consistency Consistency
}

// ScanResult has the selected pairs in byte order of their keys.
type ScanResult struct {
	Info  Info
	Pairs []Pair
	// More is true if there are more pairs, because of the limit or because the
	// reply would get too large. Go on with StartAfter set to the last key. That
	// is a new read, which may see a newer state.
	More  bool
	Stale bool
}

// Scan reads the keys with a prefix. The result is one consistent state.
func (c *Client) Scan(ctx context.Context, q ScanRequest) (ScanResult, error) {
	mode, err := q.Consistency.pb()
	if err != nil {
		return ScanResult{}, err
	}
	if q.Limit < 0 || q.Limit > 1<<30 {
		return ScanResult{}, fmt.Errorf("%w: scan limit %d", ErrInvalid, q.Limit)
	}
	r, err := read(ctx, c, func(ctx context.Context, kv pb.KVClient) (*pb.ScanResponse, error) {
		return kv.Scan(ctx, &pb.ScanRequest{Prefix: q.Prefix, StartAfter: q.StartAfter, Limit: uint32(q.Limit), Consistency: mode})
	})
	result := ScanResult{Info: info(r.GetHeader()), More: r.GetMore(), Stale: r.GetStale()}
	for _, p := range r.GetPairs() {
		result.Pairs = append(result.Pairs, Pair{p.GetKey(), p.GetValue()})
	}
	return result, err
}
