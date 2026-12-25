package apierr

import (
	"errors"
	"math"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/pb"
)

func TestEveryReasonHasACodeAndRoundTrips(t *testing.T) {
	for v := range pb.ErrorReason_name {
		r := pb.ErrorReason(v)
		if r == pb.ErrorReason_ERROR_REASON_UNSPECIFIED {
			continue
		}
		err := New(r, &pb.ResponseHeader{LeaderHint: 3}, "m")
		if status.Code(err) == codes.Internal {
			t.Errorf("%s has no gRPC code", r)
		}
		if d := Detail(err); d.GetReason() != r || d.GetHeader().GetLeaderHint() != 3 {
			t.Errorf("%s came back as %v", r, d)
		}
	}
}

func TestDetailOfOtherErrors(t *testing.T) {
	for _, err := range []error{nil, errors.New("x"), status.Error(codes.Unavailable, "x")} {
		if d := Detail(err); d != nil {
			t.Errorf("Detail(%v) = %v", err, d)
		}
	}
}

// Whatever the limits are, the largest legal requests must fit into what a server
// receives.
func TestLargestLegalRequestsFit(t *testing.T) {
	id := &pb.WriteId{SessionId: math.MaxUint64, Sequence: math.MaxUint64}
	for _, l := range []kv.Limits{
		kv.DefaultLimits(),
		{MaxKeyBytes: 1, MaxValueBytes: 1, MaxBatchOps: 1, MaxBatchBytes: 1},
		{MaxKeyBytes: 1 << 20, MaxValueBytes: 1, MaxBatchOps: 1, MaxBatchBytes: 1},
		{MaxKeyBytes: 1024, MaxValueBytes: 100, MaxBatchOps: 5000, MaxBatchBytes: 1 << 20},
		// About the largest ones that a server accepts.
		{MaxKeyBytes: 1024, MaxValueBytes: 8<<20 - 1024, MaxBatchOps: 128, MaxBatchBytes: 16<<20 - 2048},
		{MaxKeyBytes: 1024, MaxValueBytes: 1 << 20, MaxBatchOps: 1_600_000, MaxBatchBytes: 1_700_000},
	} {
		limit := MaxRequestBytes(l)
		key, value := make([]byte, l.MaxKeyBytes), make([]byte, l.MaxValueBytes)
		batch := &pb.BatchRequest{Id: id}
		each := l.MaxBatchBytes / l.MaxBatchOps
		for range l.MaxBatchOps {
			k := make([]byte, min(l.MaxKeyBytes, max(1, each/2)))
			batch.Ops = append(batch.Ops, &pb.BatchOp{Op: &pb.BatchOp_Put{Put: &pb.BatchPut{Key: k, Value: make([]byte, each-min(each, len(k)))}}})
		}
		for name, q := range map[string]proto.Message{
			"put":   &pb.PutRequest{Id: id, Key: key, Value: value},
			"swap":  &pb.CompareAndSwapRequest{Id: id, Key: key, NewValue: value, Expectation: &pb.CompareAndSwapRequest_ExpectedValue{ExpectedValue: value}},
			"batch": batch,
			"get":   &pb.GetRequest{Key: key, Consistency: pb.Consistency_CONSISTENCY_LOG},
			"scan":  &pb.ScanRequest{Prefix: key, StartAfter: key, Limit: 1000, Consistency: pb.Consistency_CONSISTENCY_LOG},
		} {
			if size := proto.Size(q); size > limit || limit > MaxMessageBytes {
				t.Errorf("limits %+v: the largest %s has %d bytes, and %d are received", l, name, size, limit)
			}
		}
	}
	if got := MaxRequestBytes(kv.DefaultLimits()); got != 2<<20+2<<10 {
		t.Errorf("%d bytes are received by default", got)
	}
}
