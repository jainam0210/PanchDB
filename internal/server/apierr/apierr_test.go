package apierr

import (
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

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
