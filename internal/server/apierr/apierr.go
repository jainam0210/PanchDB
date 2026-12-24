// Package apierr converts between the API's error reasons and gRPC statuses, so
// that the server, the fake server and the client agree on them. What each
// reason means for a write is documented on pb.ErrorReason.
package apierr

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jainam0210/PanchDB/internal/pb"
)

// MaxMessageBytes bounds every message between a client and a server, in both
// directions. Both set it explicitly, because gRPC receives only 4 MiB by
// default. The largest command and the largest stored pair have 16 MiB, and the
// rest is room for framing.
const MaxMessageBytes = 16<<20 + 1<<20

// Code returns the gRPC code used for a reason.
func Code(r pb.ErrorReason) codes.Code {
	switch r {
	case pb.ErrorReason_ERROR_REASON_NOT_LEADER,
		pb.ErrorReason_ERROR_REASON_SESSION_EXPIRED,
		pb.ErrorReason_ERROR_REASON_STALE_REQUEST:
		return codes.FailedPrecondition
	case pb.ErrorReason_ERROR_REASON_OVERLOADED:
		return codes.ResourceExhausted
	case pb.ErrorReason_ERROR_REASON_INVALID:
		return codes.InvalidArgument
	case pb.ErrorReason_ERROR_REASON_PROPOSAL_DROPPED:
		return codes.Aborted
	case pb.ErrorReason_ERROR_REASON_OUTCOME_UNKNOWN,
		pb.ErrorReason_ERROR_REASON_READ_FAILED,
		pb.ErrorReason_ERROR_REASON_SHUTTING_DOWN:
		return codes.Unavailable
	default:
		return codes.Internal
	}
}

// New builds an error with an ErrorDetail. msg must not contain keys or values.
func New(r pb.ErrorReason, h *pb.ResponseHeader, msg string) error {
	st, err := status.New(Code(r), msg).WithDetails(&pb.ErrorDetail{Reason: r, Header: h})
	if err != nil {
		return status.Error(codes.Internal, "cannot encode error detail: "+err.Error())
	}
	return st.Err()
}

// Detail returns the ErrorDetail of an error, or nil if it has none. A write
// that failed without one has an unknown outcome.
func Detail(err error) *pb.ErrorDetail {
	st, ok := status.FromError(err)
	if !ok {
		return nil
	}
	for _, d := range st.Details() {
		if e, ok := d.(*pb.ErrorDetail); ok {
			return e
		}
	}
	return nil
}
