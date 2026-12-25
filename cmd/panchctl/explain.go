package main

import (
	"errors"
	"fmt"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/internal/server/apierr"
	"github.com/jainam0210/PanchDB/pkg/client"
)

// The errors of gRPC and of the client library hold every detail, for logs. This
// file makes one short sentence out of them. --verbose shows the original too.

// explain says why a call to one node, or the last attempt of a call to the
// cluster, failed.
func explain(err error) string {
	d := apierr.Detail(err)
	node := fmt.Sprintf("node %d", d.GetHeader().GetNodeId())
	switch d.GetReason() {
	case pb.ErrorReason_ERROR_REASON_NOT_LEADER:
		if hint := d.GetHeader().GetLeaderHint(); hint != 0 {
			return fmt.Sprintf("%s is not the leader, but node %d is", node, hint)
		}
		return node + " is not the leader and knows of no leader"
	case pb.ErrorReason_ERROR_REASON_READ_FAILED:
		return node + " could not confirm that it is still the leader"
	case pb.ErrorReason_ERROR_REASON_OUTCOME_UNKNOWN:
		return node + " stopped being the leader before the write was confirmed"
	case pb.ErrorReason_ERROR_REASON_PROPOSAL_DROPPED:
		return "another leader replaced the write"
	case pb.ErrorReason_ERROR_REASON_OVERLOADED:
		return node + " has too many waiting requests"
	case pb.ErrorReason_ERROR_REASON_SHUTTING_DOWN:
		return node + " is stopping"
	}
	// status.FromError would put the texts around the status into its message.
	var s interface{ GRPCStatus() *status.Status }
	if !errors.As(err, &s) {
		return err.Error()
	}
	st := s.GRPCStatus()
	switch st.Code() {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled:
		return connection(st)
	}
	return st.Message() // written by PanchDB, or rare enough to be shown as it is
}

// connection names the cause of a broken connection. gRPC passes it on as text
// only.
func connection(st *status.Status) string {
	for _, c := range []struct{ text, cause string }{
		{"connection refused", "connection refused"},
		{"connection reset", "connection lost"},
		{"broken pipe", "connection lost"},
		{"EOF", "connection lost"},
		{"no such host", "unknown host name"},
		{"no route to host", "no route to host"},
		{"network is unreachable", "network is unreachable"},
		{"i/o timeout", "timed out"},
	} {
		if strings.Contains(st.Message(), c.text) {
			return c.cause
		}
	}
	if st.Code() == codes.DeadlineExceeded {
		return "timed out"
	}
	return "connection failed"
}

// explainClient does the same for an error of the client library. What it means
// for a write must stay clear.
func explainClient(err error) string {
	switch {
	case errors.Is(err, client.ErrUncertain):
		return fmt.Sprintf("the write may or may not have been applied: %s", explain(err))
	case errors.Is(err, client.ErrUnavailable) && apierr.Detail(err) == nil:
		return "no leader answered: " + explainCause(err)
	}
	return explain(err)
}

// explainCause is explain for a call that may have ended before any attempt.
func explainCause(err error) string {
	var s interface{ GRPCStatus() *status.Status }
	if !errors.As(err, &s) {
		return "timed out"
	}
	return explain(err)
}
