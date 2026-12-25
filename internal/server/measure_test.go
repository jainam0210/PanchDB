package server

import (
	"context"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jainam0210/PanchDB/internal/metrics"
	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/internal/server/apierr"
)

// Every method of the KV service with every way it can end goes through the real
// interceptor into the real metrics. Nothing may end up as "other": a new method
// or reason has to be given a meaning first.
func TestNoRealOutcomeIsCountedAsOther(t *testing.T) {
	registry := metrics.NewRegistry()
	s := &Server{metrics: metrics.New(registry)}
	unknown := map[pb.ErrorReason]bool{pb.ErrorReason_ERROR_REASON_OUTCOME_UNKNOWN: true}
	reads := map[string]bool{"Get": true, "Scan": true}

	want := map[[2]string]uint64{}
	call := func(method, result string, err error) {
		t.Helper()
		info := &grpc.UnaryServerInfo{FullMethod: "/" + pb.KV_ServiceDesc.ServiceName + "/" + method}
		if _, got := s.measure(context.Background(), nil, info, func(context.Context, any) (any, error) { return nil, err }); got != err {
			t.Fatalf("%s: the interceptor changed %v into %v", method, err, got)
		}
		want[[2]string{method, result}]++
	}
	for _, m := range pb.KV_ServiceDesc.Methods {
		// A read has no effect that could be uncertain.
		uncertain := "uncertain"
		if reads[m.MethodName] {
			uncertain = "failed"
		}
		call(m.MethodName, "ok", nil)
		for number := range pb.ErrorReason_name {
			r := pb.ErrorReason(number)
			switch {
			case r == pb.ErrorReason_ERROR_REASON_UNSPECIFIED: // never sent
			case unknown[r]:
				call(m.MethodName, uncertain, apierr.New(r, nil, ""))
			case r == pb.ErrorReason_ERROR_REASON_NOT_LEADER:
				call(m.MethodName, "redirected", apierr.New(r, nil, "")) // nothing failed
			default:
				call(m.MethodName, "failed", apierr.New(r, nil, ""))
			}
		}
		// Without a reason, the outcome of a write is unknown (see pb.ErrorDetail).
		for c := codes.Canceled; c <= codes.Unauthenticated; c++ {
			call(m.MethodName, uncertain, status.Error(c, ""))
		}
	}

	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() != "panchdb_requests_total" {
			continue
		}
		for _, sample := range f.GetMetric() {
			var key [2]string
			for _, l := range sample.GetLabel() {
				if l.GetName() == "operation" {
					key[0] = l.GetValue()
				} else {
					key[1] = l.GetValue()
				}
			}
			// Every sample exists from the start. Without the first zero, the rate of
			// a new leader would miss its first second.
			if got := uint64(sample.GetCounter().GetValue()); got != want[key] {
				t.Errorf("%v was counted %d times, want %d", key, got, want[key])
			}
			delete(want, key)
		}
	}
	if len(want) > 0 {
		t.Errorf("not counted: %v", want)
	}
	// Status counts the same calls.
	methods := uint64(len(pb.KV_ServiceDesc.Methods))
	if ok, redirected := s.requestsOK.Load(), s.requestsRedirected.Load(); ok != methods || redirected != methods {
		t.Errorf("status has %d calls that succeeded and %d redirected, want %d of each", ok, redirected, methods)
	}
}
