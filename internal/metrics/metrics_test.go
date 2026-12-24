package metrics

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jainam0210/PanchDB/internal/raft"
)

func TestRegistriesAreIndependent(t *testing.T) {
	for range 2 {
		families, err := NewRegistry().Gather()
		if err != nil || len(families) == 0 {
			t.Fatalf("got %d families, %v", len(families), err)
		}
	}
}

func TestLabelsAndStepDown(t *testing.T) {
	r := NewRegistry()
	m := New(r)
	m.Update(raft.Status{Role: raft.Leader, LastIndex: 10, Peers: []raft.PeerProgress{{ID: 2, MatchIndex: 4}}})
	m.PeerFailure(2)
	m.Request("Put", "ok", time.Millisecond)
	for _, s := range []string{"private-key", "private-value", "client-123"} {
		m.Request(s, s, time.Second)
	}
	m.LocalSnapshot(5, 5, time.Second)
	m.LocalSnapshot(6, 5, time.Second)
	fs, err := r.Gather()
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, f := range fs {
		name := f.GetName()
		seen[name] = true
		if !strings.HasPrefix(name, "panchdb_") {
			continue
		}
		for _, sample := range f.Metric {
			for _, l := range sample.Label {
				allowed := map[string][]string{"role": {"follower", "pre_candidate", "candidate", "leader"}, "peer": {"2"}, "operation": {"Put", "other"}, "result": {"ok", "other"}}
				if !slices.Contains(allowed[l.GetName()], l.GetValue()) {
					t.Fatalf("unexpected label %v", l)
				}
			}
			if name == "panchdb_peer_lag" && sample.GetGauge().GetValue() != 6 {
				t.Error("lag")
			}
			if name == "panchdb_snapshot_oversize_total" && sample.GetCounter().GetValue() != 1 {
				t.Error("oversize threshold")
			}
		}
	}
	for _, name := range strings.Fields("role term commit_index applied_index last_log_index elections_started_total elections_won_total leader_changes_total peer_lag peer_failures_total requests_total request_duration_seconds fsync_duration_seconds append_duration_seconds frame_entries log_bytes snapshot_bytes snapshot_duration_seconds snapshot_oversize_total recovery_duration_seconds torn_tails_total keys sessions snapshots_installed_total") {
		if !seen["panchdb_"+name] {
			t.Errorf("missing %s", name)
		}
	}
	m.Update(raft.Status{Role: raft.Follower})
	fs, err = r.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range fs {
		if f.GetName() == "panchdb_peer_lag" {
			t.Error("stale leader lag")
		}
	}
}

func TestDefaultIncomingLimit(t *testing.T) {
	r := NewRegistry()
	m := New(r)
	m.LocalSnapshot(1<<30, 0, time.Second)
	m.LocalSnapshot(1<<30+1, 0, time.Second)
	fs, err := r.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range fs {
		if f.GetName() == "panchdb_snapshot_oversize_total" && f.Metric[0].GetCounter().GetValue() != 1 {
			t.Fatal("zero option did not use default incoming limit")
		}
	}
}
