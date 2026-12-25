package metrics_test

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/jainam0210/PanchDB/internal/metrics"
)

// scrape returns the lines that Prometheus would get.
func scrape(t *testing.T, r *prometheus.Registry) []string {
	t.Helper()
	w := httptest.NewRecorder()
	metrics.NewServer(r, slog.New(slog.DiscardHandler)).Handler.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	return strings.Split(w.Body.String(), "\n")
}

// want checks whole lines, without the prefix of the names.
func want(t *testing.T, r *prometheus.Registry, lines ...string) {
	t.Helper()
	got := scrape(t, r)
	for _, line := range lines {
		if !slices.Contains(got, "panchdb_"+line) {
			name, _, _ := strings.Cut(line, " ")
			t.Errorf("want %q, got %q", line, slices.DeleteFunc(slices.Clone(got), func(s string) bool { return !strings.HasPrefix(s, "panchdb_"+name+" ") }))
		}
	}
}

func TestRegistriesAreIndependent(t *testing.T) {
	first, second := metrics.NewRegistry(), metrics.NewRegistry()
	metrics.New(first).ElectionWon()
	metrics.New(second)
	want(t, first, "elections_won_total 1")
	want(t, second, "elections_won_total 0")
}

var labelPair = regexp.MustCompile(`(\w+)="([^"]*)"`)

// Every metric that SPEC section 12 asks for exists after normal use, and no
// label has a value that somebody outside could choose.
func TestNamesAndLabels(t *testing.T) {
	r := metrics.NewRegistry()
	m := metrics.New(r)
	m.Role("leader", 3, 1)
	m.Progress(9, 8, 10, 4096)
	m.State(1, 2, 3)
	m.Peer(2, 6, true)
	m.PeerFailed(2)
	m.Append(1, time.Millisecond)
	m.Fsync(time.Millisecond)
	m.Recovered(time.Second, false, 7)
	m.Request("put", "ok", time.Millisecond)
	for _, s := range []string{"private-key", "private-value", "client-123"} {
		m.Request(s, s, time.Second)
	}
	allowed := map[string][]string{
		"role": {"follower", "pre_candidate", "candidate", "leader"}, "peer": {"2"},
		"operation": {"RegisterSession", "Put", "Delete", "CompareAndSwap", "Batch", "Get", "Scan", "other"},
		"result":    {"ok", "redirected", "failed", "uncertain", "other"},
	}
	lines := scrape(t, r)
	types := map[string]bool{}
	for _, line := range lines {
		if name, ok := strings.CutPrefix(line, "# TYPE "); ok {
			name, _, _ = strings.Cut(name, " ")
			types[name] = true
		}
		if !strings.HasPrefix(line, "panchdb_") {
			continue
		}
		for _, l := range labelPair.FindAllStringSubmatch(line, -1) {
			if l[1] != "le" && !slices.Contains(allowed[l[1]], l[2]) {
				t.Errorf("a label from outside: %s", line)
			}
		}
	}
	for _, name := range strings.Fields(`role term commit_index applied_index last_log_index elections_started_total
		elections_won_total leader_changes_total peer_lag peer_failures_total requests_total request_duration_seconds
		fsync_duration_seconds append_duration_seconds frame_entries log_bytes snapshot_bytes snapshot_duration_seconds
		snapshot_oversize_total snapshots_installed_total recovery_duration_seconds torn_tails_total keys state_bytes sessions`) {
		if !types["panchdb_"+name] {
			t.Errorf("no metric %s", name)
		}
	}
	if !types["go_goroutines"] || !types["process_resident_memory_bytes"] {
		t.Error("the standard metrics are missing")
	}
	want(t, r, "commit_index 9", "applied_index 8", "last_log_index 10", "log_bytes 4096", "keys 1", "state_bytes 2", "sessions 3",
		"snapshot_bytes 7", "torn_tails_total 0", `peer_lag{peer="2"} 6`, `role{role="leader"} 1`, `role{role="follower"} 0`, "term 3")
	if !slices.ContainsFunc(lines, func(s string) bool {
		return strings.HasPrefix(s, "# HELP panchdb_fsync_duration_seconds ") && strings.Contains(s, "Directory syncs are left out")
	}) {
		t.Error("the help of the fsync time does not say what it leaves out")
	}
	m.Role("follower", 4, 2)
	if slices.ContainsFunc(scrape(t, r), func(s string) bool { return strings.HasPrefix(s, "panchdb_peer_lag{") }) {
		t.Error("a follower still reports the lag of its peers")
	}
}

// A rate needs a sample before the first request. Without it, the first second
// of a new leader would be missing, and every failover would look longer.
func TestRequestCountersStartAtZero(t *testing.T) {
	r := metrics.NewRegistry()
	metrics.New(r)
	want(t, r, `requests_total{operation="Put",result="ok"} 0`, `requests_total{operation="Get",result="redirected"} 0`,
		`requests_total{operation="Put",result="uncertain"} 0`, `requests_total{operation="RegisterSession",result="failed"} 0`)
	if slices.ContainsFunc(scrape(t, r), func(s string) bool { return strings.Contains(s, `operation="Get",result="uncertain"`) }) {
		t.Error("a read can be uncertain")
	}
}

func TestLeaderChanges(t *testing.T) {
	r := metrics.NewRegistry()
	m := metrics.New(r)
	for i, step := range []struct {
		term, leader uint64
		want         int
	}{
		{0, 0, 0},
		{1, 1, 0}, // the first one is no change
		{1, 1, 0},
		{2, 0, 0}, // lost, and nobody follows yet
		{2, 2, 1},
		{3, 0, 1},
		{4, 2, 2}, // the same node, elected again
		{4, 2, 2},
	} {
		m.Role("follower", step.term, step.leader)
		want(t, r, fmt.Sprintf("leader_changes_total %d", step.want))
		if t.Failed() {
			t.Fatalf("at step %d", i)
		}
	}
}

func TestSnapshotsAndTornTails(t *testing.T) {
	r := metrics.NewRegistry()
	m := metrics.New(r)
	m.Recovered(time.Second, true, 10)
	want(t, r, "torn_tails_total 1", "snapshot_bytes 10")
	m.SnapshotSaved(20, time.Second)
	want(t, r, "snapshot_bytes 20", "snapshots_installed_total 0", "snapshot_duration_seconds_count 1")
	m.SnapshotInstalled(30)
	want(t, r, "snapshot_bytes 30", "snapshots_installed_total 1", "snapshot_duration_seconds_count 1")
	m.SnapshotTooLarge(30, 20)
	want(t, r, "snapshot_oversize_total 1")
}

func TestServer(t *testing.T) {
	r := metrics.NewRegistry()
	metrics.New(r)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := metrics.NewServer(r, slog.New(slog.DiscardHandler))
	done := make(chan error, 1)
	go func() { done <- s.Serve(l) }()
	client := http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 10 * time.Second}
	for path, code := range map[string]int{"/metrics": 200, "/": 404, "/debug/pprof/": 404} {
		resp, err := client.Get("http://" + l.Addr().String() + path)
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil || resp.StatusCode != code || (code == 200) != strings.Contains(string(b), "panchdb_term 0") {
			t.Errorf("%s: %d, %v", path, resp.StatusCode, err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, http.ErrServerClosed) {
		t.Fatal(err)
	}
}
