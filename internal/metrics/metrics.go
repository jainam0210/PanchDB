// Package metrics defines the Prometheus metrics of a node (SPEC section 12)
// and serves them. Labels never hold keys or client IDs.
package metrics

import (
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/jainam0210/PanchDB/internal/node"
)

// NewRegistry returns a registry with the standard Go and process metrics. A
// node never uses the global registry, so that tests can run several nodes in
// one process.
func NewRegistry() *prometheus.Registry {
	r := prometheus.NewRegistry()
	r.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return r
}

// NewServer returns a server that has the registry at /metrics and nothing else.
func NewServer(r *prometheus.Registry, logger *slog.Logger) *http.Server {
	errorLog := slog.NewLogLogger(logger.Handler(), slog.LevelWarn)
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(r, promhttp.HandlerOpts{ErrorLog: errorLog}))
	return &http.Server{Handler: mux, ErrorLog: errorLog, ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 30 * time.Second}
}

// Node holds the metrics of one node. It implements node.Metrics.
type Node struct {
	role                                                *prometheus.GaugeVec
	term, commit, applied, last                         prometheus.Gauge
	logBytes, snapshotBytes, keys, stateBytes, sessions prometheus.Gauge
	started, won, leaderChanges                         prometheus.Counter
	lag                                                 *prometheus.GaugeVec
	peerFailures                                        *prometheus.CounterVec
	requests                                            *prometheus.CounterVec
	latency                                             *prometheus.HistogramVec
	fsync, append, frame, snapshot, recovery            prometheus.Histogram
	installed, oversized, torn                          prometheus.Counter

	// The last leader this node knew and its term. Only Role uses them, and only
	// the event loop calls Role.
	leader, leaderTerm uint64
}

var _ node.Metrics = (*Node)(nil)

// New registers the metrics of one node.
func New(r prometheus.Registerer) *Node {
	gauge := func(name, help string) prometheus.Gauge {
		g := prometheus.NewGauge(prometheus.GaugeOpts{Name: "panchdb_" + name, Help: help})
		r.MustRegister(g)
		return g
	}
	count := func(name, help string) prometheus.Counter {
		c := prometheus.NewCounter(prometheus.CounterOpts{Name: "panchdb_" + name + "_total", Help: help})
		r.MustRegister(c)
		return c
	}
	seconds := prometheus.ExponentialBuckets(.00005, 2, 22)
	hist := func(name, help string, buckets []float64) prometheus.Histogram {
		h := prometheus.NewHistogram(prometheus.HistogramOpts{Name: "panchdb_" + name, Help: help, Buckets: buckets})
		r.MustRegister(h)
		return h
	}
	labels := []string{"operation", "result"}
	m := &Node{
		role:          prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "panchdb_role", Help: "One for the current Raft role, zero otherwise."}, []string{"role"}),
		term:          gauge("term", "Current Raft term."),
		commit:        gauge("commit_index", "Highest committed index."),
		applied:       gauge("applied_index", "Highest applied index."),
		last:          gauge("last_log_index", "Last local log index."),
		started:       count("elections_started", "Real elections started, excluding pre-votes."),
		won:           count("elections_won", "Elections won here."),
		leaderChanges: count("leader_changes", "Times this node learned of another leader than the last one it knew. The same node in a later term counts. The first leader after a start does not."),
		lag:           prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "panchdb_peer_lag", Help: "On the leader, entries of its log that the peer is not known to hold. Absent until the peer has confirmed a position to this leader."}, []string{"peer"}),
		peerFailures:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: "panchdb_peer_failures_total", Help: "Requests to a peer that ended without a response, including those dropped before they were sent."}, []string{"peer"}),
		requests:      prometheus.NewCounterVec(prometheus.CounterOpts{Name: "panchdb_requests_total", Help: "Finished attempts of client calls. Each retry is an attempt. A redirected one reached a node that is not the leader, and the client goes on to another. An uncertain write may or may not take effect; a failed attempt has none."}, labels),
		latency:       prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "panchdb_request_duration_seconds", Help: "Duration of an attempt of a client call at this server.", Buckets: seconds}, labels),
		fsync:         hist("fsync_duration_seconds", "Duration of one fsync of a file: log, metadata or snapshot. Directory syncs are left out.", seconds),
		append:        hist("append_duration_seconds", "Duration of one append to the log, with its fsync.", seconds),
		frame:         hist("frame_entries", "Entries per append to the log. An append is one frame, unless it is larger than 16 MiB.", prometheus.ExponentialBuckets(1, 2, 14)),
		logBytes:      gauge("log_bytes", "Current log size in bytes."),
		snapshotBytes: gauge("snapshot_bytes", "Size of the latest durable snapshot."),
		snapshot:      hist("snapshot_duration_seconds", "Duration of saving and verifying a local snapshot.", seconds),
		oversized:     count("snapshot_oversize", "Local snapshots larger than snapshot.max_incoming_bytes."),
		installed:     count("snapshots_installed", "Snapshots received from a leader and installed."),
		recovery:      hist("recovery_duration_seconds", "Duration of recovering storage and the state machine at start.", seconds),
		torn:          count("torn_tails", "Torn ends of the log moved to quarantine during recovery, empty ones included."),
		keys:          gauge("keys", "Current number of keys."),
		stateBytes:    gauge("state_bytes", "Size of all keys and values in the state machine."),
		sessions:      gauge("sessions", "Registered sessions."),
	}
	r.MustRegister(m.role, m.lag, m.peerFailures, m.requests, m.latency)
	// Start at zero. A counter that appears with its first requests has no
	// earlier sample, so a rate would miss them, and a failover would look longer.
	for _, operation := range operations {
		for _, name := range []string{"ok", "not_leader", "invalid", "outcome_unknown"} {
			m.requests.WithLabelValues(operation, result(operation, name))
		}
	}
	return m
}

func label(id uint64) string { return strconv.FormatUint(id, 10) }

// Role implements node.Metrics.
func (m *Node) Role(role string, term, leader uint64) {
	for _, r := range []string{"follower", "pre_candidate", "candidate", "leader"} {
		v := 0.
		if r == role {
			v = 1
		}
		m.role.WithLabelValues(r).Set(v)
	}
	m.term.Set(float64(term))
	if role != "leader" {
		m.lag.Reset() // only a leader knows it
	}
	if leader == 0 || leader == m.leader && term == m.leaderTerm {
		return
	}
	if m.leader != 0 {
		m.leaderChanges.Inc()
	}
	m.leader, m.leaderTerm = leader, term
}

// ElectionStarted implements node.Metrics.
func (m *Node) ElectionStarted() { m.started.Inc() }

// ElectionWon implements node.Metrics.
func (m *Node) ElectionWon() { m.won.Inc() }

// Progress implements node.Metrics.
func (m *Node) Progress(commit, applied, last uint64, logBytes int64) {
	m.commit.Set(float64(commit))
	m.applied.Set(float64(applied))
	m.last.Set(float64(last))
	m.logBytes.Set(float64(logBytes))
}

// State implements node.Metrics.
func (m *Node) State(keys int, bytes int64, sessions int) {
	m.keys.Set(float64(keys))
	m.stateBytes.Set(float64(bytes))
	m.sessions.Set(float64(sessions))
}

// Peer implements node.Metrics. panchctl status shows reachable.
func (m *Node) Peer(peer, lag uint64, _ bool) { m.lag.WithLabelValues(label(peer)).Set(float64(lag)) }

// PeerFailed implements node.Metrics.
func (m *Node) PeerFailed(peer uint64) { m.peerFailures.WithLabelValues(label(peer)).Inc() }

// operations maps the names of node.Metrics to the method names in the API.
var operations = map[string]string{
	"register_session": "RegisterSession", "put": "Put", "delete": "Delete", "cas": "CompareAndSwap",
	"batch": "Batch", "get": "Get", "scan": "Scan",
}

// result reduces a result of node.Metrics to what it means for the caller. What
// each error reason means for a write is on pb.ErrorReason.
func result(operation, name string) string {
	switch name {
	case "ok":
		return "ok"
	case "not_leader":
		return "redirected" // normal: the client looks for the leader
	case "overloaded", "invalid", "session_expired", "stale_request", "proposal_dropped", "read_failed", "shutting_down":
		return "failed"
	case "outcome_unknown", "canceled", "deadline_exceeded", "internal":
		if operation == "Get" || operation == "Scan" {
			return "failed" // a read has no effect to be uncertain about
		}
		return "uncertain"
	}
	return "other"
}

// Request implements node.Metrics. A name that is not known here never becomes a
// label.
func (m *Node) Request(op, name string, d time.Duration) {
	operation, ok := operations[op]
	if !ok {
		operation = "other"
	}
	r := result(operation, name)
	m.requests.WithLabelValues(operation, r).Inc()
	m.latency.WithLabelValues(operation, r).Observe(d.Seconds())
}

// Append implements node.Metrics.
func (m *Node) Append(entries int, d time.Duration) {
	m.frame.Observe(float64(entries))
	m.append.Observe(d.Seconds())
}

// Fsync implements node.Metrics.
func (m *Node) Fsync(d time.Duration) { m.fsync.Observe(d.Seconds()) }

// SnapshotSaved implements node.Metrics.
func (m *Node) SnapshotSaved(bytes int64, d time.Duration) {
	m.snapshotBytes.Set(float64(bytes))
	m.snapshot.Observe(d.Seconds())
}

// SnapshotInstalled implements node.Metrics.
func (m *Node) SnapshotInstalled(bytes int64) {
	m.snapshotBytes.Set(float64(bytes))
	m.installed.Inc()
}

// SnapshotTooLarge implements node.Metrics.
func (m *Node) SnapshotTooLarge(int64, int64) { m.oversized.Inc() }

// Recovered implements node.Metrics.
func (m *Node) Recovered(d time.Duration, torn bool, snapshotBytes int64) {
	m.recovery.Observe(d.Seconds())
	m.snapshotBytes.Set(float64(snapshotBytes))
	if torn {
		m.torn.Inc()
	}
}
