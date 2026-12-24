// Package metrics defines the Prometheus metrics of a node (SPEC section 12).
// Labels never hold keys or client IDs.
package metrics

import (
	"strconv"
	"time"

	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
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

// Node belongs to one node. Observe durations in seconds, frame sizes in entries
// and log size in bytes. Counters are increments, not Status totals.
type Node struct {
	Applied, LogBytes, SnapshotBytes, Keys, Sessions                             prometheus.Gauge
	ElectionsStarted, ElectionsWon, LeaderChanges, TornTails, SnapshotsInstalled prometheus.Counter
	Fsync, Append, FrameEntries, Recovery                                        prometheus.Histogram

	role, lag          *prometheus.GaugeVec
	failures           *prometheus.CounterVec
	requests           *prometheus.CounterVec
	latency            *prometheus.HistogramVec
	term, commit, last prometheus.Gauge
	duration           prometheus.Histogram
	oversized          prometheus.Counter
}

// New registers the application collectors once on a NewRegistry registry.
// Pass the same Node to the driver instrumentation, transport and RPC handlers.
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
		role:               prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "panchdb_role", Help: "One for the current Raft role, zero otherwise."}, []string{"role"}),
		term:               gauge("term", "Current Raft term."),
		commit:             gauge("commit_index", "Highest committed index."),
		Applied:            gauge("applied_index", "Highest applied index."),
		last:               gauge("last_log_index", "Last local log index."),
		ElectionsStarted:   count("elections_started", "Real elections started, excluding pre-votes."),
		ElectionsWon:       count("elections_won", "Elections won here."),
		LeaderChanges:      count("leader_changes", "Changes of known leader."),
		lag:                prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "panchdb_peer_lag", Help: "Entries after match index on the leader."}, []string{"peer"}),
		failures:           prometheus.NewCounterVec(prometheus.CounterOpts{Name: "panchdb_peer_failures_total", Help: "Failed outbound peer calls."}, []string{"peer"}),
		requests:           prometheus.NewCounterVec(prometheus.CounterOpts{Name: "panchdb_requests_total", Help: "Completed client calls."}, labels),
		latency:            prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "panchdb_request_duration_seconds", Help: "End-to-end RPC duration at the server.", Buckets: seconds}, labels),
		Fsync:              hist("fsync_duration_seconds", "Consensus file sync duration.", seconds),
		Append:             hist("append_duration_seconds", "WAL append duration.", seconds),
		FrameEntries:       hist("frame_entries", "Entries per appended WAL frame.", prometheus.ExponentialBuckets(1, 2, 14)),
		LogBytes:           gauge("log_bytes", "Current WAL size in bytes."),
		SnapshotBytes:      gauge("snapshot_bytes", "Size of the latest durable snapshot."),
		duration:           hist("snapshot_duration_seconds", "Local snapshot creation and verification duration.", seconds),
		oversized:          count("snapshot_oversize", "Local snapshots larger than the incoming byte limit."),
		SnapshotsInstalled: count("snapshots_installed", "Received snapshots installed durably."),
		Recovery:           hist("recovery_duration_seconds", "Storage and state machine recovery duration.", seconds),
		TornTails:          count("torn_tails", "Torn tails quarantined during recovery."),
		Keys:               gauge("keys", "Current key count."),
		Sessions:           gauge("sessions", "Registered sessions."),
	}
	r.MustRegister(m.role, m.lag, m.failures, m.requests, m.latency)
	return m
}

// Update runs on the core owner after a driver batch. A follower has no
// authoritative lag observations, so remove them on step-down.
func (m *Node) Update(s raft.Status) {
	for role := raft.Follower; role <= raft.Leader; role++ {
		v := 0.
		if role == s.Role {
			v = 1
		}
		m.role.WithLabelValues(role.String()).Set(v)
	}
	m.term.Set(float64(s.Meta.Term))
	m.commit.Set(float64(s.CommitIndex))
	m.last.Set(float64(s.LastIndex))
	if s.Role != raft.Leader {
		m.lag.Reset()
		return
	}
	for _, p := range s.Peers {
		m.lag.WithLabelValues(strconv.FormatUint(uint64(p.ID), 10)).Set(float64(s.LastIndex - min(s.LastIndex, p.MatchIndex)))
	}
}

// PeerFailure takes only the configured destination of an outbound call.
func (m *Node) PeerFailure(id raft.NodeID) {
	m.failures.WithLabelValues(strconv.FormatUint(uint64(id), 10)).Inc()
}

// Request accepts bare method names and a bounded outcome vocabulary. Never
// copy unrecognised input (including raw errors) into a series.
func (m *Node) Request(operation, result string, elapsed time.Duration) {
	switch operation {
	case "RegisterSession", "Put", "Get", "Delete", "CompareAndSwap", "Batch", "Scan", "Members", "Status", "SetFault", "ClearFaults", "TriggerSnapshot":
	default:
		operation = "other"
	}
	switch result {
	case "ok", "failed", "uncertain":
	default:
		result = "other"
	}
	m.requests.WithLabelValues(operation, result).Inc()
	m.latency.WithLabelValues(operation, result).Observe(elapsed.Seconds())
}

// LocalSnapshot records a verified local snapshot. Zero uses the incoming
// default in SPEC section 7. On restore or install set SnapshotBytes directly.
func (m *Node) LocalSnapshot(size, limit int64, elapsed time.Duration) {
	if limit == 0 {
		limit = 1 << 30
	}
	m.SnapshotBytes.Set(float64(size))
	m.duration.Observe(elapsed.Seconds())
	if size > limit {
		m.oversized.Inc()
	}
}
