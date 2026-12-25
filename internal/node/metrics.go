package node

import "time"

// Metrics receives what a node measures. internal/metrics implements it with
// Prometheus; this package defines no metric itself. Methods are called from
// several goroutines, some of them on the event loop, so they must be fast and
// must not block. No argument is ever a key, a value or a client ID.
type Metrics interface {
	// Role reports the role ("follower", "pre_candidate", "candidate" or
	// "leader"), the term, and the known leader or 0. It is called at the start
	// and after each change. Earlier Peer values are void once the role is not
	// leader.
	Role(role string, term, leader uint64)
	ElectionStarted()
	ElectionWon()

	// Progress is called regularly, about once per tick.
	Progress(commit, applied, last uint64, logBytes int64)
	// State has the number of keys, their size with values, and the sessions.
	State(keys int, bytes int64, sessions int)
	// Peer is called regularly on a leader, for each peer that has confirmed a
	// position in the log since this node was elected. Until then the leader does
	// not know the lag, and there is no call. lag is the number of entries the
	// peer is not known to hold.
	Peer(peer, lag uint64, reachable bool)
	// PeerFailed counts requests to a peer that ended without a response,
	// dropped ones included.
	PeerFailed(peer uint64)

	// Request is one client call. op is a method name such as "put", and result
	// is "ok" or the lower-case error reason such as "not_leader".
	Request(op, result string, d time.Duration)

	// Append is one write to the log with its fsync.
	Append(entries int, d time.Duration)
	// Fsync is one fsync of a file: log, metadata or snapshot. Syncs of a
	// directory are not reported.
	Fsync(d time.Duration)

	SnapshotSaved(bytes int64, d time.Duration)
	// SnapshotInstalled reports a snapshot received from a leader.
	SnapshotInstalled(bytes int64)
	// SnapshotTooLarge reports a local snapshot above the limit for incoming
	// ones. With the same limit on the peers, none of them could receive it.
	SnapshotTooLarge(bytes, limit int64)

	// Recovered is called once. torn says that the end of the log was moved to
	// quarantine, even if it was an empty file. snapshotBytes is the size of the
	// snapshot it started from, or 0.
	Recovered(d time.Duration, torn bool, snapshotBytes int64)
}

// NoMetrics ignores everything. Embed it to implement only some methods.
type NoMetrics struct{}

var _ Metrics = NoMetrics{}

// Role implements Metrics.
func (NoMetrics) Role(string, uint64, uint64) {}

// ElectionStarted implements Metrics.
func (NoMetrics) ElectionStarted() {}

// ElectionWon implements Metrics.
func (NoMetrics) ElectionWon() {}

// Progress implements Metrics.
func (NoMetrics) Progress(uint64, uint64, uint64, int64) {}

// State implements Metrics.
func (NoMetrics) State(int, int64, int) {}

// Peer implements Metrics.
func (NoMetrics) Peer(uint64, uint64, bool) {}

// PeerFailed implements Metrics.
func (NoMetrics) PeerFailed(uint64) {}

// Request implements Metrics.
func (NoMetrics) Request(string, string, time.Duration) {}

// Append implements Metrics.
func (NoMetrics) Append(int, time.Duration) {}

// Fsync implements Metrics.
func (NoMetrics) Fsync(time.Duration) {}

// SnapshotSaved implements Metrics.
func (NoMetrics) SnapshotSaved(int64, time.Duration) {}

// SnapshotInstalled implements Metrics.
func (NoMetrics) SnapshotInstalled(int64) {}

// SnapshotTooLarge implements Metrics.
func (NoMetrics) SnapshotTooLarge(int64, int64) {}

// Recovered implements Metrics.
func (NoMetrics) Recovered(time.Duration, bool, int64) {}
