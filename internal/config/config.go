// Package config loads and validates the YAML configuration of panchd. Unknown
// fields, duplicate fields and extra documents are errors, so that a typing
// mistake never silently leaves a default in place.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/node"
)

// Config is the configuration of one node.
type Config struct {
	ClusterID string `yaml:"cluster_id"`
	NodeID    uint64 `yaml:"node_id"`
	DataDir   string `yaml:"data_dir"`

	// Listen addresses. They default to loopback.
	PeerListen    string `yaml:"peer_listen"`
	ClientListen  string `yaml:"client_listen"`
	MetricsListen string `yaml:"metrics_listen"`

	// Members lists the whole cluster, including this node.
	Members []Member `yaml:"members"`

	Timing   Timing   `yaml:"timing"`
	Snapshot Snapshot `yaml:"snapshot"`
	Limits   Limits   `yaml:"limits"`

	// Sync is "always" or "never". Never is for benchmarks only.
	Sync string `yaml:"sync"`
	// FaultInjection enables the fault calls of the Admin service.
	FaultInjection bool `yaml:"fault_injection"`
}

// Member is one node of the fixed cluster, as other nodes reach it.
type Member struct {
	ID            uint64 `yaml:"id"`
	PeerAddress   string `yaml:"peer_address"`
	ClientAddress string `yaml:"client_address"`
}

// Timing holds the raft timings. All must be whole multiples of Tick.
type Timing struct {
	Tick               Duration `yaml:"tick"`
	Heartbeat          Duration `yaml:"heartbeat"`
	ElectionTimeoutMin Duration `yaml:"election_timeout_min"`
	ElectionTimeoutMax Duration `yaml:"election_timeout_max"`
}

// Snapshot holds the thresholds that trigger a snapshot, and the log tail kept.
type Snapshot struct {
	Entries     uint64 `yaml:"entries"`
	LogBytes    int64  `yaml:"log_bytes"`
	TailEntries uint64 `yaml:"tail_entries"`
	// MaxIncomingBytes bounds a snapshot received from a peer. It must be above
	// the expected data size: otherwise a follower that needs a snapshot can
	// never catch up.
	MaxIncomingBytes int64 `yaml:"max_incoming_bytes"`
}

// Limits holds the request limits that the leader checks before proposing.
type Limits struct {
	KeyBytes         int `yaml:"key_bytes"`
	ValueBytes       int `yaml:"value_bytes"`
	BatchOps         int `yaml:"batch_ops"`
	BatchBytes       int `yaml:"batch_bytes"`
	PendingProposals int `yaml:"pending_proposals"`
	// PendingBytes bounds the commands of the pending proposals together. It must
	// have room for the largest one that the other limits allow.
	PendingBytes int64 `yaml:"pending_bytes"`
	// GroupCommitEvents is the most events that share one fsync. 1 turns group
	// commit off.
	GroupCommitEvents int `yaml:"group_commit_events"`
}

// Values of Config.Sync.
const (
	SyncAlways = "always"
	SyncNever  = "never"
)

// Duration is a time.Duration written like "50ms".
type Duration time.Duration

// UnmarshalYAML implements yaml.Unmarshaler.
func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	v, err := time.ParseDuration(n.Value)
	if n.Kind != yaml.ScalarNode || err != nil {
		return fmt.Errorf("line %d: %q is not a duration such as \"50ms\"", n.Line, n.Value)
	}
	*d = Duration(v)
	return nil
}

// MarshalYAML implements yaml.Marshaler.
func (d Duration) MarshalYAML() (any, error) { return time.Duration(d).String(), nil }

func (d Duration) String() string { return time.Duration(d).String() }

// Default returns a configuration with every default set. The cluster ID, node
// ID, data directory and members have none and must be given.
func Default() Config {
	l := kv.DefaultLimits()
	return Config{
		PeerListen:    "127.0.0.1:7001",
		ClientListen:  "127.0.0.1:8001",
		MetricsListen: "127.0.0.1:9001",
		Timing: Timing{
			Tick:               Duration(10 * time.Millisecond),
			Heartbeat:          Duration(50 * time.Millisecond),
			ElectionTimeoutMin: Duration(500 * time.Millisecond),
			ElectionTimeoutMax: Duration(1000 * time.Millisecond),
		},
		Snapshot: Snapshot{Entries: 10_000, LogBytes: 64 << 20, TailEntries: 1_000, MaxIncomingBytes: 1 << 30},
		Limits: Limits{
			KeyBytes: l.MaxKeyBytes, ValueBytes: l.MaxValueBytes,
			BatchOps: l.MaxBatchOps, BatchBytes: l.MaxBatchBytes,
			PendingProposals: node.MaxPendingProposals, PendingBytes: 64 << 20, GroupCommitEvents: 1024,
		},
		Sync: SyncAlways,
	}
}

// Load reads and validates a file. A relative data directory is resolved against
// the working directory.
func Load(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("config: %w", err)
	}
	c, err := Parse(data)
	if err != nil {
		return Config{}, fmt.Errorf("config %s: %w", path, err)
	}
	return c, nil
}

// Parse decodes one YAML document over the defaults and validates the result.
func Parse(data []byte) (Config, error) {
	c := Default()
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&c); err != nil {
		if errors.Is(err, io.EOF) {
			return Config{}, errors.New("file is empty")
		}
		return Config{}, err
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return Config{}, errors.New("file must hold exactly one YAML document")
	}
	if err := c.Validate(); err != nil {
		return Config{}, err
	}
	c.DataDir = filepath.Clean(c.DataDir)
	return c, nil
}

// Validate reports every problem found, joined into one error.
func (c Config) Validate() error {
	var errs []error
	bad := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	if c.ClusterID == "" {
		bad("cluster_id is required")
	}
	if c.NodeID == 0 {
		bad("node_id is required and must not be 0")
	}
	if c.DataDir == "" {
		bad("data_dir is required")
	}

	listeners := map[string]string{}
	for _, a := range []struct{ name, addr string }{
		{"peer_listen", c.PeerListen}, {"client_listen", c.ClientListen}, {"metrics_listen", c.MetricsListen},
	} {
		if err := checkAddress(a.addr, true); err != nil {
			bad("%s: %w", a.name, err)
			continue
		}
		if other, dup := listeners[a.addr]; dup {
			bad("%s and %s are both %s", other, a.name, a.addr)
		}
		listeners[a.addr] = a.name
	}

	if n := len(c.Members); n != 1 && n != 3 && n != 5 {
		bad("members: the cluster has %d nodes, want 1, 3 or 5", n)
	}
	ids, peers, clients := map[uint64]bool{}, map[string]bool{}, map[string]bool{}
	for i, m := range c.Members {
		if m.ID == 0 {
			bad("members[%d]: id is required and must not be 0", i)
		} else if ids[m.ID] {
			bad("members[%d]: id %d appears twice", i, m.ID)
		}
		ids[m.ID] = true
		for _, a := range []struct {
			name, addr string
			seen       map[string]bool
		}{{"peer_address", m.PeerAddress, peers}, {"client_address", m.ClientAddress, clients}} {
			if err := checkAddress(a.addr, false); err != nil {
				bad("members[%d]: %s: %w", i, a.name, err)
			} else if a.seen[a.addr] {
				bad("members[%d]: %s %s appears twice", i, a.name, a.addr)
			}
			a.seen[a.addr] = true
		}
	}
	if c.NodeID != 0 && !ids[c.NodeID] {
		bad("members: this node, %d, is not listed", c.NodeID)
	}

	errs = append(errs, c.Timing.validate()...)

	if c.Snapshot.Entries == 0 || c.Snapshot.LogBytes <= 0 || c.Snapshot.MaxIncomingBytes <= 0 {
		bad("snapshot: entries, log_bytes and max_incoming_bytes must be positive")
	}
	for _, l := range []struct {
		name string
		v    int64
	}{
		{"key_bytes", int64(c.Limits.KeyBytes)}, {"value_bytes", int64(c.Limits.ValueBytes)},
		{"batch_ops", int64(c.Limits.BatchOps)}, {"batch_bytes", int64(c.Limits.BatchBytes)},
		{"pending_proposals", int64(c.Limits.PendingProposals)}, {"pending_bytes", c.Limits.PendingBytes},
		{"group_commit_events", int64(c.Limits.GroupCommitEvents)},
	} {
		if l.v <= 0 {
			bad("limits: %s must be positive", l.name)
		}
	}
	if c.Limits.PendingProposals > node.MaxPendingProposals {
		bad("limits: pending_proposals is %d, the most is %d", c.Limits.PendingProposals, node.MaxPendingProposals)
	}
	if c.Sync != SyncAlways && c.Sync != SyncNever {
		bad("sync is %q, want %q or %q", c.Sync, SyncAlways, SyncNever)
	}
	return errors.Join(errs...)
}

func (t Timing) validate() []error {
	if t.Tick <= 0 {
		return []error{errors.New("timing: tick must be positive")}
	}
	var errs []error
	for _, d := range []struct {
		name string
		v    Duration
	}{
		{"heartbeat", t.Heartbeat},
		{"election_timeout_min", t.ElectionTimeoutMin},
		{"election_timeout_max", t.ElectionTimeoutMax},
	} {
		if d.v <= 0 || d.v%t.Tick != 0 {
			errs = append(errs, fmt.Errorf("timing: %s is %s, want a positive multiple of the tick %s", d.name, d.v, t.Tick))
		}
	}
	// Division avoids overflow for absurdly large heartbeats.
	if t.ElectionTimeoutMin/5 < t.Heartbeat {
		errs = append(errs, fmt.Errorf("timing: election_timeout_min is %s, want at least 5 heartbeats of %s", t.ElectionTimeoutMin, t.Heartbeat))
	}
	if t.ElectionTimeoutMax <= t.ElectionTimeoutMin {
		errs = append(errs, fmt.Errorf("timing: election_timeout_max is %s, want more than election_timeout_min %s", t.ElectionTimeoutMax, t.ElectionTimeoutMin))
	}
	return errs
}

// Ticks converts a validated duration into raft ticks.
func (t Timing) Ticks(d Duration) int { return int(d / t.Tick) }

// KVLimits returns the limits in the form the state machine package uses.
func (l Limits) KVLimits() kv.Limits {
	return kv.Limits{
		MaxKeyBytes: l.KeyBytes, MaxValueBytes: l.ValueBytes,
		MaxBatchOps: l.BatchOps, MaxBatchBytes: l.BatchBytes,
	}
}

// checkAddress accepts host:port. A listen address may leave the host empty,
// which means all interfaces. An address that others dial may not.
func checkAddress(addr string, listen bool) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("%q is not host:port", addr)
	}
	if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
		return fmt.Errorf("%q needs a port from 1 to 65535", addr)
	}
	if host == "" && !listen {
		return fmt.Errorf("%q needs a host", addr)
	}
	return nil
}
