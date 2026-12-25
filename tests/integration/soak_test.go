package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/pkg/client"
	"github.com/jainam0210/PanchDB/tests/linear"
)

// soakKinds leaves out "kill all nodes", which would also end the process whose
// memory is watched. The soak ends with one instead.
var soakKinds = []string{
	"kill the leader", "kill a node", "kill two nodes", "restart a node", "isolate the leader", "freeze the leader",
	"freeze a node", "isolate a node", "block one direction", "lose and delay messages",
}

// sampled are the metrics that the soak records, with short names.
var sampled = []struct{ name, metric string }{
	{"rss", "process_resident_memory_bytes"}, {"heap", "go_memstats_heap_alloc_bytes"}, {"goroutines", "go_goroutines"},
	{"fds", "process_open_fds"}, {"keys", "panchdb_keys"}, {"state", "panchdb_state_bytes"}, {"sessions", "panchdb_sessions"},
	{"log", "panchdb_log_bytes"}, {"applied", "panchdb_applied_index"},
}

// sampler reads the metrics of every node at a fixed interval.
type sampler struct {
	http  http.Client
	start time.Time
	csv   strings.Builder
	rows  map[uint64][]map[string]float64 // of each node, with the time in "t"
}

func (s *sampler) sample(id uint64, address string) {
	resp, err := s.http.Get("http://" + address + "/metrics")
	if err != nil {
		return // down or frozen
	}
	b, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return
	}
	row := map[string]float64{"t": time.Since(s.start).Seconds()}
	for line := range strings.Lines(string(b)) {
		name, value, _ := strings.Cut(strings.TrimSpace(line), " ")
		for _, m := range sampled {
			if name == m.metric {
				row[m.name], _ = strconv.ParseFloat(value, 64)
			}
		}
	}
	fmt.Fprintf(&s.csv, "%.0f,%d", row["t"], id)
	for _, m := range sampled {
		fmt.Fprintf(&s.csv, ",%.0f", row[m.name])
	}
	s.csv.WriteByte('\n')
	s.rows[id] = append(s.rows[id], row)
}

func (s *sampler) run(ctx context.Context, addresses map[uint64]string) {
	s.csv.WriteString("seconds,node")
	for _, m := range sampled {
		s.csv.WriteString("," + m.name)
	}
	s.csv.WriteByte('\n')
	tick := time.NewTicker(10 * time.Second)
	defer tick.Stop()
	for {
		for _, id := range slices.Sorted(maps.Keys(addresses)) {
			s.sample(id, addresses[id])
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// trend describes a column of one node: its median in each fifth of the run.
func (s *sampler) trend(id uint64, column string) string {
	rows := s.rows[id]
	if len(rows) < 10 {
		return "too few samples"
	}
	var parts []string
	for i := range 5 {
		var v []float64
		for _, r := range rows[i*len(rows)/5 : (i+1)*len(rows)/5] {
			v = append(v, r[column])
		}
		slices.Sort(v)
		parts = append(parts, fmt.Sprintf("%.0f", v[len(v)/2]))
	}
	return strings.Join(parts, " ")
}

// identical takes a snapshot on every node at the same index and compares the
// files. A snapshot holds every key, value and session, and its encoding is
// deterministic, so equal files mean equal state.
func (c *cluster) identical() (index uint64, sum string) {
	c.t.Helper()
	eventually(c.t, "snapshots at one index", func() bool {
		c.converged()
		seen := map[uint64]bool{}
		for id, p := range c.p {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			r, err := p.TriggerSnapshot(ctx, &pb.TriggerSnapshotRequest{})
			cancel()
			if err != nil {
				c.t.Logf("snapshot on node %d: %v", id, err)
				return false
			}
			index = r.GetSnapshotIndex()
			seen[index] = true
		}
		return len(seen) == 1 // an election in between adds an entry
	})
	for id := range c.p {
		files, err := filepath.Glob(filepath.Join(c.dir, fmt.Sprintf("data%d", id), "snap", fmt.Sprintf("%020d-*.snap", index)))
		must(c.t, err)
		if len(files) != 1 {
			c.t.Fatalf("node %d has the files %v for the snapshot at %d", id, files, index)
		}
		b, err := os.ReadFile(files[0])
		must(c.t, err)
		h := sha256.Sum256(b)
		if s := hex.EncodeToString(h[:]); sum == "" {
			sum = s
		} else if s != sum {
			c.t.Fatalf("the state of node %d differs from another node at index %d; the files are in %s", id, index, c.dir)
		}
	}
	return index, sum
}

// TestSoak runs mixed load and faults for the time in SOAK, such as 30m. It is
// not part of make e2e.
//
// The history is checked in windows. Each has keys of its own, which nobody has
// written before, so it can be checked alone and stays small. A window that the
// checker cannot decide in time fails the test like a wrong one.
func TestSoak(t *testing.T) {
	e2e(t)
	if os.Getenv("SOAK") == "" {
		t.Skip("run make soak")
	}
	length, err := time.ParseDuration(os.Getenv("SOAK"))
	must(t, err)
	seed := firstSeed(t)
	c := newCluster(t, 3, "snapshot: {entries: 5000, tail_entries: 500}")
	c.leader(0)
	st, err := c.status(1)
	must(t, err)

	// Some state that stays, so that a snapshot has several chunks.
	fill := connect(t, 20*time.Second, c.endpoints()...)
	for i := range 1000 {
		_, err := fill.Put(t.Context(), fmt.Appendf(nil, "fill/%04d", i), bytes.Repeat([]byte{byte(i)}, 2048))
		must(t, err)
	}
	background := c.load() // is checked at the end, on every node
	clients := newCallers(c)
	multi := make([]*client.Client, multiCallers)
	for i := range multi {
		multi[i] = connect(t, 0, c.endpoints()...)
	}

	start := time.Now()
	samples := &sampler{http: http.Client{Timeout: time.Second, Transport: &http.Transport{DisableKeepAlives: true}}, start: start, rows: map[uint64][]map[string]float64{}}
	addresses := map[uint64]string{}
	for id, p := range c.p {
		addresses[id] = p.scrape
	}
	sampleCtx, stopSamples := context.WithCancel(context.Background())
	var sampling sync.WaitGroup
	sampling.Go(func() { samples.run(sampleCtx, addresses) })
	defer sampling.Wait()
	defer stopSamples()

	// Node 1 is frozen and cut off like the others, but never restarted. Memory
	// that leaks would show there.
	n := newNemesis(c, seed, 3000, nil)
	n.spare = 1
	spared := c.p[1].cmd.Process.Pid

	verdicts := map[linear.Verdict]int{}
	var calls roundResult
	window, longest := 0, time.Duration(0)
	var order []string
	for ; time.Since(start) < length && !t.Failed(); window++ {
		if len(order) == 0 {
			order = slices.Clone(soakKinds)
			n.rng.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
		}
		kind := order[0]
		order = order[1:]
		if window%5 == 4 {
			n.heal()
			c.leader(0)
			n.pace = func(int64) { time.Sleep(200 * time.Millisecond) }
			r := multiKeys(t, c, multi, seed, window, func() { n.step(kind); n.heal() })
			calls.confirmed += r.confirmed
			calls.failed += r.failed
			calls.uncertain += r.uncertain
			verdicts[r.verdict]++
			continue
		}
		tr := startTraffic(c, clients, seed+uint64(window)<<32, fmt.Sprintf("w%05d/", window))
		n.pace = tr.pace
		tr.pace(200)
		n.step(kind)
		tr.pace(400)
		if n.rng.IntN(4) > 0 { // otherwise the next window starts with the fault
			n.heal()
			c.leader(0)
			tr.pace(200)
		}
		tr.stop()
		began := time.Now()
		verdicts[verify(t, c, &tr.history, seed, fmt.Sprintf("window-%05d", window))]++
		longest = max(longest, time.Since(began))
		calls.confirmed += int(tr.ended[linear.Confirmed].Load())
		calls.failed += int(tr.ended[linear.Failed].Load())
		calls.uncertain += int(tr.ended[linear.Uncertain].Load())
	}
	ran := time.Since(start)
	n.heal()
	c.leader(0)
	background.more()
	stopSamples()
	sampling.Wait()

	background.stopAndCheck()
	index, sum := c.identical()
	if c.p[1].cmd.Process.Pid != spared {
		t.Error("node 1 was restarted, so its memory says nothing")
	}
	snapshots, installed := 0, 0
	for id := range c.p {
		snapshots += c.logged(id, "snapshot saved")
		installed += c.logged(id, "snapshot installed")
	}
	after, err := c.status(c.leader(0))
	must(t, err)
	for id := range c.p {
		c.kill(id)
	}
	for id := range c.p {
		c.start(id)
	}
	c.leader(0)
	again, sumAgain := c.identical()
	if s, err := c.status(1); err != nil || s.GetKeys() != after.GetKeys() {
		t.Errorf("%d keys after the restart of all nodes, %d before, %v", s.GetKeys(), after.GetKeys(), err)
	}

	commit, _ := exec.Command("git", "describe", "--always", "--dirty", "--abbrev=12").Output()
	var report strings.Builder
	fmt.Fprintf(&report, "date: %s\ncommit: %ssources: %s\nhost: %s %s/%s, %d CPUs; data directories on %s\n",
		start.UTC().Format(time.RFC3339), commit, os.Getenv("SOURCES"), runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), st.GetDataFilesystem())
	fmt.Fprintf(&report, "seed: %d\nduration: %s of %s\nfailed: %v\n", seed, ran.Round(time.Second), length, t.Failed())
	fmt.Fprintf(&report, "faults: %v\n", n.counts)
	fmt.Fprintf(&report, "calls in windows: %d confirmed, %d failed, %d uncertain, without the readers that stay at one node\n", calls.confirmed, calls.failed, calls.uncertain)
	fmt.Fprintf(&report, "background writes: %d confirmed\n", background.count())
	fmt.Fprintf(&report, "windows: %d, of which %d linearizable, %d inconclusive, %d not linearizable; longest check %s\n",
		window, verdicts[linear.Linearizable], verdicts[linear.Inconclusive], verdicts[linear.Illegal], longest.Round(time.Millisecond))
	fmt.Fprintf(&report, "term %d; %d snapshots saved, %d installed\n", after.GetHeader().GetTerm(), snapshots, installed)
	fmt.Fprintf(&report, "state: snapshots of all nodes at index %d have SHA-256 %s\nafter killing and restarting all nodes: index %d, SHA-256 %s\n", index, sum, again, sumAgain)
	fmt.Fprintf(&report, "node 1, one process for the whole run, median in each fifth of it:\n")
	for _, m := range sampled {
		fmt.Fprintf(&report, "  %-10s %s\n", m.name, samples.trend(1, m.name))
	}
	t.Logf("\n%s", report.String())
	dir := os.Getenv("SOAK_RESULTS")
	if dir == "" {
		return
	}
	must(t, errors.Join(os.MkdirAll(dir, 0o755),
		os.WriteFile(filepath.Join(dir, "soak.txt"), []byte(report.String()), 0o644),
		os.WriteFile(filepath.Join(dir, "soak.csv"), []byte(samples.csv.String()), 0o644)))
}
