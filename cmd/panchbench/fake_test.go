package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jainam0210/PanchDB/benchmarks/load"
	"github.com/jainam0210/PanchDB/internal/server/fake"
)

func bench(t *testing.T, s *fake.Server, extra ...string) load.Result {
	t.Helper()
	addr, stop, err := s.Start("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	path := filepath.Join(t.TempDir(), "run.json")
	args := []string{"--endpoints", addr, "--out", path, "--clients", "1", "--keys", "2", "--count", "4", "--warmup", "0", "--seed", "42"}
	var out bytes.Buffer
	if code := run(append(args, extra...), &out, &out); code != 0 {
		t.Fatalf("seed=42 exit %d %s", code, &out)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var r load.Result
	if err = json.Unmarshal(b, &r); err != nil {
		t.Fatal(err)
	}
	if r.Filesystems[addr] == "" || r.Config.Seed != 42 || r.Commit == "" || r.Go == "" || len(r.Command) == 0 || r.Limitation == "" {
		t.Fatal("missing metadata")
	}
	return r
}

// A sync in memory is not durable, so there must be no result, and no write.
func TestDataInMemoryIsRefused(t *testing.T) {
	for _, name := range []string{"tmpfs", "ramfs"} {
		s := fake.New(fake.Options{DataFilesystem: name})
		addr, stop, err := s.Start("127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer stop()
		file := filepath.Join(t.TempDir(), "run.json")
		var out bytes.Buffer
		code := run([]string{"--endpoints", addr, "--out", file, "--count", "1", "--warmup", "0"}, &out, &out)
		if code != exitFailure || !strings.Contains(out.String(), addr+": the data directory is on "+name) {
			t.Errorf("%s: exit %d, %s", name, code, &out)
		}
		if _, err := os.Stat(file); err == nil {
			t.Errorf("%s: a result was written", name)
		}
		if st, err := s.Status(t.Context(), nil); err != nil || st.GetSessions() != 0 {
			t.Errorf("%s: the cluster was used: %v, %v", name, st, err)
		}
	}
}

func TestDelayHistogram(t *testing.T) {
	s := fake.New(fake.Options{})
	const delay = 12 * time.Millisecond
	s.Script(fake.Rule{Method: fake.Get, Delay: delay, Count: -1})
	r := bench(t, s, "--workload", "read-only", "--warmup", "15ms")
	var n uint64
	var sum int64
	for us, c := range r.LatencyUS["get/successful"] {
		if us < delay.Microseconds() {
			t.Fatal("seed=42 sample shorter than injected delay")
		}
		n += c
		sum += us * int64(c)
	}
	if n != 4 || r.Successful != 4 || sum > r.ElapsedNS/1000 || sum < 4*delay.Microseconds() {
		t.Fatal("seed=42 incorrect units, count or warmup leakage")
	}
}

func TestAccounting(t *testing.T) {
	s := fake.New(fake.Options{})
	s.Script(fake.Rule{Method: fake.Put, Action: fake.LoseReply},
		fake.Rule{Method: fake.Put, Action: fake.Overloaded},
		fake.Rule{Method: fake.Put, Action: fake.Overloaded},
		fake.Rule{Method: fake.Put, Action: fake.LoseReply})
	r := bench(t, s, "--workload", "write-only")
	if r.Uncertain != 1 || r.Failed != 1 || r.Successful != 2 || len(r.LatencyUS) != 3 {
		t.Fatal("seed=42 wrong outcome counts")
	}
}

func TestMixesAndModes(t *testing.T) {
	for _, mode := range []string{"linearizable", "stale", "log"} {
		for _, mix := range []string{"95/5", "50/50"} {
			t.Run(fmt.Sprint(mode, mix), func(t *testing.T) {
				r := bench(t, fake.New(fake.Options{}), "--consistency", mode, "--workload", mix, "--count", "256", "--clients", "4")
				if r.Successful != 256 || len(r.LatencyUS["put/successful"]) == 0 || len(r.LatencyUS["get/successful"]) == 0 {
					t.Fatal("seed=42 wrong mix")
				}
			})
		}
	}
}

func TestUncertainTraceAndFailedRun(t *testing.T) {
	s := fake.New(fake.Options{})
	s.Script(fake.Rule{Method: fake.Put, Action: fake.ExpireSession, Count: -1})
	addr, stop, err := s.Start("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	dir := t.TempDir()
	trace := filepath.Join(dir, "trace.jsonl")
	args := []string{"--endpoints", addr, "--workload", "write-only", "--warmup", "0s", "--clients", "1", "--count", "1", "--trace", trace, "--out", filepath.Join(dir, "run.json")}
	var out bytes.Buffer
	if code := run(args, &out, &out); code != exitFailure {
		t.Fatal("seed=1 run without successes passed")
	}
	data, err := os.ReadFile(trace)
	if err != nil {
		t.Fatal(err)
	}
	var event load.Event
	if json.Unmarshal(data, &event) != nil || event.Outcome != load.Uncertain || event.EndNS < event.StartNS || event.Operation != "put" {
		t.Fatal("seed=1 bad trace")
	}
}
