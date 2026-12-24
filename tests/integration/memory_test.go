package integration

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// maxPeakMiB is the first measurement, in results/memory.txt, plus a margin of
// about 80%, because the peak depends on when the garbage collector runs.
const maxPeakMiB = 200

var peak = regexp.MustCompile(`VmHWM:\s+(\d+) kB`)

// The peak covers everything a node holds while it is loaded: the map, the
// uncompacted log and the snapshots that are taken on the way.
func TestMemoryBudget(t *testing.T) {
	e2e(t)
	if os.Getenv("E2E_RACE") == "1" {
		t.Skip("the race detector needs several times the memory")
	}
	t.Parallel()
	const keys, valueBytes, writers = 100_000, 100, 128
	c := newCluster(t, 3, "")
	cl := connect(t, 20*time.Second, c.endpoints()...)
	var next atomic.Int64
	var wg sync.WaitGroup
	value := []byte(strings.Repeat("v", valueBytes))
	for range writers {
		wg.Go(func() {
			for i := next.Add(1); i <= keys; i = next.Add(1) {
				if _, err := cl.Put(t.Context(), fmt.Appendf(nil, "key-%012d", i), value); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	c.converged()
	var report strings.Builder
	for id := uint64(1); id <= 3; id++ {
		s, err := c.status(id)
		must(t, err)
		if s.GetKeys() != keys {
			t.Errorf("node %d has %d keys", id, s.GetKeys())
		}
		b, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", c.p[id].cmd.Process.Pid))
		must(t, err)
		m := peak.FindSubmatch(b)
		if m == nil {
			t.Fatalf("no VmHWM in\n%s", b)
		}
		kib, err := strconv.Atoi(string(m[1]))
		must(t, err)
		fmt.Fprintf(&report, "node %d: peak RSS %d KiB, %s, %d snapshots\n", id, kib, strings.ToLower(s.GetRole().String()), c.logged(id, "snapshot saved"))
		if kib > maxPeakMiB<<10 {
			t.Errorf("node %d used %d MiB, the limit is %d", id, kib>>10, maxPeakMiB)
		}
	}
	t.Logf("%d keys of 16 bytes with values of %d bytes, %d writers\n%s", keys, valueBytes, writers, report.String())
	if os.Getenv("E2E_RECORD") == "1" {
		commit, _ := exec.Command("git", "describe", "--always", "--dirty", "--abbrev=12").Output()
		text := fmt.Sprintf("date: %s\ncommit: %shost: %s %s/%s, %d CPUs\nload: %d keys of 16 bytes with values of %d bytes, %d writers, 3 nodes on one machine\n%s",
			time.Now().UTC().Format(time.RFC3339), commit, runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), keys, valueBytes, writers, report.String())
		must(t, os.MkdirAll("results", 0o755))
		must(t, os.WriteFile(filepath.Join("results", "memory.txt"), []byte(text), 0o644))
	}
}
