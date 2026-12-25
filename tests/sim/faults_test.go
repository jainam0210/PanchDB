package sim

import (
	"errors"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jainam0210/PanchDB/tests/linear"
)

const faultTime = 4000

// faultRun plays one seed of the fault schedule to the end, heals the cluster
// and checks the client history.
func faultRun(seed uint64) (c *cluster, err error) {
	c = newCluster(seed, 3+2*int(seed%2), boot)
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v\n%s", strings.SplitN(fmt.Sprint(p), "\n", 2)[0], debug.Stack())
		}
	}()
	schedule(c, faultTime)
	if err = c.until(faultTime, nil); err != nil {
		return c, err
	}
	if err = c.heal(3000); err != nil {
		return c, err
	}
	c.totals.Elections = len(c.safety.elected)
	c.totals.Returns = c.safety.returns()
	if verdict := c.clients.history.Check(20 * time.Second); verdict != linear.Linearizable {
		return c, fmt.Errorf("client history %s", verdict)
	}
	return c, nil
}

// add sums totals field by field, and names the fields that are still zero.
func (t *totals) add(o totals) {
	a, b := reflect.ValueOf(t).Elem(), reflect.ValueOf(o)
	for i := range a.NumField() {
		a.Field(i).SetInt(a.Field(i).Int() + b.Field(i).Int())
	}
}
func (t totals) missing() (names []string) {
	v := reflect.ValueOf(t)
	for i := range v.NumField() {
		if v.Field(i).Int() == 0 {
			names = append(names, v.Type().Field(i).Name)
		}
	}
	return names
}

func tail(s string, lines int) string {
	all := strings.Split(s, "\n")
	return strings.Join(all[max(0, len(all)-lines):], "\n")
}

type seedRange struct {
	first, last uint64
	budget      time.Duration
	single      bool
}

// seedsToRun reads SEED=n for a replay, or SIM_SEEDS=first-last and SIM_BUDGET
// for a long run.
func seedsToRun(t *testing.T) seedRange {
	t.Helper()
	r := seedRange{first: 1, last: ciSeeds, budget: time.Hour}
	number := func(s string) uint64 {
		n, err := strconv.ParseUint(s, 10, 64)
		require(t, err)
		return n
	}
	if s := os.Getenv("SEED"); s != "" {
		return seedRange{first: number(s), last: number(s), budget: time.Hour, single: true}
	}
	if s := os.Getenv("SIM_SEEDS"); s != "" {
		first, last, ok := strings.Cut(s, "-")
		if !ok {
			t.Fatal("SIM_SEEDS must be first-last")
		}
		r.first, r.last = number(first), number(last)
	}
	if s := os.Getenv("SIM_BUDGET"); s != "" {
		var err error
		r.budget, err = time.ParseDuration(s)
		require(t, err)
	}
	return r
}

// ciSeeds is the size of the default run, part of make check.
const ciSeeds = 200

// TestFaults runs the fault schedule for clusters of 3 and 5 nodes. Seeds are
// independent, so they run in parallel; each cluster is single-threaded. Every
// 50th seed, and a single one, runs twice and must give the same trace.
func TestFaults(t *testing.T) {
	r := seedsToRun(t)
	start := time.Now()
	var (
		mu      sync.Mutex
		wg      sync.WaitGroup
		next    = r.first
		sum     [2]totals // per profile
		done    [2]int
		failed  uint64
		failure string
	)
	for range min(runtime.GOMAXPROCS(0), 12) {
		wg.Go(func() {
			for {
				mu.Lock()
				seed := next
				stop := seed > r.last || failed != 0 || time.Since(start) > r.budget
				if !stop {
					next++
				}
				mu.Unlock()
				if stop {
					return
				}
				c, err := faultRun(seed)
				if err == nil && (r.single || seed%50 == 0) {
					again, repeat := faultRun(seed)
					if repeat != nil || again.hash() != c.hash() {
						err = errors.Join(errors.New("replay differs"), repeat)
					}
				}
				p := profile(seed)
				mu.Lock()
				if err != nil && (failed == 0 || seed < failed) {
					trace := c.trace.String()
					if !r.single {
						trace = tail(trace, 150)
					}
					failed = seed
					failure = fmt.Sprintf("seed=%d nodes=%d profile=%s: %v\nreplay with: make sim SEED=%d\ntrace:\n%s", seed, len(c.nodes), profiles[p], err, seed, trace)
				} else if err == nil {
					done[p]++
					sum[p].add(c.totals)
				}
				if r.single && err == nil {
					t.Logf("seed=%d hash=%s", seed, c.hash())
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if failed != 0 {
		t.Fatal(failure)
	}
	elapsed := time.Since(start)
	all, events := done[0]+done[1], sum[0].Events+sum[1].Events
	t.Logf("fault schedule: seeds %d to %d, %d passed in %s, %.0f seeds/s, %.0f events/s",
		r.first, next-1, all, elapsed.Round(time.Millisecond), float64(all)/elapsed.Seconds(), float64(events)/elapsed.Seconds())
	for p, name := range profiles {
		if done[p] > 0 {
			t.Logf("profile %s: %d seeds\n%+v", name, done[p], sum[p])
		}
		// A group that never exercised some fault or client path proves little.
		missing := slices.DeleteFunc(sum[p].missing(), func(kind string) bool { return slices.Contains(rare[p], kind) })
		if len(missing) > 0 && done[p] >= ciSeeds/2 {
			t.Errorf("%d seeds of profile %s never had: %s", done[p], name, strings.Join(missing, ", "))
		}
	}
}

var profiles = [2]string{"mixed", "storm"}

// rare are the kinds that a profile does not aim at. The other one must have them,
// except for Refusals: they are not a goal, only counted.
var rare = [2][]string{{"LateReplies", "Refusals"}, {"TornTails", "Installs", "Refusals",
	"TruncateFaults", "RecoveryCreates", "RecoveryWrites", "RecoveryRenames"}}

func profile(seed uint64) int {
	if stormy(seed) {
		return 1
	}
	return 0
}
