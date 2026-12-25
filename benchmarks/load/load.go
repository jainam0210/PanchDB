// Package load runs the same closed-loop workload for both databases.
package load

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jainam0210/PanchDB/internal/vfs"
)

// Limitation goes into every result. benchmarks/run.py has the same text.
const Limitation = "All nodes share one laptop, one SSD and no real network. The load is closed-loop: each client sends its next request only after the last reply, so during a stall few requests are made, and the latencies hide how long requests that arrive at a fixed rate would have waited. Recovery reads a warm page cache: a killed process leaves its files in memory, so the times do not include the disk reads after a reboot."

// WarmupDone is the line that says on the standard output that the measurement
// begins.
const WarmupDone = "warm-up finished"

// checkEvery is how often Database.Check runs during the measurement.
const checkEvery = time.Second

type Outcome string

const (
	Success   Outcome = "successful"
	Failure   Outcome = "failed"
	Uncertain Outcome = "uncertain"
)

// One Worker per sequential client. A nil value denotes a Get. The worker
// owns its session and must not carry an unresolved write into another call.
type Worker func(ctx context.Context, key, value []byte) Outcome

// Database is an open connection to the system under test.
type Database struct {
	NewWorker func() Worker
	Close     func()
	// Filesystems has the filesystem of the data directory behind each endpoint,
	// as vfs.Filesystem names it.
	Filesystems map[string]string
	// Check, if there is one, fails when the measurement is no longer valid. It runs
	// before, during and after the measured interval.
	Check func(ctx context.Context) error
}
type Open func(endpoints []string, consistency string) (Database, error)

// checkFilesystems refuses to measure a cluster that keeps its data in memory. A
// sync there costs nothing and makes nothing durable, so the numbers would be
// wrong, and nobody could tell from the output.
func checkFilesystems(endpoints []string, found map[string]string) error {
	for _, e := range endpoints {
		switch name := found[e]; {
		case name == "":
			return fmt.Errorf("%s: the filesystem of the data directory is not known", e)
		case vfs.InMemory(name):
			return fmt.Errorf("%s: the data directory is on %s, where a sync is not durable; use a directory on a disk", e, name)
		}
	}
	return nil
}

type Config struct {
	Endpoints, Workload, Consistency, Prefix string
	Clients, Keys, Size, Trial               int
	Seed, Count                              uint64
	Warmup, Duration, Timeout                time.Duration
	Output, Trace                            string
}

func (c Config) validate() error {
	if c.Clients < 1 || c.Keys < 1 || c.Size < 1 || c.Size > 1<<20 || c.Trial < 1 || c.Warmup < 0 || c.Timeout <= 0 || c.Duration <= 0 || c.Endpoints == "" || c.Prefix == "" {
		return errors.New("positive clients, keys, size (up to 1 MiB), trial, duration and timeout, nonempty endpoints and prefix, and nonnegative warmup required")
	}
	if !slices.Contains([]string{"linearizable", "log", "stale"}, c.Consistency) {
		return errors.New("unknown consistency")
	}
	if _, ok := reads[c.Workload]; !ok {
		return errors.New("unknown workload")
	}
	return nil
}

var reads = map[string]int{"read-only": 100, "write-only": 0, "95/5": 95, "50/50": 50}

// Histogram stores every occupied microsecond bucket, without a cutoff.
type Histogram map[int64]uint64
type Stats struct {
	Successful, Failed, Uncertain uint64
	LatencyUS                     map[string]Histogram
}

func newStats() Stats { return Stats{LatencyUS: make(map[string]Histogram)} }
func (s *Stats) record(op string, out Outcome, d time.Duration) {
	switch out {
	case Success:
		s.Successful++
	case Failure:
		s.Failed++
	case Uncertain:
		s.Uncertain++
	default:
		panic("unknown outcome")
	}
	label := op + "/" + string(out)
	if s.LatencyUS[label] == nil {
		s.LatencyUS[label] = Histogram{}
	}
	s.LatencyUS[label][d.Microseconds()]++
}

type Result struct {
	Database, Commit, Revision, Host, Platform, Go, Limitation string
	CPUs                                                       int
	Command                                                    []string
	Filesystems                                                map[string]string
	Config                                                     Config
	Start                                                      time.Time
	ElapsedNS                                                  int64
	Stats
}
type Event struct {
	StartNS, EndNS int64
	Operation      string
	Outcome        Outcome
}

func exclusive(path string) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return nil, err
	}
	return os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
}

// Run preloads the read set and discards warmup observations. The measured
// interval admits calls until its end, then drains all outstanding operations.
func Run(database string, c Config, args []string, open Open, w io.Writer) error {
	if err := c.validate(); err != nil {
		return err
	}
	head, err := exec.Command("git", "rev-parse", "HEAD").Output()
	if err != nil {
		return fmt.Errorf("record HEAD: %w", err)
	}
	rev, err := exec.Command("git", "describe", "--always", "--dirty", "--abbrev=12").Output()
	if err != nil {
		return fmt.Errorf("record commit: %w", err)
	}
	host, err := os.Hostname()
	if err != nil {
		return err
	}
	if c.Output == "" {
		c.Output = filepath.Join("benchmarks/results", database+"-"+strconv.FormatInt(time.Now().UnixNano(), 10)+".json")
	}
	r := Result{
		Database: database, Commit: strings.TrimSpace(string(head)), Revision: strings.TrimSpace(string(rev)),
		Command: args, Host: host, Platform: runtime.GOOS + "/" + runtime.GOARCH,
		Go: runtime.Version(), CPUs: runtime.NumCPU(), Limitation: Limitation, Config: c, Stats: newStats(),
	}
	endpoints := strings.Split(c.Endpoints, ",")
	db, err := open(endpoints, c.Consistency)
	if err != nil {
		return err
	}
	defer db.Close()
	if err = checkFilesystems(endpoints, db.Filesystems); err != nil {
		return err
	}
	r.Filesystems = db.Filesystems
	workers := make([]Worker, c.Clients)
	for i := range workers {
		workers[i] = db.NewWorker()
	}
	if reads[c.Workload] > 0 {
		value := make([]byte, c.Size)
		for i := range c.Keys {
			ctx, cancel := context.WithTimeout(context.Background(), c.Timeout)
			out := workers[i%c.Clients](ctx, []byte(c.Prefix+strconv.Itoa(i)), value)
			cancel()
			if out != Success {
				return fmt.Errorf("preload: %s", out)
			}
		}
	}
	var trace *os.File
	if c.Trace != "" {
		trace, err = exclusive(c.Trace)
		if err != nil {
			return err
		}
		defer trace.Close()
	}
	if c.Warmup > 0 {
		window(c, workers, c.Warmup, 0, nil, nil)
	}
	fmt.Fprintln(w, WarmupDone)
	valid := watch(db.Check, checkEvery)
	err = window(c, workers, c.Duration, c.Count, trace, &r)
	if err = errors.Join(err, valid()); err != nil {
		return err // and no result file, which somebody could use
	}
	file, err := exclusive(c.Output)
	if err != nil {
		return err
	}
	err = json.NewEncoder(file).Encode(r)
	closeErr := file.Close()
	if err != nil || closeErr != nil {
		return errors.Join(err, closeErr)
	}
	fmt.Fprintln(w, c.Output, Limitation)
	if r.Successful == 0 {
		return errors.New("no successful operations")
	}
	if c.Count > 0 && r.Successful+r.Failed+r.Uncertain < c.Count {
		return errors.New("operation target missed before deadline")
	}
	return nil
}

// watch runs check now, at every interval, and when the returned function is
// called. That function returns the first error.
func watch(check func(context.Context) error, every time.Duration) func() error {
	if check == nil {
		return func() error { return nil }
	}
	try := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return check(ctx)
	}
	stop, result := make(chan struct{}), make(chan error, 1)
	go func() {
		err := try()
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-stop:
				if err == nil {
					err = try()
				}
				result <- err
				return
			case <-t.C:
				if err == nil {
					err = try()
				}
			}
		}
	}()
	return func() error { close(stop); return <-result }
}

func window(c Config, workers []Worker, d time.Duration, count uint64, trace io.Writer, r *Result) error {
	var wg sync.WaitGroup
	var next atomic.Uint64
	var mu sync.Mutex
	var traceErr error
	enc := json.NewEncoder(trace)
	start := time.Now()
	end := start.Add(d)
	for id, call := range workers {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(c.Seed, uint64(id)))
			local := newStats()
			value := make([]byte, c.Size)
			for time.Now().Before(end) {
				if count > 0 && next.Add(1) > count {
					break
				}
				key := []byte(c.Prefix + strconv.Itoa(rng.IntN(c.Keys)))
				op := "get"
				var data []byte
				if rng.IntN(100) >= reads[c.Workload] {
					op = "put"
					var marker [8]byte
					binary.LittleEndian.PutUint64(marker[:], rng.Uint64())
					copy(value, marker[:])
					data = value
				}
				before := time.Now()
				ctx, cancel := context.WithTimeout(context.Background(), c.Timeout)
				out := call(ctx, key, data)
				after := time.Now()
				cancel()
				if r == nil {
					continue
				}
				local.record(op, out, after.Sub(before))
				if c.Trace != "" {
					mu.Lock()
					if traceErr == nil {
						traceErr = enc.Encode(Event{before.UnixNano(), after.UnixNano(), op, out})
					}
					mu.Unlock()
				}
			}
			if r == nil {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			r.Successful += local.Successful
			r.Failed += local.Failed
			r.Uncertain += local.Uncertain
			for op, h := range local.LatencyUS {
				if r.LatencyUS[op] == nil {
					r.LatencyUS[op] = Histogram{}
				}
				for bucket, n := range h {
					r.LatencyUS[op][bucket] += n
				}
			}
		})
	}
	wg.Wait()
	if r != nil {
		r.Start = start
		r.ElapsedNS = time.Since(start).Nanoseconds()
	}
	return traceErr
}
