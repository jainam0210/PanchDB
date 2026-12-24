package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jainam0210/PanchDB/pkg/client"
)

// load writes keys until stopAndCheck, which checks that every node has every
// write that was confirmed.
type load struct {
	c      *cluster
	cl     *client.Client
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu        sync.Mutex
	confirmed int
	written   map[string]string // the last confirmed value of each key
	// unsure has the values of the uncertain writes. Each can still be applied
	// after a later write of the same key was confirmed.
	unsure map[string]map[string]bool
}

func (c *cluster) load() *load {
	ctx, cancel := context.WithCancel(context.Background())
	l := &load{c: c, cl: connect(c.t, 20*time.Second, c.endpoints()...), cancel: cancel, written: map[string]string{}, unsure: map[string]map[string]bool{}}
	c.t.Cleanup(func() { cancel(); l.wg.Wait() })
	for w := range 4 {
		l.wg.Go(func() {
			for i := 0; ctx.Err() == nil; i++ {
				key, value := fmt.Sprintf("load/%d/%d", w, i%50), fmt.Sprint(i)
				_, err := l.cl.Put(ctx, []byte(key), []byte(value))
				l.mu.Lock()
				switch {
				case err == nil:
					l.written[key] = value
					l.confirmed++
				case errors.Is(err, client.ErrUncertain):
					if l.unsure[key] == nil {
						l.unsure[key] = map[string]bool{}
					}
					l.unsure[key][value] = true
				}
				l.mu.Unlock()
			}
		})
	}
	return l
}

func (l *load) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.confirmed
}

// more waits until the load has made progress from now on.
func (l *load) more() {
	l.c.t.Helper()
	target := l.count() + 100
	eventually(l.c.t, "new confirmed writes", func() bool { return l.count() >= target })
}

func (l *load) stopAndCheck() {
	t := l.c.t
	t.Helper()
	l.cancel()
	l.wg.Wait()
	l.c.converged()
	for id, p := range l.c.p {
		direct := connect(t, 0, p.client)
		for key, want := range l.written {
			r, err := direct.Get(t.Context(), []byte(key), client.Stale)
			if err != nil || string(r.Value) != want && !l.unsure[key][string(r.Value)] {
				t.Fatalf("node %d has %s=%q, %v; the confirmed value is %q", id, key, r.Value, err, want)
			}
		}
	}
}

func TestRestarts(t *testing.T) {
	e2e(t)
	for name, x := range map[string]struct {
		who  func(c *cluster) uint64
		stop func(c *cluster, id uint64)
	}{
		"leader killed":       {func(c *cluster) uint64 { return c.leader(0) }, (*cluster).kill},
		"leader terminated":   {func(c *cluster) uint64 { return c.leader(0) }, (*cluster).terminate},
		"follower killed":     {(*cluster).follower, (*cluster).kill},
		"follower terminated": {(*cluster).follower, (*cluster).terminate},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c := newCluster(t, 3, "")
			l := c.load()
			l.more()
			for range 2 {
				id := x.who(c)
				x.stop(c, id)
				l.more() // two nodes are enough
				c.start(id)
				eventually(t, "the node to serve again", func() bool { _, err := c.status(id); return err == nil })
				l.more()
			}
			l.stopAndCheck()
		})
	}
}

func TestFullRestart(t *testing.T) {
	e2e(t)
	t.Parallel()
	c := newCluster(t, 3, "snapshot: {entries: 200, tail_entries: 20}")
	l := c.load()
	for range 2 {
		l.more()
		for id := range c.p {
			c.kill(id)
		}
		c.ctl(5, "get", "x", "--timeout", "500ms")
		for id := range c.p {
			c.start(id)
		}
		l.more()
	}
	l.stopAndCheck()
}

// A second process must not touch the files of a running node, and an empty
// directory must not become a node without --init.
func TestStartIsRefused(t *testing.T) {
	e2e(t)
	t.Parallel()
	c := newCluster(t, 1, "")
	c.leader(0)
	p := c.p[1]
	first, exit := p.cmd, p.exit
	c.start(1)
	if err := <-p.exit; err == nil {
		t.Error("a second process for the same node ran and ended well")
	}
	p.cmd, p.exit = first, exit
	if _, err := connect(t, 0, p.client).Put(t.Context(), []byte("k"), nil); err != nil {
		t.Errorf("the first process does not work any more: %v", err)
	}
}

func TestIsolatedLeader(t *testing.T) {
	e2e(t)
	t.Parallel()
	c := newCluster(t, 3, "")
	all := connect(t, 20*time.Second, c.endpoints()...)
	put := func(value string) {
		t.Helper()
		_, err := all.Put(t.Context(), []byte("k"), []byte(value))
		must(t, err)
	}
	put("old")
	c.converged()
	old := c.leader(0)
	alone := connect(t, time.Second, c.p[old].client)
	if _, err := alone.Get(t.Context(), []byte("k"), client.Linearizable); err != nil {
		t.Fatal(err)
	}
	c.ctl(0, "fault", "isolate", fmt.Sprint(old))

	// The old leader is frozen while the others replace it. No time passes for
	// it, so it wakes up in the belief that it still leads, with the reads
	// waiting for it. Without the freeze it would mostly have stepped down before
	// there is a new value to miss.
	process := c.p[old].cmd.Process
	must(t, process.Signal(syscall.SIGSTOP))
	c.leader(old)
	put("new")
	var wg sync.WaitGroup
	for _, mode := range []client.Consistency{client.Linearizable, client.Log} {
		wg.Go(func() {
			if r, err := alone.Get(t.Context(), []byte("k"), mode); !errors.Is(err, client.ErrUnavailable) {
				t.Errorf("mode %d on the isolated leader gave %q, %v", mode, r.Value, err)
			}
		})
		wg.Go(func() {
			if r, err := alone.Scan(t.Context(), client.ScanRequest{Consistency: mode}); !errors.Is(err, client.ErrUnavailable) {
				t.Errorf("a scan with mode %d on the isolated leader gave %v, %v", mode, r, err)
			}
		})
	}
	must(t, process.Signal(syscall.SIGCONT))
	wg.Wait()
	if _, err := alone.Put(t.Context(), []byte("k"), []byte("lost")); err == nil {
		t.Fatal("the isolated leader confirmed a write")
	}
	if r, err := alone.Get(t.Context(), []byte("k"), client.Stale); err != nil || !r.Stale || string(r.Value) != "old" {
		t.Fatalf("a stale read on the isolated leader gave %+v, %v", r, err)
	}
	c.ctl(0, "fault", "clear")
	c.converged()
	if r, err := alone.Get(t.Context(), []byte("k"), client.Stale); err != nil || string(r.Value) != "new" {
		t.Fatalf("after healing, the old leader has %q, %v", r.Value, err)
	}
}

// A fault in one direction must leave the other one alone.
func TestOneWayFault(t *testing.T) {
	e2e(t)
	t.Parallel()
	c := newCluster(t, 3, "")
	leader := c.leader(0)
	follower := leader%3 + 1
	all := connect(t, 20*time.Second, c.endpoints()...)
	c.ctl(0, "fault", "link", fmt.Sprint(leader), fmt.Sprint(follower))
	for i := range 20 {
		if _, err := all.Put(t.Context(), []byte("k"), fmt.Append(nil, i)); err != nil {
			t.Fatal(err)
		}
	}
	c.ctl(0, "fault", "link", fmt.Sprint(leader), fmt.Sprint(follower), "--drop", "0.3", "--delay", "10ms")
	c.converged()
	c.ctl(0, "fault", "clear")
}

func TestLaggingFollowerGetsASnapshot(t *testing.T) {
	e2e(t)
	t.Parallel()
	c := newCluster(t, 3, "snapshot: {entries: 100, tail_entries: 10}")
	cl := connect(t, 20*time.Second, c.endpoints()...)
	id := c.follower()
	c.kill(id)
	for i := range 500 {
		_, err := cl.Put(t.Context(), fmt.Appendf(nil, "%03d", i), make([]byte, 5000)) // several chunks
		must(t, err)
	}
	if n := c.logged(id, "snapshot installed"); n != 0 {
		t.Fatalf("%d snapshots were installed before the restart", n)
	}
	c.start(id)
	eventually(t, "a snapshot to be installed", func() bool { return c.logged(id, "snapshot installed") > 0 })
	c.converged()
	// It must be able to go on from the installed files alone.
	c.kill(id)
	c.start(id)
	c.converged()
	r, err := connect(t, 0, c.p[id].client).Get(t.Context(), []byte("499"), client.Stale)
	if err != nil || len(r.Value) != 5000 {
		t.Fatalf("the follower has %d bytes, %v", len(r.Value), err)
	}
}

func TestCommandLine(t *testing.T) {
	e2e(t)
	t.Parallel()
	c := newCluster(t, 3, "")
	c.leader(0)
	c.ctl(0, "put", "k", "1")
	c.ctl(3, "get", "missing")
	c.ctl(3, "cas", "k", "2", "3")
	c.ctl(0, "cas", "k", "1", "2")
	for _, mode := range []string{"linearizable", "log"} {
		if out := c.ctl(0, "get", "k", "--consistency", mode); out != "2\n" {
			t.Errorf("get with %s wrote %q", mode, out)
		}
	}
	c.ctl(0, "batch", "put", "a", "1", "delete", "k")
	if out := c.ctl(0, "scan"); out != "a\t1\n" {
		t.Errorf("scan wrote %q", out)
	}
	for id := range c.p {
		c.ctl(0, "snapshot", fmt.Sprint(id))
	}
	c.ctl(2, "get")

	down := c.follower()
	c.kill(down)
	var rows []struct {
		Endpoint, Error string
		Status          *struct{ Role string }
	}
	must(t, json.Unmarshal([]byte(c.ctl(0, "status", "--output", "json")), &rows))
	if len(rows) != 3 {
		t.Fatalf("%d rows", len(rows))
	}
	for i, r := range rows {
		isDown := uint64(i+1) == down
		if r.Endpoint != c.endpoints()[i] || (r.Error != "") != isDown || (r.Status == nil) != isDown {
			t.Errorf("row %d is %+v", i, r)
		}
	}
	if out := c.ctl(0, "leader"); !strings.Contains(out, "node ") {
		t.Errorf("leader wrote %q", out)
	}
	c.ctl(5, "fault", "clear")
}
