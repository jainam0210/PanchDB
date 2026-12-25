package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/pkg/client"
	"github.com/jainam0210/PanchDB/tests/linear"
)

const checkTimeout = 30 * time.Second

// firstSeed is E2E_SEED, or 1. A seed fixes the calls and the faults, but not
// how the processes interleave, so a failure may need several runs to return.
func firstSeed(t *testing.T) uint64 {
	text := os.Getenv("E2E_SEED")
	if text == "" {
		return 1
	}
	seed, err := strconv.ParseUint(text, 10, 64)
	must(t, err)
	return seed
}

// call runs one logical call and records it.
func call(ctx context.Context, cl *client.Client, r *linear.Recorder, id int, q linear.Request, mode client.Consistency) linear.Outcome {
	end := r.Begin(id, q)
	var out linear.Reply
	var err error
	key, value := []byte(q.Key), []byte(q.Value)
	switch q.Kind {
	case linear.Get:
		var x client.GetResult
		x, err = cl.Get(ctx, key, mode)
		out.Found, out.Value = x.Found, string(x.Value)
	case linear.Put:
		var x client.WriteResult
		x, err = cl.Put(ctx, key, value)
		out.Existed = x.Existed
	case linear.Delete:
		var x client.WriteResult
		x, err = cl.Delete(ctx, key)
		out.Existed = x.Existed
	case linear.CAS:
		var x client.SwapResult
		if q.ExpectAbsent {
			x, err = cl.PutIfAbsent(ctx, key, value)
		} else {
			x, err = cl.CompareAndSwap(ctx, key, []byte(q.Expected), value)
		}
		out.Swapped, out.Value = x.Swapped, string(x.Value)
		out.Current = map[client.Current]kv.CurrentState{
			client.CurrentAbsent: kv.CurrentAbsent, client.CurrentReturned: kv.CurrentReturned, client.CurrentOmitted: kv.CurrentOmitted,
		}[x.Current]
	case linear.Batch:
		ops := make([]client.Op, len(q.Ops))
		for i, m := range q.Ops {
			ops[i] = client.Op{Delete: m.Delete, Key: []byte(m.Key), Value: []byte(m.Value)}
		}
		var x client.BatchResult
		x, err = cl.Batch(ctx, ops)
		out.BatchExisted = x.Existed
	case linear.Scan:
		var x client.ScanResult
		x, err = cl.Scan(ctx, client.ScanRequest{Prefix: []byte(q.Prefix), Limit: q.Limit, Consistency: mode})
		out.More = x.More
		for _, p := range x.Pairs {
			out.Pairs = append(out.Pairs, linear.Pair{Key: string(p.Key), Value: string(p.Value)})
		}
	}
	switch {
	case errors.Is(err, client.ErrUncertain):
		out = linear.Reply{Outcome: linear.Uncertain}
	case err != nil:
		out = linear.Reply{Outcome: linear.Failed}
	}
	end(out)
	return out.Outcome
}

// verify checks a history. Whatever is not a pass leaves the history behind.
func verify(t *testing.T, c *cluster, r *linear.Recorder, seed uint64, name string) linear.Verdict {
	t.Helper()
	verdict := r.Check(checkTimeout)
	if verdict == linear.Linearizable {
		return verdict
	}
	file := filepath.Join(c.dir, name+".json")
	b, err := json.MarshalIndent(map[string]any{"seed": seed, "verdict": verdict, "history": r.History()}, "", " ")
	if err == nil {
		err = os.WriteFile(file, b, 0o644)
	}
	t.Errorf("seed %d: %s is %s; history in %s (%v)", seed, name, verdict, file, err)
	return verdict
}

// nemesis makes faults. It alone starts and stops processes.
type nemesis struct {
	c       *cluster
	rng     *rand.Rand
	counts  map[string]int
	healing []func()
	frozen  map[uint64]bool // cannot answer, and so cannot take a fault either
	// spare is a node whose process has to live on, or 0. Its neighbour is
	// killed instead.
	spare uint64
	// pace lets the clients make some calls.
	pace func(calls int64)
}

func newNemesis(c *cluster, seed, stream uint64, pace func(int64)) *nemesis {
	return &nemesis{c: c, pace: pace, rng: rand.New(rand.NewPCG(seed, stream)), counts: map[string]int{}, frozen: map[uint64]bool{}}
}

func (n *nemesis) fault(on uint64, f *pb.PeerFault) {
	p := n.c.p[on]
	if p.cmd == nil || n.frozen[on] {
		return
	}
	eventually(n.c.t, "a node to take a fault", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := p.SetFault(ctx, &pb.SetFaultRequest{Fault: f})
		return err == nil
	})
}

func (n *nemesis) others(id uint64) (a, b uint64) { return id%3 + 1, (id+1)%3 + 1 }

// known is a node that says that it leads, or else a random one. Unlike
// cluster.leader it does not wait, since there may be no majority.
func (n *nemesis) known() uint64 {
	for id, p := range n.c.p {
		if p.cmd != nil {
			if s, err := n.c.status(id); err == nil && s.GetRole() == pb.Role_ROLE_LEADER {
				return id
			}
		}
	}
	return n.random()
}

func (n *nemesis) random() uint64 { return n.rng.Uint64N(3) + 1 }

func (n *nemesis) kill(id uint64) {
	if id == n.spare {
		id, _ = n.others(id)
	}
	if n.c.p[id].cmd == nil {
		return
	}
	n.c.kill(id)
	n.healing = append(n.healing, func() { n.c.start(id) })
}

func (n *nemesis) clear() {
	for id := range n.c.p {
		a, b := n.others(id)
		n.fault(id, &pb.PeerFault{PeerId: a})
		n.fault(id, &pb.PeerFault{PeerId: b})
	}
}

func (n *nemesis) isolate(id uint64) {
	a, b := n.others(id)
	n.fault(id, &pb.PeerFault{PeerId: a, BlockInbound: true, BlockOutbound: true})
	n.fault(id, &pb.PeerFault{PeerId: b, BlockInbound: true, BlockOutbound: true})
	n.healing = append(n.healing, n.clear)
}

// freezeLeader cuts the leader off and stops its clock until it has a successor
// and the clients have gone on. When it wakes up, it still believes that it leads
// and first of all answers the reads that wait for it. The step stands alone: on
// top of other faults there would often be no leader, or no successor.
func (n *nemesis) freezeLeader() {
	n.heal()
	id := n.c.leader(0)
	n.isolate(id)
	p := n.c.p[id].cmd.Process
	must(n.c.t, p.Signal(syscall.SIGSTOP))
	n.frozen[id] = true
	n.c.leader(id)
	n.pace(300)
	delete(n.frozen, id)
	must(n.c.t, p.Signal(syscall.SIGCONT))
	n.heal()
}

// freeze stops the clock of one node for a while, whatever its role.
func (n *nemesis) freeze(id uint64) {
	cmd := n.c.p[id].cmd
	if cmd == nil {
		return
	}
	must(n.c.t, cmd.Process.Signal(syscall.SIGSTOP))
	n.pace(300)
	must(n.c.t, cmd.Process.Signal(syscall.SIGCONT))
}

// restart ends a node with SIGTERM, which must end well under any fault.
func (n *nemesis) restart(id uint64) {
	if id == n.spare {
		id, _ = n.others(id)
	}
	if n.c.p[id].cmd == nil {
		return
	}
	n.c.terminate(id)
	n.pace(100)
	n.c.start(id)
}

func (n *nemesis) step(kind string) {
	n.counts[kind]++
	switch kind {
	case "kill the leader":
		n.kill(n.known())
	case "kill a node":
		n.kill(n.random())
	case "kill all nodes":
		for id := uint64(1); id <= 3; id++ {
			n.kill(id)
		}
	case "kill two nodes":
		id := n.spare
		if id == 0 {
			id = n.random()
		}
		a, b := n.others(id)
		n.kill(a)
		n.kill(b)
	case "restart a node":
		n.restart(n.random())
	case "freeze a node":
		n.freeze(n.random())
	case "isolate the leader":
		n.isolate(n.known())
	case "freeze the leader":
		n.freezeLeader()
	case "isolate a node":
		n.isolate(n.random())
	case "block one direction":
		id := n.random()
		to, _ := n.others(id)
		n.fault(id, &pb.PeerFault{PeerId: to, BlockOutbound: true})
		n.healing = append(n.healing, n.clear)
	case "lose and delay messages":
		for id := range n.c.p {
			a, b := n.others(id)
			n.fault(id, &pb.PeerFault{PeerId: a, DropProbability: 0.1, DelayMs: 5})
			n.fault(id, &pb.PeerFault{PeerId: b, DropProbability: 0.1, DelayMs: 5})
		}
		n.healing = append(n.healing, n.clear)
	}
}

func (n *nemesis) heal() {
	for _, f := range n.healing {
		f()
	}
	n.healing = nil
}

var faultKinds = []string{
	"kill the leader", "kill a node", "kill all nodes", "isolate the leader", "freeze the leader", "isolate a node", "block one direction", "lose and delay messages",
}

const callers = 8

// newCallers makes the clients of a traffic: one for each caller, then three
// for each node that talk to that node only.
func newCallers(c *cluster) []*client.Client {
	var list []*client.Client
	for range callers {
		// They leave a node that hangs early, and so write to a new leader while
		// the old one is still frozen.
		cl, err := client.New(client.Options{Endpoints: c.endpoints(), AttemptTimeout: 600 * time.Millisecond})
		must(c.t, err)
		c.t.Cleanup(func() { _ = cl.Close() })
		list = append(list, cl)
	}
	for i := range uint64(9) {
		list = append(list, connect(c.t, 0, c.p[i%3+1].client))
	}
	return list
}

// traffic is concurrent calls on single keys, with their history.
type traffic struct {
	history linear.Recorder
	ended   [3]atomic.Int64 // calls of the callers, by outcome
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

func (tr *traffic) total() int64 {
	return tr.ended[0].Load() + tr.ended[1].Load() + tr.ended[2].Load()
}

func (tr *traffic) stop() { tr.cancel(); tr.wg.Wait() }

// pace lets the clients work under the present state of the cluster. Without a
// majority, calls end only by their deadline, so there is a limit.
func (tr *traffic) pace(calls int64) {
	target := tr.total() + calls
	for end := time.Now().Add(1500 * time.Millisecond); tr.total() < target && time.Now().Before(end); {
		time.Sleep(5 * time.Millisecond)
	}
}

// startTraffic uses keys that start with prefix. They must not exist yet, since
// a history starts from an empty state.
func startTraffic(c *cluster, clients []*client.Client, seed uint64, prefix string) *traffic {
	ctx, cancel := context.WithCancel(context.Background())
	tr := &traffic{cancel: cancel}
	// Three keys at a time are contended. They change now and then: an uncertain
	// write stays open to the end of the history of its key, and many of those
	// make the check explode.
	key := func(rng *rand.Rand) string { return fmt.Sprintf("%s%d/%d", prefix, tr.total()/200, rng.IntN(3)) }
	for w, cl := range clients[:callers] {
		rng := rand.New(rand.NewPCG(seed, uint64(w)))
		tr.wg.Go(func() {
			for i := 0; ctx.Err() == nil; i++ {
				value := func() string { return strconv.Itoa(rng.IntN(5)) }
				q := linear.Request{Key: key(rng)}
				mode := client.Linearizable
				switch n := rng.IntN(10); {
				case n < 3:
					q.Kind = linear.Get
				case n < 4:
					q.Kind, mode = linear.Get, client.Log
				case n < 6:
					// Mostly a value of its own, so that a stale read is not right
					// by chance. The others give the comparisons a chance.
					if q.Kind, q.Value = linear.Put, value(); rng.IntN(3) > 0 {
						q.Value = fmt.Sprintf("%d-%d", w, i)
					}
				case n < 7:
					q.Kind = linear.Delete
				case n < 8:
					q.Kind, q.Value, q.ExpectAbsent = linear.CAS, value(), true
				default:
					q.Kind, q.Value, q.Expected = linear.CAS, value(), value()
				}
				callCtx, done := context.WithTimeout(context.Background(), 3*time.Second)
				tr.ended[call(callCtx, cl, &tr.history, w, q, mode)].Add(1)
				done()
			}
		})
	}
	// Three readers stay at each node, whatever its role. Its calls are short, so
	// that a frozen leader wakes up to a read that began after its successor
	// confirmed newer writes. A read that began before them may miss them.
	for i, cl := range clients[callers:] {
		rng := rand.New(rand.NewPCG(seed, uint64(100+i)))
		tr.wg.Go(func() {
			for ctx.Err() == nil {
				q := linear.Request{Kind: linear.Get, Key: key(rng)}
				callCtx, done := context.WithTimeout(context.Background(), 250*time.Millisecond)
				call(callCtx, cl, &tr.history, callers+i, q, client.Consistency(rng.IntN(2))) // Linearizable or Log
				done()
			}
		})
	}
	return tr
}

func TestLinearizable(t *testing.T) {
	e2e(t)
	first := firstSeed(t)
	for seed := first; seed < first+3; seed++ {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			t.Parallel()
			singleKeys(t, seed)
		})
	}
}

func singleKeys(t *testing.T, seed uint64) {
	t.Logf("replay with E2E_SEED=%d", seed)
	c := newCluster(t, 3, "snapshot: {entries: 300, tail_entries: 30}")
	c.leader(0)
	tr := startTraffic(c, newCallers(c), seed, "")
	defer tr.stop()
	pace := tr.pace
	n := newNemesis(c, seed, 1000, pace)
	steps := append(append([]string{}, faultKinds...), faultKinds...)
	n.rng.Shuffle(len(steps), func(i, j int) { steps[i], steps[j] = steps[j], steps[i] })
	for _, kind := range steps {
		pace(100)
		n.step(kind)
		pace(200)
		if n.rng.IntN(3) > 0 { // otherwise the next fault comes on top
			n.heal()
		}
	}
	n.heal()
	leader := c.leader(0)
	target := tr.ended[linear.Confirmed].Load() + 200
	eventually(t, "calls to succeed after healing", func() bool { return tr.ended[linear.Confirmed].Load() >= target })
	tr.stop()

	s, err := c.status(leader)
	must(t, err)
	t.Logf("%d confirmed, %d failed, %d uncertain calls; term %d; faults %v", tr.ended[linear.Confirmed].Load(), tr.ended[linear.Failed].Load(), tr.ended[linear.Uncertain].Load(), s.GetHeader().GetTerm(), n.counts)
	if s.GetHeader().GetTerm() < 4 {
		t.Errorf("only %d terms: the faults did not reach the leaders", s.GetHeader().GetTerm())
	}
	verify(t, c, &tr.history, seed, "single-keys")
}

const multiCallers, multiCalls = 4, 12

type roundResult struct {
	confirmed, uncertain, failed int
	verdict                      linear.Verdict
}

// multiKeys makes one small history with batches and scans and checks it. halfway
// runs while the clients are in the middle of their calls.
func multiKeys(t *testing.T, c *cluster, clients []*client.Client, seed uint64, round int, halfway func()) roundResult {
	var r linear.Recorder
	var ended [3]atomic.Int64
	var wg sync.WaitGroup
	half := make(chan struct{}, multiCallers)
	for w := range multiCallers {
		rng := rand.New(rand.NewPCG(seed, uint64(round*multiCallers+w)))
		wg.Go(func() {
			for i := range multiCalls {
				if i == multiCalls/2 {
					half <- struct{}{}
				}
				key := func() string { return fmt.Sprintf("%02d/%d", round, rng.IntN(4)) }
				value := strconv.Itoa(rng.IntN(5))
				var q linear.Request
				mode := client.Linearizable
				switch rng.IntN(6) {
				case 0, 1:
					q = linear.Request{Kind: linear.Scan, Prefix: fmt.Sprintf("%02d/", round), Limit: 1 + rng.IntN(5)}
					if rng.IntN(2) == 0 {
						mode = client.Log
					}
				case 2, 3:
					q = linear.Request{Kind: linear.Batch, Ops: []linear.Mutation{{Key: key(), Value: value}, {Key: key(), Delete: true}, {Key: key(), Value: value}}}
				case 4:
					q = linear.Request{Kind: linear.Put, Key: key(), Value: value}
				case 5:
					q = linear.Request{Kind: linear.Get, Key: key()}
				}
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				ended[call(ctx, clients[w], &r, w, q, mode)].Add(1)
				cancel()
			}
		})
	}
	<-half
	halfway()
	wg.Wait()
	return roundResult{
		confirmed: int(ended[linear.Confirmed].Load()), failed: int(ended[linear.Failed].Load()), uncertain: int(ended[linear.Uncertain].Load()),
		verdict: verify(t, c, &r, seed, fmt.Sprintf("round-%02d", round)),
	}
}

// Batches and scans see several keys, so their histories cannot be split by key.
// Each round is a small history of its own, with one fault in the middle.
func TestLinearizableBatchesAndScans(t *testing.T) {
	e2e(t)
	t.Parallel()
	seed := firstSeed(t)
	t.Logf("replay with E2E_SEED=%d", seed)
	c := newCluster(t, 3, "")
	n := newNemesis(c, seed, 2000, func(int64) {})
	const rounds = 16
	clients := make([]*client.Client, multiCallers)
	for w := range clients {
		clients[w] = connect(t, 0, c.endpoints()...)
	}
	confirmed := 0
	for round := range rounds {
		c.leader(0)
		confirmed += multiKeys(t, c, clients, seed, round, func() {
			n.step(faultKinds[round%len(faultKinds)])
			if round%2 == 0 {
				n.heal()
			}
		}).confirmed
		n.heal()
	}
	t.Logf("%d of %d calls confirmed", confirmed, rounds*multiCallers*multiCalls)
	if confirmed < rounds*multiCallers*multiCalls/2 {
		t.Error("too few calls were confirmed to say anything")
	}
}
