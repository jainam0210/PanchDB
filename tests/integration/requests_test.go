package integration

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/internal/server/apierr"
	"github.com/jainam0210/PanchDB/pkg/client"
)

const (
	// maxRequest is what a server with default limits receives: a CAS with a key of
	// 1 KiB and two values of 1 MiB, and 1 KiB for the rest.
	maxRequest = 2<<20 + 2<<10
	// maxRaiseMiB is how much many bad requests may raise the peak memory.
	maxRaiseMiB = 512
)

// raw sends bytes as they are.
type raw struct{}

func (raw) Marshal(v any) ([]byte, error)   { return v.([]byte), nil }
func (raw) Unmarshal(b []byte, v any) error { *v.(*[]byte) = append([]byte(nil), b...); return nil }
func (raw) Name() string                    { return "proto" }

func encode(t testing.TB, m proto.Message) []byte {
	t.Helper()
	b, err := proto.Marshal(m)
	must(t, err)
	return b
}

// memory reads one line of /proc/PID/status, in KiB.
func (c *cluster) memory(id uint64, name string) int {
	c.t.Helper()
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", c.p[id].cmd.Process.Pid))
	must(c.t, err)
	for line := range strings.Lines(string(b)) {
		if f := strings.Fields(line); len(f) > 1 && f[0] == name+":" {
			kib, err := strconv.Atoi(f[1])
			must(c.t, err)
			return kib
		}
	}
	c.t.Fatalf("no %s in\n%s", name, b)
	return 0
}

// record writes a measurement next to the other raw results, if E2E_RECORD=1.
func recordResult(t testing.TB, file, load, report string) {
	t.Helper()
	t.Logf("%s\n%s", load, report)
	if os.Getenv("E2E_RECORD") != "1" {
		return
	}
	commit, _ := exec.Command("git", "describe", "--always", "--dirty", "--abbrev=12").Output()
	text := fmt.Sprintf("date: %s\ncommit: %shost: %s %s/%s, %d CPUs\nload: %s\n%s",
		time.Now().UTC().Format(time.RFC3339), commit, runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), load, report)
	must(t, os.MkdirAll("results", 0o755))
	must(t, os.WriteFile(filepath.Join("results", file), []byte(text), 0o644))
}

// Many of the worst requests arrive at once, each on a connection of its own. They
// must not raise the memory of the node by much, and it must go on as before.
func TestWorstRequestsAtOnce(t *testing.T) {
	e2e(t)
	if os.Getenv("E2E_RACE") == "1" {
		t.Skip("the race detector needs several times the memory")
	}
	const calls = 64
	id := &pb.WriteId{SessionId: 1, Sequence: 1}
	fill := func(prefix []byte, size int, unit ...byte) []byte {
		for len(prefix)+len(unit) <= size {
			prefix = append(prefix, unit...)
		}
		return prefix
	}
	key, value := make([]byte, 1<<10), make([]byte, 1<<20)
	legal := &pb.BatchRequest{Id: id}
	for i := range 128 {
		legal.Ops = append(legal.Ops, &pb.BatchOp{Op: &pb.BatchOp_Put{Put: &pb.BatchPut{Key: fmt.Append(nil, i), Value: make([]byte, 8<<10-3)}}})
	}
	// One operation that is a put and a delete in turn. The last one counts.
	flips := fill(nil, maxRequest-100, 0x0a, 0x00, 0x12, 0x00)
	// The same in a swap, which expects a value, or no value, in turn.
	swaps := fill(encode(t, &pb.CompareAndSwapRequest{Id: id, Key: key}), maxRequest, 0x1a, 0x01, 0x00, 0x20, 0x00)
	oneOp := append(encode(t, &pb.BatchRequest{Id: id}), 0x12)
	for n := len(flips); ; n >>= 7 {
		if n < 0x80 {
			oneOp = append(oneOp, byte(n))
			break
		}
		oneOp = append(oneOp, byte(n)|0x80)
	}
	oneOp = append(oneOp, flips...)
	headers := metadata.MD{}
	for i := range 380_000 {
		headers.Append("x", strconv.Itoa(i))
	}

	var report strings.Builder
	for _, x := range []struct {
		name, method string
		body         []byte
		headers      metadata.MD
		want         []codes.Code
	}{
		{"batch of 16 MiB with empty operations", "Batch", fill(encode(t, &pb.BatchRequest{Id: id}), 16<<20, 0x12, 0x00), nil, []codes.Code{codes.ResourceExhausted}},
		{"batch of the largest size with empty operations", "Batch", fill(encode(t, &pb.BatchRequest{Id: id}), maxRequest, 0x12, 0x00), nil, []codes.Code{codes.InvalidArgument}},
		{"batch of the largest size with empty puts", "Batch", fill(encode(t, &pb.BatchRequest{Id: id}), maxRequest, 0x12, 0x02, 0x0a, 0x00), nil, []codes.Code{codes.InvalidArgument}},
		{"batch with one operation that is set again and again", "Batch", oneOp, nil, []codes.Code{codes.InvalidArgument}},
		{"swap with an expectation that is set again and again", "CompareAndSwap", swaps, nil, []codes.Code{codes.InvalidArgument}},
		{"put of 16 MiB", "Put", encode(t, &pb.PutRequest{Id: id, Key: key, Value: make([]byte, 16<<20)}), nil, []codes.Code{codes.ResourceExhausted}},
		{"put with a value of the largest size", "Put", encode(t, &pb.PutRequest{Id: id, Key: key, Value: make([]byte, 2<<20)}), nil, []codes.Code{codes.InvalidArgument}},
		{"get with metadata of 14 MiB", "Get", encode(t, &pb.GetRequest{Key: key}), headers, []codes.Code{codes.Internal, codes.ResourceExhausted}},
		// Legal requests, in a session that does not exist.
		{"largest swap", "CompareAndSwap", encode(t, &pb.CompareAndSwapRequest{Id: id, Key: key, NewValue: value,
			Expectation: &pb.CompareAndSwapRequest_ExpectedValue{ExpectedValue: value}}), nil, []codes.Code{codes.FailedPrecondition, codes.ResourceExhausted}},
		{"largest batch", "Batch", encode(t, legal), nil, []codes.Code{codes.FailedPrecondition, codes.ResourceExhausted}},
		{"scan with the largest reply", "Scan", encode(t, &pb.ScanRequest{Prefix: []byte("big")}), nil, []codes.Code{codes.OK}},
		{"get with the largest reply", "Get", encode(t, &pb.GetRequest{Key: []byte("big1")}), nil, []codes.Code{codes.OK}},
	} {
		if only := os.Getenv("E2E_WORST"); only != "" && !strings.Contains(x.name, only) {
			continue
		}
		t.Run(strings.ReplaceAll(x.name, " ", "_"), func(t *testing.T) {
			c := newCluster(t, 1, "")
			c.leader(0)
			// Without retries: the node must be able to answer at once.
			cl, err := client.New(client.Options{Endpoints: c.endpoints(), Timeout: 5 * time.Second, AttemptTimeout: 5 * time.Second})
			must(t, err)
			defer cl.Close()
			for _, k := range []string{"big1", "big2"} {
				_, err := cl.Put(t.Context(), []byte(k), make([]byte, 1<<20-4))
				must(t, err)
			}
			before := c.memory(1, "VmRSS")
			ctx, cancel := context.WithTimeout(metadata.NewOutgoingContext(t.Context(), x.headers), patience)
			defer cancel()
			var ready, wg sync.WaitGroup
			start := make(chan struct{})
			ready.Add(calls)
			errs := make([]error, calls)
			for i := range calls {
				wg.Go(func() {
					conn, err := grpc.NewClient("passthrough:///"+c.p[1].client, grpc.WithTransportCredentials(insecure.NewCredentials()),
						grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(apierr.MaxMessageBytes), grpc.MaxCallRecvMsgSize(apierr.MaxMessageBytes)))
					if err != nil {
						errs[i] = err
						ready.Done()
						return
					}
					defer conn.Close()
					_, statusErr := pb.NewClusterClient(conn).Status(t.Context(), &pb.StatusRequest{}) // connects
					ready.Done()
					<-start
					var reply []byte
					errs[i] = errors.Join(statusErr, conn.Invoke(ctx, "/panchdb.v1.KV/"+x.method, x.body, &reply, grpc.ForceCodec(raw{})))
				})
			}
			ready.Wait()
			close(start)
			wg.Wait()
			begin := time.Now()
			if _, err := cl.Put(t.Context(), []byte("k"), []byte("v")); err != nil {
				t.Errorf("a normal write right afterwards: %v", err)
			}
			took := time.Since(begin)
			got := map[codes.Code]int{}
			for _, err := range errs {
				var s interface{ GRPCStatus() *status.Status }
				if errors.As(err, &s) {
					got[s.GRPCStatus().Code()]++
				} else {
					got[status.Code(err)]++
				}
			}
			left := calls
			for _, code := range x.want {
				left -= got[code]
			}
			if left != 0 {
				t.Errorf("the replies are %v, want only %v; the first is %.200v", got, x.want, errs[0])
			}
			raise := (c.memory(1, "VmHWM") - before) >> 10
			fmt.Fprintf(&report, "%d x %s: peak RSS +%d MiB, from %d MiB; replies %v; next put %s\n", calls, x.name, raise, before>>10, got, took.Round(time.Millisecond))
			if raise >= maxRaiseMiB {
				t.Errorf("the requests raised the peak by %d MiB, the limit is %d", raise, maxRaiseMiB)
			}
		})
	}
	recordResult(t, "requests.txt", fmt.Sprintf("%d requests at once on as many connections, one node with default limits, a new node for each line", calls), report.String())
}

// The largest requests that the default limits allow must work, and one byte or one
// operation more must be refused at once and definitely.
func TestLargestLegalRequests(t *testing.T) {
	e2e(t)
	t.Parallel()
	c := newCluster(t, 3, "")
	cl := connect(t, 20*time.Second, c.endpoints()...)
	ctx := t.Context()
	key := func(i int) []byte { return fmt.Appendf(nil, "%01024d", i) }
	value := []byte(strings.Repeat("v", 1<<20))
	check := func(what string, err error) {
		t.Helper()
		if err != nil {
			t.Errorf("the largest %s failed: %v", what, err)
		}
	}
	_, err := cl.Put(ctx, key(0), value)
	check("put", err)
	s, err := cl.CompareAndSwap(ctx, key(0), value, value)
	check("swap", err)
	if !s.Swapped {
		t.Error("the largest swap did not match")
	}
	g, err := cl.Get(ctx, key(0), client.Linearizable)
	check("get", err)
	if string(g.Value) != string(value) {
		t.Errorf("the largest value came back with %d bytes", len(g.Value))
	}
	ops := make([]client.Op, 128) // 1 MiB in total
	for i := range ops {
		ops[i] = client.Op{Key: key(i + 1), Value: value[:7<<10]}
	}
	_, err = cl.Batch(ctx, ops)
	check("batch", err)
	// The first two pairs have 2 MiB together, which is the most that a scan returns.
	for i, size := range []int{1<<20 - 1<<10, 1<<20 - 1<<10, 0} {
		_, err := cl.Put(ctx, key(1000+i), value[:size])
		check("pair of the scan", err)
	}
	r, err := cl.Scan(ctx, client.ScanRequest{Prefix: key(1000)[:1021], StartAfter: key(999), Limit: 1000})
	check("scan", err)
	if len(r.Pairs) != 2 || !r.More {
		t.Errorf("the scan gave %d pairs, more=%v", len(r.Pairs), r.More)
	}

	begin := time.Now()
	for what, call := range map[string]func() error{
		"value":      func() error { _, err := cl.Put(ctx, key(0), make([]byte, 1<<20+1)); return err },
		"key":        func() error { _, err := cl.Get(ctx, make([]byte, 1025), client.Linearizable); return err },
		"batch":      func() error { _, err := cl.Batch(ctx, append(ops, client.Op{Key: []byte("k")})); return err },
		"huge key":   func() error { _, err := cl.Get(ctx, make([]byte, 18<<20), client.Linearizable); return err },
		"huge batch": func() error { _, err := cl.Batch(ctx, make([]client.Op, 2_300_000)); return err },
	} {
		if err := call(); !errors.Is(err, client.ErrInvalid) || errors.Is(err, client.ErrUncertain) {
			t.Errorf("a %s above the limit gave %v", what, err)
		}
	}
	if d := time.Since(begin); d > 5*time.Second {
		t.Errorf("the refusals took %s", d)
	}
}

// Writes that cannot commit must not take more and more memory. The followers
// confirm heartbeats and never an entry, so the leader stays, and every write waits
// or is refused for the limit on pending bytes. The same number arrives again and
// again, and only the first wave may raise the peak by much.
//
// What arrives at the same moment is not bounded across connections: a request has
// to be received before it can be refused. The last, larger wave records that.
func TestPendingWritesMemory(t *testing.T) {
	e2e(t)
	if os.Getenv("E2E_RACE") == "1" {
		t.Skip("the race detector needs several times the memory")
	}
	report := ""
	for _, perConn := range []int{1024, 32} { // the first is what the review measured
		t.Run(fmt.Sprintf("%d_per_connection", perConn), func(t *testing.T) {
			c := newCluster(t, 3, "")
			hold := new(atomic.Bool)
			c.fakePeers(yes{cluster: t.Name(), spoil: new(atomic.Pointer[func(*pb.AppendEntriesResponse)]), spoilt: new(atomic.Int64), hold: hold})
			cl := connect(t, patience, c.p[1].client)
			_, err := cl.Put(t.Context(), []byte("k"), []byte("v"))
			must(t, err)
			hold.Store(true)
			body := encode(t, &pb.PutRequest{Id: &pb.WriteId{SessionId: 1, Sequence: 1}, Key: []byte("k"), Value: make([]byte, 1<<20)})
			var conns []*grpc.ClientConn
			// wave sends writes at once, waits until each is refused or given up, and
			// returns the peak so far in MiB.
			sent := 0
			wave := func(count int) int {
				var wg sync.WaitGroup
				var refused atomic.Int64
				for i := range count {
					if (sent+i)/perConn >= len(conns) {
						conn, err := grpc.NewClient("passthrough:///"+c.p[1].client, grpc.WithTransportCredentials(insecure.NewCredentials()))
						must(t, err)
						t.Cleanup(func() { _ = conn.Close() })
						conns = append(conns, conn)
					}
					conn := conns[(sent+i)/perConn]
					wg.Go(func() {
						ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
						defer cancel()
						var reply []byte
						if err := conn.Invoke(ctx, "/panchdb.v1.KV/Put", body, &reply, grpc.ForceCodec(raw{})); status.Code(err) == codes.ResourceExhausted {
							refused.Add(1)
						}
					})
				}
				wg.Wait()
				sent += count
				peak := c.memory(1, "VmHWM") >> 10
				report += fmt.Sprintf("%d per connection, %d at once, %d in total: %d refused, peak RSS %d MiB\n", perConn, count, sent, refused.Load(), peak)
				if refused.Load() == 0 {
					t.Errorf("none of %d writes was refused", count)
				}
				return peak
			}
			first := wave(256)
			for range 3 {
				// The writes of one more wave have 256 MiB, and those that wait have 64.
				if peak := wave(256); peak-first >= 256 {
					t.Errorf("the peak rose from %d to %d MiB with the same load", first, peak)
				}
			}
			if perConn == 32 {
				wave(512)
			}
			c.running(1)
		})
	}
	recordResult(t, "pending.txt", "waves of 1 MiB writes to a leader whose followers confirm no entry", report)
}
