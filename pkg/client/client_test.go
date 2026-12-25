package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/internal/server/apierr"
	"github.com/jainam0210/PanchDB/internal/server/fake"
	"github.com/jainam0210/PanchDB/tests/testnet"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func startFake(t *testing.T, node uint64) (*fake.Server, string) {
	t.Helper()
	s := fake.New(fake.Options{NodeID: node})
	addr, stop, err := s.Start("127.0.0.1:0")
	must(t, err)
	t.Cleanup(stop)
	return s, addr
}

func connect(t *testing.T, edit func(*Options), endpoints ...string) *Client {
	t.Helper()
	o := Options{Endpoints: endpoints, Timeout: 20 * time.Second}
	if edit != nil {
		edit(&o)
	}
	c, err := New(o)
	must(t, err)
	t.Cleanup(func() { must(t, c.Close()) })
	return c
}

func short(o *Options) { o.Timeout = 300 * time.Millisecond }

var (
	ctx = context.Background()
	k   = []byte("k")
	v   = []byte("v")
)

func TestOperations(t *testing.T) {
	_, addr := startFake(t, 7)
	c := connect(t, nil, addr)
	w, err := c.Put(ctx, k, v)
	if err != nil || w.Existed || w.Info.NodeID != 7 || w.Info.AppliedIndex == 0 {
		t.Fatal(w, err)
	}
	for _, mode := range []Consistency{Linearizable, Log, Stale} {
		g, err := c.Get(ctx, k, mode)
		if err != nil || !g.Found || string(g.Value) != "v" || g.Stale != (mode == Stale) {
			t.Fatal(mode, g, err)
		}
	}
	if g, err := c.Get(ctx, []byte("none"), Linearizable); err != nil || g.Found {
		t.Fatal(g, err)
	}
	if s, err := c.CompareAndSwap(ctx, k, []byte("x"), v); err != nil || s.Swapped || s.Current != CurrentReturned || string(s.Value) != "v" {
		t.Fatal(s, err)
	}
	if s, err := c.CompareAndSwap(ctx, k, v, nil); err != nil || !s.Swapped {
		t.Fatal(s, err)
	}
	// Present and empty is not the same as absent.
	if s, err := c.PutIfAbsent(ctx, k, v); err != nil || s.Swapped || s.Current != CurrentReturned || len(s.Value) != 0 {
		t.Fatal(s, err)
	}
	if s, err := c.CompareAndSwap(ctx, k, nil, bytes.Repeat(v, 5000)); err != nil || !s.Swapped {
		t.Fatal(s, err)
	}
	if s, err := c.PutIfAbsent(ctx, k, v); err != nil || s.Current != CurrentOmitted {
		t.Fatal(s, err)
	}
	if s, err := c.CompareAndSwap(ctx, []byte("none"), nil, v); err != nil || s.Current != CurrentAbsent {
		t.Fatal(s, err)
	}
	b, err := c.Batch(ctx, []Op{{Key: k, Delete: true}, {Key: []byte("a"), Value: v}, {Key: []byte("b"), Value: v}, {Key: []byte("b2")}})
	if err != nil || fmt.Sprint(b.Existed) != "[true false false false]" {
		t.Fatal(b, err)
	}
	s, err := c.Scan(ctx, ScanRequest{Prefix: []byte("b"), Limit: 1})
	if err != nil || len(s.Pairs) != 1 || string(s.Pairs[0].Key) != "b" || !s.More {
		t.Fatal(s, err)
	}
	if s, err = c.Scan(ctx, ScanRequest{StartAfter: []byte("b")}); err != nil || len(s.Pairs) != 1 || s.More {
		t.Fatal(s, err)
	}
	if d, err := c.Delete(ctx, []byte("a")); err != nil || !d.Existed {
		t.Fatal(d, err)
	}
}

// Each script makes the first attempts of a put go wrong. want is the outcome
// that SPEC section 11 asks for, and stored is what is really in the server.
func TestOutcomesOfAWrite(t *testing.T) {
	type rules []fake.Rule
	always := func(a fake.Action) fake.Rule { return fake.Rule{Method: fake.Put, Action: a, Count: -1} }
	once := func(a fake.Action) fake.Rule { return fake.Rule{Method: fake.Put, Action: a} }
	for name, x := range map[string]struct {
		rules  rules
		value  []byte
		want   error
		stored bool
	}{
		"reply lost, then answered":             {rules{once(fake.LoseReply)}, v, nil, true},
		"request lost, then answered":           {rules{once(fake.DropRequest)}, v, nil, true},
		"outcome unknown, then answered":        {rules{once(fake.OutcomeUnknown)}, v, nil, true},
		"overloaded, then answered":             {rules{once(fake.Overloaded), once(fake.Overloaded)}, v, nil, true},
		"session expired at first":              {rules{once(fake.ExpireSession)}, v, nil, true},
		"replies always lost":                   {rules{always(fake.LoseReply)}, v, ErrUncertain, true},
		"requests always lost":                  {rules{always(fake.DropRequest)}, v, ErrUncertain, false},
		"always unknown":                        {rules{always(fake.OutcomeUnknown)}, v, ErrUncertain, true},
		"reply lost, then session expired":      {rules{once(fake.LoseReply), once(fake.ExpireSession)}, v, ErrUncertain, true},
		"reply lost, then overloaded":           {rules{once(fake.LoseReply), always(fake.Overloaded)}, v, ErrUncertain, true},
		"reply lost, then no leader":            {rules{once(fake.LoseReply), always(fake.NotLeader)}, v, ErrUncertain, true},
		"always overloaded":                     {rules{always(fake.Overloaded)}, v, ErrOverloaded, false},
		"never a leader":                        {rules{always(fake.NotLeader)}, v, ErrUnavailable, false},
		"no session can be made":                {rules{{Method: fake.RegisterSession, Action: fake.LoseReply, Count: -1}}, v, ErrUnavailable, false},
		"no reply before the attempt times out": {rules{{Method: fake.Put, Delay: 10 * time.Second}}, v, nil, true},
		"value above the limit":                 {nil, make([]byte, 1<<20+1), ErrInvalid, false},
		"value above the largest message":       {nil, make([]byte, 32<<20), ErrInvalid, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s, addr := startFake(t, 1)
			s.Script(x.rules...)
			c := connect(t, func(o *Options) {
				o.AttemptTimeout = 200 * time.Millisecond
				if x.want != nil {
					o.Timeout = 500 * time.Millisecond
				}
			}, addr)
			r, err := c.Put(ctx, k, x.value)
			if !errors.Is(err, x.want) || x.want == nil && (err != nil || r.Existed) {
				t.Fatalf("got %v, %v; want %v", r, err, x.want)
			}
			for _, other := range []error{ErrUncertain, ErrInvalid, ErrOverloaded, ErrUnavailable} {
				if other != x.want && errors.Is(err, other) {
					t.Errorf("%v also matches %v", err, other)
				}
			}
			if _, stored := s.Value("k"); stored != x.stored {
				t.Errorf("stored is %v, want %v", stored, x.stored)
			}
			// The client must work again once the trouble is over.
			s.ClearScript()
			if r, err := c.Put(ctx, k, v); err != nil || r.Existed != x.stored {
				t.Errorf("the next write gave %v, %v", r, err)
			}
		})
	}
}

// Once an attempt may have had an effect, no later answer makes the write definite,
// whatever its reason is. The fake has no action for some of the reasons.
func TestOnceUncertainAlwaysUncertain(t *testing.T) {
	lost := []error{context.DeadlineExceeded, apierr.New(pb.ErrorReason_ERROR_REASON_OUTCOME_UNKNOWN, nil, "lost")}
	for _, first := range lost {
		for reason := range pb.ErrorReason_name {
			ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			c := &Client{nodes: []endpoint{{}}, idle: []*session{{id: 3}}, opts: Options{AttemptTimeout: time.Second, MaxRequestBytes: 1000}}
			calls := 0
			_, err := write(ctx, c, &pb.PutRequest{}, func(context.Context, pb.KVClient, *pb.WriteId) (*pb.PutResponse, error) {
				if calls++; calls == 1 {
					return nil, first
				}
				cancel() // the caller gives up after the second answer
				return nil, apierr.New(pb.ErrorReason(reason), nil, "later")
			})
			cancel()
			if calls != 2 || !errors.Is(err, ErrUncertain) {
				t.Errorf("%v, then %s: %v after %d calls", first, pb.ErrorReason(reason), err, calls)
			}
		}
	}
}

func TestReadsAreNeverUncertain(t *testing.T) {
	s, addr := startFake(t, 1)
	c := connect(t, short, addr)
	for _, a := range []fake.Action{fake.LoseReply, fake.OutcomeUnknown, fake.NotLeader, fake.DropRequest} {
		s.Script(fake.Rule{Action: a, Count: -1})
		if _, err := c.Get(ctx, k, Linearizable); !errors.Is(err, ErrUnavailable) || errors.Is(err, ErrUncertain) {
			t.Errorf("action %d gave %v", a, err)
		}
		s.ClearScript()
	}
	if _, err := c.Get(ctx, nil, Linearizable); !errors.Is(err, ErrInvalid) {
		t.Error(err)
	}
	if _, err := c.Scan(ctx, ScanRequest{Limit: 1001}); !errors.Is(err, ErrInvalid) {
		t.Error(err)
	}
}

func TestFollowsTheLeaderHint(t *testing.T) {
	var servers []*fake.Server
	var addrs []string
	for id := uint64(1); id <= 3; id++ {
		s, addr := startFake(t, id)
		servers, addrs = append(servers, s), append(addrs, addr)
	}
	refuse := func(leader int) {
		for i, s := range servers {
			s.ClearScript()
			if i+1 != leader {
				s.Script(fake.Rule{Action: fake.NotLeader, Count: -1, LeaderHint: uint64(leader)})
			}
		}
	}
	c := connect(t, nil, addrs...)
	for _, leader := range []int{3, 1, 2, 3} { // the first round also has to learn the IDs
		refuse(leader)
		r, err := c.Put(ctx, k, v)
		if err != nil || r.Info.NodeID != uint64(leader) {
			t.Fatalf("leader %d: %v, %v", leader, r, err)
		}
	}
	// Once the IDs are known, one refusal is enough, without any backoff.
	refuse(1)
	start := time.Now()
	if r, err := c.Get(ctx, k, Linearizable); err != nil || r.Info.NodeID != 1 {
		t.Fatal(r, err)
	}
	t.Logf("followed the hint in %s", time.Since(start))
	if c.pick() != 0 {
		t.Error("the client did not stay at the leader")
	}
}

func TestSkipsNodesThatAreDown(t *testing.T) {
	_, up := startFake(t, 1)
	c := connect(t, nil, testnet.Reserve(t), testnet.Reserve(t), up)
	if _, err := c.Put(ctx, k, v); err != nil {
		t.Fatal(err)
	}
	none := connect(t, short, testnet.Reserve(t))
	if _, err := none.Put(ctx, k, v); !errors.Is(err, ErrUnavailable) || !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("got %v when no node is up", err)
	}
}

// A request that no node would read is refused at once and never sent. The node
// here is down, so an attempt would end in ErrUnavailable or ErrUncertain.
func TestOversizedRequestsAreNotSent(t *testing.T) {
	big := make([]byte, 3<<20)
	raised := func(o *Options) { o.MaxBatchOps, o.MaxRequestBytes = 200, 4<<20 }
	calls := map[string]func(*Client) error{
		"put":           func(c *Client) error { _, err := c.Put(ctx, k, big); return err },
		"delete":        func(c *Client) error { _, err := c.Delete(ctx, big); return err },
		"swap":          func(c *Client) error { _, err := c.CompareAndSwap(ctx, k, big, v); return err },
		"put if absent": func(c *Client) error { _, err := c.PutIfAbsent(ctx, k, big); return err },
		"get":           func(c *Client) error { _, err := c.Get(ctx, big, Linearizable); return err },
		"scan":          func(c *Client) error { _, err := c.Scan(ctx, ScanRequest{Prefix: big}); return err },
		"scan start":    func(c *Client) error { _, err := c.Scan(ctx, ScanRequest{StartAfter: big}); return err },
		"batch of bytes": func(c *Client) error {
			_, err := c.Batch(ctx, []Op{{Key: k, Value: big}})
			return err
		},
		"batch of operations": func(c *Client) error { _, err := c.Batch(ctx, make([]Op, 129)); return err },
	}
	down := testnet.Reserve(t)
	for name, call := range calls {
		if err := call(connect(t, short, down)); !errors.Is(err, ErrInvalid) || errors.Is(err, ErrUncertain) {
			t.Errorf("%s gave %v", name, err)
		}
		// With other limits it is sent, or at least a session is asked for.
		if err := call(connect(t, func(o *Options) { short(o); raised(o) }, down)); !errors.Is(err, ErrUnavailable) {
			t.Errorf("%s gave %v with raised limits", name, err)
		}
	}
	// The ID is part of the request.
	exact := connect(t, func(o *Options) { short(o); o.MaxRequestBytes = 100 }, down)
	for size, want := range map[int]error{100 - idBytes - 5: ErrUnavailable, 100 - idBytes - 4: ErrInvalid} {
		if _, err := exact.Put(ctx, k, make([]byte, size)); !errors.Is(err, want) {
			t.Errorf("a value of %d bytes gave %v, want %v", size, err, want)
		}
	}
}

// The deadline of the caller counts, and a canceled call that may have been sent
// is uncertain.
func TestCallerContext(t *testing.T) {
	s, addr := startFake(t, 1)
	c := connect(t, nil, addr)
	must(t, func() error { _, err := c.Put(ctx, k, v); return err }())
	s.Script(fake.Rule{Method: fake.Put, Delay: 20 * time.Second})
	ctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := c.Put(ctx, k, v); !errors.Is(err, ErrUncertain) || !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("got %v", err)
	}
	if d := time.Since(start); d > 10*time.Second {
		t.Errorf("returned after %s", d)
	}
	if _, err := c.Put(ctx, k, v); !errors.Is(err, ErrUnavailable) {
		t.Errorf("a call that never started gave %v", err)
	}
}

func TestConcurrentWritesUseSeparateSessions(t *testing.T) {
	s, addr := startFake(t, 1)
	s.Script(fake.Rule{Method: fake.Put, Action: fake.LoseReply, Count: 20})
	c := connect(t, nil, addr)
	const writers, each = 8, 50
	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			for i := range each {
				if r, err := c.Put(ctx, fmt.Appendf(nil, "%d/%d", w, i), v); err != nil || r.Existed {
					t.Errorf("%d/%d: %v, %v", w, i, r, err)
				}
			}
		})
	}
	wg.Wait()
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.idle) > writers {
		t.Errorf("%d writers left %d sessions", writers, len(c.idle))
	}
}

func TestCloseAndBadOptions(t *testing.T) {
	_, addr := startFake(t, 1)
	c := connect(t, nil, addr)
	must(t, c.Close())
	if _, err := c.Put(ctx, k, v); !errors.Is(err, ErrClosed) {
		t.Errorf("got %v", err)
	}
	if _, err := c.Get(ctx, k, Linearizable); !errors.Is(err, ErrClosed) {
		t.Errorf("got %v", err)
	}
	for _, o := range []Options{{}, {Endpoints: []string{addr, "nonsense"}}, {Endpoints: []string{addr}, Timeout: -1}, {Endpoints: []string{addr}, MaxBatchOps: -1}} {
		if _, err := New(o); !errors.Is(err, ErrInvalid) {
			t.Errorf("%+v gave %v", o, err)
		}
	}
	if _, err := c.Get(ctx, k, 9); !errors.Is(err, ErrInvalid) {
		t.Errorf("got %v", err)
	}
	if _, err := c.Batch(ctx, []Op{{Key: k, Value: v, Delete: true}}); !errors.Is(err, ErrInvalid) {
		t.Errorf("got %v", err)
	}
}

// No exported declaration may mention a type of internal/pb.
func TestAPIHidesProtobuf(t *testing.T) {
	for _, file := range []string{"client.go", "kv.go"} {
		f, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
		must(t, err)
		uses := func(n ast.Node) (found bool) {
			ast.Inspect(n, func(n ast.Node) bool {
				s, ok := n.(*ast.SelectorExpr)
				if ok {
					id, ok := s.X.(*ast.Ident)
					found = found || ok && strings.HasPrefix(id.Name, "pb")
				}
				return true
			})
			return found
		}
		for _, d := range f.Decls {
			switch d := d.(type) {
			case *ast.FuncDecl:
				if d.Name.IsExported() && uses(d.Type) {
					t.Errorf("%s has a protobuf type in its signature", d.Name.Name)
				}
			case *ast.GenDecl:
				for _, s := range d.Specs {
					ts, ok := s.(*ast.TypeSpec)
					if !ok || !ts.Name.IsExported() {
						continue
					}
					if st, ok := ts.Type.(*ast.StructType); ok {
						for _, field := range st.Fields.List {
							if len(field.Names) > 0 && field.Names[0].IsExported() && uses(field.Type) {
								t.Errorf("%s.%s has a protobuf type", ts.Name.Name, field.Names[0].Name)
							}
						}
					}
				}
			}
		}
	}
}
