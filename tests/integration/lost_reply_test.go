package integration

import (
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jainam0210/PanchDB/pkg/client"
	"github.com/jainam0210/PanchDB/tests/testnet"
)

// proxy passes TCP connections on to target and can lose what comes back.
type proxy struct {
	target  string
	l       net.Listener
	wg      sync.WaitGroup
	mu      sync.Mutex
	links   []*proxied
	swallow atomic.Int64 // bytes lost
}

type proxied struct {
	client, server net.Conn
	lossy          atomic.Bool
}

func newProxy(t *testing.T, target string) *proxy {
	p := &proxy{target: target, l: testnet.Listen(t, "127.0.0.1:0")}
	p.wg.Go(func() {
		for {
			in, err := p.l.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", target)
			if err != nil {
				_ = in.Close()
				continue
			}
			k := &proxied{client: in, server: out}
			p.mu.Lock()
			p.links = append(p.links, k)
			p.mu.Unlock()
			p.wg.Go(func() { _, _ = io.Copy(out, in); _ = out.Close() })
			p.wg.Go(func() { p.replies(k); _ = in.Close() })
		}
	})
	t.Cleanup(func() {
		_ = p.l.Close()
		p.cut()
		p.wg.Wait()
	})
	return p
}

func (p *proxy) replies(k *proxied) {
	b := make([]byte, 32<<10)
	for {
		n, err := k.server.Read(b)
		if k.lossy.Load() {
			p.swallow.Add(int64(n))
		} else if _, err := k.client.Write(b[:n]); err != nil {
			return
		}
		if err != nil {
			return
		}
	}
}

// loseReplies loses every further reply on the present connections.
func (p *proxy) loseReplies() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, k := range p.links {
		k.lossy.Store(true)
	}
}

// cut breaks the present connections. New ones work.
func (p *proxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, k := range p.links {
		_ = k.client.Close()
		_ = k.server.Close()
	}
	p.links = nil
}

// The first attempt is applied and its reply is lost. The retry must get the
// result of the first attempt: applied a second time, it would find the key.
func TestLostReply(t *testing.T) {
	e2e(t)
	t.Parallel()
	c := newCluster(t, 3, "")
	leader := c.p[c.leader(0)]
	p := newProxy(t, leader.client)
	cl, direct := connect(t, 20*time.Second, p.l.Addr().String()), connect(t, 0, leader.client)
	if _, err := cl.Put(t.Context(), []byte("warm up"), nil); err != nil { // makes the session
		t.Fatal(err)
	}
	for _, key := range []string{"a", "b", "c"} {
		p.loseReplies()
		lost := p.swallow.Load()
		type result struct {
			client.SwapResult
			err error
		}
		done := make(chan result, 1)
		go func() {
			r, err := cl.PutIfAbsent(t.Context(), []byte(key), []byte("v"))
			done <- result{r, err}
		}()
		eventually(t, "the write to be applied and its reply to be lost", func() bool {
			r, err := direct.Get(t.Context(), []byte(key), client.Stale)
			return err == nil && r.Found && p.swallow.Load() > lost
		})
		select {
		case r := <-done:
			t.Fatalf("the client got %+v although the reply was lost", r)
		default:
		}
		p.cut()
		if r := <-done; r.err != nil || !r.Swapped {
			t.Fatalf("the retry gave %+v, %v; the first attempt had swapped", r.SwapResult, r.err)
		}
	}
}
