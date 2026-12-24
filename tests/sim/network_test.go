package sim

import (
	"slices"
	"testing"

	"github.com/jainam0210/PanchDB/internal/node"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/vfs"
)

// Echo only delivered requests. Record both sides of the network at the
// process boundary, independently of the queue and its trace.
type delivery struct {
	at    int
	to    id
	event raft.Event
}

func network(t *testing.T) (*cluster, *[]delivery) {
	t.Helper()
	var got []delivery
	var c *cluster
	c = newCluster(42, 3, scripted(func(s *script, _ vfs.CrashFS) {
		s.handle = func(events ...raft.Event) (out node.Output, _ []node.Applied, _ error) {
			for _, ev := range events {
				if _, ok := ev.(raft.Tick); ok {
					continue
				}
				got = append(got, delivery{c.now, s.v.ID, ev})
				if r, ok := ev.(raft.Recv); ok && r.Msg.IsRequest() {
					out.Send = append(out.Send, raft.Send{To: r.From, Call: r.Call, Msg: raft.VoteResponse{Seq: r.Msg.Sequence()}})
				}
			}
			return
		}
	}))
	track(t, c)
	require(t, c.until(0, nil))
	return c, &got
}
func TestRequestTimeouts(t *testing.T) {
	for _, loss := range []string{"drop", "partition at send", "partition in flight", "crashed peer", "lost reply", "late reply"} {
		t.Run(loss, func(t *testing.T) {
			c, got := network(t)
			c.route = func(_, _ id, msg raft.Message) []int {
				if msg.IsRequest() {
					if loss == "drop" {
						return nil
					}
					return []int{5}
				}
				if loss == "lost reply" {
					return nil
				}
				return []int{90}
			}
			if loss == "partition at send" {
				c.isolate(1, true)
			}
			require(t, c.send(c.node(1), raft.Send{To: 2, Msg: raft.VoteRequest{Seq: 37}}))
			c.after(3, "fault", func() error {
				switch loss {
				case "partition in flight":
					c.isolate(2, false)
				case "crashed peer":
					c.stop(c.node(2))
				}
				return nil
			})
			require(t, c.until(110, nil))
			var sender []delivery
			for _, d := range *got {
				if d.to == 1 {
					sender = append(sender, d)
				}
			}
			want := []delivery{{80, 1, raft.SendFailed{To: 2, Seq: 37}}}
			if loss == "late reply" {
				want = append(want, delivery{95, 1, raft.Recv{From: 2, Msg: raft.VoteResponse{Seq: 37}}})
			}
			if !slices.Equal(sender, want) {
				t.Fatalf("sender got %v want %v", sender, want)
			}
		})
	}
}
func TestDuplicateCallsAndReorderedReplies(t *testing.T) {
	c, got := network(t)
	c.route = func(_, _ id, msg raft.Message) []int {
		if msg.IsRequest() {
			if msg.Sequence() == 1 {
				return []int{1, 2}
			}
			return []int{3}
		}
		if msg.Sequence() == 2 {
			return []int{2, 4}
		}
		return []int{12}
	}
	for _, seq := range []uint64{1, 2} {
		require(t, c.send(c.node(1), raft.Send{To: 2, Msg: raft.VoteRequest{Seq: seq}}))
	}
	require(t, c.until(100, nil))
	tokens := map[uint64]bool{}
	var requests, replies []uint64
	for _, d := range *got {
		r, ok := d.event.(raft.Recv)
		if !ok {
			t.Fatalf("unexpected event %T", d.event)
		}
		if r.Msg.IsRequest() {
			if r.Call == 0 || tokens[r.Call] || d.to != 2 {
				t.Fatalf("bad request token %d", r.Call)
			}
			tokens[r.Call] = true
			requests = append(requests, r.Msg.Sequence())
		} else {
			if r.Call != 0 || d.to != 1 {
				t.Fatalf("bad reply token %d", r.Call)
			}
			replies = append(replies, r.Msg.Sequence())
		}
	}
	if !slices.Equal(requests, []uint64{1, 1, 2}) || !slices.Equal(replies, []uint64{2, 2, 1, 1}) {
		t.Fatalf("requests %v replies %v", requests, replies)
	}
}

// The request has already acquired a local Call and entered the receiver.
// Its crash discards that Call but must not cancel the sender's deadline.
func TestCrashAfterRecvBeforeReply(t *testing.T) {
	c, got := network(t)
	receiver := c.node(2)
	receiver.fault = func(op vfs.Op) vfs.Fault {
		if op.Kind == vfs.OpSyncDir {
			return vfs.FaultCrashDuring
		}
		return vfs.FaultNone
	}
	var received raft.Recv
	receiver.live.(*script).handle = func(events ...raft.Event) (node.Output, []node.Applied, error) {
		received = events[0].(raft.Recv)
		return node.Output{}, nil, receiver.fs.SyncDir(".")
	}
	c.route = func(_, _ id, _ raft.Message) []int { return []int{5} }
	require(t, c.send(c.node(1), raft.Send{To: 2, Msg: raft.VoteRequest{Seq: 38, Term: 1}}))
	require(t, c.until(5, nil))
	if received.Call == 0 || received.From != 1 || received.Msg.Sequence() != 38 || receiver.live != nil || len(c.calls) != 0 {
		t.Fatal("expected a delivered request and a crashed receiver with no outstanding Call")
	}
	receiver.fault = nil
	act(t, c, "reboot before deadline", func() error { return c.start(receiver, false) })
	require(t, c.until(79, nil))
	if len(*got) != 0 {
		t.Fatal("early timeout or unexpected reply")
	}
	require(t, c.until(170, nil))
	want := []delivery{{80, 1, raft.SendFailed{To: 2, Seq: 38}}}
	if !slices.Equal(*got, want) {
		t.Fatalf("got %v, want %v", *got, want)
	}
}
