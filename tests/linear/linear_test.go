package linear

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jainam0210/PanchDB/internal/kv"
)

func expect(t *testing.T, r *Recorder, want Verdict) {
	t.Helper()
	if got := r.Check(0); got != want {
		t.Fatalf("got %s want %s", got, want)
	}
}
func TestHistories(t *testing.T) {
	var r Recorder
	put := r.Begin(0, Request{Kind: Put, Key: "a", Value: "one"})
	r.Begin(1, Request{Kind: Get, Key: "a"})(Reply{})
	r.Begin(2, Request{Kind: Put, Key: "b"})(Reply{})
	put(Reply{})
	if len(Model().Partition(r.History())) != 2 {
		t.Fatal("not partitioned by key")
	}
	expect(t, &r, Linearizable)
	r.Begin(1, Request{Kind: Get, Key: "a"})(Reply{})
	expect(t, &r, Illegal)
}
func TestUncertain(t *testing.T) {
	var r Recorder
	r.Begin(1, Request{Kind: Put, Key: "x", Value: "new"})(Reply{Outcome: Uncertain})
	r.Begin(2, Request{Kind: Get, Key: "x"})(Reply{Outcome: Failed})
	r.Begin(2, Request{Kind: Delete, Key: "x"})(Reply{Outcome: Failed})
	r.Begin(3, Request{Kind: Get, Key: "x"})(Reply{})
	expect(t, &r, Linearizable)
	r.Begin(3, Request{Kind: Get, Key: "x"})(Reply{Found: true, Value: "new"})
	h := r.History()
	if len(h) != 3 || h[0].Return <= h[2].Return {
		t.Fatal("lost open interval or retained failed operation")
	}
	expect(t, &r, Linearizable)
	r.Begin(3, Request{Kind: Get, Key: "x"})(Reply{})
	expect(t, &r, Illegal)
}
func TestUncertainCanBeAbsent(t *testing.T) {
	var r Recorder
	finish := r.Begin(0, Request{Kind: Put, Key: "x"})
	r.Begin(1, Request{Kind: Get, Key: "x"})(Reply{})
	if len(r.History()) != 2 {
		t.Fatal("pending write dropped")
	}
	finish(Reply{Outcome: Uncertain})
	states := step(state{}, Request{Kind: Put, Key: "x"}, Reply{Outcome: Uncertain})
	if len(states) != 2 || len(states[0].(state)) != 0 || len(states[1].(state)) != 1 {
		t.Fatal("uncertain write must allow either outcome")
	}
	expect(t, &r, Linearizable)
}
func TestCASDelete(t *testing.T) {
	var r Recorder
	r.Begin(0, Request{Kind: CAS, Key: "a"})(Reply{Current: kv.CurrentAbsent})
	r.Begin(0, Request{Kind: CAS, Key: "a", ExpectAbsent: true})(Reply{Swapped: true})
	r.Begin(0, Request{Kind: CAS, Key: "a", ExpectAbsent: true})(Reply{Current: kv.CurrentReturned})
	r.Begin(0, Request{Kind: CAS, Key: "a", Value: strings.Repeat("z", 4097)})(Reply{Swapped: true})
	r.Begin(0, Request{Kind: CAS, Key: "a"})(Reply{Current: kv.CurrentOmitted})
	r.Begin(0, Request{Kind: Delete, Key: "a"})(Reply{Existed: true})
	expect(t, &r, Linearizable)
	r.Begin(0, Request{Kind: Delete, Key: "a"})(Reply{Existed: true})
	expect(t, &r, Illegal)
}
func TestAtomicBatchAndScan(t *testing.T) {
	var r Recorder
	ops := []Mutation{{Key: "b", Value: "x"}, {Key: "a"}, {Key: "b", Value: "y"}}
	finish := r.Begin(0, Request{Kind: Batch, Ops: ops})
	ops[0].Key = "c"
	existed := []bool{false, false, true}
	finish(Reply{BatchExisted: existed})
	existed[2] = false
	r.Begin(1, Request{Kind: Scan, Limit: 1})(Reply{Pairs: []Pair{{"a", ""}}, More: true})
	r.Begin(1, Request{Kind: Scan, StartAfter: "a", Prefix: "b"})(Reply{Pairs: []Pair{{"b", "y"}}})
	if len(Model().Partition(r.History())) != 1 {
		t.Fatal("multi-key history partitioned")
	}
	expect(t, &r, Linearizable)
	r.Begin(1, Request{Kind: Scan})(Reply{Pairs: []Pair{{"a", ""}}})
	expect(t, &r, Illegal)
}
func TestPartialBatch(t *testing.T) {
	var r Recorder
	finish := r.Begin(0, Request{Kind: Batch, Ops: []Mutation{{Key: "a"}, {Key: "b"}}})
	r.Begin(1, Request{Kind: Get, Key: "a"})(Reply{Found: true})
	r.Begin(1, Request{Kind: Get, Key: "b"})(Reply{})
	finish(Reply{BatchExisted: []bool{false, false}})
	expect(t, &r, Illegal)
}
func TestTimeout(t *testing.T) {
	var r Recorder
	r.Begin(0, Request{Kind: Get, Key: "x"})(Reply{})
	model := Model()
	// Force the real checker's context deadline without timing a hard history.
	model.StepContext = func(ctx context.Context, _, _, _ any) (bool, any) { <-ctx.Done(); return false, nil }
	if got := check(model, r.History(), time.Millisecond); got != Inconclusive {
		t.Fatalf("timeout returned %s", got)
	}
}

func TestConcurrentCAS(t *testing.T) {
	var r Recorder
	a := r.Begin(0, Request{Kind: CAS, Key: "x", ExpectAbsent: true, Value: "a"})
	b := r.Begin(1, Request{Kind: CAS, Key: "x", ExpectAbsent: true, Value: "b"})
	b(Reply{Swapped: true})
	a(Reply{Swapped: true})
	expect(t, &r, Illegal)
}

func TestFailedReadsOnly(t *testing.T) {
	var r Recorder
	r.Begin(0, Request{Kind: Scan})(Reply{Outcome: Failed})
	expect(t, &r, Linearizable)
}
