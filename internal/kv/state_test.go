package kv

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"testing"

	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/wal"
)

func newSM(t testing.TB) StateMachine {
	t.Helper()
	c, err := NewCodec()
	if err != nil {
		t.Fatal(err)
	}
	m, err := NewStateMachine(c)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func apply(t testing.TB, m StateMachine, c Command) Result {
	t.Helper()
	b, err := (codec{}).Encode(c)
	if err != nil {
		t.Fatal(err)
	}
	r, err := m.Apply(raft.Entry{Index: m.Applied().Index + 1, Term: 1, Type: raft.EntryCommand, Data: b})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func register(t testing.TB, m StateMachine) uint64 {
	return apply(t, m, Command{Type: CmdRegisterSession}).SessionID
}

func body(t testing.TB, img Image) []byte {
	t.Helper()
	var b bytes.Buffer
	n, err := img.WriteTo(&b)
	if err != nil || n != int64(b.Len()) {
		t.Fatal(err, n, b.Len())
	}
	return b.Bytes()
}

func put(id, seq uint64, k, v string) Command {
	return Command{Type: CmdPut, Session: id, Sequence: seq, Key: []byte(k), Value: []byte(v)}
}

func TestSessionsAndBatch(t *testing.T) {
	m := newSM(t)
	if register(t, m) != 1 {
		t.Fatal("session ID")
	}
	c := put(1, 4, "x", "value")
	if r := apply(t, m, c); r.Status != ResultOK || r.Existed {
		t.Fatal(r)
	}
	if r := apply(t, m, put(1, 4, "y", "new")); r.Status != ResultOK || r.Existed {
		t.Fatal(r)
	}
	if apply(t, m, put(1, 3, "x", "bad")).Status != ResultStaleRequest {
		t.Fatal("stale")
	}
	if apply(t, m, put(10, 5, "x", "bad")).Status != ResultSessionExpired {
		t.Fatal("unknown")
	}
	if v, ok, _ := m.Get([]byte("x")); !ok || string(v) != "value" {
		t.Fatal("uncommitted change")
	}
	del := Command{Type: CmdDelete, Session: 1, Sequence: 5, Key: []byte("y")}
	if apply(t, m, del).Existed {
		t.Fatal("missing delete")
	}
	batch := Command{Type: CmdBatch, Session: 1, Sequence: 6, Ops: []Op{
		{Delete: true, Key: []byte("x")}, {Key: []byte("x"), Value: []byte("a")}, {Key: []byte("x"), Value: []byte("bc")}}}
	r := apply(t, m, batch)
	if !slices.Equal(r.BatchExisted, []bool{true, false, true}) || m.Stats() != (Stats{Keys: 1, Sessions: 1, Bytes: 3}) {
		t.Fatal(r, m.Stats())
	}
	r.BatchExisted[0] = false
	copy := newSM(t)
	if err := copy.Restore(m.Applied(), bytes.NewReader(body(t, m.Image()))); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(apply(t, copy, batch).BatchExisted, []bool{true, false, true}) {
		t.Fatal("lost batch result")
	}
}

// Every operation of the largest batch counts, not only the first ones, and each
// reports the state that the ones before it left.
func TestLargestBatch(t *testing.T) {
	m := newSM(t)
	id := register(t, m)
	n := DefaultLimits().MaxBatchOps
	var puts, mixed []Op
	var existed []bool
	for i := range n {
		key := []byte(fmt.Sprint(i))
		puts = append(puts, Op{Key: key, Value: []byte("v")})
		// Delete each even key, and then put it again in the next operation.
		if i%2 == 0 {
			mixed = append(mixed, Op{Delete: true, Key: key})
		} else {
			mixed = append(mixed, Op{Key: mixed[i-1].Key, Value: []byte("new")})
		}
		existed = append(existed, i%2 == 0)
	}
	apply(t, m, Command{Type: CmdBatch, Session: id, Sequence: 1, Ops: puts})
	r := apply(t, m, Command{Type: CmdBatch, Session: id, Sequence: 2, Ops: mixed})
	if !slices.Equal(r.BatchExisted, existed) {
		t.Fatal("wrong results", r.BatchExisted)
	}
	apply(t, m, Command{Type: CmdBatch, Session: id, Sequence: 3, Ops: slices.DeleteFunc(mixed, func(o Op) bool { return !o.Delete })})
	if keys := m.Stats().Keys; keys != n/2 {
		t.Fatalf("%d keys are left, want %d", keys, n/2)
	}
}

// A successful CAS is retried after a restore. Its cached result must still say
// that it swapped, or the client takes its own write for somebody else's.
func TestCachedSwapSurvivesRestore(t *testing.T) {
	m := newSM(t)
	cas := Command{Type: CmdCAS, Session: register(t, m), Sequence: 1, Key: []byte("k"), ExpectAbsent: true, Value: []byte("a")}
	want := apply(t, m, cas)
	if !want.Swapped {
		t.Fatal("setup")
	}
	restored := newSM(t)
	if err := restored.Restore(m.Applied(), bytes.NewReader(body(t, m.Image()))); err != nil {
		t.Fatal(err)
	}
	if got := apply(t, restored, cas); !reflect.DeepEqual(got, want) {
		t.Fatalf("the retry gave %+v after a restore, want %+v", got, want)
	}
}

func TestCASEqualImages(t *testing.T) {
	for _, tc := range []struct {
		size  int
		state CurrentState
	}{{-1, CurrentAbsent}, {0, CurrentReturned}, {4096, CurrentReturned}, {4097, CurrentOmitted}} {
		t.Run(fmt.Sprint(tc.size), func(t *testing.T) {
			a, b := newSM(t), newSM(t)
			cas := Command{Type: CmdCAS, Session: 1, Sequence: 2, Key: []byte("x"), Expected: []byte("wrong"), Value: []byte("success")}
			var first Result
			for _, m := range []StateMachine{a, b} {
				register(t, m)
				id := register(t, m)
				register(t, m)
				if tc.size >= 0 {
					apply(t, m, put(id, 1, "x", string(bytes.Repeat([]byte("v"), tc.size))))
				}
				first = apply(t, m, cas)
				if first.Swapped || first.Current != tc.state || first.Current == CurrentReturned && len(first.CurrentValue) != tc.size {
					t.Fatal("mismatch", first.Current)
				}
				apply(t, m, put(id, 2, "x", "wrong"))
				apply(t, m, put(id, 3, "z", "abc"))
				apply(t, m, put(id, 4, "a", ""))
			}
			img := a.Image()
			before := body(t, img)
			if !bytes.Equal(before, body(t, b.Image())) {
				t.Fatal("nondeterministic images")
			}
			apply(t, a, put(1, 3, "x", "later"))
			if !bytes.Equal(before, body(t, img)) {
				t.Fatal("image mutated")
			}
			if err := a.Restore(img.Position(), bytes.NewReader(before)); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(before, body(t, a.Image())) {
				t.Fatal("restore changed encoding")
			}
			if got := apply(t, a, cas); !reflect.DeepEqual(first, got) {
				t.Fatal("lost cached mismatch")
			}
			cas.Sequence++
			if !apply(t, a, cas).Swapped {
				t.Fatal("expected success")
			}
			cas.ExpectAbsent = true
			cas.Expected = nil
			cas.Sequence++
			cas.Key = []byte("new")
			if !apply(t, a, cas).Swapped {
				t.Fatal("absent CAS")
			}
		})
	}
}

func TestSessionEviction(t *testing.T) {
	m := newSM(t)
	for range MaxSessions {
		register(t, m)
	}
	apply(t, m, put(1, 3, "x", ""))
	apply(t, m, put(2, 1, "y", ""))
	// Touch all except 1 and 2, then refresh 1 with a stale request.
	for i := uint64(3); i <= MaxSessions; i++ {
		apply(t, m, put(i, 1, "z", ""))
	}
	apply(t, m, put(1, 1, "x", ""))
	register(t, m)
	if m.Stats().Sessions != MaxSessions || apply(t, m, put(2, 2, "z", "")).Status != ResultSessionExpired {
		t.Fatal("wrong victim")
	}
}

func TestScan(t *testing.T) {
	m := newSM(t)
	register(t, m)
	for i, k := range []string{"b", "a\xff", "a\x00", "aa"} {
		apply(t, m, put(1, uint64(i+1), k, ""))
	}
	p, more, at := m.Scan([]byte("a"), nil, 2)
	if !more || at != m.Applied() || len(p) != 2 || string(p[0].Key) != "a\x00" || string(p[1].Key) != "aa" {
		t.Fatal("first page")
	}
	p, more, _ = m.Scan([]byte("a"), p[1].Key, 0)
	if more || len(p) != 1 || string(p[0].Key) != "a\xff" {
		t.Fatal("last page")
	}
	for i, k := range []string{"c1", "c2", "c3"} {
		c := put(1, uint64(i+5), k, "")
		c.Value = make([]byte, MaxScanBytes/2)
		if i == 0 {
			c.Value = make([]byte, MaxScanBytes+1)
		}
		apply(t, m, c)
	}
	for _, after := range []string{"", "c1"} {
		p, more, _ = m.Scan([]byte("c"), []byte(after), 3)
		if !more || len(p) != 1 {
			t.Fatal("scan byte cap or progress")
		}
	}
	for i := range MaxScanLimit + 1 {
		apply(t, m, put(1, uint64(8+i), fmt.Sprintf("d%d", i), ""))
	}
	for _, limit := range []int{0, MaxScanLimit + 1} {
		p, more, _ = m.Scan([]byte("d"), nil, limit)
		if !more || limit == 0 && len(p) != DefaultScanLimit || limit != 0 && len(p) != MaxScanLimit {
			t.Fatal("scan limit", len(p))
		}
	}
}

func TestBadInputAtomic(t *testing.T) {
	m := newSM(t)
	if r, err := m.Apply(raft.Entry{Index: 1, Term: 1, Type: raft.EntryNoOp}); err != nil || r.Status != ResultOK {
		t.Fatal(r, err)
	}
	apply(t, m, Command{Type: CmdBarrier})
	register(t, m)
	apply(t, m, put(3, 1, "x", "a"))
	for _, e := range []raft.Entry{{Index: 6, Term: 1, Type: raft.EntryNoOp}, {Index: 5, Term: 1, Type: raft.EntryCommand, Data: []byte{1}}, {Index: 5, Term: 1, Type: 99}} {
		if _, err := m.Apply(e); err == nil || m.Applied().Index != 4 {
			t.Fatal("invalid entry accepted")
		}
	}
	img := m.Image()
	b := body(t, img)
	for i := 0; i <= len(b); i++ {
		invalid := b[:i]
		if i == len(b) {
			invalid = append(bytes.Clone(b), 0)
		}
		if err := m.Restore(wal.Position{Index: 5, Term: 1}, bytes.NewReader(invalid)); err == nil || m.Applied() != img.Position() || !bytes.Equal(b, body(t, m.Image())) {
			t.Fatal("partial restore", i)
		}
	}
	for _, off := range []int{4, 16 + 36, 16 + 40, len(b) - 10, len(b) - 6} {
		bad := bytes.Clone(b)
		le.PutUint32(bad[off:], ^uint32(0))
		if err := m.Restore(img.Position(), bytes.NewReader(bad)); err == nil {
			t.Fatal("oversize", off)
		}
	}
}

func TestConcurrentBatchAndImage(t *testing.T) {
	m := newSM(t)
	register(t, m)
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 200 {
			p, _, _ := m.Scan(nil, nil, 10)
			if len(p) != 0 && (len(p) != 2 || !bytes.Equal(p[0].Value, p[1].Value)) {
				t.Error("partial batch")
				return
			}
			var b bytes.Buffer
			if _, err := m.Image().WriteTo(&b); err != nil {
				t.Error(err)
				return
			}
		}
	})
	for i := range 200 {
		v := []byte{byte(i)}
		apply(t, m, Command{Type: CmdBatch, Session: 1, Sequence: uint64(i + 1), Ops: []Op{{Key: []byte("a"), Value: v}, {Key: []byte("b"), Value: v}}})
	}
	wg.Wait()
}

func TestBadCommand(t *testing.T) {
	for _, c := range []Command{{Type: 99}, {Type: CmdPut}, {Type: CmdBarrier, Session: 1}, {Type: CmdDelete, Session: 1, Sequence: 1, Key: []byte("k"), Value: []byte("v")}, {Type: CmdBatch, Session: 1, Sequence: 1, Ops: []Op{{Delete: true, Key: []byte("k"), Value: []byte("v")}}}} {
		if _, err := (codec{}).Encode(c); !errors.Is(err, ErrInvalid) {
			t.Fatal("malformed command")
		}
	}
	for _, c := range []Command{put(1, 1, "k", "v"), {Type: CmdBatch, Session: 1, Sequence: 1, Ops: []Op{{Key: []byte("k")}}}} {
		b, _ := (codec{}).Encode(c)
		if _, err := (codec{}).Decode(append(b, 0)); err == nil {
			t.Fatal("trailing byte")
		}
		le.PutUint32(b[18:], ^uint32(0))
		if _, err := (codec{}).Decode(b); err == nil {
			t.Fatal("oversize")
		}
	}
}

func FuzzCommand(f *testing.F) {
	for _, c := range []Command{{Type: CmdBarrier}, {Type: CmdRegisterSession}, put(1, 2, "k", "v"), {Type: CmdDelete, Session: 1, Sequence: 1, Key: []byte("k")}, {Type: CmdCAS, Session: 1, Sequence: 3, Key: []byte("x"), Expected: []byte("a")}, {Type: CmdBatch, Session: 1, Sequence: 4, Ops: []Op{{Key: []byte("k")}}}} {
		b, err := (codec{}).Encode(c)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		c, err := (codec{}).Decode(b)
		if err != nil {
			return
		}
		got, err := (codec{}).Encode(c)
		if err != nil || !bytes.Equal(b, got) {
			t.Fatal("command round trip")
		}
	})
}

func FuzzImage(f *testing.F) {
	m := newSM(f)
	register(f, m)
	apply(f, m, put(1, 2, "key", "value"))
	f.Add(body(f, m.Image()))
	f.Fuzz(func(t *testing.T, b []byte) {
		s, err := readImage(wal.Position{Index: 10, Term: 1}, bytes.NewReader(b))
		if err == nil && !bytes.Equal(b, body(t, s)) {
			t.Fatal("image round trip")
		}
	})
}
