package server

import (
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/jainam0210/PanchDB/internal/pb"
)

func batchOf(ops int) *pb.BatchRequest {
	q := &pb.BatchRequest{Id: &pb.WriteId{SessionId: 1, Sequence: 1}}
	for i := range ops {
		op := &pb.BatchOp{Op: &pb.BatchOp_Put{Put: &pb.BatchPut{Key: []byte("key"), Value: make([]byte, i%3)}}}
		if i%4 == 0 {
			op = &pb.BatchOp{Op: &pb.BatchOp_Delete{Delete: &pb.BatchDelete{Key: []byte("key")}}}
		}
		q.Ops = append(q.Ops, op)
	}
	return q
}

func encoded(t *testing.T, m proto.Message) []byte {
	t.Helper()
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestTooManyOps(t *testing.T) {
	const limit = 128
	op := func(content ...byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(nil, opsField, protowire.BytesType), content)
	}
	var flips []byte // one operation that is a put and a delete in turn
	for range limit {
		flips = append(flips, 0x0a, 0x00, 0x12, 0x00)
	}
	for name, x := range map[string]struct {
		in   []byte
		want bool
	}{
		"nothing":                  {nil, false},
		"the limit":                {encoded(t, batchOf(limit)), false},
		"one more":                 {encoded(t, batchOf(limit+1)), true},
		"one set again and again":  {op(flips...), true},
		"one set twice":            {op(0x0a, 0x00, 0x12, 0x00), false},
		"malformed":                {[]byte{0x12, 0xff}, false},
		"malformed operation":      {op(0x0a, 0x7f), false},
		"many of another type":     {append(encoded(t, batchOf(limit)), 0x10, 0x01), true},
		"many, malformed at last":  {append(encoded(t, batchOf(limit+1)), 0xff), true},
		"unknown fields are no op": {append(encoded(t, batchOf(limit)), 0x78, 0x01, 0x78, 0x01), false},
	} {
		if got := tooManyOps(x.in, limit); got != x.want {
			t.Errorf("%s: %v", name, got)
		}
	}
}

// A batch within the limit decodes as with the codec of gRPC, also from pieces. One
// above it arrives with more operations than allowed, and without their content.
func TestCodecDecodesOrRefuses(t *testing.T) {
	const seed = 8
	rng := rand.New(rand.NewPCG(seed, 0))
	c := newCodec(128)
	for _, ops := range []int{0, 1, 127, 128, 129, 5000} {
		want := batchOf(ops)
		var pieces mem.BufferSlice
		for b := encoded(t, want); len(b) > 0; {
			n := 1 + rng.IntN(len(b))
			pieces = append(pieces, mem.SliceBuffer(b[:n]))
			b = b[n:]
		}
		got := &pb.BatchRequest{}
		if err := c.Unmarshal(pieces, got); err != nil {
			t.Fatal(err)
		}
		if ops <= 128 {
			if !proto.Equal(got, want) {
				t.Errorf("seed %d: a batch of %d operations changed", seed, ops)
			}
			continue
		}
		if len(got.Ops) != 129 || got.Ops[0] != nil || got.Ops[128] != nil {
			t.Errorf("a batch of %d operations was decoded to %d", ops, len(got.Ops))
		}
	}
}

// Large requests wait while others are decoded, and small ones do not.
func TestFewLargeRequestsAreDecodedAtOnce(t *testing.T) {
	c := newCodec(128)
	for range maxDecoding {
		c.decoding <- struct{}{}
	}
	decode := func(size int) error {
		b := encoded(t, &pb.PutRequest{Value: make([]byte, size)})
		return c.Unmarshal(mem.BufferSlice{mem.SliceBuffer(b)}, &pb.PutRequest{})
	}
	if err := decode(1000); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	done := make(chan error, 1)
	wg.Go(func() { done <- decode(largeBytes) })
	select {
	case err := <-done:
		t.Fatalf("a large request did not wait: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	<-c.decoding
	wg.Wait()
	if err := <-done; err != nil || len(c.decoding) != maxDecoding-1 {
		t.Errorf("%v, and %d places are taken", err, len(c.decoding))
	}
}
