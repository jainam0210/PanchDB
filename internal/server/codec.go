package server

import (
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/encoding/proto"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/jainam0210/PanchDB/internal/pb"
)

const (
	// A request above largeBytes waits for one of maxDecoding places to be decoded.
	largeBytes  = 64 << 10
	maxDecoding = 4
)

// codec is the protobuf codec of gRPC with two bounds on memory. The receive limit
// bounds what a request takes as it arrives, and most fields decode to about their
// own size.
//
//   - A batch with too many operations is not decoded. An operation can take 2 bytes
//     in the request and a hundred times as much in memory.
//   - Few large requests are decoded at the same time. Until that is done, each of
//     them takes up to three times its size.
type codec struct {
	encoding.CodecV2
	maxOps   int
	decoding chan struct{} // one element per large request that is being decoded
}

func newCodec(maxOps int) codec {
	return codec{encoding.GetCodecV2(proto.Name), maxOps, make(chan struct{}, maxDecoding)}
}

// Unmarshal gives the handler one empty operation more than the limit in place of
// a batch that has too many. An error from here would reach the client without an
// ErrorDetail, and so as an unknown outcome. The handler refuses the batch with
// one. No part of it could ever be applied, because an empty operation is invalid.
func (c codec) Unmarshal(data mem.BufferSlice, v any) error {
	if data.Len() > largeBytes {
		c.decoding <- struct{}{} // decoding only computes, so the wait ends
		defer func() { <-c.decoding }()
	}
	q, ok := v.(*pb.BatchRequest)
	if !ok {
		return c.CodecV2.Unmarshal(data, v)
	}
	b := data.MaterializeToBuffer(mem.DefaultBufferPool())
	defer b.Free()
	if tooManyOps(b.ReadOnlyData(), c.maxOps) {
		q.Ops = make([]*pb.BatchOp, c.maxOps+1)
		return nil
	}
	return c.CodecV2.Unmarshal(mem.BufferSlice{b}, v)
}

var opsField = (*pb.BatchRequest)(nil).ProtoReflect().Descriptor().Fields().ByName("ops").Number()

// tooManyOps counts the operations of an encoded pb.BatchRequest without decoding
// them. An operation counts again each time its content is set: only the last one
// is valid, but the decoder makes all of them. A malformed message is left to the
// decoder.
func tooManyOps(b []byte, limit int) bool {
	for count := 0; len(b) > 0; {
		number, kind, n := protowire.ConsumeField(b)
		if n < 0 {
			return false
		}
		if number == opsField {
			count++
			if kind == protowire.BytesType {
				_, _, tag := protowire.ConsumeTag(b)
				op, _ := protowire.ConsumeBytes(b[tag:])
				for set := 0; len(op) > 0 && count <= limit; set++ {
					_, _, n := protowire.ConsumeField(op)
					if n < 0 {
						break
					}
					if set > 0 {
						count++
					}
					op = op[n:]
				}
			}
			if count > limit {
				return true
			}
		}
		b = b[n:]
	}
	return false
}
