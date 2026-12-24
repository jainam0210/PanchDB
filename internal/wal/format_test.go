package wal

import (
	"bytes"
	"github.com/jainam0210/PanchDB/internal/raft"
	"testing"
)

func FuzzMeta(f *testing.F) {
	f.Add(encodeMeta(raft.Meta{Term: 4, VotedFor: 2}))
	f.Fuzz(func(t *testing.T, b []byte) {
		if m, err := decodeMeta(b); err == nil && !bytes.Equal(encodeMeta(m), b) {
			t.Fatal("meta round trip")
		}
	})
}

func FuzzSegment(f *testing.F) {
	f.Add(segmentHeader(1, Position{}))
	f.Fuzz(func(t *testing.T, b []byte) {
		if seq, p, err := decodeSegment(b); err == nil && !bytes.Equal(segmentHeader(seq, p), b) {
			t.Fatal("header round trip")
		}
	})
}

func FuzzFrame(f *testing.F) {
	f.Add(encodeFrame([]raft.Entry{{Index: 1, Term: 2, Type: raft.EntryCommand, Data: []byte("x")}}))
	f.Fuzz(func(t *testing.T, b []byte) {
		if len(b) < frameSize {
			return
		}
		h, p := b[:frameSize], b[frameSize:]
		if es, err := decodeFrame(h, p); err == nil && !bytes.Equal(encodeFrame(es), b) {
			t.Fatal("frame round trip")
		}
		// Also explore the payload decoder beyond both checksums.
		h = bytes.Clone(h)
		le.PutUint32(h[20:], checksum(p))
		le.PutUint32(h[24:], checksum(h[:24]))
		_, _ = decodeFrame(h, p)
	})
}

func TestOversizedFrame(t *testing.T) {
	for _, at := range []int{4, 16, frameSize} {
		b := encodeFrame([]raft.Entry{{Index: 1, Term: 2, Type: raft.EntryCommand}})
		le.PutUint32(b[at:], ^uint32(0))
		le.PutUint32(b[20:], checksum(b[frameSize:]))
		le.PutUint32(b[24:], checksum(b[:24]))
		if _, err := decodeFrame(b[:frameSize], b[frameSize:]); err == nil {
			t.Fatalf("accepted oversized field at %d", at)
		}
	}
}
