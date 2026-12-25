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
	at := place{3, 100}
	f.Add(encodeFrame([]raft.Entry{{Index: 1, Term: 2, Type: raft.EntryCommand, Data: []byte("x")}}, at))
	f.Fuzz(func(t *testing.T, b []byte) {
		if len(b) < frameSize {
			return
		}
		h, p := b[:frameSize], b[frameSize:]
		if es, err := decodeFrame(h, p, at); err == nil && !bytes.Equal(encodeFrame(es, at), b) {
			t.Fatal("frame round trip")
		}
		// Also explore the payload decoder beyond both checksums.
		h = bytes.Clone(h)
		le.PutUint32(h[20:], checksum(p))
		le.PutUint32(h[24:], at.checksum(h[:24]))
		_, _ = decodeFrame(h, p, at)
	})
}

func TestOversizedFrame(t *testing.T) {
	at := place{1, segmentSize}
	for _, field := range []int{4, 16, frameSize} {
		b := encodeFrame([]raft.Entry{{Index: 1, Term: 2, Type: raft.EntryCommand}}, at)
		le.PutUint32(b[field:], ^uint32(0))
		le.PutUint32(b[20:], checksum(b[frameSize:]))
		le.PutUint32(b[24:], at.checksum(b[:24]))
		if _, err := decodeFrame(b[:frameSize], b[frameSize:], at); err == nil {
			t.Fatalf("accepted oversized field at %d", field)
		}
	}
}
