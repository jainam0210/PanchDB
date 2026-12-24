package wal

import (
	"encoding/binary"
	"hash/crc32"

	"github.com/jainam0210/PanchDB/internal/raft"
)

const (
	metaMagic    = "PMT1"
	segmentMagic = "PSEG"
	frameMagic   = "PFR1"
	version      = 1
	metaSize     = 4 + 8 + 8 + 4
	segmentSize  = 4 + 4 + 8 + 8 + 8 + 4
	frameSize    = 4 + 4 + 8 + 4 + 4 + 4
	entrySize    = 4 + 8 + 8 + 1
	maxPayload   = 16 << 20
)

var (
	le       = binary.LittleEndian
	crcTable = crc32.MakeTable(crc32.Castagnoli)
)

func checksum(b []byte) uint32 { return crc32.Checksum(b, crcTable) }

func checked(b []byte, magic string, size int) bool {
	return len(b) == size && string(b[:4]) == magic && checksum(b[:size-4]) == le.Uint32(b[size-4:])
}

func encodeMeta(m raft.Meta) []byte {
	b := le.AppendUint64([]byte(metaMagic), m.Term)
	b = le.AppendUint64(b, uint64(m.VotedFor))
	return le.AppendUint32(b, checksum(b))
}

func decodeMeta(b []byte) (raft.Meta, error) {
	if !checked(b, metaMagic, metaSize) {
		return raft.Meta{}, ErrCorrupt
	}
	return raft.Meta{Term: le.Uint64(b[4:]), VotedFor: raft.NodeID(le.Uint64(b[12:]))}, nil
}

func segmentHeader(seq uint64, prev Position) []byte {
	b := le.AppendUint32([]byte(segmentMagic), version)
	b = le.AppendUint64(b, seq)
	b = le.AppendUint64(b, prev.Index)
	b = le.AppendUint64(b, prev.Term)
	return le.AppendUint32(b, checksum(b))
}

func decodeSegment(b []byte) (uint64, Position, error) {
	if !checked(b, segmentMagic, segmentSize) || le.Uint32(b[4:]) != version {
		return 0, Position{}, ErrCorrupt
	}
	return le.Uint64(b[8:]), Position{le.Uint64(b[16:]), le.Uint64(b[24:])}, nil
}

func encodeFrame(es []raft.Entry) []byte {
	size := frameSize
	for _, e := range es {
		size += entrySize + len(e.Data)
	}
	b := make([]byte, frameSize, size)
	for _, e := range es {
		b = le.AppendUint32(b, uint32(entrySize-4+len(e.Data)))
		b = le.AppendUint64(b, e.Index)
		b = le.AppendUint64(b, e.Term)
		b = append(b, byte(e.Type))
		b = append(b, e.Data...)
	}
	copy(b, frameMagic)
	le.PutUint32(b[4:], uint32(size-frameSize))
	le.PutUint64(b[8:], es[0].Index)
	le.PutUint32(b[16:], uint32(len(es)))
	le.PutUint32(b[20:], checksum(b[frameSize:]))
	le.PutUint32(b[24:], checksum(b[:24]))
	return b
}

func payloadSize(h []byte) (int, error) {
	if !checked(h, frameMagic, frameSize) {
		return 0, ErrCorrupt
	}
	n, count := le.Uint32(h[4:]), le.Uint32(h[16:])
	if n > maxPayload || count == 0 || count > n/entrySize {
		return 0, ErrCorrupt
	}
	return int(n), nil
}

func validEntry(e raft.Entry) bool {
	return e.Index != 0 && (e.Type == raft.EntryCommand || (e.Type == raft.EntryNoOp && len(e.Data) == 0))
}

func decodeFrame(h, b []byte) ([]raft.Entry, error) {
	n, err := payloadSize(h)
	if err != nil || n != len(b) || checksum(b) != le.Uint32(h[20:]) {
		return nil, ErrCorrupt
	}
	count := int(le.Uint32(h[16:]))
	first := le.Uint64(h[8:])
	es := make([]raft.Entry, 0, count)
	for i := range count {
		if len(b) < entrySize {
			return nil, ErrCorrupt
		}
		length := le.Uint32(b)
		if length < entrySize-4 || length > uint32(len(b)-4) {
			return nil, ErrCorrupt
		}
		end := 4 + int(length)
		e := raft.Entry{Index: le.Uint64(b[4:]), Term: le.Uint64(b[12:]), Type: raft.EntryType(b[20]), Data: b[entrySize:end:end]}
		if !validEntry(e) || e.Index != first+uint64(i) || i > 0 && e.Term < es[i-1].Term {
			return nil, ErrCorrupt
		}
		es = append(es, e)
		b = b[end:]
	}
	if len(b) != 0 {
		return nil, ErrCorrupt
	}
	return es, nil
}
