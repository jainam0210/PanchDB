package wal

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"

	"github.com/jainam0210/PanchDB/internal/raft"
)

const (
	metaMagic    = "PMT1"
	segmentMagic = "PSEG"
	frameMagic   = "PFR1"
	version      = 2
	metaSize     = 4 + 8 + 8 + 4
	segmentSize  = 4 + 4 + 8 + 8 + 8 + 4
	frameSize    = 4 + 4 + 8 + 4 + 4 + 4
	entrySize    = 4 + 8 + 8 + 1
	maxPayload   = 16 << 20

	// MaxEntryData is the most data that one entry can have: alone in a frame, it
	// fills the payload.
	MaxEntryData = maxPayload - entrySize
)

var (
	le       = binary.LittleEndian
	crcTable = crc32.MakeTable(crc32.Castagnoli)
)

func checksum(b []byte) uint32 { return crc32.Checksum(b, crcTable) }

func checked(b []byte, magic string, size int) bool {
	return len(b) == size && string(b[:4]) == magic && checksum(b[:size-4]) == le.Uint32(b[size-4:])
}

// place is where a frame starts. The checksum of its header covers the place, so
// that a frame is valid only there. The bytes of a frame can also be part of a
// value, and recovery must not take such a copy for a frame of the log. The place
// is not stored: the reader knows it.
type place struct {
	segment uint64
	offset  int64
}

func (p place) checksum(header []byte) uint32 {
	var b [16]byte
	le.PutUint64(b[:], p.segment)
	le.PutUint64(b[8:], uint64(p.offset))
	return crc32.Update(checksum(header), crcTable, b[:])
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
	if !checked(b, segmentMagic, segmentSize) {
		return 0, Position{}, ErrCorrupt
	}
	// The header is intact, so this is another version and not damage.
	if v := le.Uint32(b[4:]); v != version {
		return 0, Position{}, fmt.Errorf("%w: found %d, this build reads only %d", ErrVersion, v, version)
	}
	return le.Uint64(b[8:]), Position{le.Uint64(b[16:]), le.Uint64(b[24:])}, nil
}

func frameBytes(es []raft.Entry) int64 {
	size := int64(frameSize)
	for _, e := range es {
		size += entrySize + int64(len(e.Data))
	}
	return size
}

func encodeFrame(es []raft.Entry, at place) []byte {
	size := int(frameBytes(es))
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
	le.PutUint32(b[24:], at.checksum(b[:24]))
	return b
}

func payloadSize(h []byte, at place) (int, error) {
	if len(h) != frameSize || string(h[:4]) != frameMagic || at.checksum(h[:24]) != le.Uint32(h[24:]) {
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

func decodeFrame(h, b []byte, at place) ([]raft.Entry, error) {
	n, err := payloadSize(h, at)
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
