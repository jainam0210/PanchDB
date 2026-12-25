package wal

import (
	"errors"
	"fmt"
	"path"
	"slices"

	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/vfs"
)

type frame struct {
	first  uint64
	offset int64
}

type segment struct {
	name   string
	seq    uint64
	prev   Position
	size   int64
	frames []frame
}

type logStore struct {
	disk
	opts     LogOptions
	segments []*segment
	entries  []raft.Entry
	// leftovers are segments that recovery found to be obsolete.
	leftovers []string
	prev      Position
	failed    bool
}

func (l *logStore) Close() error { l.failed = true; return nil }

func (l *logStore) Bounds() Bounds {
	last := l.prev
	if n := len(l.entries); n > 0 {
		e := l.entries[n-1]
		last = Position{e.Index, e.Term}
	}
	return Bounds{l.prev, last}
}

func (l *logStore) SizeBytes() int64 {
	var size int64
	for _, s := range l.segments {
		size += s.size
	}
	return size
}

func (l *logStore) Term(index uint64) (uint64, error) {
	if l.failed {
		return 0, ErrFailed
	}
	if index < l.prev.Index {
		return 0, ErrCompacted
	}
	if index == l.prev.Index {
		return l.prev.Term, nil
	}
	if index > l.Bounds().Last.Index {
		return 0, ErrOutOfRange
	}
	return l.entries[index-l.prev.Index-1].Term, nil
}

func (l *logStore) Entries(lo, hi uint64) ([]raft.Entry, error) {
	if l.failed {
		return nil, ErrFailed
	}
	if lo <= l.prev.Index {
		return nil, ErrCompacted
	}
	if hi < lo || hi > l.Bounds().Last.Index {
		return nil, ErrOutOfRange
	}
	end := hi - l.prev.Index
	return l.entries[lo-l.prev.Index-1 : end : end], nil
}

func (l *logStore) fail(op string, err error) error {
	l.failed = true
	return fmt.Errorf("wal %s: %w", op, err)
}

func (l *logStore) Append(es []raft.Entry) error {
	if l.failed {
		return ErrFailed
	}
	last := l.Bounds().Last
	for _, e := range es {
		if !validEntry(e) || e.Index != last.Index+1 || e.Term < last.Term || len(e.Data) > maxPayload-entrySize {
			return l.fail("append", fmt.Errorf("invalid entry at index %d", e.Index))
		}
		last = Position{e.Index, e.Term}
	}
	for len(es) > 0 {
		n, size := 0, 0
		for _, e := range es {
			if size+entrySize+len(e.Data) > maxPayload {
				break
			}
			n++
			size += entrySize + len(e.Data)
		}
		if err := l.appendFrame(es[:n]); err != nil {
			return l.fail("append", err)
		}
		es = es[n:]
	}
	return nil
}

func (l *logStore) appendFrame(es []raft.Entry) error {
	s := l.segments[len(l.segments)-1]
	// The previous frame was synced and closed before this call. A single
	// frame can exceed the rotation target, but never the format limit.
	if len(s.frames) > 0 && s.size+frameBytes(es) > l.opts.SegmentBytes {
		var err error
		if s, err = l.createSegment(l.opts.Dir, s.seq+1, l.Bounds().Last); err != nil {
			return err
		}
		l.segments = append(l.segments, s)
	}
	b := encodeFrame(es, place{s.seq, s.size})
	f, err := l.fs.OpenAppend(s.name)
	if err != nil {
		return err
	}
	if err = errors.Join(l.writeSync(f, b), f.Close()); err != nil {
		return err
	}
	s.frames = append(s.frames, frame{es[0].Index, s.size})
	s.size += int64(len(b))
	l.entries = append(l.entries, es...)
	return nil
}

func segmentName(seq uint64, prev Position) string {
	return fmt.Sprintf("%020d-%020d.seg", seq, prev.Index+1)
}

// createSegment makes an empty segment. Its header and its name are durable when
// it returns.
func (d disk) createSegment(dir string, seq uint64, prev Position) (*segment, error) {
	if seq == 0 {
		return nil, errors.New("segment sequence exhausted")
	}
	s := &segment{name: path.Join(dir, segmentName(seq, prev)), seq: seq, prev: prev, size: segmentSize}
	f, err := d.fs.Create(s.name)
	if err != nil {
		return nil, err
	}
	if err = errors.Join(d.writeSync(f, segmentHeader(seq, prev)), f.Close()); err != nil {
		return nil, err
	}
	return s, d.syncDir(dir)
}

func (d disk) writeSync(f vfs.File, b []byte) error {
	if _, err := f.Write(b); err != nil {
		return err
	}
	return d.sync(f)
}

func (l *logStore) Reset(pos Position) error {
	if l.failed {
		return ErrFailed
	}
	// The new segment comes first, so that there is always one. From then on the
	// old ones are leftovers to recovery, in whatever number they survive.
	s, err := l.createSegment(l.opts.Dir, l.segments[len(l.segments)-1].seq+1, pos)
	if err != nil {
		return l.fail("reset", err)
	}
	for _, old := range slices.Backward(l.segments) {
		if err := l.remove(old.name); err != nil {
			return l.fail("reset", err)
		}
	}
	l.segments = []*segment{s}
	l.entries = nil
	l.prev = pos
	return nil
}

func (l *logStore) CompactTo(index uint64) error {
	if l.failed {
		return ErrFailed
	}
	// A later install in the same batch can have advanced prev past index.
	start := l.prev.Index
	for len(l.segments) > 1 && l.segments[1].prev.Index <= index {
		if err := l.remove(l.segments[0].name); err != nil {
			return l.fail("compact", err)
		}
		l.segments[0] = nil
		l.segments = l.segments[1:]
		l.prev = l.segments[0].prev
	}
	if drop := l.prev.Index - start; drop > 0 {
		// An old view may still belong to the applier. Copy entry headers
		// once so the log itself no longer pins the compacted frames.
		l.entries = slices.Clone(l.entries[drop:])
	}
	return nil
}

func (l *logStore) TruncateFrom(index uint64) error {
	if l.failed {
		return ErrFailed
	}
	if index <= l.prev.Index {
		return l.fail("truncate", ErrCompacted)
	}
	if index > l.Bounds().Last.Index {
		return l.fail("truncate", ErrOutOfRange)
	}
	last := l.Bounds().Last.Index
	for i, s := range slices.Backward(l.segments) {
		if last < index {
			break
		}
		if i > 0 && s.prev.Index >= index-1 {
			last = s.prev.Index
			if err := l.remove(s.name); err != nil {
				return l.fail("truncate", err)
			}
			l.segments = l.segments[:i]
			continue
		}
		if err := l.cut(s, index); err != nil {
			return l.fail("truncate", err)
		}
		break
	}
	// Entries handed to an applier may still reference the original array.
	end := index - l.prev.Index - 1
	l.entries = slices.Clone(l.entries[:end])
	return nil
}

func (l *logStore) cut(s *segment, index uint64) error {
	i := len(s.frames) - 1
	for s.frames[i].first > index {
		i--
	}
	boundary := s.frames[i]
	if boundary.first == index {
		if err := l.truncate(s.name, boundary.offset); err != nil {
			return err
		}
		s.frames = s.frames[:i]
		s.size = boundary.offset
		return nil
	}
	retained := l.entries[boundary.first-l.prev.Index-1 : index-l.prev.Index-1]
	tail := encodeFrame(retained, place{s.seq, boundary.offset})
	// Never tear the retained prefix by changing a frame header in place.
	// Rebuild under a temporary name with a sync between every frame.
	err := l.replace(s.name, func(f vfs.File) error {
		if err := l.writeSync(f, segmentHeader(s.seq, s.prev)); err != nil {
			return err
		}
		for j, fr := range s.frames[:i] {
			es := l.entries[fr.first-l.prev.Index-1 : s.frames[j+1].first-l.prev.Index-1]
			if err := l.writeSync(f, encodeFrame(es, place{s.seq, fr.offset})); err != nil {
				return err
			}
		}
		_, err := f.Write(tail)
		return err
	})
	if err != nil {
		return err
	}
	s.frames = s.frames[:i+1]
	s.size = boundary.offset + int64(len(tail))
	return nil
}

func (l *logStore) truncate(name string, size int64) error {
	f, err := l.fs.OpenAppend(name)
	if err != nil {
		return err
	}
	err = f.Truncate(size)
	if err == nil {
		err = l.sync(f)
	}
	return errors.Join(err, f.Close())
}
