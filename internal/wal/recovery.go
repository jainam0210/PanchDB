package wal

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"

	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/vfs"
)

type tornTail struct {
	name         string
	offset, size int64
}

func recoverLog(fs vfs.FS, o LogOptions) (Log, Recovery, error) {
	if o.SegmentBytes == 0 {
		o.SegmentBytes = 16 << 20
	}
	l := &logStore{disk: disk{fs, o.Sync}, opts: o}
	var r Recovery
	names, err := fs.List(o.Dir)
	if err != nil {
		return nil, r, err
	}
	var files, temps []string
	for _, name := range names {
		full := path.Join(o.Dir, name)
		switch {
		case strings.HasSuffix(name, ".tmp"):
			temps = append(temps, full)
		case strings.HasSuffix(name, ".seg"):
			files = append(files, full)
		default:
			return nil, r, fmt.Errorf("%w: unexpected log file %s", ErrCorrupt, name)
		}
	}
	if len(files) == 0 {
		return nil, r, fmt.Errorf("%w: the log has no segment, but this node had one from its first start", ErrCorrupt)
	}
	var torn *tornTail
	for i, name := range files {
		f, err := fs.Open(name)
		if err != nil {
			return nil, r, err
		}
		torn, err = l.scan(f, name, i == len(files)-1)
		if err = errors.Join(err, f.Close()); err != nil {
			return nil, r, fmt.Errorf("scan %s: %w", name, err)
		}
	}
	if l.prev.Index > o.Snapshot.Index {
		return nil, r, fmt.Errorf("%w: gap after snapshot", ErrCorrupt)
	}
	// Terms never decrease along the log, so the last one is the highest.
	if last := l.Bounds().Last; last.Term > o.Term {
		return nil, r, fmt.Errorf("%w: entry %d of term %d, but the current term is %d", ErrCorrupt, last.Index, last.Term, o.Term)
	}
	term, err := l.Term(o.Snapshot.Index)
	r.Discarded = err != nil || term != o.Snapshot.Term

	// All checks are done. Only now may anything change.
	for _, name := range append(temps, l.leftovers...) {
		if err = l.remove(name); err != nil {
			return nil, r, err
		}
	}
	r.Leftovers = len(l.leftovers)
	l.leftovers = nil
	if torn != nil {
		r.TornBytes = torn.size - torn.offset
		r.TornFile = path.Join(o.QuarantineDir, fmt.Sprintf("%s-%d.torn", path.Base(torn.name), torn.offset))
		if err = l.quarantine(*torn, r.TornFile); err != nil {
			return nil, r, fmt.Errorf("quarantine: %w", err)
		}
	}
	if r.Discarded {
		err = l.Reset(o.Snapshot)
	} else if torn != nil && torn.offset > 0 || o.Sync != SyncNever {
		err = l.renew(l.segments[len(l.segments)-1])
	}
	if err != nil {
		return nil, r, err
	}
	r.Segments = len(l.segments)
	r.Entries = len(l.entries)
	return l, r, nil
}

// renew replaces the last segment by a new file with its accepted content. The
// last sync of the old file, or of its name, may have failed in the process
// before. Its content is then readable but not durable, and another sync would
// report success without writing it. Earlier segments cannot be in this state:
// nothing is written after a failed sync.
func (l *logStore) renew(s *segment) error {
	err := l.replace(s.name, func(dst vfs.File) error { return l.copy(dst, s.name, 0, s.size) })
	if err != nil {
		return fmt.Errorf("renew the last segment: %w", err)
	}
	return nil
}

func (l *logStore) copy(dst vfs.File, name string, from, to int64) error {
	src, err := l.fs.Open(name)
	if err != nil {
		return err
	}
	n, err := io.Copy(dst, io.NewSectionReader(src, from, to-from))
	if err == nil && n != to-from {
		err = io.ErrUnexpectedEOF
	}
	return errors.Join(err, src.Close())
}

func (l *logStore) scan(f vfs.File, name string, last bool) (*tornTail, error) {
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	var named, first uint64
	if _, err = fmt.Sscanf(path.Base(name), "%d-%d.seg", &named, &first); err != nil || named == 0 || first == 0 ||
		path.Base(name) != segmentName(named, Position{Index: first - 1}) {
		return nil, fmt.Errorf("%w: segment name", ErrCorrupt)
	}
	var hdr [segmentSize]byte
	if size >= segmentSize {
		if _, err = f.ReadAt(hdr[:], 0); err != nil {
			return nil, err
		}
	}
	seq, prev, err := decodeSegment(hdr[:])
	if errors.Is(err, ErrVersion) {
		return nil, err
	}
	if err != nil {
		// The first segment of a node was synced before the node was used.
		return invalidTail(f, name, place{named, 0}, size, last && len(l.segments) > 0)
	}
	if seq != named || prev.Index != first-1 {
		return nil, fmt.Errorf("%w: segment name or sequence", ErrCorrupt)
	}
	n := len(l.segments)
	if n > 0 && (l.segments[n-1].seq+1 != seq || l.Bounds().Last != prev || len(l.segments[n-1].frames) == 0) {
		// The log may start here if the snapshot covers everything before. Then
		// the earlier segments are what a reset or a compaction had still to
		// remove, or had removed without making it durable.
		if prev.Index > l.opts.Snapshot.Index {
			return nil, fmt.Errorf("%w: discontinuous segment", ErrCorrupt)
		}
		for _, s := range l.segments {
			l.leftovers = append(l.leftovers, s.name)
		}
		l.segments, l.entries, n = nil, nil, 0
	}
	if n == 0 {
		if prev.Index == 0 && prev.Term != 0 {
			return nil, ErrCorrupt
		}
		l.prev = prev
	}
	s := &segment{name: name, seq: seq, prev: prev, size: segmentSize}
	l.segments = append(l.segments, s)
	for s.size < size {
		at := place{seq, s.size}
		es, used, err := readFrame(f, at, size)
		if errors.Is(err, ErrCorrupt) {
			return invalidTail(f, name, at, size, last)
		}
		if err != nil {
			return nil, err
		}
		p := l.Bounds().Last
		if es[0].Index != p.Index+1 || es[0].Term < p.Term {
			return nil, fmt.Errorf("%w: discontinuous frame at %d", ErrCorrupt, s.size)
		}
		s.frames = append(s.frames, frame{es[0].Index, s.size})
		s.size += used
		l.entries = append(l.entries, es...)
	}
	return nil, nil
}

func readFrame(f vfs.File, at place, size int64) ([]raft.Entry, int64, error) {
	if size-at.offset < frameSize {
		return nil, 0, ErrCorrupt
	}
	var h [frameSize]byte
	if _, err := f.ReadAt(h[:], at.offset); err != nil {
		return nil, 0, err
	}
	n, err := payloadSize(h[:], at)
	if err != nil || int64(n) > size-at.offset-frameSize {
		return nil, 0, ErrCorrupt
	}
	b := make([]byte, n)
	if _, err = f.ReadAt(b, at.offset+frameSize); err != nil {
		return nil, 0, err
	}
	es, err := decodeFrame(h[:], b, at)
	return es, int64(frameSize + n), err
}

// invalidTail decides about the bytes from a damaged header or frame on. They
// are a torn write only if this is the last segment and no valid frame follows.
func invalidTail(f vfs.File, name string, at place, size int64, last bool) (*tornTail, error) {
	if !last {
		return nil, fmt.Errorf("%w: damaged segment at %d", ErrCorrupt, at.offset)
	}
	// Never trust a damaged length: a frame can start at any offset. The windows
	// overlap, so that each header is complete in one of them. Only a header that
	// is valid at its offset costs another read. A copy of a frame within a value
	// is not, so the work stays linear whatever clients have stored.
	start := at.offset
	if start != 0 {
		start++
	}
	var buf [32 << 10]byte
	for start <= size-frameSize {
		n := min(int64(len(buf)), size-start)
		if _, err := f.ReadAt(buf[:n], start); err != nil {
			return nil, err
		}
		starts := buf[:n-frameSize+int64(len(frameMagic))]
		for i := 0; ; i++ {
			next := bytes.Index(starts[i:], []byte(frameMagic))
			if next < 0 {
				break
			}
			i += next
			pos := place{at.segment, start + int64(i)}
			if _, err := payloadSize(buf[i:i+frameSize], pos); err != nil {
				continue
			}
			_, _, err := readFrame(f, pos, size)
			if err == nil {
				return nil, fmt.Errorf("%w: valid frame at %d after damage", ErrCorrupt, pos.offset)
			}
			if !errors.Is(err, ErrCorrupt) {
				return nil, err
			}
		}
		start += n - frameSize + 1
	}
	return &tornTail{name, at.offset, size}, nil
}

// quarantine copies the torn bytes. An unfinished segment is then removed. A torn
// frame disappears when the segment is renewed.
func (l *logStore) quarantine(t tornTail, target string) error {
	if err := l.clearTemp(target + ".tmp"); err != nil {
		return err
	}
	err := l.replace(target, func(dst vfs.File) error { return l.copy(dst, t.name, t.offset, t.size) })
	if err != nil || t.offset > 0 {
		return err
	}
	return l.remove(t.name)
}

// createLog makes the first segment of a new node.
func createLog(fs vfs.FS, dir string, mode SyncMode) error {
	_, err := disk{fs, mode}.createSegment(dir, 1, Position{})
	return err
}

func isFirstSegment(fs vfs.FS, name string) (bool, error) {
	if path.Base(name) != segmentName(1, Position{}) {
		return false, nil
	}
	f, err := fs.Open(name)
	if err != nil {
		return false, err
	}
	size, err := f.Size()
	return size <= segmentSize, errors.Join(err, f.Close())
}
