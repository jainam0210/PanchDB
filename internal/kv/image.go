package kv

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"

	"github.com/jainam0210/PanchDB/internal/wal"
)

type counter struct {
	w io.Writer
	n int64
}

func (c *counter) Write(b []byte) (int, error) {
	n, err := c.w.Write(b)
	c.n += int64(n)
	if err == nil && n != len(b) {
		err = io.ErrShortWrite
	}
	return n, err
}

// The body starts with version, session count and pair count. Session
// records contain the complete cached reply, including both variable fields.
func (s image) WriteTo(w io.Writer) (int64, error) {
	c := &counter{w: w}
	out := bufio.NewWriter(c)
	b := le.AppendUint32([]byte("PKV1"), uint32(len(s.sessions)))
	b = le.AppendUint64(b, uint64(len(s.values)))
	if _, err := out.Write(b); err != nil {
		return c.n, err
	}
	for _, id := range slices.Sorted(maps.Keys(s.sessions)) {
		x := s.sessions[id]
		r := x.result
		b = le.AppendUint64(b[:0], id)
		b = le.AppendUint64(b, x.sequence)
		b = le.AppendUint64(b, x.used)
		b = le.AppendUint64(b, r.SessionID)
		b = append(b, byte(r.Status), flag(r.Existed), flag(r.Swapped), byte(r.Current))
		b = blob(b, r.CurrentValue)
		b = le.AppendUint32(b, uint32(len(r.BatchExisted)))
		for _, v := range r.BatchExisted {
			b = append(b, flag(v))
		}
		if _, err := out.Write(b); err != nil {
			return c.n, err
		}
	}
	for _, k := range slices.Sorted(maps.Keys(s.values)) {
		v := s.values[k]
		b = le.AppendUint32(b[:0], uint32(len(k)))
		b = le.AppendUint32(b, uint32(len(v)))
		if _, err := out.Write(b); err != nil {
			return c.n, err
		}
		if _, err := out.WriteString(k); err != nil {
			return c.n, err
		}
		if _, err := out.Write(v); err != nil {
			return c.n, err
		}
	}
	err := out.Flush()
	return c.n, err
}

var errImage = errors.New("kv: invalid snapshot body")

// Grow only as bytes arrive. A short stream with a large length must not
// cause a large allocation, even when the length fits the format.
func readBlob(r *bufio.Reader, n uint32, limit uint32) ([]byte, error) {
	if n > limit {
		return nil, errImage
	}
	if n <= 4096 {
		b := make([]byte, n)
		_, err := io.ReadFull(r, b)
		return b, err
	}
	b, err := io.ReadAll(io.LimitReader(r, int64(n)))
	if err == nil && len(b) != int(n) {
		err = io.ErrUnexpectedEOF
	}
	return b, err
}

func readSession(in *bufio.Reader) (uint64, session, error) {
	var h [40]byte
	if _, err := io.ReadFull(in, h[:]); err != nil {
		return 0, session{}, err
	}
	id := le.Uint64(h[:])
	x := session{sequence: le.Uint64(h[8:]), used: le.Uint64(h[16:])}
	r := &x.result
	r.SessionID = le.Uint64(h[24:])
	r.Status = ResultStatus(h[32])
	r.Existed = h[33] == 1
	r.Swapped = h[34] == 1
	r.Current = CurrentState(h[35])
	if r.Status != ResultOK || h[33] > 1 || h[34] > 1 || r.Current > CurrentOmitted {
		return 0, session{}, errImage
	}
	v, err := readBlob(in, le.Uint32(h[36:]), MaxCASCurrentBytes)
	if err != nil {
		return 0, session{}, err
	}
	if r.Current == CurrentReturned {
		r.CurrentValue = v
	} else if len(v) != 0 {
		return 0, session{}, errImage
	}
	if _, err = io.ReadFull(in, h[:4]); err != nil {
		return 0, session{}, err
	}
	flags, err := readBlob(in, le.Uint32(h[:]), maxOps)
	if err != nil {
		return 0, session{}, err
	}
	if len(flags) > 0 {
		r.BatchExisted = make([]bool, len(flags))
		for i, f := range flags {
			if f > 1 {
				return 0, session{}, errImage
			}
			r.BatchExisted[i] = f == 1
		}
	}
	// Registration, put/delete, CAS and batch results are mutually exclusive.
	modes := flag(r.SessionID != 0) + flag(r.Existed) + flag(r.Swapped) +
		flag(r.Current != CurrentNone) + flag(len(flags) != 0)
	registration := x.sequence == 0
	if modes > 1 || registration && (r.SessionID != id || x.used != id) ||
		!registration && (r.SessionID != 0 || x.used <= id) {
		return 0, session{}, errImage
	}
	return id, x, nil
}

func readImage(pos wal.Position, r io.Reader) (image, error) {
	in := bufio.NewReader(r)
	var h [16]byte
	if _, err := io.ReadFull(in, h[:]); err != nil {
		return image{}, err
	}
	count, pairs := le.Uint32(h[4:]), le.Uint64(h[8:])
	if string(h[:4]) != "PKV1" || count > MaxSessions || uint64(count) > pos.Index {
		return image{}, errImage
	}
	s := emptyImage(pos)
	var prev uint64
	used := make(map[uint64]bool)
	for range count {
		id, x, err := readSession(in)
		if err != nil {
			return image{}, err
		}
		if id <= prev || x.used > pos.Index || used[x.used] || used[id] {
			return image{}, errImage
		}
		s.sessions[id] = x
		prev = id
		used[x.used] = true
	}
	var last string
	for range pairs {
		if _, err := io.ReadFull(in, h[:8]); err != nil {
			return image{}, err
		}
		key, err := readBlob(in, le.Uint32(h[:]), maxCommand)
		if err != nil {
			return image{}, err
		}
		k := string(key)
		if k <= last {
			return image{}, errImage
		}
		v, err := readBlob(in, le.Uint32(h[4:]), maxCommand-uint32(len(key)))
		if err != nil {
			return image{}, err
		}
		s.values[k] = v
		s.size += int64(len(k) + len(v))
		last = k
	}
	// Demand EOF so the snapshot store checks its whole-file checksum.
	if _, err := in.ReadByte(); err != io.EOF {
		if err != nil {
			return image{}, err
		}
		return image{}, errImage
	}
	return s, nil
}

func (m *machine) Restore(pos wal.Position, r io.Reader) error {
	s, err := readImage(pos, r)
	if err != nil {
		return fmt.Errorf("restore index %d: %w", pos.Index, err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = s
	return nil
}
