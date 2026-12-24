package kv

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/wal"
)

type session struct {
	sequence, used uint64
	result         Result
}

type image struct {
	pos      wal.Position
	values   map[string][]byte
	sessions map[uint64]session
	size     int64
}

type machine struct {
	mu    sync.RWMutex
	codec Codec
	state image
}

func emptyImage(pos wal.Position) image {
	return image{pos: pos, values: make(map[string][]byte), sessions: make(map[uint64]session)}
}

func newMachine(c Codec) (StateMachine, error) {
	if c == nil {
		return nil, errors.New("kv: missing codec")
	}
	return &machine{codec: c, state: emptyImage(wal.Position{})}, nil
}

func (m *machine) Applied() wal.Position {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.state.pos
}

func (m *machine) Stats() Stats {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return Stats{Keys: len(m.state.values), Sessions: len(m.state.sessions), Bytes: m.state.size}
}

func (m *machine) Get(key []byte) ([]byte, bool, wal.Position) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	v, ok := m.state.values[string(key)]
	return v, ok, m.state.pos
}

// Scan is O(n log n). Each continuation observes a fresh applied position.
func (m *machine) Scan(prefix, startAfter []byte, limit int) ([]KeyValue, bool, wal.Position) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if limit <= 0 {
		limit = DefaultScanLimit
	}
	limit = min(limit, MaxScanLimit)
	var keys []string
	for k := range m.state.values {
		if k > string(startAfter) && strings.HasPrefix(k, string(prefix)) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	pairs := make([]KeyValue, 0, min(len(keys), limit))
	size := 0
	for _, k := range keys {
		v := m.state.values[k]
		size += len(k) + len(v)
		if len(pairs) == limit || len(pairs) > 0 && size > MaxScanBytes {
			break
		}
		pairs = append(pairs, KeyValue{[]byte(k), v})
	}
	return pairs, len(pairs) < len(keys), m.state.pos
}

func (m *machine) Image() Image {
	m.mu.RLock()
	defer m.mu.RUnlock()
	s := m.state
	s.values = maps.Clone(s.values)
	s.sessions = maps.Clone(s.sessions)
	return s
}

func (s image) Position() wal.Position { return s.pos }

func (m *machine) Apply(e raft.Entry) (Result, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := &m.state
	if e.Index == 0 || e.Index != s.pos.Index+1 || e.Term < s.pos.Term {
		return Result{}, fmt.Errorf("kv: out of order entry %d", e.Index)
	}
	result := Result{Status: ResultOK}
	switch e.Type {
	case raft.EntryNoOp:
		if len(e.Data) != 0 {
			return Result{}, fmt.Errorf("kv: nonempty no-op at %d", e.Index)
		}
	case raft.EntryCommand:
		c, err := m.codec.Decode(e.Data)
		if err != nil {
			return Result{}, fmt.Errorf("kv: decode at %d: %w", e.Index, err)
		}
		result = s.apply(e.Index, c)
	default:
		return Result{}, fmt.Errorf("kv: entry type %d", e.Type)
	}
	s.pos = wal.Position{Index: e.Index, Term: e.Term}
	// Results escape to callers. Keep the session and all images immutable.
	result.BatchExisted = slices.Clone(result.BatchExisted)
	result.CurrentValue = bytes.Clone(result.CurrentValue)
	return result, nil
}

func (s *image) apply(index uint64, c Command) Result {
	switch c.Type {
	case CmdBarrier:
		return Result{Status: ResultOK}
	case CmdRegisterSession:
		if len(s.sessions) == MaxSessions {
			var oldest uint64
			for id, x := range s.sessions {
				if oldest == 0 || x.used < s.sessions[oldest].used || x.used == s.sessions[oldest].used && id < oldest {
					oldest = id
				}
			}
			delete(s.sessions, oldest)
		}
		r := Result{Status: ResultOK, SessionID: index}
		s.sessions[index] = session{used: index, result: r}
		return r
	}
	x, ok := s.sessions[c.Session]
	if !ok {
		return Result{Status: ResultSessionExpired}
	}
	// Every committed use of a live session refreshes it, including retries.
	x.used = index
	if c.Sequence > x.sequence {
		x.sequence = c.Sequence
		x.result = s.write(c)
	}
	s.sessions[c.Session] = x
	if c.Sequence < x.sequence {
		return Result{Status: ResultStaleRequest}
	}
	return x.result
}

func (s *image) change(k string, value []byte, remove bool) bool {
	old, ok := s.values[k]
	if ok {
		s.size -= int64(len(k) + len(old))
	}
	if remove {
		delete(s.values, k)
	} else {
		// A decoded slice may retain the entire WAL frame.
		s.values[k] = bytes.Clone(value)
		s.size += int64(len(k) + len(value))
	}
	return ok
}

func (s *image) write(c Command) Result {
	r := Result{Status: ResultOK}
	switch c.Type {
	case CmdPut, CmdDelete:
		r.Existed = s.change(string(c.Key), c.Value, c.Type == CmdDelete)
	case CmdCAS:
		// Value comparison deliberately cannot detect A-B-A changes.
		v, ok := s.values[string(c.Key)]
		r.Swapped = c.ExpectAbsent && !ok || !c.ExpectAbsent && ok && bytes.Equal(c.Expected, v)
		if r.Swapped {
			s.change(string(c.Key), c.Value, false)
		} else {
			r.Current, r.CurrentValue = CASCurrent(v, ok)
		}
	case CmdBatch:
		r.BatchExisted = make([]bool, len(c.Ops))
		for i, op := range c.Ops {
			r.BatchExisted[i] = s.change(string(op.Key), op.Value, op.Delete)
		}
	}
	return r
}
