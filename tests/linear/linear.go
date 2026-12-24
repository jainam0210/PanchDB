// Package linear records logical client calls and checks them against an
// independent sequential key-value model. Record retries as one call.
// Stale reads and session registration are outside this history.
package linear

import (
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/jainam0210/PanchDB/internal/kv"
)

type Kind uint8

const (
	Get Kind = iota + 1
	Put
	Delete
	CAS
	Batch
	Scan
)

// Strings hold arbitrary bytes, including empty values.
type Pair struct{ Key, Value string }
type Mutation struct {
	Key, Value string
	Delete     bool
}
type Request struct {
	Kind                 Kind
	Key, Value, Expected string
	ExpectAbsent         bool
	Ops                  []Mutation
	Prefix, StartAfter   string
	Limit                int
}
type Outcome uint8

const (
	Confirmed Outcome = iota
	Failed            // definite failure, or any failed read
	Uncertain
)

type Reply struct {
	Outcome                 Outcome
	Found, Existed, Swapped bool
	Value                   string // Get value or CAS current value
	Current                 kv.CurrentState
	BatchExisted            []bool
	Pairs                   []Pair
	More                    bool
}

type Recorder struct {
	mu    sync.Mutex
	clock int64
	calls []porcupine.Operation
}

// Begin orders invocations and returns on one logical clock shared by all
// clients. Call the returned function once, after all retries finish.
func (r *Recorder) Begin(client int, req Request) func(Reply) {
	req.Ops = slices.Clone(req.Ops)
	r.mu.Lock()
	i := len(r.calls)
	r.clock++
	r.calls = append(r.calls, porcupine.Operation{ClientId: client, Call: r.clock, Input: req, Output: Reply{Outcome: Uncertain}})
	r.mu.Unlock()
	return func(out Reply) {
		out.Pairs = slices.Clone(out.Pairs)
		out.BatchExisted = slices.Clone(out.BatchExisted)
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.calls[i].Return != 0 {
			panic("linear: duplicate response")
		}
		r.clock++
		r.calls[i].Output = out
		r.calls[i].Return = r.clock
	}
}

// History returns a snapshot. Pending writes and uncertain writes remain
// open to the end, so they may take effect after the client gave up.
func (r *Recorder) History() []porcupine.Operation {
	r.mu.Lock()
	defer r.mu.Unlock()
	var history []porcupine.Operation
	for _, op := range r.calls {
		req := op.Input.(Request)
		out := op.Output.(Reply)
		if out.Outcome == Failed {
			continue
		}
		if out.Outcome == Uncertain {
			if req.Kind == Get || req.Kind == Scan {
				continue
			}
			op.Return = r.clock + 1
		}
		req.Ops = slices.Clone(req.Ops)
		out.Pairs = slices.Clone(out.Pairs)
		out.BatchExisted = slices.Clone(out.BatchExisted)
		op.Input = req
		op.Output = out
		history = append(history, op)
	}
	return history
}

type state map[string]string

// One multi-key call makes the entire history indivisible. This includes
// single-key calls that could observe a partial batch.
func partition(history []porcupine.Operation) [][]porcupine.Operation {
	groups := map[string][]porcupine.Operation{}
	for _, op := range history {
		req := op.Input.(Request)
		if req.Kind == Batch || req.Kind == Scan {
			return [][]porcupine.Operation{history}
		}
		groups[req.Key] = append(groups[req.Key], op)
	}
	var parts [][]porcupine.Operation
	for _, key := range slices.Sorted(maps.Keys(groups)) {
		parts = append(parts, groups[key])
	}
	return parts
}
func scan(s state, q Request) ([]Pair, bool) {
	limit := q.Limit
	if limit == 0 {
		limit = kv.DefaultScanLimit
	}
	size := 0
	var pairs []Pair
	for _, key := range slices.Sorted(maps.Keys(s)) {
		if !strings.HasPrefix(key, q.Prefix) || key <= q.StartAfter {
			continue
		}
		size += len(key) + len(s[key])
		if len(pairs) == limit || len(pairs) > 0 && size > kv.MaxScanBytes {
			return pairs, true
		}
		pairs = append(pairs, Pair{key, s[key]})
	}
	return pairs, false
}
func step(inputState, input, output any) []any {
	s := inputState.(state)
	q := input.(Request)
	r := output.(Reply)
	value, found := s[q.Key]
	next := s
	ok := false
	switch q.Kind {
	case Get:
		ok = r.Found == found && r.Value == value
	case Scan:
		pairs, more := scan(s, q)
		ok = r.More == more && slices.Equal(r.Pairs, pairs)
	case Put, Delete:
		next = maps.Clone(s)
		if q.Kind == Put {
			next[q.Key] = q.Value
		} else {
			delete(next, q.Key)
		}
		ok = r.Existed == found
	case CAS:
		swap := q.ExpectAbsent && !found || !q.ExpectAbsent && found && value == q.Expected
		var current kv.CurrentState
		var reported string
		switch {
		case swap:
			next = maps.Clone(s)
			next[q.Key] = q.Value
		case !found:
			current = kv.CurrentAbsent
		case len(value) > kv.MaxCASCurrentBytes:
			current = kv.CurrentOmitted
		default:
			current = kv.CurrentReturned
			reported = value
		}
		ok = r.Swapped == swap && r.Current == current && r.Value == reported
	case Batch:
		next = maps.Clone(s)
		existed := make([]bool, len(q.Ops))
		for i, m := range q.Ops {
			_, existed[i] = next[m.Key]
			if m.Delete {
				delete(next, m.Key)
			} else {
				next[m.Key] = m.Value
			}
		}
		ok = slices.Equal(r.BatchExisted, existed)
	default:
		return nil
	}
	if r.Outcome == Uncertain && q.Kind != Get && q.Kind != Scan {
		return []any{s, next}
	}
	if !ok || r.Outcome != Confirmed {
		return nil
	}
	return []any{next}
}

func Model() porcupine.Model {
	m := porcupine.NondeterministicModel{
		Partition: partition,
		Init:      func() []any { return []any{state{}} },
		Equal:     func(a, b any) bool { return maps.Equal(a.(state), b.(state)) },
		Step:      step,
	}
	return m.ToModel()
}

type Verdict string

const (
	Linearizable Verdict = "linearizable"
	Illegal      Verdict = "non-linearizable"
	Inconclusive Verdict = "inconclusive"
)

// Check uses Porcupine's timeout convention. Zero gives an unlimited check.
// Only Linearizable is a pass.
func (r *Recorder) Check(timeout time.Duration) Verdict {
	return check(Model(), r.History(), timeout)
}
func check(model porcupine.Model, history []porcupine.Operation, timeout time.Duration) Verdict {
	switch porcupine.CheckOperationsTimeout(model, history, timeout) {
	case porcupine.Ok:
		return Linearizable
	case porcupine.Illegal:
		return Illegal
	default:
		return Inconclusive
	}
}
