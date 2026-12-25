package sim

import (
	"bytes"
	"fmt"
	"maps"
	"slices"

	"github.com/jainam0210/PanchDB/internal/node"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/wal"
)

// Figure 3 and sections 5.3–5.4 of Ongaro and Ousterhout, In Search of
// an Understandable Consensus Algorithm (https://raft.github.io/raft.pdf).
// The oracle uses retained observations, never leader progress estimates.
type view struct {
	raft.Status
	run     uint64
	prev    wal.Position
	log     []raft.Entry
	applied uint64
	image   [32]byte
}
type ack struct {
	term  uint64
	entry raft.Entry
}
type checker struct {
	last      map[id]view
	elected   map[uint64]view
	prefixes  map[wal.Position][]raft.Entry
	images    map[uint64][32]byte
	applied   []raft.Entry
	committed []ack
	// members is the cluster size. held is history: per term and node, the end
	// of the longest log that the node held durably while that term was its
	// current one and its last entry was of that term.
	members int
	held    map[uint64]map[id]uint64
}

func same(a, b raft.Entry) bool {
	return a.Index == b.Index && a.Term == b.Term && a.Type == b.Type && bytes.Equal(a.Data, b.Data)
}
func contains(log []raft.Entry, e raft.Entry) bool {
	return e.Index > 0 && e.Index <= uint64(len(log)) && same(log[e.Index-1], e)
}
func prefix(a, b []raft.Entry) bool {
	return len(a) <= len(b) && slices.EqualFunc(a, b[:len(a)], same)
}
func (k *checker) observe(v view, acks []ack) error {
	if k.last == nil {
		k.last = make(map[id]view)
		k.elected = make(map[uint64]view)
		k.prefixes = make(map[wal.Position][]raft.Entry)
		k.images = make(map[uint64][32]byte)
		k.held = make(map[uint64]map[id]uint64)
	}
	// Reconstruct only from a previously witnessed prefix, even when the
	// receiver never had those entries locally before installing a snapshot.
	if v.prev.Index != 0 {
		p, ok := k.prefixes[v.prev]
		if !ok || v.SnapshotIndex < v.prev.Index {
			return fmt.Errorf("log matching: unknown compacted prefix %v", v.prev)
		}
		v.log = slices.Concat(p, v.log)
	}
	old, seen := k.last[v.ID]
	term := v.Meta.Term
	if seen && old.run == v.run {
		if v.CommitIndex < old.CommitIndex {
			return fmt.Errorf("commit regression %d -> %d", old.CommitIndex, v.CommitIndex)
		}
		if v.applied < old.applied {
			return fmt.Errorf("applied regression %d -> %d", old.applied, v.applied)
		}
	}
	if v.applied > v.CommitIndex || v.CommitIndex > v.LastIndex || v.LastIndex != uint64(len(v.log)) {
		return fmt.Errorf("index bounds applied=%d commit=%d last=%d log=%d", v.applied, v.CommitIndex, v.LastIndex, len(v.log))
	}
	if v.Role == raft.Leader {
		first, won := k.elected[term]
		if won && first.ID != v.ID {
			return fmt.Errorf("election safety: term %d leaders %d and %d", term, first.ID, v.ID)
		}
		if seen && old.Role == raft.Leader && old.Meta.Term == term && !prefix(old.log, v.log) {
			return fmt.Errorf("leader append-only: changed log in term %d", term)
		}
		// SPEC section 5.4. A violation only resends entries, so no other check
		// would ever see it.
		for _, p := range v.Peers {
			if p.NextIndex <= p.MatchIndex {
				return fmt.Errorf("leader progress: next %d for node %d, which matches through %d", p.NextIndex, p.ID, p.MatchIndex)
			}
		}
		for _, a := range acks {
			if term >= a.term && !contains(v.log, a.entry) {
				return fmt.Errorf("acknowledged write missing at %d term %d", a.entry.Index, term)
			}
		}
		for _, a := range k.committed {
			if term > a.term && !contains(v.log, a.entry) {
				return fmt.Errorf("leader completeness: missing committed index %d in term %d", a.entry.Index, term)
			}
		}
	}
	// Keep independent witnesses even if a faulty producer reuses a log
	// buffer. Share only previously checked, capacity-limited prefixes.
	var witnessed []raft.Entry
	for i, e := range v.log {
		pos := wal.Position{Index: e.Index, Term: e.Term}
		if e.Index != uint64(i+1) {
			return fmt.Errorf("log matching: gap at %d", i+1)
		}
		if p, ok := k.prefixes[pos]; ok {
			// By induction, identical predecessor (index,term) implies an
			// identical entire prefix. Check the command at this index too.
			if !same(p[i], e) || i > 0 && p[i-1].Term != v.log[i-1].Term {
				return fmt.Errorf("log matching: different prefixes at %v", pos)
			}
			witnessed = p
		} else {
			e.Data = bytes.Clone(e.Data)
			witnessed = slices.Grow(witnessed, len(v.log)-i)
			witnessed = append(witnessed, e)
			k.prefixes[pos] = witnessed[: i+1 : i+1]
		}
	}
	v.log = witnessed
	if _, won := k.elected[term]; v.Role == raft.Leader && !won {
		k.elected[term] = v
	}
	if v.SnapshotIndex > 0 && (v.SnapshotIndex > v.CommitIndex || v.log[v.SnapshotIndex-1].Term != v.SnapshotTerm) {
		return fmt.Errorf("log matching: snapshot boundary %d", v.SnapshotIndex)
	}
	overlap := min(v.applied, uint64(len(k.applied)))
	if !prefix(k.applied[:overlap], v.log) {
		return fmt.Errorf("state-machine safety: conflicting applied prefix through %d", overlap)
	}
	if v.applied > uint64(len(k.applied)) {
		k.applied = v.log[:v.applied]
	}
	if image, ok := k.images[v.applied]; ok && image != v.image {
		return fmt.Errorf("state-machine safety: different images at %d", v.applied)
	}
	k.images[v.applied] = v.image
	if err := k.commit(v.log[:v.CommitIndex], term); err != nil {
		return err
	}
	k.last[v.ID] = v
	return k.hold(v)
}

// hold finds entries that are committed although no node may know it yet. An
// entry of term T is committed once a majority have each held it durably while
// their own term was T, and so is everything before it. The copies need not
// exist at the same moment: whoever elects a later leader must include one of
// these nodes, whose log was at least that up to date when it left term T. So it
// does not matter whether a node, or the leader of T, crashes later.
//
// A copy received in a later term does not count. A later leader can spread an
// old entry to a majority, and it can still be overwritten (section 5.4.2,
// Figure 8).
//
// A view is taken only after the driver or the recovery returned without an
// error. By then everything in it is synced.
func (k *checker) hold(v view) error {
	term := v.Meta.Term
	if k.members == 0 || v.LastIndex == 0 || v.log[v.LastIndex-1].Term != term {
		return nil
	}
	if k.held[term] == nil {
		k.held[term] = make(map[id]uint64)
	}
	if v.LastIndex <= k.held[term][v.ID] {
		return nil
	}
	k.held[term][v.ID] = v.LastIndex
	ends := slices.Sorted(maps.Values(k.held[term]))
	quorum := k.members/2 + 1
	if len(ends) < quorum {
		return nil
	}
	pos := wal.Position{Index: ends[len(ends)-quorum], Term: term}
	log, ok := k.prefixes[pos]
	if !ok {
		// Without it, nothing would be checked here, and nobody would notice.
		return fmt.Errorf("checker: no prefix was recorded for %v, which a majority holds", pos)
	}
	return k.commit(log, term)
}
func (k *checker) commit(log []raft.Entry, term uint64) error {
	for i, e := range log {
		if i < len(k.committed) {
			a := k.committed[i]
			if !same(a.entry, e) {
				return fmt.Errorf("conflicting commits at %d", e.Index)
			}
			if a.term <= term {
				continue
			}
			k.committed[i].term = term
		} else {
			k.committed = append(k.committed, ack{term, e})
		}
		// Delayed replies can reveal commitment after a newer election.
		for _, t := range slices.Sorted(maps.Keys(k.elected)) {
			if t > term && !contains(k.elected[t].log, e) {
				return fmt.Errorf("leader completeness: leader in term %d lacked %d", t, e.Index)
			}
		}
	}
	return nil
}
func (c *cluster) check() error {
	for _, m := range c.nodes {
		if m.live == nil {
			continue
		}
		if err := c.safety.observe(m.state, c.clients.acks); err != nil {
			return fmt.Errorf("node %d: %w", m.id, err)
		}
	}
	return nil
}

// Checking the resulting image alone misses an incorrect command whose
// effect is later overwritten in the same apply batch.
func (k *checker) verifyApply(v view, at uint64, items []node.ApplyItem) error {
	for _, item := range items {
		if item.Restore != nil {
			at = max(at, item.Restore.Index)
			continue
		}
		for _, entry := range item.Entries {
			at++
			log := v.log
			base := v.prev.Index
			if at <= base {
				log = k.prefixes[v.prev]
				base = 0
			}
			if entry.Index != at || at-base > uint64(len(log)) || !same(entry, log[at-base-1]) {
				return fmt.Errorf("state-machine safety: apply differs from log at %d", at)
			}
		}
	}
	if at != v.applied {
		return fmt.Errorf("state-machine safety: expected applied %d, got %d", at, v.applied)
	}
	return nil
}
