package raft

import (
	"cmp"
	"fmt"
	"slices"
)

// assertf panics with an *AssertionError unless ok.
func assertf(ok bool, format string, args ...any) {
	if !ok {
		panic(&AssertionError{Msg: fmt.Sprintf(format, args...)})
	}
}

// raftLog is the in-memory copy of the log. It holds the entries after
// prevIndex. The position (prevIndex, prevTerm) is known, but its entry is gone.
// For a log that was never compacted it is (0, 0), which matches every log.
type raftLog struct {
	prevIndex uint64
	prevTerm  uint64
	entries   []Entry
}

func (l *raftLog) lastIndex() uint64 { return l.prevIndex + uint64(len(l.entries)) }
func (l *raftLog) lastTerm() uint64  { return l.term(l.lastIndex()) }

// term returns the term at index, which must be in [prevIndex, lastIndex].
func (l *raftLog) term(index uint64) uint64 {
	assertf(index >= l.prevIndex && index <= l.lastIndex(),
		"term of index %d, but the log covers %d to %d", index, l.prevIndex, l.lastIndex())
	if index == l.prevIndex {
		return l.prevTerm
	}
	return l.entries[index-l.prevIndex-1].Term
}

// matches reports whether the log is known to hold index with this term.
func (l *raftLog) matches(index, term uint64) bool {
	return index >= l.prevIndex && index <= l.lastIndex() && l.term(index) == term
}

// append adds entries at the end. It copies the slice but shares the data.
func (l *raftLog) append(entries ...Entry) {
	for _, e := range entries {
		assertf(e.Index == l.lastIndex()+1 && e.Term >= l.lastTerm(),
			"append of entry (%d, %d) after (%d, %d)", e.Index, e.Term, l.lastIndex(), l.lastTerm())
		l.entries = append(l.entries, e)
	}
}

// truncate removes the entry at index and all after it.
func (l *raftLog) truncate(index uint64) {
	assertf(index > l.prevIndex && index <= l.lastIndex(),
		"truncate from %d, but the log holds %d to %d", index, l.prevIndex+1, l.lastIndex())
	l.entries = l.entries[:index-l.prevIndex-1]
}

// firstOfTerm returns the index of the first entry whose term is at least term,
// or lastIndex + 1 if there is none. Terms never decrease along a log.
func (l *raftLog) firstOfTerm(term uint64) uint64 {
	i, _ := slices.BinarySearchFunc(l.entries, term, func(e Entry, t uint64) int { return cmp.Compare(e.Term, t) })
	return l.prevIndex + 1 + uint64(i)
}

// batch copies the entries from first through at most last, within the limits.
// It always returns at least one. The copy matters: a queued message must not
// change when the log is truncated and extended later.
func (l *raftLog) batch(first, last uint64, maxEntries, maxBytes int) []Entry {
	es := l.entries[first-l.prevIndex-1 : last-l.prevIndex]
	n, size := 0, 0
	for n < len(es) && n < maxEntries {
		size += len(es[n].Data)
		if n > 0 && size > maxBytes {
			break
		}
		n++
	}
	return slices.Clone(es[:n])
}

// compact drops the entries through index. It copies the rest, to release the
// memory of the dropped ones.
func (l *raftLog) compact(index uint64) {
	term := l.term(index)
	l.entries = slices.Clone(l.entries[index-l.prevIndex:])
	l.prevIndex, l.prevTerm = index, term
}
