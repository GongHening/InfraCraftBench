// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package raft

import (
	"fmt"
	"sort"
)

// TermRun says that the entries from Start on (up to the next run) have term Term.
type TermRun struct{ Start, Term uint64 }

// raftLog is the core's view of the log. Entries [first, last] exist in the
// durable log; the most recent ones are also cached in ents. The terms of all
// of them are kept as runs, so term lookups never touch the disk.
//
// The cache always holds every entry that is not yet applied, not yet
// durable or not yet handed to persistence; older entries are dropped once
// the cache exceeds its budget, and are then read from the durable log when a
// lagging follower needs them (Fetch).
type raftLog struct {
	snapIndex, snapTerm uint64 // the latest snapshot
	first, last         uint64 // entries available: [first, last] (first = last+1 when empty)
	runs                []TermRun
	ents                []Entry // cached suffix: ents[i].Index == last-len(ents)+1+i
	cacheBytes          int
	budget              int

	committed uint64
	applied   uint64 // reported by the owner
	stable    uint64 // durable through this index
	handed    uint64 // handed to persistence through this index
}

func (l *raftLog) cacheFirst() uint64 { return l.last - uint64(len(l.ents)) + 1 }

func (l *raftLog) lastTerm() uint64 {
	t, _ := l.term(l.last)
	return t
}

// term returns the term of entry i, if it is known.
func (l *raftLog) term(i uint64) (uint64, bool) {
	switch {
	case i == l.snapIndex:
		return l.snapTerm, true
	case i == 0:
		return 0, true
	case i < l.first || i > l.last:
		return 0, false
	}
	k := sort.Search(len(l.runs), func(k int) bool { return l.runs[k].Start > i }) - 1
	if k < 0 {
		return 0, false
	}
	return l.runs[k].Term, true
}

func (l *raftLog) matchTerm(i, t uint64) bool {
	gt, ok := l.term(i)
	return ok && gt == t
}

// isUpToDate reports whether a log ending at (index, term) is at least as
// up to date as this one (Raft paper Section 5.4.1).
func (l *raftLog) isUpToDate(index, term uint64) bool {
	lt := l.lastTerm()
	return term > lt || (term == lt && index >= l.last)
}

// entry returns cached entry i.
func (l *raftLog) entry(i uint64) *Entry {
	return &l.ents[i-l.cacheFirst()]
}

// slice returns cached entries [lo, hi) up to maxBytes (at least one), copied
// so that later changes of the cache do not affect the caller.
func (l *raftLog) slice(lo, hi uint64, maxBytes int) []Entry {
	if lo < l.cacheFirst() || hi > l.last+1 || lo > hi {
		panic(fmt.Sprintf("raft: slice [%d,%d) outside the cache [%d,%d]", lo, hi, l.cacheFirst(), l.last))
	}
	n, size := 0, 0
	for i := lo; i < hi; i++ {
		s := l.entry(i).size()
		if n > 0 && size+s > maxBytes {
			break
		}
		size += s
		n++
	}
	off := lo - l.cacheFirst()
	return append([]Entry(nil), l.ents[off:off+uint64(n)]...)
}

// append adds entries that follow index ents[0].Index-1, dropping the
// existing suffix from ents[0].Index on.
func (l *raftLog) append(ents ...Entry) {
	if len(ents) == 0 {
		return
	}
	after := ents[0].Index - 1
	if after < l.committed {
		panic(fmt.Sprintf("raft: truncating committed entry %d (committed %d)", after+1, l.committed))
	}
	if after < l.last {
		l.truncate(after)
	}
	if after != l.last {
		panic(fmt.Sprintf("raft: gap appending %d after %d", ents[0].Index, l.last))
	}
	for i := range ents {
		e := ents[i]
		if n := len(l.runs); n == 0 || l.runs[n-1].Term != e.Term {
			l.runs = append(l.runs, TermRun{e.Index, e.Term})
		}
		l.ents = append(l.ents, e)
		l.cacheBytes += e.size()
	}
	l.last = ents[len(ents)-1].Index
}

// truncate drops the entries after index after.
func (l *raftLog) truncate(after uint64) {
	if after < l.cacheFirst()-1 {
		// Only durable copies exist below the cache: the cache restarts here.
		l.ents, l.cacheBytes = nil, 0
	} else {
		keep := int(after + 1 - l.cacheFirst())
		for _, e := range l.ents[keep:] {
			l.cacheBytes -= e.size()
		}
		l.ents = l.ents[:keep:keep] // the next append must not reuse slots a caller may hold
	}
	k := sort.Search(len(l.runs), func(k int) bool { return l.runs[k].Start > after })
	l.runs = l.runs[:k:k]
	l.last = after
	l.stable = min(l.stable, after)
	l.handed = min(l.handed, after)
}

// findConflict returns the index of the first of ents that is not in the
// log (a new entry, or one whose term differs), or 0 if all are present.
func (l *raftLog) findConflict(ents []Entry) uint64 {
	for i := range ents {
		if !l.matchTerm(ents[i].Index, ents[i].Term) {
			return ents[i].Index
		}
	}
	return 0
}

// findConflictByTerm returns the largest index <= index whose term is at
// most term (the leader's probing shortcut, etcd/raft style).
func (l *raftLog) findConflictByTerm(index, term uint64) uint64 {
	for index > 0 {
		t, ok := l.term(index)
		if !ok || t <= term {
			break
		}
		// Jump to the start of this run.
		k := sort.Search(len(l.runs), func(k int) bool { return l.runs[k].Start > index }) - 1
		if k <= 0 {
			return l.first - 1
		}
		index = l.runs[k].Start - 1
	}
	return index
}

// maybeAppend handles the entries of a MsgApp. It returns the index of the
// last entry known to match the leader, or false if the previous entry does
// not match.
func (l *raftLog) maybeAppend(prev, prevTerm, commit uint64, ents []Entry) (uint64, bool) {
	if !l.matchTerm(prev, prevTerm) {
		return 0, false
	}
	lastNew := prev + uint64(len(ents))
	if ci := l.findConflict(ents); ci != 0 {
		if ci <= l.committed {
			panic(fmt.Sprintf("raft: entry %d conflicts with a committed entry", ci))
		}
		l.append(ents[ci-prev-1:]...)
	}
	l.commitTo(min(commit, lastNew))
	return lastNew, true
}

func (l *raftLog) commitTo(i uint64) bool {
	if i > l.committed && i <= l.last {
		l.committed = i
		return true
	}
	return false
}

// restore resets the log to start after a snapshot.
func (l *raftLog) restore(index, term uint64) {
	l.snapIndex, l.snapTerm = index, term
	l.first, l.last = index+1, index
	l.runs, l.ents, l.cacheBytes = nil, nil, 0
	l.committed, l.stable, l.handed = index, index, index
	l.applied = min(l.applied, index)
}

// compactTo drops what precedes first (the durable log no longer has it).
func (l *raftLog) compactTo(first uint64) {
	if first <= l.first {
		return
	}
	if first > l.snapIndex+1 {
		panic(fmt.Sprintf("raft: compacting to %d beyond the snapshot %d", first, l.snapIndex))
	}
	if cf := l.cacheFirst(); first > cf {
		drop := int(min(first, l.last+1) - cf)
		for _, e := range l.ents[:drop] {
			l.cacheBytes -= e.size()
		}
		clear(l.ents[:drop])
		l.ents = l.ents[drop:]
	}
	k := sort.Search(len(l.runs), func(k int) bool { return l.runs[k].Start > first }) - 1
	if k > 0 {
		l.runs = l.runs[k:]
	}
	if len(l.runs) > 0 && l.runs[0].Start < first {
		l.runs[0].Start = first
	}
	l.first = first
}

// evict drops cached entries beyond the budget that nobody needs any more.
func (l *raftLog) evict() {
	keep := min(l.applied, l.stable, l.handed)
	drop := 0
	for drop < len(l.ents)-1 && l.cacheBytes > l.budget && l.ents[drop].Index <= keep {
		l.cacheBytes -= l.ents[drop].size()
		drop++
	}
	if drop > 0 {
		clear(l.ents[:drop]) // the array outlives the slice: its dropped slots must not keep the data alive
		l.ents = l.ents[drop:]
		if cap(l.ents) > 4*len(l.ents)+1024 {
			l.ents = append([]Entry(nil), l.ents...)
		}
	}
}
