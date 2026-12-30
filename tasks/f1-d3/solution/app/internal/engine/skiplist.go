// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import "math/rand/v2"

const maxLevel = 24

// skiplist is the entries in the order of their keys (unsigned byte order),
// used for SCAN. An entry is its own node; three of four are on level 0 only,
// where entry.next links them, and have no further links to allocate.
// It is not safe for concurrent use; the engine's lock protects it.
type skiplist struct {
	head  *entry // stands before every key, on all levels
	level int    // the number of levels in use
	rng   *rand.Rand
}

func newSkiplist() *skiplist {
	return &skiplist{
		head:  &entry{skip: make([]*entry, maxLevel-1)},
		level: 1,
		rng:   rand.New(rand.NewPCG(1, 2)),
	}
}

func (s *skiplist) randomLevel() int {
	l := 1
	for l < maxLevel && s.rng.Uint32()&3 == 0 { // p = 1/4
		l++
	}
	return l
}

// after returns the entry that follows e on a level on which e is.
func (e *entry) after(level int) *entry {
	if level == 0 {
		return e.next
	}
	return e.skip[level-1]
}

func (e *entry) setAfter(level int, next *entry) {
	if level == 0 {
		e.next = next
	} else {
		e.skip[level-1] = next
	}
}

// lastBefore returns the last entry of a level whose key is less than key,
// given that e is one of them or the head.
func (e *entry) lastBefore(key string, level int) *entry {
	for n := e.after(level); n != nil && n.key < key; n = e.after(level) {
		e = n
	}
	return e
}

// insert adds e, whose key must not be present.
func (s *skiplist) insert(e *entry) {
	var before [maxLevel]*entry
	x := s.head
	for i := s.level - 1; i >= 0; i-- {
		x = x.lastBefore(e.key, i)
		before[i] = x
	}
	levels := s.randomLevel()
	for ; s.level < levels; s.level++ {
		before[s.level] = s.head
	}
	if levels > 1 {
		e.skip = make([]*entry, levels-1)
	}
	for i := 0; i < levels; i++ {
		e.setAfter(i, before[i].after(i))
		before[i].setAfter(i, e)
	}
}

// remove takes out e, which must be present.
func (s *skiplist) remove(e *entry) {
	x := s.head
	for i := s.level - 1; i >= 0; i-- {
		x = x.lastBefore(e.key, i)
		if x.after(i) == e {
			x.setAfter(i, e.after(i))
		}
	}
	for s.level > 1 && s.head.after(s.level-1) == nil {
		s.level--
	}
}

// seekGE returns the first entry whose key is not less than key, or nil.
func (s *skiplist) seekGE(key string) *entry {
	x := s.head
	for i := s.level - 1; i >= 0; i-- {
		x = x.lastBefore(key, i)
	}
	return x.next
}
