// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import "math/rand/v2"

const maxLevel = 24

// skiplist is an ordered set of keys (unsigned byte order) used for SCAN.
// It is not safe for concurrent use; the engine's lock protects it.
type skiplist struct {
	head  *slNode
	level int
	n     int
	rng   *rand.Rand
}

type slNode struct {
	key  string
	e    *entry
	next []*slNode
}

func newSkiplist() *skiplist {
	return &skiplist{
		head:  &slNode{next: make([]*slNode, maxLevel)},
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

// insert adds key (which must not be present) pointing at e.
func (s *skiplist) insert(key string, e *entry) {
	var update [maxLevel]*slNode
	x := s.head
	for i := s.level - 1; i >= 0; i-- {
		for x.next[i] != nil && x.next[i].key < key {
			x = x.next[i]
		}
		update[i] = x
	}
	lvl := s.randomLevel()
	if lvl > s.level {
		for i := s.level; i < lvl; i++ {
			update[i] = s.head
		}
		s.level = lvl
	}
	n := &slNode{key: key, e: e, next: make([]*slNode, lvl)}
	for i := 0; i < lvl; i++ {
		n.next[i] = update[i].next[i]
		update[i].next[i] = n
	}
	s.n++
}

// remove deletes key if present.
func (s *skiplist) remove(key string) {
	var update [maxLevel]*slNode
	x := s.head
	for i := s.level - 1; i >= 0; i-- {
		for x.next[i] != nil && x.next[i].key < key {
			x = x.next[i]
		}
		update[i] = x
	}
	x = x.next[0]
	if x == nil || x.key != key {
		return
	}
	for i := 0; i < s.level; i++ {
		if update[i].next[i] != x {
			break
		}
		update[i].next[i] = x.next[i]
	}
	for s.level > 1 && s.head.next[s.level-1] == nil {
		s.level--
	}
	s.n--
}

// seekGE returns the first node with key >= k, or nil.
func (s *skiplist) seekGE(k string) *slNode {
	x := s.head
	for i := s.level - 1; i >= 0; i-- {
		for x.next[i] != nil && x.next[i].key < k {
			x = x.next[i]
		}
	}
	return x.next[0]
}
