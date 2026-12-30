// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"slices"
	"sort"
)

// What replicated tasks (F1-D4) need on top of the single-node engine. There,
// the engine is the state machine of every member: writes are applied in log
// order at the time the leader assigned to them, so that every member makes
// the same decisions (expiry, tombstone reclamation, capacity), and
// snapshots must be exact copies of the state at one log index while writes
// go on.

// SetClock replaces the engine's clock (replicated tasks: the time of the
// last applied log entry). The background reaper must not run then; Advance
// does its work at deterministic points instead.
func (g *Engine) SetClock(now func() int64) {
	g.mu.Lock()
	g.now = now
	g.mu.Unlock()
}

// Advance processes every expiry that is due at the engine's clock, and
// reclaims old tombstones in steps of ReapInterval of that clock. The
// owner calls it before applying each write, after advancing the clock.
func (g *Engine) Advance() {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	g.reapExpired(now)
	if step := now - now%int64(ReapInterval); step > g.reclaimedAt {
		g.reclaimedAt = step
		g.reclaimTombstones(step)
	}
}

// NextDue returns the earliest clock value at which Advance has work to do
// (an expiry, or a tombstone to reclaim), or 0 if there is none.
func (g *Engine) NextDue() int64 {
	g.mu.RLock()
	defer g.mu.RUnlock()
	var due int64
	if len(g.exp) > 0 {
		due = g.exp[0].at
	}
	if len(g.tombQ) > 0 {
		t := g.tombQ[0].at + int64(TombstoneRetention) + int64(ReapInterval)
		if due == 0 || t < due {
			due = t
		}
	}
	return due
}

// Reset drops all data (before loading a snapshot received from the leader).
func (g *Engine) Reset() {
	g.mu.Lock()
	defer g.mu.Unlock()
	// An unfinished cursor must not follow the replacement index. Its owner
	// discards the temporary file when Valid reports the interrupted cut.
	if g.snap != nil {
		g.snap.saved, g.snap.gone = nil, nil
		g.snap = nil
		g.pinned.Store(0)
	}
	g.m = make(map[string]*entry, 1<<16)
	g.idx = newSkiplist()
	g.exp, g.tombQ = nil, nil
	g.used, g.live, g.reclaimedAt = 0, 0, 0
}

// snapCursor is a consistent read of the whole engine while writes go on
// (copy-on-write): before a key the cursor has not reached yet is changed,
// its state as of the cursor's creation is saved. A saved state keeps the old
// value alive, so it is dropped as soon as the cursor has read it.
type snapCursor struct {
	pos   string // keys <= pos have been read (once begun)
	begun bool
	saved map[string]*entry // nil value: the key did not exist
	gone  []string          // saved keys removed from the index since
}

// snapChunkBytes bounds the value bytes one Next call returns (whatever n is):
// the caller holds them while it writes them out, so a cursor over large
// values must not hand out a thousand of them at once.
const snapChunkBytes = 4 << 20

// preserve saves key k's state (e, nil if absent) before a change, if a
// consistent snapshot still needs it. Called with the write lock held.
func (g *Engine) preserve(k string, e *entry) {
	c := g.snap
	if c == nil || (c.begun && k <= c.pos) {
		return
	}
	if _, ok := c.saved[k]; ok {
		return
	}
	if e == nil {
		c.saved[k] = nil
		return
	}
	cp := *e
	c.saved[k] = &cp
	g.pinned.Add(int64(len(cp.value)))
}

// preserveGone is preserve for a key that is removed from the index.
func (g *Engine) preserveGone(k string, e *entry) {
	c := g.snap
	if c == nil || (c.begun && k <= c.pos) {
		return
	}
	g.preserve(k, e)
	c.gone = append(c.gone, k)
}

// Cursor reads a consistent copy of the engine as of its creation.
type Cursor struct {
	g          *Engine
	c          *snapCursor
	chunkBytes int
}

// BeginSnapshot starts a consistent read. Only one may be open at a time;
// Close ends it.
func (g *Engine) BeginSnapshot() *Cursor {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.snap = &snapCursor{saved: map[string]*entry{}}
	g.pinned.Store(0)
	return &Cursor{g: g, c: g.snap, chunkBytes: snapChunkBytes}
}

// SnapPinned returns the bytes of values that an open snapshot keeps alive
// although the engine has replaced them, until the snapshot has read them.
func (g *Engine) SnapPinned() int64 { return g.pinned.Load() }

// Capacity returns the capacity budget.
func (g *Engine) Capacity() int64 { return g.capacity }

// Valid reports whether this cursor still owns its original view.
func (cur *Cursor) Valid() bool {
	cur.g.mu.RLock()
	defer cur.g.mu.RUnlock()
	return cur.g.snap == cur.c
}

// Close ends the consistent read.
func (cur *Cursor) Close() {
	cur.g.mu.Lock()
	if cur.g.snap == cur.c {
		cur.g.snap = nil
		cur.g.pinned.Store(0)
	}
	cur.g.mu.Unlock()
}

// Next returns up to n entries (live keys and tombstones, as mutations) in
// key order, continuing after the previous call; it stops early once their
// values total the chunk size. After Reset, Next stops immediately. Check
// Valid before publishing the result, even if done was true.
func (cur *Cursor) Next(n int) (out []Mutation, done bool) {
	g, c := cur.g, cur.c
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.snap != c {
		return nil, true
	}
	var node *slNode
	if c.begun {
		node = g.idx.seekGE(c.pos + "\x00")
	} else {
		node = g.idx.head.next[0]
	}
	type kv struct {
		key string
		e   *entry
	}
	var batch []kv
	size := 0
	for node != nil && len(batch) < n && size < cur.chunkBytes {
		batch = append(batch, kv{node.key, node.e})
		size += len(node.e.value)
		node = node.next[0]
	}
	// Keys removed since the cursor began, up to the last key read now.
	var gone []string
	for _, k := range c.gone {
		if (!c.begun || k > c.pos) && (node == nil || len(batch) == 0 || k <= batch[len(batch)-1].key) {
			gone = append(gone, k)
		}
	}
	sort.Strings(gone)
	keys := make([]string, 0, len(batch)+len(gone))
	cur2 := map[string]*entry{}
	for _, b := range batch {
		keys = append(keys, b.key)
		cur2[b.key] = b.e
	}
	for _, k := range gone {
		if _, ok := cur2[k]; !ok {
			keys = append(keys, k)
			cur2[k] = nil // a key may have been removed more than once
		}
	}
	sort.Strings(keys)
	size, read := 0, 0
	for _, k := range keys {
		read++
		e, ok := c.saved[k]
		if ok {
			delete(c.saved, k) // the cursor is past k: preserve no longer saves it
			if e != nil {
				g.pinned.Add(-int64(len(e.value)))
			}
		} else {
			e = cur2[k]
		}
		if e == nil {
			continue // created after the cursor began
		}
		if e.live {
			out = append(out, Mutation{Kind: MutPut, Key: k, Value: e.value, Version: e.version, ExpireAt: e.expireAt})
			size += len(e.value)
		} else {
			out = append(out, Mutation{Kind: MutDel, Key: k, Version: e.version, TombAt: e.tombAt})
		}
		if size >= cur.chunkBytes {
			break
		}
	}
	if read > 0 {
		c.pos, c.begun = keys[read-1], true
		c.gone = slices.DeleteFunc(c.gone, func(k string) bool { return k <= c.pos })
	}
	done = node == nil && read == len(keys) && len(c.gone) == 0
	return out, done
}
