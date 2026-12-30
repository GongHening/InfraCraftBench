// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package engine is the reference in-memory KV engine: versioned keys,
// tombstones, TTL expiry, ordered scans and capacity accounting, exactly as
// interfaces/kvp.md Section 1 defines them.
//
// One RWMutex serializes all mutations, which makes every single-key
// operation trivially linearizable. Reads take the read lock.
package engine

import (
	"container/heap"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Result is an engine-level outcome; the server maps it to a KVP status.
type Result int

const (
	OK Result = iota
	NotFound
	VersionMismatch
	NoSpace
)

const (
	// TombstoneRetention is how long the engine keeps a tombstone. The card
	// requires at least 60000 ms; one extra second keeps us clear of it.
	TombstoneRetention = 61 * time.Second
	// ReapInterval bounds how late expired values stop counting toward
	// used bytes (the card allows 1000 ms).
	ReapInterval = 100 * time.Millisecond
)

type entry struct {
	version  uint64
	value    []byte // immutable once stored; nil for tombstones
	live     bool   // false: tombstone. A live entry may still be past expireAt until reaped.
	expireAt int64  // unix nanos, 0 = never
	tombAt   int64  // unix nanos when it became a tombstone
	gen      uint64 // bumped on every change; lets heap/queue records detect staleness
	lsn      uint64 // log sequence number of the last logged change (0 without a log)
}

// Mutation kinds.
const (
	MutPut byte = 1
	MutDel byte = 2
)

// Mutation is one logged change: a WAL record or a snapshot entry.
type Mutation struct {
	Kind     byte
	Key      string
	Value    []byte
	Version  uint64
	ExpireAt int64 // unix nanos, 0 = never (MutPut)
	TombAt   int64 // unix nanos (MutDel)
}

// LogFunc is called under the engine lock before a mutation is applied. It
// returns the mutation's log sequence number, or an error to reject the
// write without effect (the data volume is full).
type LogFunc func(m *Mutation) (uint64, error)

func (e *entry) liveAt(now int64) bool {
	return e.live && (e.expireAt == 0 || now < e.expireAt)
}

type expRec struct {
	at  int64
	key string
	gen uint64
}

type expHeap []expRec

func (h expHeap) Len() int           { return len(h) }
func (h expHeap) Less(i, j int) bool { return h[i].at < h[j].at }
func (h expHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *expHeap) Push(x any)        { *h = append(*h, x.(expRec)) }
func (h *expHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}

type Engine struct {
	mu       sync.RWMutex
	m        map[string]*entry
	idx      *skiplist
	exp      expHeap
	tombQ    []expRec // FIFO of tombstones by creation time (at = tombAt)
	used     int64
	live     int64 // entries with live == true (including expired-but-unreaped)
	capacity int64
	now      func() int64
	stop     chan struct{}
	logf     LogFunc
	// Replicated tasks only: a consistent snapshot being read, the value
	// bytes it keeps alive for keys it has not read yet, and the last
	// reclamation step of Advance.
	snap        *snapCursor
	pinned      atomic.Int64
	reclaimedAt int64
}

// SetLog installs the write-ahead log hook (crash-recovery tasks).
func (g *Engine) SetLog(f LogFunc) {
	g.mu.Lock()
	g.logf = f
	g.mu.Unlock()
}

func New(capacity int64) *Engine {
	return &Engine{
		m:        make(map[string]*entry, 1<<16),
		idx:      newSkiplist(),
		capacity: capacity,
		now:      func() int64 { return time.Now().UnixNano() },
		stop:     make(chan struct{}),
	}
}

// Start runs the background reaper until Close.
func (g *Engine) Start() {
	go func() {
		t := time.NewTicker(ReapInterval)
		defer t.Stop()
		for {
			select {
			case <-g.stop:
				return
			case <-t.C:
				g.mu.Lock()
				now := g.now()
				g.reapExpired(now)
				g.reclaimTombstones(now)
				g.mu.Unlock()
			}
		}
	}()
}

func (g *Engine) Close() { close(g.stop) }

// Get returns the key's version and value, plus the LSN the answer depends
// on: a server with a log must not answer before that LSN is durable.
func (g *Engine) Get(key []byte) (uint64, []byte, Result, uint64) {
	return g.GetAt(key, 0)
}

// GetAt also hides values expired at the read barrier. A later applied
// command can advance the engine clock further while the read is queued.
func (g *Engine) GetAt(key []byte, at int64) (uint64, []byte, Result, uint64) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	e := g.m[string(key)]
	if e == nil {
		return 0, nil, NotFound, 0
	}
	if !e.liveAt(max(at, g.now())) {
		return 0, nil, NotFound, e.lsn
	}
	return e.version, e.value, OK, e.lsn
}

// Put implements PUT. ttlMs == 0 means no TTL flag. value must not be
// modified by the caller afterwards.
func (g *Engine) Put(key, value []byte, cond bool, expected uint64, ttlMs uint64) (uint64, Result, uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	k := string(key)
	e := g.m[k]
	if cond && expected != matchVersion(e, now) {
		return 0, VersionMismatch, lsnOf(e)
	}
	delta := g.putDelta(e, len(key), len(value))
	if g.used+delta > g.capacity {
		// Expired values may still be counted; release them and look again.
		g.reapExpired(now)
		e = g.m[k]
		delta = g.putDelta(e, len(key), len(value))
		if g.used+delta > g.capacity {
			return 0, NoSpace, 0
		}
	}
	var expireAt int64
	if ttlMs > 0 {
		expireAt = addTTL(now, ttlMs)
	}
	version := uint64(1)
	if e != nil {
		version = e.version + 1
	}
	var lsn uint64
	if g.logf != nil {
		var err error
		if lsn, err = g.logf(&Mutation{Kind: MutPut, Key: k, Value: value, Version: version, ExpireAt: expireAt}); err != nil {
			return 0, NoSpace, 0
		}
	}
	g.preserve(k, e)
	if e == nil {
		e = &entry{}
		g.m[k] = e
		g.idx.insert(k, e)
	}
	if !e.live {
		g.live++
	}
	e.version = version
	e.value = value
	e.live = true
	e.tombAt = 0
	e.gen++
	e.lsn = lsn
	e.expireAt = expireAt
	if expireAt > 0 {
		heap.Push(&g.exp, expRec{at: e.expireAt, key: k, gen: e.gen})
	}
	g.used += delta
	return e.version, OK, lsn
}

func (g *Engine) Delete(key []byte, cond bool, expected uint64) (uint64, Result, uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	k := string(key)
	e := g.m[k]
	if cond && expected != matchVersion(e, now) {
		return 0, VersionMismatch, lsnOf(e)
	}
	if e == nil || !e.liveAt(now) {
		return 0, NotFound, lsnOf(e)
	}
	var lsn uint64
	if g.logf != nil {
		var err error
		if lsn, err = g.logf(&Mutation{Kind: MutDel, Key: k, Version: e.version + 1, TombAt: now}); err != nil {
			return 0, NoSpace, 0
		}
	}
	g.toTombstone(k, e, now)
	e.lsn = lsn
	e.version++
	return e.version, OK, lsn
}

func lsnOf(e *entry) uint64 {
	if e == nil {
		return 0
	}
	return e.lsn
}

// ScanEntry is one SCAN result; Value aliases engine memory and is immutable.
type ScanEntry struct {
	Key     string
	Version uint64
	Value   []byte
}

// Scan returns up to limit live entries with key in [from, end) (end == ""
// means unbounded) whose encoded size, entryOverhead+len(key)+len(value)
// each, fits in budget; at least one entry is returned if any exists. more
// reports whether live keys remain in range after the last returned one.
func (g *Engine) Scan(from string, end string, limit int, budget, entryOverhead int) (out []ScanEntry, more bool, lsn uint64) {
	return g.ScanAt(from, end, limit, budget, entryOverhead, 0)
}

// ScanAt applies the same read barrier as GetAt to the entire page.
func (g *Engine) ScanAt(from string, end string, limit int, budget, entryOverhead int, at int64) (out []ScanEntry, more bool, lsn uint64) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	now := max(at, g.now())
	size := 0
	for n := g.idx.seekGE(from); n != nil; n = n.next[0] {
		if end != "" && n.key >= end {
			return out, false, lsn
		}
		lsn = max(lsn, n.e.lsn)
		if !n.e.liveAt(now) {
			continue
		}
		sz := entryOverhead + len(n.key) + len(n.e.value)
		if len(out) == limit || (len(out) > 0 && size+sz > budget) {
			return out, true, lsn
		}
		out = append(out, ScanEntry{Key: n.key, Version: n.e.version, Value: n.e.value})
		size += sz
	}
	return out, false, lsn
}

// Stats returns live keys, used bytes and capacity, after processing every
// expiry that is due, so the numbers are exact at the moment of the call.
func (g *Engine) Stats() (live, used, capacity int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.reapExpired(g.now())
	return g.live, g.used, g.capacity
}

// ExpiryDue reports whether advancing a read to at could hide a value.
// A nil key checks for a possible expiry anywhere in a scan. Reclaiming
// an old tombstone does not affect either operation.
func (g *Engine) ExpiryDue(key []byte, at int64) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if len(g.exp) == 0 || g.exp[0].at > at {
		return false
	}
	if key == nil {
		return true
	}
	e := g.m[string(key)]
	return e != nil && e.live && !e.liveAt(at)
}

// StatsAt reports a replica's local statistics even if a full volume
// prevents an expiry tick. Do not reap at a local clock: an older command
// can still commit and must find the same state on every member.
func (g *Engine) StatsAt(at int64) (live, used, capacity int64) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	live, used, capacity = g.live, g.used, g.capacity
	at = max(at, g.now())
	if len(g.exp) > 0 && g.exp[0].at <= at {
		for _, r := range g.exp {
			if r.at <= at {
				if e := g.m[r.key]; e != nil && e.live && e.gen == r.gen && e.expireAt == r.at {
					live--
					used -= int64(len(e.value))
				}
			}
		}
	}
	return live, used, capacity
}

func matchVersion(e *entry, now int64) uint64 {
	if e == nil || !e.liveAt(now) {
		return 0
	}
	return e.version
}

func (g *Engine) putDelta(e *entry, klen, vlen int) int64 {
	switch {
	case e == nil:
		return int64(klen + vlen)
	case e.live: // value still counted, even if expired but not yet reaped
		return int64(vlen - len(e.value))
	default: // tombstone: key already counted
		return int64(vlen)
	}
}

func (g *Engine) toTombstone(k string, e *entry, tombAt int64) {
	g.preserve(k, e)
	g.used -= int64(len(e.value))
	g.live--
	e.value = nil
	e.live = false
	e.expireAt = 0
	e.tombAt = tombAt
	e.gen++
	g.tombQ = append(g.tombQ, expRec{at: tombAt, key: k, gen: e.gen})
}

func (g *Engine) reapExpired(now int64) {
	for len(g.exp) > 0 && g.exp[0].at <= now {
		r := heap.Pop(&g.exp).(expRec)
		e := g.m[r.key]
		if e == nil || e.gen != r.gen || !e.live || e.expireAt != r.at {
			continue // superseded by a later write
		}
		g.toTombstone(r.key, e, r.at) // expiry keeps the version
	}
}

func (g *Engine) reclaimTombstones(now int64) {
	cut := now - int64(TombstoneRetention)
	i := 0
	for ; i < len(g.tombQ) && g.tombQ[i].at <= cut; i++ {
		r := g.tombQ[i]
		e := g.m[r.key]
		if e == nil || e.gen != r.gen || e.live {
			continue
		}
		g.preserveGone(r.key, e)
		delete(g.m, r.key)
		g.idx.remove(r.key)
		g.used -= int64(len(r.key))
	}
	if i > 0 {
		g.tombQ = append(g.tombQ[:0], g.tombQ[i:]...)
	}
}

// addTTL returns now + ms milliseconds, saturating at the largest int64.
func addTTL(now int64, ms uint64) int64 {
	const maxInt = int64(^uint64(0) >> 1)
	if ms > uint64(maxInt-now)/uint64(time.Millisecond) {
		return maxInt
	}
	return now + int64(ms)*int64(time.Millisecond)
}

// Load applies a logged mutation during recovery (snapshot entries and WAL
// replay), with the versions and times it carries.
func (g *Engine) Load(m *Mutation, lsn uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	e := g.m[m.Key]
	if e == nil {
		e = &entry{}
		g.m[m.Key] = e
		g.idx.insert(m.Key, e)
		g.used += int64(len(m.Key))
	}
	if e.live {
		g.live--
		g.used -= int64(len(e.value))
	}
	e.gen++
	e.version = m.Version
	e.lsn = lsn
	switch m.Kind {
	case MutPut:
		e.live, e.value, e.expireAt, e.tombAt = true, m.Value, m.ExpireAt, 0
		g.live++
		g.used += int64(len(m.Value))
		if m.ExpireAt > 0 {
			heap.Push(&g.exp, expRec{at: m.ExpireAt, key: m.Key, gen: e.gen})
		}
	case MutDel:
		e.live, e.value, e.expireAt, e.tombAt = false, nil, 0, m.TombAt
		g.tombQ = append(g.tombQ, expRec{at: m.TombAt, key: m.Key, gen: e.gen})
	}
}

// SortTombQueue restores creation order of the tombstone queue after a recovery.
func (g *Engine) SortTombQueue() {
	g.mu.Lock()
	defer g.mu.Unlock()
	sort.Slice(g.tombQ, func(i, j int) bool { return g.tombQ[i].at < g.tombQ[j].at })
}

// SnapshotChunk returns up to n entries (live keys and tombstones) with keys
// greater than after (or from the start when first), as mutations. Callers
// iterate chunk by chunk so that writers are blocked only briefly.
func (g *Engine) SnapshotChunk(after string, first bool, n int) (out []Mutation, last string, done bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	var node *slNode
	if first {
		node = g.idx.head.next[0]
	} else {
		node = g.idx.seekGE(after + "\x00")
	}
	for ; node != nil && len(out) < n; node = node.next[0] {
		e := node.e
		if e.live {
			out = append(out, Mutation{Kind: MutPut, Key: node.key, Value: e.value, Version: e.version, ExpireAt: e.expireAt})
		} else {
			out = append(out, Mutation{Kind: MutDel, Key: node.key, Version: e.version, TombAt: e.tombAt})
		}
		last = node.key
	}
	return out, last, node == nil
}
