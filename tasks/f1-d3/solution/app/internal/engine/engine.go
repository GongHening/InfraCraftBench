// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package engine is the reference in-memory KV engine: versioned keys,
// tombstones, TTL expiry, ordered scans and capacity accounting, exactly as
// interfaces/kvp.md Section 1 defines them.
//
// One RWMutex serializes all mutations, which makes every single-key
// operation trivially linearizable. Reads take the read lock. Work whose
// amount depends on the number of keys (expiring or reclaiming the keys that
// fall due together, stepping over tombstones in a SCAN) holds the lock for a
// bounded number of keys at a time, so that no client waits for all of it
// (REQ-F1-ROB-004).
package engine

import (
	"cmp"
	"container/heap"
	"runtime"
	"slices"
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
	// TombstoneRetention is how long the engine keeps a tombstone. kvp.md 1.2
	// requires at least 60000 ms; one extra second keeps us clear of it.
	TombstoneRetention = 61 * time.Second
	// ReapInterval bounds how late expired values stop counting toward
	// used bytes (kvp.md 1.7 allows 1000 ms).
	ReapInterval = 100 * time.Millisecond

	// batchKeys is how many keys are expired, reclaimed or stepped over before
	// the lock is released for others: a fraction of a millisecond of work.
	// While a SCAN walks over tombstones every write waits for one batch of
	// it, so this also decides how many writes per second get past the SCANs.
	batchKeys = 64

	// MaxOwned is the size of the largest value that an engine copies into
	// memory of its own (OwnValues).
	MaxOwned = 16 << 10

	// chunkKeys and chunkBytes bound what SnapshotChunk shows before it
	// releases the lock: a fraction of a millisecond of copying.
	chunkKeys  = 128
	chunkBytes = 256 << 10
)

// entry is a key with its state, live or tombstoned. It is also the key's node
// in the ordered index, because a store of more than a million keys has only a
// few hundred bytes to spare for each (REQ-F1-RES-002). The fields before
// version fill one cache line, the only one of an entry that a SCAN reads to
// step over a tombstone.
type entry struct {
	key    string
	next   *entry   // the entry of the next key
	skip   []*entry // skip[i-1]: the next entry on level i of the index
	lsn    uint64   // log sequence number of the last logged change (0 without a log)
	expIdx int32    // its position in Engine.exp, or noExpiry
	live   bool     // false: tombstone. A live entry may still be past expireAt until reaped.

	version      uint64
	value        []byte // nil for tombstones
	expireAt     int64  // unix nanos, 0 = never
	tombAt       int64  // unix nanos when it became a tombstone
	older, newer *entry // its neighbours in Engine.tombs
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
// write without effect (the data volume is full). It does not wait: a log
// that has to make room first returns a LogBusy.
type LogFunc func(m *Mutation) (uint64, error)

// LogBusy is the error of a log that has no room for a mutation yet. Calling it
// waits until there may be room, or there will be none. That can take as long as
// the disk does, so the engine gives up its lock meanwhile, and only the write
// waits, not the reads (REQ-F1-DUR-008).
type LogBusy func()

func (LogBusy) Error() string { return "the log has no room yet" }

func (e *entry) liveAt(now int64) bool {
	return e.live && (e.expireAt == 0 || now < e.expireAt)
}

const noExpiry = -1

type expRec struct {
	at int64
	e  *entry
}

// expHeap orders the keys that have a TTL by expiry time. Every entry knows
// its position, so that a write moves or removes the key's record: a key that
// is renewed again and again has one record, not one per write.
type expHeap []expRec

func (h expHeap) Len() int           { return len(h) }
func (h expHeap) Less(i, j int) bool { return h[i].at < h[j].at }
func (h expHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].e.expIdx, h[j].e.expIdx = int32(i), int32(j)
}
func (h *expHeap) Push(x any) {
	r := x.(expRec)
	r.e.expIdx = int32(len(*h))
	*h = append(*h, r)
}
func (h *expHeap) Pop() any {
	old := *h
	n := len(old) - 1
	r := old[n]
	old[n] = expRec{} // do not keep the entry alive
	*h = old[:n]
	r.e.expIdx = noExpiry
	return r
}

// tombList is the tombstones by creation time, linked through the entries, so
// that a key that is written again leaves no record behind.
type tombList struct{ oldest, newest *entry }

func (l *tombList) push(e *entry) {
	e.older, e.newer = l.newest, nil
	if l.newest == nil {
		l.oldest = e
	} else {
		l.newest.newer = e
	}
	l.newest = e
}

func (l *tombList) remove(e *entry) {
	if e.older == nil {
		l.oldest = e.newer
	} else {
		e.older.newer = e.newer
	}
	if e.newer == nil {
		l.newest = e.older
	} else {
		e.newer.older = e.older
	}
	e.older, e.newer = nil, nil
}

type Engine struct {
	mu       sync.RWMutex
	m        map[string]*entry
	idx      *skiplist
	exp      expHeap
	tombs    tombList
	used     int64
	live     int64 // entries with live == true (including expired-but-unreaped)
	capacity int64
	own      bool // OwnValues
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

// OwnValues makes the engine copy values of up to MaxOwned bytes into memory
// of its own, which the next PUT of the key overwrites in place. A server
// whose memory is full of data then leaves the garbage collector next to
// nothing to do. Whoever reads such a value has to copy it before the lock is
// released; larger values are kept as they are given and never change.
//
// Call it before the engine is used, and not for a replicated task, whose
// consistent snapshots (Cursor) read values after the lock is released.
func (g *Engine) OwnValues() { g.own = true }

// Owns reports whether the engine keeps a value of n bytes in memory of its
// own: the caller of Put or Load may reuse the memory it passed, unless the
// log still refers to it, and a visitor of Read, Scan or SnapshotChunk must
// not keep the value.
func (g *Engine) Owns(n int) bool { return g.own && n <= MaxOwned }

// Start runs the background sweep until Close.
func (g *Engine) Start() {
	go func() {
		t := time.NewTicker(ReapInterval)
		defer t.Stop()
		for {
			select {
			case <-g.stop:
				return
			case <-t.C:
				g.sweep()
			}
		}
	}()
}

func (g *Engine) Close() { close(g.stop) }

// sweep processes every expiry that is due and reclaims every tombstone that
// is old enough, expiries first: they free the memory that writes wait for.
func (g *Engine) sweep() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for g.reapExpired(g.now(), batchKeys) > 0 || g.reclaimTombstones(g.now(), batchKeys) > 0 {
		g.yield()
	}
}

// yield lets those who wait for the lock go first. The caller holds it for
// writing, and may rely on nothing it has read before.
func (g *Engine) yield() {
	g.mu.Unlock()
	runtime.Gosched()
	g.mu.Lock()
}

// awaitLog reports whether err, which the log has returned, only means that the
// write has to be tried again, and waits until then. Like yield it gives up the
// lock.
func (g *Engine) awaitLog(err error) bool {
	wait, busy := err.(LogBusy)
	if busy {
		g.mu.Unlock()
		wait()
		g.mu.Lock()
	}
	return busy
}

// Get returns the key's version and value, plus the LSN the answer depends
// on: a server with a log must not answer before that LSN is durable.
func (g *Engine) Get(key []byte) (version uint64, value []byte, res Result, lsn uint64) {
	res, lsn = g.Read(key, func(ver uint64, val []byte) {
		if g.Owns(len(val)) {
			val = slices.Clone(val)
		}
		version, value = ver, val
	})
	return version, value, res, lsn
}

// Read is Get without a copy: it shows visit the version and the value of a
// live key under the read lock (see Owns).
func (g *Engine) Read(key []byte, visit func(version uint64, value []byte)) (Result, uint64) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	e := g.m[string(key)]
	if e == nil {
		return NotFound, 0
	}
	if !e.liveAt(g.now()) {
		return NotFound, e.lsn
	}
	visit(e.version, e.value)
	return OK, e.lsn
}

// Put implements PUT. ttlMs == 0 means no TTL flag. value must not be
// modified by the caller afterwards, unless the engine owns values of its
// size (Owns).
func (g *Engine) Put(key, value []byte, cond bool, expected uint64, ttlMs uint64) (uint64, Result, uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	var (
		e            *entry
		k            string
		version, lsn uint64
		delta        int64
		expireAt     int64
	)
	// Whenever the write has to wait, others may write in between: it is then
	// decided again from the start.
	for {
		now := g.now()
		e = g.m[string(key)]
		if cond && expected != matchVersion(e, now) {
			return 0, VersionMismatch, lsnOf(e)
		}
		delta = putDelta(e, len(key), len(value))
		if g.used+delta > g.capacity {
			// Expired values may still be counted: release some of them.
			if g.reapExpired(now, batchKeys) == 0 {
				return 0, NoSpace, 0
			}
			g.yield()
			continue
		}
		if ttlMs > 0 {
			expireAt = addTTL(now, ttlMs)
		}
		if e == nil {
			k, version = string(key), 1
		} else {
			k, version = e.key, e.version+1
		}
		if g.logf == nil {
			break
		}
		var err error
		lsn, err = g.logf(&Mutation{Kind: MutPut, Key: k, Value: value, Version: version, ExpireAt: expireAt})
		if err == nil {
			break
		}
		if !g.awaitLog(err) {
			return 0, NoSpace, 0
		}
	}
	g.preserve(k, e)
	switch {
	case e == nil:
		e = g.insert(k)
		g.live++
	case !e.live:
		g.tombs.remove(e)
		g.live++
	}
	e.version = version
	e.value = g.store(e.value, value)
	e.live = true
	e.tombAt = 0
	e.lsn = lsn
	g.setExpiry(e, expireAt)
	g.used += delta
	return version, OK, lsn
}

func (g *Engine) Delete(key []byte, cond bool, expected uint64) (uint64, Result, uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for { // again from the start whenever the write had to wait, as in Put
		now := g.now()
		e := g.m[string(key)]
		if cond && expected != matchVersion(e, now) {
			return 0, VersionMismatch, lsnOf(e)
		}
		if e == nil || !e.liveAt(now) {
			return 0, NotFound, lsnOf(e)
		}
		var lsn uint64
		if g.logf != nil {
			var err error
			lsn, err = g.logf(&Mutation{Kind: MutDel, Key: e.key, Version: e.version + 1, TombAt: now})
			if err != nil {
				if g.awaitLog(err) {
					continue
				}
				return 0, NoSpace, 0
			}
		}
		g.toTombstone(e, now)
		e.lsn = lsn
		e.version++
		return e.version, OK, lsn
	}
}

func lsnOf(e *entry) uint64 {
	if e == nil {
		return 0
	}
	return e.lsn
}

// Scan visits, in key order, up to limit live keys in [from, end) (end == ""
// means unbounded) whose encoded size, entryOverhead+len(key)+len(value) each,
// fits in budget; it visits at least one if there is any. more reports whether
// live keys remain after the last one visited, and lsn is what the answer
// depends on (see Get). visit runs under the read lock (see Owns).
//
// Between two batches of keys writers have their turn. A page is not a
// snapshot, then: it shows every key as it was at some moment during the
// request, which is what kvp.md 1.6 asks for.
func (g *Engine) Scan(from, end string, limit, budget, entryOverhead int,
	visit func(key string, version uint64, value []byte)) (more bool, lsn uint64) {
	count, size := 0, 0
	for {
		g.mu.RLock()
		now := g.now()
		e := g.idx.seekGE(from)
		for i := 0; i < batchKeys && e != nil; i++ {
			if end != "" && e.key >= end {
				e = nil
				break
			}
			lsn = max(lsn, e.lsn)
			if e.liveAt(now) {
				sz := entryOverhead + len(e.key) + len(e.value)
				if count == limit || (count > 0 && size+sz > budget) {
					g.mu.RUnlock()
					return true, lsn
				}
				visit(e.key, e.version, e.value)
				count++
				size += sz
			}
			e = e.next
		}
		if e != nil {
			from = e.key // the next batch starts here, or at what follows it by then
		}
		g.mu.RUnlock()
		if e == nil {
			return false, lsn
		}
		runtime.Gosched()
	}
}

// Stats returns live keys, used bytes and capacity, after processing every
// expiry that is due, so the numbers are exact at the moment of the call.
func (g *Engine) Stats() (live, used, capacity int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for g.reapExpired(g.now(), batchKeys) > 0 {
		g.yield()
	}
	return g.live, g.used, g.capacity
}

func matchVersion(e *entry, now int64) uint64 {
	if e == nil || !e.liveAt(now) {
		return 0
	}
	return e.version
}

// putDelta is what a PUT of a vlen-byte value adds to the used bytes.
func putDelta(e *entry, klen, vlen int) int64 {
	switch {
	case e == nil:
		return int64(klen + vlen)
	case e.live: // value still counted, even if expired but not yet reaped
		return int64(vlen - len(e.value))
	default: // tombstone: key already counted
		return int64(vlen)
	}
}

// insert adds an entry for a key that has none.
func (g *Engine) insert(k string) *entry {
	e := &entry{key: k, expIdx: noExpiry}
	g.m[k] = e
	g.idx.insert(e)
	return e
}

// store returns the memory that holds value from now on, for a key whose
// value is old: the old memory, if it is the engine's own and the new value
// would leave little of it unused.
func (g *Engine) store(old, value []byte) []byte {
	n := len(value)
	if !g.Owns(n) {
		return value
	}
	if g.Owns(len(old)) && n <= cap(old) && n >= cap(old)-cap(old)/8 {
		return append(old[:0], value...)
	}
	return append([]byte(nil), value...)
}

// setExpiry makes at the expiry time of e (0: it does not expire).
func (g *Engine) setExpiry(e *entry, at int64) {
	e.expireAt = at
	i := int(e.expIdx)
	switch {
	case at != 0 && i == noExpiry:
		heap.Push(&g.exp, expRec{at: at, e: e})
	case at != 0:
		g.exp[i].at = at
		heap.Fix(&g.exp, i)
	case i != noExpiry:
		heap.Remove(&g.exp, i)
	}
}

func (g *Engine) toTombstone(e *entry, tombAt int64) {
	g.preserve(e.key, e)
	g.used -= int64(len(e.value))
	g.live--
	g.setExpiry(e, 0)
	e.value = nil
	e.live = false
	e.tombAt = tombAt
	g.tombs.push(e)
}

// reapExpired turns up to n keys whose TTL has ended into tombstones, the
// earliest first, and returns how many it found.
func (g *Engine) reapExpired(now int64, n int) (done int) {
	for ; done < n && len(g.exp) > 0 && g.exp[0].at <= now; done++ {
		e := g.exp[0].e
		g.toTombstone(e, e.expireAt) // expiry keeps the version
	}
	return done
}

// reclaimTombstones forgets up to n keys whose tombstone has been kept long
// enough, and returns how many it found.
func (g *Engine) reclaimTombstones(now int64, n int) (done int) {
	cut := now - int64(TombstoneRetention)
	for ; done < n && g.tombs.oldest != nil && g.tombs.oldest.tombAt <= cut; done++ {
		e := g.tombs.oldest
		g.preserveGone(e.key, e)
		g.tombs.remove(e)
		delete(g.m, e.key)
		g.idx.remove(e)
		g.used -= int64(len(e.key))
	}
	return done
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
// replay), with the versions and times it carries. Its value must not be
// modified afterwards, unless the engine owns values of its size (Owns).
func (g *Engine) Load(m *Mutation, lsn uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	e := g.m[m.Key]
	switch {
	case e == nil:
		e = g.insert(m.Key)
		g.used += int64(len(m.Key))
	case e.live:
		g.live--
		g.used -= int64(len(e.value))
	default:
		g.tombs.remove(e)
	}
	e.version = m.Version
	e.lsn = lsn
	switch m.Kind {
	case MutPut:
		e.live, e.value, e.tombAt = true, g.store(e.value, m.Value), 0
		g.setExpiry(e, m.ExpireAt)
		g.live++
		g.used += int64(len(m.Value))
	case MutDel:
		e.live, e.value, e.tombAt = false, nil, m.TombAt
		g.setExpiry(e, 0)
		g.tombs.push(e)
	}
}

// SortTombQueue restores creation order of the tombstones after a recovery.
func (g *Engine) SortTombQueue() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.sortTombQueue()
}

// FinishRecovery restores the single-node engine's capacity accounting before
// it serves requests. A later write may already reuse a reclaimed key's space.
// Expiries from the log and snapshot can predate even the oldest DELETE.
func (g *Engine) FinishRecovery() {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	g.reapExpired(now, len(g.exp))
	g.sortTombQueue()
	g.reclaimTombstones(now, len(g.m))
}

func (g *Engine) sortTombQueue() {
	var es []*entry
	for e := g.tombs.oldest; e != nil; e = e.newer {
		es = append(es, e)
	}
	slices.SortStableFunc(es, func(a, b *entry) int { return cmp.Compare(a.tombAt, b.tombAt) })
	g.tombs = tombList{}
	for _, e := range es {
		g.tombs.push(e)
	}
}

// SnapshotChunk shows visit the entries with keys greater than after ("": all of
// them), live keys and tombstones alike, in key order and as mutations: up to
// chunkKeys, and no more once their values add up to chunkBytes. It returns the
// key of the last one, and whether none are left.
//
// visit runs under the read lock and has to copy the value it is shown (see
// Owns). A snapshot that kept the values until they are written out would hold
// on to those that clients replace meanwhile, and a full store has no memory
// for a second copy (REQ-F1-RES-002).
func (g *Engine) SnapshotChunk(after string, visit func(m *Mutation)) (last string, done bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	last = after
	e := g.idx.seekGE(after + "\x00") // the smallest key greater than after; no key is empty
	var m Mutation
	for n, size := 0, 0; e != nil && n < chunkKeys && size < chunkBytes; n++ {
		if e.live {
			m = Mutation{Kind: MutPut, Key: e.key, Value: e.value, Version: e.version, ExpireAt: e.expireAt}
		} else {
			m = Mutation{Kind: MutDel, Key: e.key, Version: e.version, TombAt: e.tombAt}
		}
		visit(&m)
		size += len(m.Value)
		last = e.key
		e = e.next
	}
	return last, e == nil
}
