// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"
	"unsafe"
)

// clocked returns an engine whose clock the test sets.
func clocked(capacity int64) (*Engine, *int64) {
	clock := int64(1_000_000_000_000)
	g := New(capacity)
	g.SetClock(func() int64 { return clock })
	return g, &clock
}

// consistent compares the counters, the expiry heap, the tombstone list and the index with the entries.
func consistent(t *testing.T, g *Engine) {
	t.Helper()
	var live, used int64
	withTTL, dead := 0, 0
	for k, e := range g.m {
		used += int64(len(k))
		if e.live {
			live++
			used += int64(len(e.value))
		} else {
			dead++
		}
		if e.expireAt == 0 {
			if e.expIdx != noExpiry {
				t.Fatalf("%q does not expire but has position %d in the heap", k, e.expIdx)
			}
			continue
		}
		withTTL++
		if r := g.exp[e.expIdx]; r.e != e || r.at != e.expireAt {
			t.Fatalf("%q expires at %d; its record in the heap is of %q at %d", k, e.expireAt, r.e.key, r.at)
		}
	}
	if len(g.exp) != withTTL {
		t.Fatalf("%d records in the heap for %d keys that expire", len(g.exp), withTTL)
	}
	listed := 0
	var last *entry
	for e := g.tombs.oldest; e != nil; e = e.newer {
		if e.live || g.m[e.key] != e || e.older != last {
			t.Fatalf("%q should not be in the tombstone list, or not there", e.key)
		}
		listed++
		last = e
	}
	if listed != dead || g.tombs.newest != last {
		t.Fatalf("%d tombstones listed, %d exist", listed, dead)
	}
	if g.live != live || g.used != used {
		t.Fatalf("counters say %d live and %d used, the entries %d and %d", g.live, g.used, live, used)
	}
	for level := 0; level < maxLevel; level++ {
		want, found, last := 0, 0, ""
		for _, e := range g.m {
			if len(e.skip) >= level {
				want++
			}
		}
		for e := g.idx.head.after(level); e != nil; e = e.after(level) {
			if g.m[e.key] != e || (found > 0 && e.key <= last) {
				t.Fatalf("level %d of the index has %q after %q", level, e.key, last)
			}
			found++
			last = e.key
		}
		if found != want || (found > 0 && level >= g.idx.level) {
			t.Fatalf("level %d of %d in the index has %d keys, want %d", level, g.idx.level, found, want)
		}
	}
}

// TestEntrySize: another field would put every entry into the next size class of the allocator, or spread what a SCAN
// reads of a tombstone over two cache lines.
func TestEntrySize(t *testing.T) {
	var e entry
	if size, first := unsafe.Sizeof(e), unsafe.Offsetof(e.version); size > 128 || first != 64 {
		t.Fatalf("an entry takes %d bytes, the fields that a SCAN reads of a tombstone %d", size, first)
	}
}

type modelKey struct {
	version  uint64
	value    []byte
	live     bool
	expireAt int64
	deadAt   int64
}

// model is kvp.md Section 1 in its simplest form.
type model struct {
	keys     map[string]*modelKey
	capacity int64
}

func (m *model) expire(now int64) {
	for _, k := range m.keys {
		if k.live && k.expireAt != 0 && now >= k.expireAt {
			k.live, k.value, k.deadAt = false, nil, k.expireAt
		}
	}
}

func (m *model) used() (used int64) {
	for k, v := range m.keys {
		used += int64(len(k) + len(v.value))
	}
	return used
}

func (m *model) match(key string) uint64 {
	if k := m.keys[key]; k != nil && k.live {
		return k.version
	}
	return 0
}

func (m *model) put(key string, value []byte, cond bool, expected uint64, ttlMs uint64, now int64) (uint64, Result) {
	if cond && expected != m.match(key) {
		return 0, VersionMismatch
	}
	k := m.keys[key]
	grow := int64(len(key) + len(value))
	if k != nil {
		grow = int64(len(value) - len(k.value))
	}
	if m.used()+grow > m.capacity {
		return 0, NoSpace
	}
	if k == nil {
		k = &modelKey{}
		m.keys[key] = k
	}
	k.version++
	k.value, k.live, k.expireAt = bytes.Clone(value), true, 0
	if ttlMs > 0 {
		k.expireAt = now + int64(ttlMs)*int64(time.Millisecond)
	}
	return k.version, OK
}

func (m *model) del(key string, cond bool, expected uint64, now int64) (uint64, Result) {
	if cond && expected != m.match(key) {
		return 0, VersionMismatch
	}
	if m.match(key) == 0 {
		return 0, NotFound
	}
	k := m.keys[key]
	k.version++
	k.live, k.value, k.expireAt, k.deadAt = false, nil, 0, now
	return k.version, OK
}

type visited struct {
	key     string
	version uint64
	value   []byte
}

func scanAll(g *Engine, from, end string, limit, budget int) (out []visited, more bool) {
	more, _ = g.Scan(from, end, limit, budget, 16, func(key string, version uint64, value []byte) {
		out = append(out, visited{key, version, bytes.Clone(value)})
	})
	return out, more
}

// TestAgainstModel runs random operations against the engine and the model, with the background sweep at random
// moments: whether an expiry has been swept yet must not show in any answer.
func TestAgainstModel(t *testing.T) {
	for _, own := range []bool{false, true} {
		for seed := uint64(1); seed <= 20; seed++ {
			rng := rand.New(rand.NewPCG(seed, 11))
			const capacity = 4000
			g, clock := clocked(capacity)
			if own {
				g.OwnValues()
			}
			m := &model{keys: map[string]*modelKey{}, capacity: capacity}
			var buf [120]byte
			for i := 0; i < 20000; i++ {
				switch rng.IntN(200) {
				case 0:
					*clock += int64(TombstoneRetention)
				case 1, 2, 3, 4, 5, 6, 7, 8, 9, 10:
					*clock += int64(rng.IntN(2000)) * int64(time.Millisecond)
				}
				if rng.IntN(20) == 0 {
					g.sweep()
				}
				now := *clock
				m.expire(now)
				for k, v := range m.keys { // the engine may forget a tombstone, but not early
					if g.m[k] == nil {
						if v.live || now-v.deadAt < int64(60*time.Second) {
							t.Fatalf("seed %d op %d: %q is gone %v after it died", seed, i, k, time.Duration(now-v.deadAt))
						}
						delete(m.keys, k)
					}
				}
				key := fmt.Sprintf("k%02d", rng.IntN(60))
				cond := rng.IntN(3) == 0
				expected := uint64(0)
				if cond && rng.IntN(2) == 0 {
					expected = m.match(key) + uint64(rng.IntN(2))
				}
				switch rng.IntN(5) {
				case 0, 1:
					value := make([]byte, rng.IntN(len(buf)))
					if own {
						value = buf[:len(value)] // reused for every request, as a connection does
					}
					for j := range value {
						value[j] = byte(rng.Uint32())
					}
					ttl := uint64(0)
					if rng.IntN(2) == 0 {
						ttl = uint64(1 + rng.IntN(5000))
					}
					wantV, wantR := m.put(key, value, cond, expected, ttl, now)
					if v, r, _ := g.Put([]byte(key), value, cond, expected, ttl); v != wantV || r != wantR {
						t.Fatalf("seed %d op %d: PUT %s: %d %v, want %d %v", seed, i, key, v, r, wantV, wantR)
					}
				case 2:
					wantV, wantR := m.del(key, cond, expected, now)
					if v, r, _ := g.Delete([]byte(key), cond, expected); v != wantV || r != wantR {
						t.Fatalf("seed %d op %d: DELETE %s: %d %v, want %d %v", seed, i, key, v, r, wantV, wantR)
					}
				case 3:
					v, val, r, _ := g.Get([]byte(key))
					if (r == OK) != (m.match(key) != 0) || v != m.match(key) || r == OK && !bytes.Equal(val, m.keys[key].value) {
						t.Fatalf("seed %d op %d: GET %s: %d %q %v, want %+v", seed, i, key, v, val, r, m.keys[key])
					}
				case 4:
					from, end := fmt.Sprintf("k%02d", rng.IntN(60)), ""
					if rng.IntN(2) == 0 {
						end = fmt.Sprintf("k%02d", rng.IntN(60))
					}
					limit, budget := 1+rng.IntN(20), 1+rng.IntN(1500)
					var want []visited
					for k, v := range m.keys {
						if v.live && k >= from && (end == "" || k < end) {
							want = append(want, visited{k, v.version, v.value})
						}
					}
					slices.SortFunc(want, func(a, b visited) int { return bytes.Compare([]byte(a.key), []byte(b.key)) })
					n, size := 0, 0
					for n < len(want) && n < limit {
						size += 16 + len(want[n].key) + len(want[n].value)
						if n > 0 && size > budget {
							break
						}
						n++
					}
					got, more := scanAll(g, from, end, limit, budget)
					same := func(a, b visited) bool {
						return a.key == b.key && a.version == b.version && bytes.Equal(a.value, b.value)
					}
					if more != (n < len(want)) || !slices.EqualFunc(got, want[:n], same) {
						t.Fatalf("seed %d op %d: SCAN [%q, %q) limit %d budget %d: %v more %v, want %v", seed, i, from, end,
							limit, budget, got, more, want[:n])
					}
				}
				if i%50 == 0 {
					if _, used, _ := g.Stats(); used != m.used() {
						t.Fatalf("seed %d op %d: %d bytes used, want %d", seed, i, used, m.used())
					}
					consistent(t, g)
				}
			}
		}
	}
}

// TestRenewalsLeaveNothingBehind: the bookkeeping of a key does not grow with the number of its writes.
func TestRenewalsLeaveNothingBehind(t *testing.T) {
	g, clock := clocked(1 << 20)
	for round := 0; round < 1000; round++ {
		*clock += int64(time.Millisecond)
		for i := 0; i < 20; i++ {
			key := []byte(fmt.Sprintf("k%d", i))
			if i%2 == 0 && round%2 == 0 {
				g.Delete(key, false, 0)
			} else {
				g.Put(key, []byte("v"), false, 0, 3_600_000)
			}
		}
	}
	consistent(t, g)
	if len(g.exp) != 20 || g.tombs.oldest != nil {
		t.Fatalf("%d expiry records for 20 keys, tombstone list %v", len(g.exp), g.tombs)
	}
}

// TestManyExpiriesAtOnce: keys that expire together are processed in batches, and whoever needs the result of all of
// them (STATS, a PUT that needs the space) gets it without waiting for the background sweep.
func TestManyExpiriesAtOnce(t *testing.T) {
	const keys = 10*batchKeys + 7
	fill := func() (*Engine, *int64) {
		g, clock := clocked(keys * (8 + 100))
		for i := 0; i < keys; i++ {
			if _, r, _ := g.Put([]byte(fmt.Sprintf("k%07d", i)), make([]byte, 100), false, 0, 1000); r != OK {
				t.Fatalf("PUT %d: %v", i, r)
			}
		}
		*clock += int64(time.Second)
		return g, clock
	}

	g, clock := fill()
	g.mu.Lock()
	if n := g.reapExpired(*clock, batchKeys); n != batchKeys {
		t.Fatalf("one batch expired %d keys", n)
	}
	g.mu.Unlock()
	if live, used, _ := g.Stats(); live != 0 || used != keys*8 {
		t.Fatalf("STATS: %d live, %d used", live, used)
	}
	consistent(t, g)

	g, _ = fill()
	if v, r, _ := g.Put([]byte("k0000000"), make([]byte, keys*100), false, 0, 0); r != OK || v != 2 {
		t.Fatalf("a PUT that needs all of the freed space: %d %v", v, r)
	}
	if _, r, _ := g.Put([]byte("k0000001"), []byte("x"), false, 0, 0); r != NoSpace {
		t.Fatalf("a PUT into a full store: %v", r)
	}

	g, clock = fill()
	*clock += int64(TombstoneRetention)
	g.sweep()
	if live, used, _ := g.Stats(); live != 0 || used != 0 || len(g.m) != 0 {
		t.Fatalf("after the retention: %d live, %d used, %d entries", live, used, len(g.m))
	}
	consistent(t, g)
}

// TestScanOverTombstones: a page is empty only if nothing live is left, however many dead keys it steps over.
func TestScanOverTombstones(t *testing.T) {
	g, _ := clocked(1 << 30)
	const dead = 3*batchKeys + 5
	for i := 0; i < dead; i++ {
		key := []byte(fmt.Sprintf("k%07d", i))
		g.Put(key, []byte("v"), false, 0, 0)
		g.Delete(key, false, 0)
	}
	if got, more := scanAll(g, "k", "", 10, 1000); len(got) != 0 || more {
		t.Fatalf("dead keys only: %v, more %v", got, more)
	}
	g.Put([]byte("k9"), []byte("last"), false, 0, 0)
	if got, more := scanAll(g, "k", "", 10, 1000); len(got) != 1 || got[0].key != "k9" || more {
		t.Fatalf("one live key after the dead ones: %v, more %v", got, more)
	}
	g.Put([]byte("a"), []byte("first"), false, 0, 0)
	if got, more := scanAll(g, "", "", 1, 1000); len(got) != 1 || got[0].key != "a" || !more {
		t.Fatalf("live keys on both sides: %v, more %v", got, more)
	}
}

// TestOwnedValues: which values the engine copies, and which memory it overwrites.
func TestOwnedValues(t *testing.T) {
	g, _ := clocked(1 << 30)
	g.OwnValues()
	key := []byte("k")
	at := func() *byte { return &g.m["k"].value[0] }

	mine := bytes.Repeat([]byte("a"), 1024)
	g.Put(key, mine, false, 0, 0)
	first := at()
	if first == &mine[0] {
		t.Fatal("a small value was not copied")
	}
	_, got, _, _ := g.Get(key)
	g.Put(key, bytes.Repeat([]byte("b"), 1000), false, 0, 0)
	if at() != first {
		t.Fatal("a value of nearly the same size did not reuse the memory")
	}
	if !bytes.Equal(got, mine) {
		t.Fatal("a value that GET returned changed with the next PUT")
	}
	g.Put(key, []byte("c"), false, 0, 0)
	if at() == first {
		t.Fatal("a much smaller value keeps the memory of the old one")
	}

	large := bytes.Repeat([]byte("d"), MaxOwned+1)
	g.Put(key, large, false, 0, 0)
	if at() != &large[0] {
		t.Fatal("a large value was copied")
	}
	g.Put(key, bytes.Repeat([]byte("e"), MaxOwned), false, 0, 0)
	if !bytes.Equal(large, bytes.Repeat([]byte("d"), MaxOwned+1)) {
		t.Fatal("a value that the engine does not own was overwritten")
	}

	g.Put(key, mine[:0], false, 0, 0)
	if v := g.m["k"].value; cap(v) != 0 {
		t.Fatalf("an empty value holds %d bytes", cap(v))
	}
}

// TestLogKeepsTheValueItIsGiven: a record that waits for the log is not changed by the PUTs that follow, which overwrite
// the engine's own copy of the value.
func TestLogKeepsTheValueItIsGiven(t *testing.T) {
	g, _ := clocked(1 << 30)
	g.OwnValues()
	var logged []Mutation
	g.SetLog(func(m *Mutation) (uint64, error) {
		logged = append(logged, *m)
		return uint64(len(logged)), nil
	})
	value := func(i int) []byte { return bytes.Repeat([]byte{byte('a' + i)}, 1024) }
	for i := 0; i < 3; i++ {
		g.Put([]byte("k"), value(i), false, 0, 0)
	}
	for i, m := range logged {
		if !bytes.Equal(m.Value, value(i)) {
			t.Fatalf("record %d holds %q... now", i, m.Value[:8])
		}
	}
}

// TestLogBusy: a write that waits for room in the log leaves the lock to others, and is decided again when there is room:
// it follows what they have written meanwhile, or is refused because of it.
func TestLogBusy(t *testing.T) {
	g, _ := clocked(100)
	k := []byte("k")
	var meanwhile func() // what others do while the next write waits
	var logged []Mutation
	g.SetLog(func(m *Mutation) (uint64, error) {
		if wait := meanwhile; wait != nil {
			meanwhile = nil
			return 0, LogBusy(wait)
		}
		logged = append(logged, *m)
		return uint64(len(logged)), nil
	})
	for i, c := range []struct {
		meanwhile, write func() (uint64, Result, uint64)
		version          uint64
		res              Result
		lsn              uint64
	}{
		{func() (uint64, Result, uint64) { return g.Put(k, []byte("a"), false, 0, 0) },
			func() (uint64, Result, uint64) { return g.Put(k, []byte("b"), false, 0, 0) }, 2, OK, 2},
		{func() (uint64, Result, uint64) { return g.Put(k, []byte("c"), false, 0, 0) },
			func() (uint64, Result, uint64) { return g.Put(k, []byte("d"), true, 2, 0) }, 0, VersionMismatch, 3},
		{func() (uint64, Result, uint64) { return g.Put(k, []byte("e"), false, 0, 0) },
			func() (uint64, Result, uint64) { return g.Delete(k, false, 0) }, 5, OK, 5},
		{func() (uint64, Result, uint64) { return g.Put([]byte("l"), bytes.Repeat([]byte("f"), 98), false, 0, 0) },
			func() (uint64, Result, uint64) { return g.Put(k, []byte("g"), false, 0, 0) }, 0, NoSpace, 0},
	} {
		meanwhile = func() {
			if _, res, _ := c.meanwhile(); res != OK {
				t.Errorf("write %d: the other one: result %d", i, res) // not Fatal: Put unlocks when it returns
			}
		}
		if version, res, lsn := c.write(); version != c.version || res != c.res || lsn != c.lsn {
			t.Fatalf("write %d: version %d, result %d, LSN %d, want %d, %d, %d", i, version, res, lsn, c.version, c.res, c.lsn)
		}
		consistent(t, g)
	}
	for i, m := range logged[:5] {
		if m.Key != "k" || m.Version != uint64(i+1) {
			t.Fatalf("record %d of the log is version %d of %q", i+1, m.Version, m.Key)
		}
	}
}

// TestLoadFromReusedMemory: recovery reads every record into the same buffer.
func TestLoadFromReusedMemory(t *testing.T) {
	g, _ := clocked(1 << 30)
	g.OwnValues()
	buf := make([]byte, 1024)
	for i := 0; i < 5; i++ {
		for j := range buf {
			buf[j] = byte('a' + i)
		}
		g.Load(&Mutation{Kind: MutPut, Key: fmt.Sprint("k", i%2), Value: buf, Version: uint64(i + 1)}, uint64(i+1))
	}
	for i := 3; i < 5; i++ {
		version, value, _, _ := g.Get([]byte(fmt.Sprint("k", i%2)))
		if version != uint64(i+1) || !bytes.Equal(value, bytes.Repeat([]byte{byte('a' + i)}, len(buf))) {
			t.Fatalf("k%d is at version %d with %q..., want version %d", i%2, version, value[:8], i+1)
		}
	}
	consistent(t, g)
}

// TestSnapshotChunks: the chunks show every entry once, in key order; a chunk ends with chunkKeys entries, with
// chunkBytes of values or with the last entry, and writes have their turn between two of them.
func TestSnapshotChunks(t *testing.T) {
	g, _ := clocked(1 << 30)
	g.OwnValues()
	if _, done := g.SnapshotChunk("", func(m *Mutation) { t.Fatalf("an empty store shows %q", m.Key) }); !done {
		t.Fatal("an empty store is not done at once")
	}
	for i := 0; i < 3*chunkKeys+5; i++ {
		key := []byte(fmt.Sprintf("small%05d", i))
		g.Put(key, []byte(fmt.Sprint("value ", i)), false, 0, uint64(i%2)*3600_000)
		if i%7 == 0 {
			g.Delete(key, false, 0)
		}
	}
	for i := 0; i < 5; i++ {
		g.Put([]byte(fmt.Sprintf("large%d", i)), bytes.Repeat([]byte{byte(i)}, chunkBytes*2/3), false, 0, 0)
	}
	want := dump(g)
	for k, m := range want {
		m.Value = slices.Clone(m.Value)
		want[k] = m
	}
	got := map[string]Mutation{}
	chunks := 0
	for after, done := "", false; !done; chunks++ {
		keys, size, last := 0, 0, after
		after, done = g.SnapshotChunk(after, func(m *Mutation) {
			if m.Key <= last || keys == chunkKeys || size >= chunkBytes {
				t.Fatalf("chunk %d shows %q after %q, %d entries and %d bytes", chunks, m.Key, last, keys, size)
			}
			last = m.Key
			keys++
			size += len(m.Value)
			got[m.Key] = Mutation{m.Kind, m.Key, slices.Clone(m.Value), m.Version, m.ExpireAt, m.TombAt}
		})
		if after != last || (!done && keys < chunkKeys && size < chunkBytes) {
			t.Fatalf("chunk %d ends at %q after %q, %d entries and %d bytes", chunks, after, last, keys, size)
		}
		g.Put([]byte(last), []byte("overwritten"), false, 0, 0)
	}
	if len(got) != len(want) || chunks < 6 {
		t.Fatalf("%d entries in %d chunks, want %d", len(got), chunks, len(want))
	}
	for k, w := range want {
		if !same(got[k], w) {
			t.Fatalf("%q: the snapshot has %+v, the store had %+v", k, got[k], w)
		}
	}
}

// TestConcurrentUse: readers, writers, scans, STATS and the background sweep at once, on keys that expire all the
// time. Every value a reader sees is one that was written, whole. Run with -race.
func TestConcurrentUse(t *testing.T) {
	g := New(1 << 20)
	g.OwnValues()
	g.Start()
	defer g.Close()
	whole := func(value []byte) {
		if len(value) == 0 || bytes.Count(value, value[:1]) != len(value) {
			t.Errorf("a torn value: %q", value)
		}
	}
	end := time.Now().Add(500 * time.Millisecond)
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(w), 7))
			buf := make([]byte, 600)
			for time.Now().Before(end) {
				key := []byte(fmt.Sprintf("k%02d", rng.IntN(50)))
				switch rng.IntN(6) {
				case 0, 1:
					value := buf[:500+rng.IntN(100)]
					for i := range value {
						value[i] = byte('a' + w)
					}
					g.Put(key, value, false, 0, uint64(1+rng.IntN(5)))
				case 2:
					g.Delete(key, false, 0)
				case 3:
					g.Read(key, func(_ uint64, value []byte) { whole(value) })
				case 4:
					last := ""
					g.Scan("", "", 100, 1<<20, 16, func(key string, _ uint64, value []byte) {
						whole(value)
						if key <= last {
							t.Errorf("SCAN returned %q after %q", key, last)
						}
						last = key
					})
				case 5:
					g.Stats()
				}
			}
		}()
	}
	wg.Wait()
	g.mu.Lock()
	defer g.mu.Unlock()
	consistent(t, g)
}
