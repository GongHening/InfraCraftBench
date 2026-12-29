// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"
)

// dump returns the engine's state as mutations, the way a snapshot reads it.
func dump(g *Engine) map[string]Mutation {
	out := map[string]Mutation{}
	for _, n := 0, g.idx.head.next[0]; n != nil; n = n.next[0] {
		e := n.e
		if e.live {
			out[n.key] = Mutation{Kind: MutPut, Key: n.key, Value: e.value, Version: e.version, ExpireAt: e.expireAt}
		} else {
			out[n.key] = Mutation{Kind: MutDel, Key: n.key, Version: e.version, TombAt: e.tombAt}
		}
	}
	return out
}

func same(a, b Mutation) bool {
	return a.Kind == b.Kind && a.Key == b.Key && string(a.Value) == string(b.Value) && a.Version == b.Version &&
		a.ExpireAt == b.ExpireAt && a.TombAt == b.TombAt
}

// TestCursorIsConsistent: a snapshot cursor returns exactly the state at its
// creation, whatever writes, expiries and reclamations happen while it reads.
func TestCursorIsConsistent(t *testing.T) {
	for seed := uint64(1); seed <= 30; seed++ {
		rng := rand.New(rand.NewPCG(seed, 1))
		clock := int64(1_000_000_000_000)
		g := New(1 << 30)
		g.SetClock(func() int64 { return clock })
		key := func() []byte { return []byte(fmt.Sprintf("k%03d", rng.IntN(300))) }
		write := func() {
			clock += int64(rng.IntN(3000)) * int64(time.Millisecond)
			g.Advance()
			switch rng.IntN(4) {
			case 0:
				g.Delete(key(), false, 0)
			case 1:
				g.Put(key(), []byte(fmt.Sprint(rng.Uint64())), false, 0, uint64(1+rng.IntN(5000)))
			default:
				g.Put(key(), []byte(fmt.Sprint(rng.Uint64())), false, 0, 0)
			}
		}
		for i := 0; i < 2000; i++ {
			write()
		}
		want := dump(g)
		cur := g.BeginSnapshot()
		got := map[string]Mutation{}
		var lastKey string
		for {
			for i := 0; i < rng.IntN(20); i++ {
				write()
			}
			ms, done := cur.Next(1 + rng.IntN(7))
			for _, m := range ms {
				if m.Key <= lastKey && lastKey != "" {
					t.Fatalf("seed %d: key %q after %q", seed, m.Key, lastKey)
				}
				lastKey = m.Key
				got[m.Key] = m
			}
			if done {
				break
			}
		}
		cur.Close()
		if len(got) != len(want) {
			t.Fatalf("seed %d: cursor read %d keys, state had %d", seed, len(got), len(want))
		}
		for k, w := range want {
			if !same(got[k], w) {
				t.Fatalf("seed %d: key %s: cursor %+v, state %+v", seed, k, got[k], w)
			}
		}
	}
}

// TestCursorChunks: a cursor that stops after a few bytes of values still
// returns exactly the state at its creation, and keeps nothing it has read:
// what it saved for a key is dropped when the key is returned.
func TestCursorChunks(t *testing.T) {
	for seed := uint64(1); seed <= 20; seed++ {
		rng := rand.New(rand.NewPCG(seed, 2))
		clock := int64(1_000_000_000_000)
		g := New(1 << 30)
		g.SetClock(func() int64 { return clock })
		key := func() []byte { return []byte(fmt.Sprintf("k%03d", rng.IntN(300))) }
		value := func() []byte { return make([]byte, rng.IntN(400)) }
		write := func() {
			clock += int64(rng.IntN(3000)) * int64(time.Millisecond)
			g.Advance()
			switch rng.IntN(4) {
			case 0:
				g.Delete(key(), false, 0)
			case 1:
				g.Put(key(), value(), false, 0, uint64(1+rng.IntN(5000)))
			default:
				g.Put(key(), value(), false, 0, 0)
			}
		}
		for i := 0; i < 2000; i++ {
			write()
		}
		want := dump(g)
		cur := g.BeginSnapshot()
		cur.chunkBytes = 1 + rng.IntN(1500)
		got := map[string]Mutation{}
		var lastKey string
		for calls := 0; ; calls++ {
			for i := 0; i < rng.IntN(60); i++ {
				write()
			}
			ms, done := cur.Next(1 + rng.IntN(40))
			size := 0
			for _, m := range ms {
				if m.Key <= lastKey && lastKey != "" {
					t.Fatalf("seed %d: key %q after %q", seed, m.Key, lastKey)
				}
				lastKey = m.Key
				got[m.Key] = m
				size += len(m.Value)
			}
			if size >= cur.chunkBytes+400 {
				t.Fatalf("seed %d: a chunk of %d value bytes, limit %d", seed, size, cur.chunkBytes)
			}
			g.mu.RLock()
			held := int64(0)
			for k, e := range cur.c.saved {
				if cur.c.begun && k <= cur.c.pos {
					t.Fatalf("seed %d: state of %q kept after the cursor passed it", seed, k)
				}
				if e != nil {
					held += int64(len(e.value))
				}
			}
			if held != g.SnapPinned() {
				t.Fatalf("seed %d: the cursor keeps %d value bytes alive, SnapPinned says %d", seed, held, g.SnapPinned())
			}
			for _, k := range cur.c.gone {
				if cur.c.begun && k <= cur.c.pos {
					t.Fatalf("seed %d: removed key %q listed after the cursor passed it", seed, k)
				}
			}
			g.mu.RUnlock()
			if done {
				break
			}
			if calls > 100000 {
				t.Fatalf("seed %d: the cursor does not end", seed)
			}
		}
		if len(cur.c.saved) != 0 || len(cur.c.gone) != 0 {
			t.Fatalf("seed %d: cursor still holds %d states and %d removed keys at the end", seed, len(cur.c.saved), len(cur.c.gone))
		}
		cur.Close()
		if g.SnapPinned() != 0 {
			t.Fatalf("seed %d: %d bytes pinned after the cursor closed", seed, g.SnapPinned())
		}
		if len(got) != len(want) {
			t.Fatalf("seed %d: cursor read %d keys, state had %d", seed, len(got), len(want))
		}
		for k, w := range want {
			if !same(got[k], w) {
				t.Fatalf("seed %d: key %s: cursor %+v, state %+v", seed, k, got[k], w)
			}
		}
	}
}

// TestAdvanceIsDeterministic: two engines that apply the same writes at the
// same clock values end in the same state, whenever Stats is called.
func TestAdvanceIsDeterministic(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 5))
	var c1, c2 int64 = 1e12, 1e12
	a, b := New(1<<20), New(1<<20)
	a.SetClock(func() int64 { return c1 })
	b.SetClock(func() int64 { return c2 })
	for i := 0; i < 20000; i++ {
		dt := int64(rng.IntN(500)) * int64(time.Millisecond)
		k := []byte(fmt.Sprintf("k%d", rng.IntN(500)))
		v := make([]byte, rng.IntN(4000))
		ttl := uint64(0)
		if rng.IntN(3) == 0 {
			ttl = uint64(1 + rng.IntN(70000))
		}
		del := rng.IntN(4) == 0
		cond := rng.IntN(5) == 0
		exp := uint64(rng.IntN(3))
		var r1, r2 Result
		var v1, v2 uint64
		for _, x := range []struct {
			g *Engine
			c *int64
			r *Result
			v *uint64
		}{{a, &c1, &r1, &v1}, {b, &c2, &r2, &v2}} {
			*x.c += dt
			x.g.Advance()
			if x.g == a && i%7 == 0 {
				x.g.Stats() // a read in between must not change decisions
			}
			if del {
				*x.v, *x.r, _ = x.g.Delete(k, cond, exp)
			} else {
				*x.v, *x.r, _ = x.g.Put(k, v, cond, exp, ttl)
			}
		}
		if r1 != r2 || v1 != v2 {
			t.Fatalf("op %d: results differ: %v/%d vs %v/%d", i, r1, v1, r2, v2)
		}
	}
	l1, u1, _ := a.Stats()
	l2, u2, _ := b.Stats()
	if l1 != l2 || u1 != u2 {
		t.Fatalf("stats differ: %d/%d vs %d/%d", l1, u1, l2, u2)
	}
}
