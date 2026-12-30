// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package prefix

import (
	"encoding/json"
	"math/rand/v2"
	"slices"
	"testing"
)

const width = 4

// tokens returns n tokens that begin with start and count up.
func tokens(start uint32, n int) []uint32 {
	out := make([]uint32, n)
	for i := range out {
		out[i] = start + uint32(i)
	}
	return out
}

// device hands out block ids and knows which of them the cache or a job has.
type device struct {
	t    *testing.T
	c    *Cache
	next uint32
	jobs map[*job]bool
	free []uint32 // what has come back
}

// job is a request that has a part of its prompt on the device.
type job struct {
	keys   []Key
	blocks []*Block
}

func newDevice(t *testing.T) *device {
	return &device{t: t, c: New(), jobs: make(map[*job]bool)}
}

// begin starts a job: it takes the blocks that are cached.
func (d *device) begin(prompt []uint32) *job {
	d.t.Helper()
	j := &job{keys: Keys("m", prompt, width)}
	for _, k := range j.keys {
		b := d.c.Take(k)
		if b == nil {
			break
		}
		j.blocks = append(j.blocks, b)
	}
	d.jobs[j] = true
	d.check()
	return j
}

// write computes the next n shared blocks of the job and publishes them; it returns how many the cache has taken.
func (d *device) write(j *job, n int) (taken int) {
	d.t.Helper()
	for range n {
		var parent *Block
		if len(j.blocks) > 0 {
			parent = j.blocks[len(j.blocks)-1]
		}
		d.next++
		b := d.c.Publish(parent, j.keys[len(j.blocks)], d.next)
		if b == nil {
			break
		}
		j.blocks = append(j.blocks, b)
		taken++
	}
	d.check()
	return taken
}

func (d *device) end(j *job) {
	d.t.Helper()
	delete(d.jobs, j)
	d.free = append(d.free, d.c.Release(j.blocks)...)
	d.check()
}

func (d *device) check() {
	d.t.Helper()
	users := make(map[*Block]int)
	for j := range d.jobs {
		for _, b := range j.blocks {
			users[b]++
		}
	}
	if err := d.c.Check(users); err != nil {
		d.t.Fatal(err)
	}
}

func (d *device) want(owned, unused, cached int) {
	d.t.Helper()
	if d.c.Owned() != owned || d.c.Unused() != unused || d.c.Len() != cached {
		d.t.Fatalf("owned %d, unused %d, cached %d; want %d, %d, %d", d.c.Owned(), d.c.Unused(), d.c.Len(), owned, unused, cached)
	}
}

// The keys cover the full blocks before the one with the last prompt token, and each depends on everything before it.
func TestKeys(t *testing.T) {
	for n, want := range map[int]int{1: 0, width: 0, width + 1: 1, 2 * width: 1, 2*width + 1: 2, 3*width - 1: 2} {
		if got := len(Keys("m", tokens(1, n), width)); got != want {
			t.Errorf("a prompt of %d tokens has %d keys, want %d", n, got, want)
		}
	}
	base := Keys("m", tokens(1, 13), width)
	if longer := Keys("m", tokens(1, 40), width); !slices.Equal(base, longer[:3]) {
		t.Errorf("prompts that begin alike have different keys for the common blocks")
	}
	changed := tokens(1, 13)
	changed[5]++
	other := Keys("m", changed, width)
	if other[0] != base[0] || other[1] == base[1] || other[2] == base[2] {
		t.Errorf("a token in the second block has to change the second key and all after it, and no other")
	}
	if Keys("n", tokens(1, 13), width)[0] == base[0] {
		t.Errorf("two models share a key")
	}
}

func TestKeyText(t *testing.T) {
	keys := Keys("m", tokens(1, 13), width)
	raw, err := json.Marshal(keys)
	if err != nil {
		t.Fatal(err)
	}
	var back []Key
	if err := json.Unmarshal(raw, &back); err != nil || !slices.Equal(back, keys) {
		t.Errorf("%s comes back as %v (%v)", raw, back, err)
	}
	for _, bad := range []string{`["00"]`, `["` + string(make([]byte, 64)) + `"]`, `[7]`} {
		if json.Unmarshal([]byte(bad), &back) == nil {
			t.Errorf("%q is accepted as a list of keys", bad)
		}
	}
}

func TestSharing(t *testing.T) {
	d := newDevice(t)
	first := d.begin(tokens(1, 17))
	if d.write(first, 4) != 4 {
		t.Fatal("the cache has not taken the blocks of the first job")
	}
	d.want(4, 0, 4)
	second := d.begin(append(tokens(1, 10), 99, 99, 99)) // the same first two blocks
	if len(second.blocks) != 2 || second.blocks[1] != first.blocks[1] {
		t.Fatalf("the second job has taken %d blocks, want the 2 it has in common with the first", len(second.blocks))
	}
	d.end(first)
	d.want(4, 2, 4)
	if got := d.c.Match(first.keys); got != 4 {
		t.Errorf("%d blocks match, want 4", got)
	}
	d.end(second)
	d.want(4, 4, 4)
	if len(d.free) != 0 {
		t.Errorf("blocks %v have come back although they are cached", d.free)
	}
}

// A block whose content is in the cache already stays with the job that has written it.
func TestPublishTwice(t *testing.T) {
	d := newDevice(t)
	a, b := d.begin(tokens(1, 9)), d.begin(tokens(1, 9))
	if d.write(a, 1) != 1 || d.write(b, 1) != 0 {
		t.Fatal("the content is in the cache twice")
	}
	d.want(1, 0, 1)
}

// Evict takes what was released first, and of one prompt the last block first.
func TestEvictOrder(t *testing.T) {
	d := newDevice(t)
	old, young := d.begin(tokens(1, 13)), d.begin(tokens(100, 13))
	d.write(old, 3)
	d.write(young, 3)
	oldIDs, youngIDs := ids(old), ids(young)
	d.end(old)
	d.end(young)
	if got := d.c.Evict(2); !slices.Equal(got, []uint32{oldIDs[2], oldIDs[1]}) {
		t.Errorf("evicted %v, want the end of the prompt that was released first, %v", got, oldIDs)
	}
	again := d.begin(tokens(1, 13)) // uses the first block, which makes it the last one to go
	if len(again.blocks) != 1 {
		t.Fatalf("%d blocks are left of the first prompt, want 1", len(again.blocks))
	}
	d.end(again)
	if got := d.c.Evict(10); !slices.Equal(got, []uint32{youngIDs[2], youngIDs[1], youngIDs[0], oldIDs[0]}) {
		t.Errorf("evicted %v, want %v and then %d", got, youngIDs, oldIDs[0])
	}
	d.want(0, 0, 0)
}

func ids(j *job) []uint32 {
	var out []uint32
	for _, b := range j.blocks {
		out = append(out, b.ID)
	}
	return out
}

// What a job uses is never evicted, and neither is a block before it.
func TestEvictSparesUsedBlocks(t *testing.T) {
	d := newDevice(t)
	long := d.begin(tokens(1, 17))
	d.write(long, 4)
	short := d.begin(tokens(1, 9))
	d.end(long)
	if got := d.c.Evict(10); len(got) != 2 {
		t.Errorf("evicted %v, want the 2 blocks that the short job does not use", got)
	}
	d.want(2, 0, 2)
	d.end(short)
	d.want(2, 2, 2)
}

// After a flush nothing is found any more. The blocks in use come back with their last user, and the job behind them can publish no more:
// nobody could find what it has.
func TestFlush(t *testing.T) {
	d := newDevice(t)
	gone, a := d.begin(tokens(100, 9)), d.begin(tokens(1, 17))
	d.write(gone, 2)
	d.write(a, 2)
	b := d.begin(tokens(1, 17))
	d.end(gone)
	if got := d.c.Flush(); len(got) != 2 {
		t.Errorf("the flush returns %v, want the 2 unused blocks", got)
	}
	d.check()
	d.want(2, 0, 0)
	if d.c.Match(a.keys) != 0 || len(d.begin(tokens(1, 17)).blocks) != 0 {
		t.Error("a flushed block is still found")
	}
	if d.write(a, 1) != 0 {
		t.Error("the cache has taken a block behind one that is not cached")
	}
	fresh := d.begin(tokens(1, 17)) // the same content, written again
	if d.write(fresh, 1) != 1 {
		t.Error("the content cannot be cached again after the flush")
	}
	d.end(a)
	if len(d.free) != 0 {
		t.Errorf("blocks %v have come back while a job uses them", d.free)
	}
	d.end(b)
	if len(d.free) != 2 {
		t.Errorf("blocks %v have come back after the last user, want 2", d.free)
	}
	d.want(1, 0, 1)
}

func TestReset(t *testing.T) {
	d := newDevice(t)
	j := d.begin(tokens(1, 17))
	d.write(j, 4)
	d.end(j)
	d.begin(tokens(1, 9))
	clear(d.jobs)
	d.c.Reset()
	d.check()
	d.want(0, 0, 0)
}

// Random jobs over a few prompts that branch: the bookkeeping holds after every step, and in the end every block has come back once.
func TestRandom(t *testing.T) {
	for seed := range uint64(20) {
		rng := rand.New(rand.NewPCG(seed, 1))
		d := newDevice(t)
		var prompts [][]uint32
		for range 6 {
			p := tokens(1, 4+rng.IntN(30))
			for i := rng.IntN(len(p)); i < len(p); i++ {
				p[i] += uint32(rng.IntN(2)) * 1000
			}
			prompts = append(prompts, p)
		}
		var running []*job
		published := 0
		for range 400 {
			switch op := rng.IntN(10); {
			case op < 4:
				running = append(running, d.begin(prompts[rng.IntN(len(prompts))]))
			case op < 7 && len(running) > 0:
				j := running[rng.IntN(len(running))]
				if rest := len(j.keys) - len(j.blocks); rest > 0 {
					published += d.write(j, 1+rng.IntN(rest))
				}
			case op < 9 && len(running) > 0:
				i := rng.IntN(len(running))
				d.end(running[i])
				running = slices.Delete(running, i, i+1)
			case op == 9 && rng.IntN(5) == 0:
				d.free = append(d.free, d.c.Flush()...)
			case op == 9:
				d.free = append(d.free, d.c.Evict(rng.IntN(4))...)
			}
			d.check()
		}
		for _, j := range running {
			d.end(j)
		}
		d.free = append(d.free, d.c.Evict(d.c.Unused())...)
		d.want(0, 0, 0)
		slices.Sort(d.free)
		if len(d.free) != published || len(slices.Compact(d.free)) != published {
			t.Fatalf("seed %d: %d blocks were published, these have come back: %v", seed, published, d.free)
		}
	}
}
