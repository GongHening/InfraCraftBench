// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"f2ref/internal/prefix"
)

// How jobs share the KV of a common prompt beginning. A job hands every prompt block that a Step has filled to the prefix cache and
// goes on using it. Before each Step the jobs take over the next blocks of their prompts that are cached by then. While one job writes
// a block that others need as well, they wait for it (writers), so the beginning is computed once however many jobs come together.
// Nobody depends on one job in particular: when it leaves, its blocks stay, and the next one goes on where it stopped.

// sharable returns the keys of the prompt blocks that the job takes from the prefix cache or gives to it.
func (r *req) sharable() []prefix.Key {
	if r.alone {
		return nil
	}
	return r.keys
}

// nextShared returns the key of the block that the job writes next, if that block is one to share.
func (e *Engine) nextShared(r *req) (prefix.Key, bool) {
	i := len(r.shared)
	if r.written != i*e.blockTokens || i >= len(r.sharable()) {
		return prefix.Key{}, false
	}
	return r.keys[i], true
}

// takeCached lets the job take over the blocks that come next in its prompt and are in the prefix cache.
func (e *Engine) takeCached(r *req) {
	for {
		key, ok := e.nextShared(r)
		if !ok {
			return
		}
		b := e.cache.Take(key)
		if b == nil {
			return
		}
		r.shared = append(r.shared, b)
		r.blocks = append(r.blocks, b.ID)
		r.written += e.blockTokens
		r.taken += e.blockTokens
	}
}

// publish hands the prompt blocks that the job has filled to the prefix cache. A block that the cache does not take stays with the job.
func (e *Engine) publish(r *req) {
	keys := r.sharable()
	for i := len(r.shared); i < len(keys) && (i+1)*e.blockTokens <= r.written; i++ {
		var parent *prefix.Block
		if i > 0 {
			parent = r.shared[i-1]
		}
		b := e.cache.Publish(parent, keys[i], r.blocks[i])
		if b == nil {
			return
		}
		r.shared = append(r.shared, b)
	}
}

// emptyCache moves the blocks of the prefix cache to the reserve. The jobs that have written something keep their blocks, but nobody can
// find these any more, so they share no further ones and count for themselves.
func (e *Engine) emptyCache() {
	e.reserve = append(e.reserve, e.cache.Flush()...)
	for _, r := range e.batch {
		if r.written > 0 && !r.alone {
			e.unclaim(r)
			r.alone = true
		}
	}
}
