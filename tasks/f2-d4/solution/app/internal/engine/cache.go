// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"math"

	pb "f2ref/internal/pb"
	"f2ref/internal/prefix"
)

func (e *Engine) RouteState(keys []prefix.Key) (int, float64) {
	return e.cache.Match(keys), math.Float64frombits(e.slowdown.Load())
}

func (e *Engine) CacheBlocks() int { return e.cache.Len() }

func (e *Engine) acquirePrefix(r *req) {
	r.prefixKeys = prefix.Keys(e.cfg.ModelID, r.job.Prompt, e.blockTokens)
	eligible := (len(r.job.Prompt) - 1) / e.blockTokens
	r.blocks = e.cache.Acquire(r.prefixKeys[:eligible])
	r.prefilled = len(r.blocks) * e.blockTokens
	r.published = len(r.blocks)
	r.cacheHit = r.prefilled
}

func (e *Engine) recordPrefix(r *req) {
	end := min(len(r.prefixKeys), r.prefilled/e.blockTokens)
	e.cache.Publish(r.prefixKeys, r.blocks, r.published, end)
	r.published = end
	if r.cacheHit > 0 {
		if m, ok := e.obs.(interface{ PrefixHit(int) }); ok {
			m.PrefixHit(r.cacheHit)
		}
		r.cacheHit = 0
	}
}

func (e *Engine) releaseBlocks(blocks []uint32) []uint32 {
	if e.cfg.Prefix {
		return e.cache.Release(blocks)
	}
	return blocks
}

func (e *Engine) freeIdlePrefix(need int) bool {
	blocks := e.cache.Evict(max(need, min(64, e.kvTotal/32)))
	if len(blocks) == 0 {
		return true
	}
	ctx, cancel := e.callCtx(e.cleanupTimeout)
	res, err := e.dev.FreeBlocks(ctx, blocks, e.epoch)
	cancel()
	if err != nil {
		e.onFailure("FreeBlocks of evicted prefixes", err)
		return false
	}
	e.deviceFree = int(res.BlocksFree)
	return true
}

// Compare actual, charged device time with the model's advertised normal Step
// time. A long prompt costs more than a decode; the ratio distinguishes it from
// a slow device without scheduling any idle inference.
func (e *Engine) observeSpeed(p *stepPlan, resp *pb.StepResponse) {
	c := e.latency
	if c == nil || e.timeScale <= 0 {
		return
	}
	want := c.GetC0Ns()
	for i, f := range p.req.Flags {
		pos, n := float64(p.req.Pos[i]), float64(p.req.NIn[i])
		if f&flagPrefill != 0 {
			want += c.GetC1NsPerToken()*n + c.GetC2NsPerPair()*(pos*n+n*(n+1)/2) + c.GetC4NsPerCtx()*pos
		} else {
			want += c.GetC3NsPerSeq() + c.GetC4NsPerCtx()*(pos+1)
		}
	}
	if want > 0 && resp.GetTStepNs() > 0 {
		e.slowdown.Store(math.Float64bits(float64(resp.GetTStepNs()) / (want * e.timeScale)))
	}
}
