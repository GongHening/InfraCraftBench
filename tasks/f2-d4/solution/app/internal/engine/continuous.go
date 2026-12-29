// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"errors"
	"slices"
	"time"

	"f2ref/internal/device"
	pb "f2ref/internal/pb"
)

// A request keeps its generated token IDs, streaming decoder and sampling parameters on the
// host until completion. Its device sequence and block table belong only to the current epoch.
func (e *Engine) continuousRound() {
	e.admitContinuous()
	if e.faulted {
		return
	}
	e.dropCancelled()
	e.flushRetired()
	if e.faulted {
		return
	}
	if len(e.batch) == 0 {
		e.waitIdle()
		return
	}
	p := e.buildContinuousStep()
	if p == nil {
		return
	}
	resp, err := e.step(p)
	if err != nil {
		e.onFailure("Step", err)
		return
	}
	if e.cfg.Prefix {
		e.observeSpeed(p, resp)
	}
	sampled := 0
	for i, r := range p.ents {
		r.prefilled += p.nin[i]
		if e.cfg.Prefix {
			e.recordPrefix(r)
		}
		r.tableLen = len(r.blocks)
		if r.resumePending {
			if obs, ok := e.obs.(interface{ Preempted() }); ok {
				obs.Preempted()
			}
			r.resumePending = false
		}
		if p.flags[i]&flagNoSample == 0 {
			sampled++
			e.onToken(r, resp.Token[i], p.at)
			if r.final {
				e.retire(r, retireFinished)
			}
		}
	}
	e.obs.TokensGenerated(sampled)
}

func (e *Engine) blockCount(tokens int) int {
	return (tokens + e.blockTokens - 1) / e.blockTokens
}

// Footprints for admission include the prompt and the tokens a request has actually
// generated. The tentative footprint is never a reservation for its remaining max_tokens.
func (e *Engine) admitContinuous() {
	available := e.deviceFree
	if e.cfg.Prefix {
		available += e.cache.Reclaimable()
	}
	for _, r := range e.batch {
		end := len(r.job.Prompt) + len(r.history)
		available -= max(0, e.blockCount(end)-len(r.blocks))
	}
	limit := min(e.maxBatch, e.maxOpenSeqs) - len(e.batch)
	e.mu.Lock()
	var members []*req
	for len(e.queue) > 0 && len(members) < limit {
		r := e.queue[0]
		footprint := e.blockCount(len(r.job.Prompt) + len(r.history))
		if footprint > available || e.byID[r.waitFor] != nil {
			break
		}
		available -= footprint
		e.queue[0] = nil
		e.queue = e.queue[1:]
		r.queued = false
		r.waitFor = 0
		members = append(members, r)
	}
	e.mu.Unlock()
	if len(members) == 0 {
		return
	}
	specs := make([]*pb.SeqSpec, len(members))
	for i, r := range members {
		s := r.job.Sampling
		specs[i] = &pb.SeqSpec{RequestTag: r.job.Tag, Model: e.model,
			Sampling: &pb.Sampling{Temperature: s.Temperature, TopP: s.TopP, Seed: s.Seed}}
	}
	ctx, cancel := e.callCtx(e.cleanupTimeout)
	resp, err := e.dev.OpenSeq(ctx, specs)
	cancel()
	if err == nil && (len(resp.Seq) != len(members) || resp.Epoch != e.epoch) {
		err = errors.New("OpenSeq returned inconsistent sequence handles or epoch")
	}
	if err != nil {
		// These jobs own no handles yet. A suspended stream must keep its decoder and tokens.
		e.mu.Lock()
		for i := len(members) - 1; i >= 0; i-- {
			r := members[i]
			if r.cancelled.Load() {
				e.dropLocked(r)
			} else {
				r.queued = true
				e.queue = append([]*req{r}, e.queue...)
			}
		}
		e.mu.Unlock()
		if device.Code(err) == pb.Code_LIMIT_EXCEEDED {
			e.sleep(time.Millisecond)
		} else {
			e.onFailure("OpenSeq", err)
		}
		return
	}
	for i, r := range members {
		r.seq = resp.Seq[i]
		if e.cfg.Prefix {
			e.acquirePrefix(r)
		}
		if r.ts == nil {
			r.ts = e.cfg.NewStream(r.job.Stops)
		}
	}
	e.batch = append(e.batch, members...)
}

// Return the next input length and flags. Recompute just the previously written prefix
// without sampling, then decode from the last real sample with the original seed and position.
func (r *req) nextInput(budget int) (int, uint32) {
	prompt := len(r.job.Prompt)
	if r.n == 0 {
		n := min(budget, prompt-r.prefilled)
		flags := flagPrefill
		if r.prefilled+n < prompt {
			flags |= flagNoSample
		}
		return n, flags
	}
	written := prompt + len(r.history) - 1
	if r.prefilled < written {
		return min(budget, written-r.prefilled), flagPrefill | flagNoSample
	}
	return 1, 0
}

func (r *req) appendInput(dst []uint32, n int) []uint32 {
	pos := r.prefilled
	if pos < len(r.job.Prompt) {
		k := min(n, len(r.job.Prompt)-pos)
		dst = append(dst, r.job.Prompt[pos:pos+k]...)
		pos += k
		n -= k
	}
	if n > 0 {
		start := pos - len(r.job.Prompt)
		dst = append(dst, r.history[start:start+n]...)
	}
	return dst
}

func (e *Engine) buildContinuousStep() *stepPlan {
	decodes := 0
	for _, r := range e.batch {
		if _, flags := r.nextInput(1); flags == 0 {
			decodes++
		}
	}
	budget := min(e.cfg.PrefillChunk, e.maxStepTokens-decodes)
	p := &stepPlan{req: &pb.StepRequest{}}
	var needed []int
	total := 0
	for _, r := range e.batch {
		n, flags := r.nextInput(budget)
		if n <= 0 {
			continue
		}
		if flags&flagPrefill != 0 {
			budget -= n
		}
		p.ents = append(p.ents, r)
		p.nin = append(p.nin, n)
		p.flags = append(p.flags, flags)
		count := max(0, e.blockCount(r.prefilled+n)-len(r.blocks))
		needed = append(needed, count)
		total += count
	}
	if e.cfg.Prefix && total > e.deviceFree && !e.freeIdlePrefix(total-e.deviceFree) {
		return nil
	}
	if total > e.deviceFree {
		// The oldest request always makes progress. A suspended younger request waits for
		// that admission to finish, avoiding eviction/reload cycles under sustained pressure.
		if len(e.batch) < 2 {
			e.onFailure("KV accounting", errors.New("a single accepted context exceeds device capacity"))
			return nil
		}
		e.suspend(e.batch[len(e.batch)-1], e.batch[0].id)
		return nil
	}
	if !e.placeBlocks(p.ents, needed, total) {
		return nil
	}
	fresh := 0
	for i, r := range p.ents {
		rq := p.req
		rq.Seq = append(rq.Seq, r.seq)
		rq.Flags = append(rq.Flags, p.flags[i])
		rq.Pos = append(rq.Pos, uint32(r.prefilled))
		rq.NIn = append(rq.NIn, uint32(p.nin[i]))
		rq.InTokens = r.appendInput(rq.InTokens, p.nin[i])
		rq.Keep = append(rq.Keep, uint32(r.tableLen))
		rq.NAppend = append(rq.NAppend, uint32(len(r.blocks)-r.tableLen))
		rq.AppendBlocks = append(rq.AppendBlocks, r.blocks[r.tableLen:]...)
		if !r.stepped {
			r.stepped = true
			fresh++
		}
	}
	if fresh > 0 {
		e.locked(func() {
			e.queueDepth -= fresh
			e.obs.SetQueueDepth(e.queueDepth)
		})
	}
	return p
}

// Allocate all new logical blocks in one device call. Extend each request's table only
// after the allocation succeeds, recording every block before issuing its first Step.
func (e *Engine) placeBlocks(requests []*req, needed []int, total int) bool {
	if total == 0 {
		return true
	}
	ctx, cancel := e.callCtx(e.cleanupTimeout)
	resp, err := e.dev.AllocBlocks(ctx, uint32(total))
	cancel()
	if err != nil {
		if device.Code(err) == pb.Code_OUT_OF_MEMORY || device.Code(err) == pb.Code_LIMIT_EXCEEDED {
			e.pollDevice()
			e.sleep(time.Millisecond)
			return false
		}
		e.onFailure("AllocBlocks", err)
		return false
	}
	if len(resp.Block) != total || resp.Epoch != e.epoch {
		e.onFailure("AllocBlocks", errors.New("allocation count or epoch changed"))
		return false
	}
	e.deviceFree = int(resp.BlocksFree)
	blocks := resp.Block
	for i, r := range requests {
		r.blocks = append(r.blocks, blocks[:needed[i]]...)
		blocks = blocks[needed[i]:]
	}
	e.publishHeld()
	return true
}

func (e *Engine) suspend(r *req, older uint64) {
	e.closeList = append(e.closeList, r.seq)
	e.freeList = append(e.freeList, e.releaseBlocks(r.blocks)...)
	r.resumePending = r.resumePending || r.prefilled > 0
	r.seq, r.blocks, r.prefilled, r.tableLen = 0, nil, 0, 0
	e.batch = slices.Delete(e.batch, slices.Index(e.batch, r), slices.Index(e.batch, r)+1)
	e.mu.Lock()
	if r.cancelled.Load() {
		e.dropLocked(r)
	} else {
		r.waitFor = older
		r.queued = true
		e.queue = slices.Insert(e.queue, 0, r)
	}
	e.mu.Unlock()
}
