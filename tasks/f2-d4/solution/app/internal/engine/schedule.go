// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"cmp"
	"errors"
	"slices"
	"time"

	"f2ref/internal/device"
	pb "f2ref/internal/pb"
	"f2ref/internal/shared"
)

// Who gets the KV blocks. The jobs in flight may need more than the device has, so some of them wait, and some that run have to give
// their blocks up. The blocks that only the prefix cache holds are free for everybody. After them, age decides:
//
//   - The oldest job always has a place and never loses it: when blocks are missing the youngest job of the batch leaves (evict) and
//     waits again, at its old position. So every job is the oldest one some day, and what arrives later cannot hold it back.
//   - A job that does not fit waits, and younger ones that fit may pass it, as long as they leave it its room: together with all jobs
//     that are younger than it, it still has to fit on the device once the older ones have ended.
//
// A prompt block that several jobs of the batch share counts once (claims).

func older(a, b *req) int { return cmp.Compare(a.id, b.id) }

// blockCount is the number of blocks that this many tokens fill.
func (e *Engine) blockCount(tokens int) int { return (tokens + e.blockTokens - 1) / e.blockTokens }

// size is the number of blocks that a job fills: with its input, and one to grow into, so that its first tokens do not push a job out
// again. max_tokens is no measure: most jobs end long before.
func (e *Engine) size(r *req) int {
	return r.job.AdmissionBlocks(e.blockTokens, len(r.history))
}

// room is the number of blocks that no job of the batch counts on.
func (e *Engine) room() int {
	n := e.kvTotal - len(e.claims)
	for _, r := range e.batch {
		n -= e.size(r) - len(r.sharable())
	}
	return n
}

// added counts the new blocks needed after sharing with this batch.
func (e *Engine) added(r *req) int {
	return e.size(r) - e.claims.Overlap(r.sharable())
}

func (e *Engine) claim(r *req)   { e.claims.Add(r.sharable()) }
func (e *Engine) unclaim(r *req) { e.claims.Remove(r.sharable()) }

// admit gives waiting jobs a place in the batch. It reports false when the device refused.
func (e *Engine) admit() bool {
	if r := e.nextOldest(); r != nil {
		// A skipped job can outlive the older members while younger ones
		// still hold all sequence slots. Reserve a slot as well as memory.
		for len(e.batch) >= min(e.maxBatch, e.maxOpenSeqs) || e.room() < e.added(r) {
			e.evict()
		}
		e.closeSeqs()
		if e.faulted {
			return false
		}
	}
	members := e.choose()
	return len(members) == 0 || e.open(members)
}

// nextOldest returns the job at the head of the queue if it is older than all jobs of the batch.
func (e *Engine) nextOldest() *req {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.queue) == 0 || len(e.batch) > 0 && e.batch[0].id < e.queue[0].id {
		return nil
	}
	return e.queue[0]
}

// choose takes the jobs that get a place from the queue.
func (e *Engine) choose() []*req {
	free := e.room()
	places := min(e.maxBatch, e.maxOpenSeqs) - len(e.batch)
	var members, waiting []*req
	var first *req // the oldest job that has to wait
	younger := 0   // the blocks of the jobs with a place that are younger than first
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, r := range e.queue {
		n := e.added(r)
		if len(members) >= places || n > free || first != nil && e.size(first)+younger+e.size(r) > e.kvTotal {
			if first == nil {
				first = r
				for _, x := range e.batch {
					if x.id > r.id {
						younger += e.size(x)
					}
				}
			}
			waiting = append(waiting, r)
			continue
		}
		if first != nil {
			younger += e.size(r)
		}
		free -= n
		e.claim(r)
		r.queued = false // from here on Cancel only sets the flag
		members = append(members, r)
	}
	e.queue = waiting
	return members
}

// open opens the sequences of the jobs with one OpenSeq, all or nothing, and adds the jobs to the batch.
func (e *Engine) open(members []*req) bool {
	specs := make([]*pb.SeqSpec, len(members))
	for i, r := range members {
		s := r.job.Sampling
		specs[i] = &pb.SeqSpec{
			RequestTag: r.job.Tag,
			Model:      e.model,
			Sampling:   &pb.Sampling{Temperature: s.Temperature, TopP: s.TopP, Seed: s.Seed},
		}
	}
	ctx, cancel := e.callCtx(e.cleanupTimeout)
	resp, err := e.dev.OpenSeq(ctx, specs)
	cancel()
	if err == nil && (len(resp.Seq) != len(members) || resp.Epoch != e.epoch) {
		err = errors.New("OpenSeq: the reply does not match the request or the epoch")
	}
	if err != nil {
		e.openFailed(members, err)
		return false
	}
	for i, r := range members {
		r.seq = resp.Seq[i]
	}
	e.batch = append(e.batch, members...)
	slices.SortFunc(e.batch, older)
	e.log.Debug("jobs admitted", "jobs", len(members), "batch", len(e.batch))
	return true
}

// openFailed handles a failed OpenSeq: nothing was opened (all or nothing), so the jobs wait again. A job the device refuses by
// itself (its tag or its sampling) fails: the API validated both, so that is a bug, but the job must not come back for ever.
func (e *Engine) openFailed(members []*req, err error) {
	for _, r := range members {
		e.unclaim(r)
	}
	if i := device.IndexOf(err); i >= 0 && i < len(members) {
		switch device.ReasonOf(err) {
		case pb.Reason_REASON_BAD_TAG, pb.Reason_REASON_BAD_SAMPLING:
			e.log.Error("OpenSeq refused a job", "err", err, "tag", members[i].job.Tag)
			e.send(members[i], shared.Event{Err: shared.ErrDevice, At: time.Now()})
			e.drop(members[i])
			e.requeue(slices.Delete(members, i, i+1)...)
			return
		}
	}
	e.requeue(members...)
	e.refused("OpenSeq", err)
}

// evict takes the youngest job off the device to make room. It waits again and writes its KV again with its next place, except for what
// the prefix cache still has by then.
func (e *Engine) evict() {
	r := e.batch[len(e.batch)-1]
	r.lost = r.lost.join(r.wrote)
	r.preempted = r.lost != span{}
	e.log.Debug("job preempted", "id", r.id, "tag", r.job.Tag, "written", r.written, "tokens", len(r.history))
	e.vacate(r)
	e.requeue(r)
}

// available is the number of blocks that provide can put into the reserve.
func (e *Engine) available() int { return len(e.reserve) + e.deviceFree + e.cache.Unused() }

// provide makes sure that the reserve has n blocks, at most the available ones. It takes everything that is free on the device in one
// go: a job that grows by a block then costs no device call. Only then does it use the blocks of the prefix cache.
func (e *Engine) provide(n int) bool {
	if n > len(e.reserve) && e.deviceFree > 0 && !e.allocate() {
		return false
	}
	if missing := n - len(e.reserve); missing > 0 {
		e.reserve = append(e.reserve, e.cache.Evict(missing)...)
	}
	return true
}

func (e *Engine) allocate() bool {
	ctx, cancel := e.callCtx(e.cleanupTimeout)
	resp, err := e.dev.AllocBlocks(ctx, uint32(e.deviceFree))
	cancel()
	if err == nil && (len(resp.Block) != e.deviceFree || resp.Epoch != e.epoch) {
		err = errors.New("AllocBlocks: the reply does not match the request or the epoch")
	}
	if err != nil {
		e.refused("AllocBlocks", err)
		return false
	}
	e.deviceFree = int(resp.BlocksFree)
	e.reserve = append(e.reserve, resp.Block...)
	e.publishHeld()
	return true
}

// refused handles a call that the device did not carry out. A queue or a limit of the device that is full empties again: the next
// round asks once more, a moment later. Everything else is a failure, OUT_OF_MEMORY included: the engine asks only for blocks that
// it knows to be free, so its bookkeeping is wrong.
func (e *Engine) refused(op string, err error) {
	if device.Code(err) == pb.Code_LIMIT_EXCEEDED {
		e.log.Warn("the device refused a call", "op", op, "err", err)
		e.sleep(time.Millisecond)
		return
	}
	e.onFailure(op, err)
}
