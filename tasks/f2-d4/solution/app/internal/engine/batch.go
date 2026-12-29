// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"errors"

	"f2ref/internal/device"
	pb "f2ref/internal/pb"
)

// formBatch forms the next static batch: jobs are taken from the head of the queue in order while the whole
// reservation of each fits in the free blocks (the pool plus the reserve), and the first one that does not fit stops it, so a big
// job is never overtaken. The blocks come from the reserve first and then from one AllocBlocks for the whole gap; one OpenSeq
// opens the sequences. It reports whether a batch was formed. The engine must have an empty batch.
func (e *Engine) formBatch() bool {
	e.mu.Lock()
	avail := e.deviceFree + len(e.reserve)
	limit := min(e.maxBatch, e.maxOpenSeqs)
	var members []*req
	for len(e.queue) > 0 && len(members) < limit {
		r := e.queue[0]
		if r.need > avail {
			break
		}
		avail -= r.need
		e.queue[0] = nil
		e.queue = e.queue[1:]
		r.queued = false // from here on Cancel only sets the flag
		members = append(members, r)
	}
	e.mu.Unlock()
	if len(members) == 0 {
		return false
	}

	// blocks: the reserve first, one AllocBlocks for what is missing (all or nothing)
	total := 0
	for _, r := range members {
		total += r.need
	}
	fromReserve := min(len(e.reserve), total)
	gap := total - fromReserve
	var fresh []uint32
	if gap > 0 {
		ctx, cancel := e.callCtx(e.cleanupTimeout)
		resp, err := e.dev.AllocBlocks(ctx, uint32(gap))
		cancel()
		if err == nil && (len(resp.Block) != gap || resp.Epoch != e.epoch) {
			err = errors.New("AllocBlocks: the reply does not match the request or the epoch")
		}
		if err != nil {
			e.requeue(members)
			switch device.Code(err) {
			case pb.Code_OUT_OF_MEMORY: // expected: wait for blocks
				if resp != nil {
					e.deviceFree = int(resp.BlocksFree)
				}
			case pb.Code_LIMIT_EXCEEDED: // a queue or a rate limit of the device: wait and ask again
				e.log.Warn("AllocBlocks refused", "err", err)
			default:
				e.onFailure("AllocBlocks", err)
			}
			return false
		}
		e.deviceFree = int(resp.BlocksFree)
		fresh = resp.Block
	}
	all := make([]uint32, 0, total)
	all = append(all, e.reserve[len(e.reserve)-fromReserve:]...)
	all = append(all, fresh...)
	e.reserve = e.reserve[:len(e.reserve)-fromReserve]
	off := 0
	for _, r := range members {
		r.blocks = all[off : off+r.need : off+r.need]
		off += r.need
	}

	// sequences: one OpenSeq, all or nothing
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
		e.openSeqFailed(members, all, err)
		return false
	}
	for i, r := range members {
		r.seq = resp.Seq[i]
		r.ts = e.cfg.NewStream(r.job.Stops)
	}
	e.batch = append(e.batch, members...) // also the jobs cancelled meanwhile: dropCancelled takes them off before any Step
	e.publishHeld()
	e.log.Debug("batch formed", "jobs", len(members), "blocks", total, "fresh", gap)
	return true
}

// openSeqFailed handles a failed OpenSeq: nothing was opened (all or nothing), so the blocks the jobs were given are released and the
// jobs go back to the queue. A job the device refuses by itself (its tag or its sampling) fails: the API validated both, so
// that is a bug, but the job must not stay at the head of the queue for ever.
func (e *Engine) openSeqFailed(members []*req, blocks []uint32, err error) {
	e.freeList = append(e.freeList, blocks...)
	for _, r := range members {
		r.blocks = nil
	}
	rest := members
	if i := device.IndexOf(err); i >= 0 && i < len(members) {
		switch device.ReasonOf(err) {
		case pb.Reason_REASON_BAD_TAG, pb.Reason_REASON_BAD_SAMPLING:
			e.log.Error("OpenSeq refused a job", "err", err, "tag", members[i].job.Tag)
			e.fail(members[i]) // it never was in a Step: detach lowers the queue depth
			rest = append(append([]*req(nil), members[:i]...), members[i+1:]...)
			e.requeue(rest)
			return
		}
	}
	e.requeue(rest)
	switch device.Code(err) {
	case pb.Code_LIMIT_EXCEEDED: // too many sequences or tags, or a queue limit: wait
		e.log.Warn("OpenSeq refused", "err", err)
	default:
		e.onFailure("OpenSeq", err)
	}
}
