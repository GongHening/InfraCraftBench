// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"fmt"
	"maps"

	"f2ref/internal/prefix"
)

// checkInvariants verifies the bookkeeping at the start of a round, when no device call is in flight, no job is in admission and what
// had to be released is released. A violation is a bug of the engine: it panics. Only the tests turn the check on
// (Config.CheckInvariants).
func (e *Engine) checkInvariants() {
	if !e.cfg.CheckInvariants {
		return
	}
	if err := e.invariantError(); err != nil {
		panic("engine invariant violated: " + err.Error())
	}
}

func (e *Engine) invariantError() error {
	// a block is held once: by the reserve, by a job or by the prefix cache; jobs may share only the blocks of the cache
	seen := make(map[uint32]string, e.kvTotal)
	users := make(map[*prefix.Block]int)
	note := func(b uint32, where string) error {
		if prev, dup := seen[b]; dup {
			return fmt.Errorf("block %d is held twice (%s and %s)", b, prev, where)
		}
		seen[b] = where
		return nil
	}
	for _, b := range e.reserve {
		if err := note(b, "reserve"); err != nil {
			return err
		}
	}
	notStepped := 0
	inBatch := make(map[uint64]bool, len(e.batch))
	for i, r := range e.batch {
		for k, b := range r.shared {
			if b.ID != r.blocks[k] {
				return fmt.Errorf("job %d has block %d in its table where it shares block %d", r.id, r.blocks[k], b.ID)
			}
			if users[b]++; users[b] == 1 {
				if err := note(b.ID, "the prefix cache"); err != nil {
					return err
				}
			}
		}
		for _, b := range r.blocks[len(r.shared):] {
			if err := note(b, fmt.Sprintf("job %d", r.id)); err != nil {
				return err
			}
		}
		if r.seq == 0 {
			return fmt.Errorf("job %d is in the batch without a sequence", r.id)
		}
		if want := e.blockCount(r.written); len(r.blocks) != want || r.tableLen > want || want > r.need {
			return fmt.Errorf("job %d has %d tokens in %d blocks, %d of them in its table; it needs at most %d",
				r.id, r.written, len(r.blocks), r.tableLen, r.need)
		}
		if table := r.tableLen * e.blockTokens; r.written-r.taken > table || r.taken == 0 && len(r.blocks) != r.tableLen {
			return fmt.Errorf("job %d has written %d tokens and taken %d, its table covers %d", r.id, r.written-r.taken, r.taken, table)
		}
		if i > 0 && e.batch[i-1].id >= r.id {
			return fmt.Errorf("job %d stands behind job %d in the batch", r.id, e.batch[i-1].id)
		}
		if !r.stepped {
			notStepped++
		}
		inBatch[r.id] = true
	}
	if err := e.cache.Check(users); err != nil {
		return err
	}
	claims := make(map[prefix.Key]int)
	for _, r := range e.batch {
		for _, k := range r.sharable() {
			claims[k]++
		}
	}
	if !maps.Equal(claims, e.claims) {
		return fmt.Errorf("the claims on %d prompt blocks are not those of the batch, on %d", len(e.claims), len(claims))
	}
	// no device call is in flight: what the engine holds and what it believes is free make up the pool
	if got := e.deviceFree + e.held(); got != e.kvTotal {
		return fmt.Errorf("free %d + held %d = %d, the pool has %d blocks", e.deviceFree, e.held(), got, e.kvTotal)
	}
	if len(e.closeList) > 0 || len(e.ended) > 0 {
		return fmt.Errorf("%d sequences are not closed and %d jobs that ended are not released", len(e.closeList), len(e.ended))
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	inQueue := make(map[uint64]bool, len(e.queue))
	for i, r := range e.queue {
		if !r.queued {
			return fmt.Errorf("job %d is in the queue but not marked queued", r.id)
		}
		if r.cancelled.Load() {
			return fmt.Errorf("job %d is in the queue and cancelled", r.id)
		}
		if inBatch[r.id] {
			return fmt.Errorf("job %d is in the queue and in the batch", r.id)
		}
		if i > 0 && e.queue[i-1].id >= r.id {
			return fmt.Errorf("job %d stands behind job %d in the queue", r.id, e.queue[i-1].id)
		}
		if r.seq != 0 || r.blocks != nil || r.shared != nil || r.written != 0 || r.alone {
			return fmt.Errorf("job %d is in the queue and has a place on the device", r.id)
		}
		if !r.stepped {
			notStepped++
		}
		inQueue[r.id] = true
	}
	if e.queueDepth != notStepped {
		return fmt.Errorf("queue depth %d, but %d jobs have not been in a Step", e.queueDepth, notStepped)
	}
	// byID is exactly the queue and the batch
	if len(e.byID) != len(inQueue)+len(inBatch) {
		return fmt.Errorf("byID has %d jobs, the queue %d and the batch %d", len(e.byID), len(inQueue), len(inBatch))
	}
	for id := range e.byID {
		if !inQueue[id] && !inBatch[id] {
			return fmt.Errorf("job %d is known but neither queued nor in the batch", id)
		}
	}
	return nil
}
