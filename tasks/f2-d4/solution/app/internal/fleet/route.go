// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package fleet

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"f2ref/internal/link"
)

const (
	offerTimeout = time.Second            // how long a job waits for the first offer
	offerGrace   = 100 * time.Millisecond // and for the others after it: one replica that hangs must not hold up all requests
	placeEvery   = 100 * time.Millisecond // between two attempts to place a job that no replica can take

	// What jobs cost a replica, in milliseconds of device time: an input token that has to be written, in chunks between the decodes of
	// others, and the jobs that take part in every Step, which are the more expensive the longer their contexts are.
	tokenCost   = 0.1
	jobCost     = 30
	contextCost = 0.02

	// Reasons to prefer any other replica, the weakest first.
	slowCost    = 1e5 // the device takes much longer than normal
	faultCost   = 1e6 // the device is in recovery
	avoidCost   = 1e7 // it has just failed this job
	leavingCost = 1e8 // the worker shuts down

	slowFrom   = 1.5             // a Step that takes so many times the normal time is slow
	trialEvery = 5 * time.Second // a slow replica without jobs gets one so often, because only a Step shows that it is fast again
)

// place finds a replica for the job and counts it there. It returns nil when the job is over, or when no replica could take it until the
// deadline.
func (f *Fleet) place(j *job, avoid *replica, deadline time.Time) *placement {
	for j.ctx.Err() == nil && time.Now().Before(deadline) {
		if p := f.choose(j, avoid, f.offers(j)); p != nil {
			return p
		}
		j.pause()
	}
	return nil
}

// offers asks the replicas that are up what they have of the prompt. The place of a replica that does not answer in time stays empty.
// The question goes out for every placement: a flush, an eviction or a new process changes the answer at any time.
func (f *Fleet) offers(j *job) []*link.Offer {
	question, err := json.Marshal(j.keys)
	if err != nil {
		return make([]*link.Offer, len(f.replicas))
	}
	ctx, cancel := context.WithTimeout(j.ctx, offerTimeout)
	defer cancel()
	type answer struct {
		i     int
		offer *link.Offer
	}
	f.mu.Lock()
	answers := make(chan answer, len(f.replicas))
	asked := 0
	for i, r := range f.replicas {
		if !r.alive {
			continue
		}
		asked++
		go func() {
			var o link.Offer
			if r.call(ctx, http.MethodPost, link.MatchPath, question, &o) != nil {
				answers <- answer{i, nil}
				return
			}
			f.locked(func() { f.heard(r, o.State) })
			answers <- answer{i, &o}
		}()
	}
	f.mu.Unlock()
	offers := make([]*link.Offer, len(f.replicas))
	var late <-chan time.Time
	for range asked {
		select {
		case a := <-answers:
			offers[a.i] = a.offer
			if late == nil && a.offer != nil {
				late = time.After(offerGrace)
			}
		case <-late:
			return offers
		}
	}
	return offers
}

// choose prefers a healthy replica that can admit the job now, then the
// one with the lowest anticipated latency. Count placements before the
// worker sees them, since several offers can arrive during one prefill.
func (f *Fleet) choose(j *job, avoid *replica, offers []*link.Offer) *placement {
	f.mu.Lock()
	defer f.mu.Unlock()
	if j.ctx.Err() != nil {
		return nil
	}
	input := len(j.spec.Prompt) + len(j.spec.Known)
	size := j.spec.AdmissionBlocks(f.width, len(j.spec.Known))
	degraded := avoid != nil
	for _, offer := range offers {
		if offer == nil || !offer.Loaded || offer.Leaving {
			degraded = true
			break
		}
	}
	best, bestMiss, least, bestFits := -1, 0, 0.0, false
	for k := range f.replicas {
		i := (f.next + k) % len(f.replicas)
		o := offers[i]
		if o == nil || !o.Started || o.Boot < f.replicas[i].state.Boot {
			continue
		}
		r := f.replicas[i]
		// An idle cache hit still needs space once in use. A prefix
		// promised to another job already counts, even on a cold miss.
		blocks := r.blocks() + size - r.claims.Overlap(j.keys)
		excess := max(0, blocks*f.width-o.KVTokens)
		fits := excess == 0 && o.Loaded && !o.Leaving && r != avoid
		miss := input - o.HitBlocks*f.width
		cost := r.cost(o, miss, excess)
		if degraded {
			// Spread recomputation across the survivors according to
			// current memory demand, including tokens already streamed.
			cost += tokenCost * float64(blocks*f.width)
		}
		if r == avoid {
			cost += avoidCost
		}
		if best < 0 || fits && !bestFits || fits == bestFits && cost < least {
			best, bestMiss, least, bestFits = i, miss, cost, fits
		}
	}
	if best < 0 {
		return nil
	}
	r := f.replicas[best]
	f.next = (best + 1) % len(f.replicas)
	if offers[best].Slowdown > slowFrom {
		r.trial = time.Now()
	}
	r.active++
	r.contexts += input
	r.pending += bestMiss
	r.private += size - len(j.keys)
	r.claims.Add(j.keys)
	j.at = &placement{replica: r, miss: bestMiss, size: size, keys: j.keys, boot: offers[best].Boot, uptime: offers[best].Uptime}
	return j.at
}

// leave ends the count of a job at its replica.
func (f *Fleet) leave(j *job, p *placement) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if p.tokens == 0 {
		p.pending -= p.miss
	}
	p.active--
	p.contexts -= len(j.spec.Prompt) + len(j.spec.Known)
	p.private -= p.size - len(p.keys)
	p.claims.Remove(p.keys)
	j.at = nil
}

func (r *replica) blocks() int { return r.private + len(r.claims) }

// flushed mirrors the worker dropping its prefix index. A new assignment
// cannot share the old blocks still held by a running job.
func (f *Fleet) flushed(r *replica) {
	for _, j := range f.jobs {
		if p := j.at; p != nil && p.replica == r {
			r.private += len(p.keys)
			p.keys = nil
		}
	}
	clear(r.claims)
}

// cost is the price of a job at the replica if miss of its input tokens have to be written there: its own prefill, the prefills ahead of
// it, the KV that does not fit on the device, for which somebody has to wait, and the jobs that share the Steps with it.
func (r *replica) cost(o *link.Offer, miss, excess int) float64 {
	ms := tokenCost*float64(r.pending+miss+excess) + jobCost*float64(r.active) + contextCost*float64(r.contexts)
	switch {
	case o.Slowdown <= slowFrom:
	case r.active == 0 && time.Since(r.trial) > trialEvery:
		ms = 0
	default:
		ms += slowCost
	}
	if !o.Loaded {
		ms += faultCost
	}
	if o.Leaving {
		ms += leavingCost
	}
	return ms
}
