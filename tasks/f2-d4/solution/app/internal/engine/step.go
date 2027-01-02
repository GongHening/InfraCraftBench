// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"time"

	"f2ref/internal/device"
	pb "f2ref/internal/pb"
	"f2ref/internal/prefix"
	"f2ref/internal/shared"
)

const (
	flagPrefill  = uint32(pb.StepFlag_STEP_FLAG_PREFILL)
	flagNoSample = uint32(pb.StepFlag_STEP_FLAG_NO_SAMPLE)

	stepResends = 3 // how often a Step with an indefinite outcome is sent again
)

// stepPlan is a Step: per entry the job, the number of input tokens and the flags, and the request that is sent.
type stepPlan struct {
	ents   []*req
	nin    []int
	flags  []uint32
	blocks int // the blocks that the jobs need in addition to those they have
	req    *pb.StepRequest
	at     time.Time // when the reply arrived
}

// The input of a sequence is the prompt, followed by the tokens that the job has sampled, and the entry that ends with the last of
// them samples the next one. Writing a prompt, writing again what an eviction or a device failure cost, and decoding are all this
// one rule.

// left is the number of input tokens that are still to be written.
func (r *req) left() int { return len(r.job.Prompt) + len(r.history) - r.written }

// decoding reports that only the token sampled last is left to write.
func (r *req) decoding() bool { return len(r.history) > 0 && r.left() == 1 }

// appendInput appends the next n input tokens of the job to dst.
func (r *req) appendInput(dst []uint32, n int) []uint32 {
	m := len(r.job.Prompt)
	from, to := r.written, r.written+n
	if from < m {
		dst = append(dst, r.job.Prompt[from:min(to, m)]...)
	}
	if to > m {
		dst = append(dst, r.history[max(from, m)-m:to-m]...)
	}
	return dst
}

// plan chooses the entries of the next Step: at most one per job. The PREFILL entries share the prefill budget of the Step, so that a
// long prompt holds up the decodes only for the time of a chunk. A PREFILL is NO_SAMPLE unless it ends the input: the device counts
// every token it samples, also one that is known already.
func (e *Engine) plan() *stepPlan {
	decodes := 0
	for _, r := range e.batch {
		e.takeCached(r)
		if r.decoding() {
			decodes++
		}
	}
	chunks := e.chunks(min(e.cfg.PrefillChunk, e.maxStepTokens-decodes))
	p := &stepPlan{}
	for _, r := range e.batch {
		n, flags := 1, uint32(0)
		if !r.decoding() {
			n, flags = chunks[r], flagPrefill
			if n < r.left() {
				flags |= flagNoSample
			}
		}
		if n == 0 || r.cancelled.Load() {
			continue // it waits for the next Step; if it was cancelled since the round began, the next round takes it off the device
		}
		p.ents = append(p.ents, r)
		p.nin = append(p.nin, n)
		p.flags = append(p.flags, flags)
		p.blocks += e.blockCount(r.written+n) - len(r.blocks)
	}
	return p
}

// chunks divides the prefill budget of a Step among the jobs that have more to write than one token. The oldest is sure of half of it,
// so it goes on whatever else arrives; the jobs with the least to write come next, so a short prompt does not wait for a long one; and
// the oldest gets the rest. Budget-limited chunks end with a block, because only full blocks can be shared. A job
// whose next block another one writes in this Step waits and takes that block over.
func (e *Engine) chunks(budget int) map[*req]int {
	var jobs []*req
	for _, r := range e.batch {
		if !r.decoding() && !r.cancelled.Load() {
			jobs = append(jobs, r)
		}
	}
	if len(jobs) == 0 {
		return nil
	}
	budget = max(budget, e.blockTokens)
	chunks := make(map[*req]int, len(jobs))
	writers := make(map[prefix.Key]bool)
	writes := func(r *req) bool {
		key, sharable := e.nextShared(r)
		if sharable && writers[key] {
			return false
		}
		writers[key] = sharable
		return true
	}
	oldest := jobs[0]
	writes(oldest)
	sure := min(oldest.left(), max(budget/2, e.blockTokens))
	rest := budget - sure
	slices.SortStableFunc(jobs, func(a, b *req) int { return cmp.Compare(a.left(), b.left()) })
	for _, r := range jobs {
		if r == oldest || rest == 0 {
			continue
		}
		if n := e.chunk(r, rest); n > 0 && writes(r) {
			chunks[r] = n
			rest -= n
		}
	}
	chunks[oldest] = e.chunk(oldest, sure+rest)
	return chunks
}

// chunk is the most that a job can write with this many tokens of the budget.
func (e *Engine) chunk(r *req, budget int) int {
	if left := r.left(); left <= budget {
		// Even a short recomputation starts with a NO_SAMPLE prefill (FAQ-24).
		// Cached blocks can advance written before the first Step on this sequence.
		if r.preempted && r.wrote.to == 0 && r.written < r.lost.to && left > 1 {
			return left - 1
		}
		return left
	}
	return (r.written+budget)/e.blockTokens*e.blockTokens - r.written
}

// buildStep builds the next Step and gives its jobs the blocks that it writes to; when blocks are missing, the youngest jobs leave the
// batch. It returns nil when there is no Step to send: the clients have left meanwhile, or the device refused a call.
func (e *Engine) buildStep() *stepPlan {
	p := e.plan()
	for p.blocks > e.available() {
		e.evict()
		p = e.plan()
	}
	e.closeSeqs() // of the jobs that left: only now their blocks may be written to
	if e.faulted || len(p.ents) == 0 || !e.provide(p.blocks) {
		return nil
	}
	size := len(p.ents)
	rq := &pb.StepRequest{Seq: make([]uint64, 0, size), Flags: p.flags, Pos: make([]uint32, 0, size), NIn: make([]uint32, 0, size),
		Keep: make([]uint32, 0, size), NAppend: make([]uint32, 0, size)}
	fresh := 0
	for i, r := range p.ents {
		n := p.nin[i]
		rest := len(e.reserve) - (e.blockCount(r.written+n) - len(r.blocks))
		r.blocks = append(r.blocks, e.reserve[rest:]...)
		e.reserve = e.reserve[:rest]
		rq.Seq = append(rq.Seq, r.seq)
		rq.Pos = append(rq.Pos, uint32(r.written))
		rq.NIn = append(rq.NIn, uint32(n))
		rq.Keep = append(rq.Keep, uint32(r.tableLen))
		rq.NAppend = append(rq.NAppend, uint32(len(r.blocks)-r.tableLen))
		rq.AppendBlocks = append(rq.AppendBlocks, r.blocks[r.tableLen:]...)
		rq.InTokens = r.appendInput(rq.InTokens, n)
		if !r.stepped {
			r.stepped = true
			fresh++
		}
	}
	p.req = rq
	if fresh > 0 { // the first Step of these jobs
		e.locked(func() {
			e.queueDepth -= fresh
			e.obs.SetQueueDepth(e.queueDepth)
		})
	}
	return p
}

// step sends the Step. A Step that gets BUSY (a Step of ours is still running after an indefinite outcome) is sent again 1 ms
// later; a Step with an indefinite outcome (the gRPC status was not OK) is sent again once the device has no Step in flight,
// identical, at most three times: it rewrites the same slots and returns the same tokens.
func (e *Engine) step(p *stepPlan) (*pb.StepResponse, error) {
	resends := 0
	busyUntil := time.Now().Add(e.stepTimeout)
	for {
		ctx, cancel := e.callCtx(e.stepTimeout)
		resp, err := e.dev.Step(ctx, p.req)
		cancel()
		if err == nil {
			p.at = time.Now()
			if len(resp.Token) != len(p.ents) {
				return nil, fmt.Errorf("Step: %d tokens for %d entries", len(resp.Token), len(p.ents))
			}
			return resp, nil
		}
		if e.aborted() {
			return nil, err
		}
		switch {
		case device.IsBusy(err):
			if time.Now().After(busyUntil) || !e.sleep(time.Millisecond) {
				return nil, err
			}
		case device.IsIndefinite(err) && resends < stepResends:
			resends++
			if !e.awaitNoStep() {
				return nil, err
			}
		default:
			return nil, err
		}
	}
}

// awaitNoStep waits until GetStats says that no Step is in flight (the one that was sent has ended), at most a Step timeout.
func (e *Engine) awaitNoStep() bool {
	deadline := time.Now().Add(e.stepTimeout)
	for {
		ctx, cancel := e.callCtx(infoTimeout)
		st, err := e.dev.GetStats(ctx)
		cancel()
		if err == nil && !st.StepInFlight {
			return true
		}
		if time.Now().After(deadline) || !e.sleep(2*time.Millisecond) {
			return false
		}
	}
}

// applyStep hands the tokens of a Step reply to the jobs: every entry that sampled produces one event, and a job that has its last
// token leaves the batch, so it is never in the next Step. The tokens of a cancelled job count too (the device produced them).
func (e *Engine) applyStep(p *stepPlan, resp *pb.StepResponse) {
	e.observeSpeed(p, resp)
	sampled := 0
	for i, r := range p.ents {
		input := span{r.written, r.written + p.nin[i]}
		if r.preempted && r.lost.meets(input) {
			r.preempted = false
			e.obs.Preempted()
		}
		if r.taken > 0 {
			e.obs.PrefixHit(r.taken)
			r.taken = 0
		}
		r.wrote = r.wrote.join(input)
		r.written = input.to
		r.tableLen = len(r.blocks)
		e.publish(r)
		if p.flags[i]&flagNoSample == 0 {
			sampled++
		}
	}
	e.obs.TokensGenerated(sampled) // first: a client that has its last token finds it counted
	for i, r := range p.ents {
		if p.flags[i]&flagNoSample != 0 {
			continue
		}
		e.onToken(r, resp.Token[i], p.at)
		if r.final {
			e.vacate(r)
			e.ended = append(e.ended, r)
		}
	}
}

// observeSpeed compares the time that the device charged for a Step with the time that its latency model gives for it. The gateway
// sends less work to a device that has become slow.
func (e *Engine) observeSpeed(p *stepPlan, resp *pb.StepResponse) {
	c := e.latency
	normal := c.GetC0Ns()
	for i, flags := range p.flags {
		pos, n := float64(p.req.Pos[i]), float64(p.nin[i])
		if flags&flagPrefill != 0 {
			normal += c.GetC1NsPerToken()*n + c.GetC2NsPerPair()*(n*pos+n*(n+1)/2) + c.GetC4NsPerCtx()*pos
		} else {
			normal += c.GetC3NsPerSeq() + c.GetC4NsPerCtx()*(pos+1)
		}
	}
	if normal > 0 {
		e.slowdown.Store(math.Float64bits(float64(resp.GetTStepNs()) / (normal * e.timeScale)))
	}
}

// onToken turns the token that a job sampled into its event, in the order of the stream algorithm (tokenizer.md Section 6.2):
// EOS ends the job with the text that finish() releases; a token that completes a stop string ends it with the text of push();
// the max_tokens-th token ends it with push() and finish(); any other token is the text of push() (often empty).
func (e *Engine) onToken(r *req, tok uint32, at time.Time) {
	r.history = append(r.history, tok)
	r.stalls = 0
	ev := shared.Event{Index: len(r.history), Token: tok, At: at}
	if tok == e.eos { // EOS: no push; the event carries finish()
		ev.Text, ev.Final, ev.Finish = r.ts.Finish(), true, "stop"
	} else {
		ev.Text = r.ts.Push(tok)
		if r.ts.Stopped() { // the token that completes a stop string: the event carries what push() released
			ev.Final, ev.Finish = true, "stop"
		} else if ev.Index == r.job.MaxTokens { // the max_tokens-th token: push() and finish()
			ev.Text += r.ts.Finish()
			ev.Final, ev.Finish = true, "length"
		}
	}
	e.send(r, ev)
	r.final = ev.Final
}
