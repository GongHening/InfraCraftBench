// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"fmt"
	"time"

	"f2ref/internal/device"
	pb "f2ref/internal/pb"
	"f2ref/internal/shared"
)

const (
	flagPrefill  = uint32(pb.StepFlag_STEP_FLAG_PREFILL)
	flagNoSample = uint32(pb.StepFlag_STEP_FLAG_NO_SAMPLE)

	stepResends = 3 // how often a Step with an indefinite outcome is sent again
)

// stepPlan is a Step that is to be sent: the request, and per entry the job, the number of input tokens and the flags.
type stepPlan struct {
	req   *pb.StepRequest
	ents  []*req
	nin   []int
	flags []uint32
	at    time.Time // when the reply arrived
}

// The input of a sequence is the prompt, followed by the tokens that the job has sampled, and the entry that ends with the last of
// them samples the next one. Writing a prompt, writing again what a device failure destroyed, and decoding are all this one rule.

// decoding reports that only the token sampled last is left to write.
func (r *req) decoding() bool {
	return len(r.history) > 0 && r.written == len(r.job.Prompt)+len(r.history)-1
}

// nextInput returns the length and the flags of the next entry of the job. A PREFILL takes at most budget tokens, and it is
// NO_SAMPLE unless it ends the input: the device counts every token it samples, also one that is known already.
func (r *req) nextInput(budget int) (n int, flags uint32) {
	if r.decoding() {
		return 1, 0
	}
	left := len(r.job.Prompt) + len(r.history) - r.written
	n, flags = min(left, budget), flagPrefill
	if n < left {
		flags |= flagNoSample
	}
	return n, flags
}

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

// buildStep builds the next Step: at most one entry per job of the batch, in the order of the batch. The PREFILL entries share the
// prefill budget of the Step. The block table is attached to the first entry of a sequence in one go and never changes afterwards
// (keep = the length of the table).
func (e *Engine) buildStep() *stepPlan {
	size := len(e.batch)
	p := &stepPlan{
		req: &pb.StepRequest{Seq: make([]uint64, 0, size), Flags: make([]uint32, 0, size), Pos: make([]uint32, 0, size),
			NIn: make([]uint32, 0, size), Keep: make([]uint32, 0, size), NAppend: make([]uint32, 0, size)},
		ents: make([]*req, 0, size), nin: make([]int, 0, size), flags: make([]uint32, 0, size),
	}
	decodes := 0
	for _, r := range e.batch {
		if r.decoding() {
			decodes++
		}
	}
	budget := min(e.cfg.PrefillChunk, e.maxStepTokens-decodes)
	fresh := 0
	rq := p.req
	for _, r := range e.batch {
		n, flags := r.nextInput(budget)
		if n <= 0 {
			continue // the budget of this Step is used up: the job waits for the next one
		}
		if flags&flagPrefill != 0 {
			budget -= n
		}
		nAppend := 0
		if r.tableLen == 0 {
			nAppend = len(r.blocks)
			rq.AppendBlocks = append(rq.AppendBlocks, r.blocks...)
		}
		rq.InTokens = r.appendInput(rq.InTokens, n)
		rq.Seq = append(rq.Seq, r.seq)
		rq.Flags = append(rq.Flags, flags)
		rq.Pos = append(rq.Pos, uint32(r.written))
		rq.NIn = append(rq.NIn, uint32(n))
		rq.Keep = append(rq.Keep, uint32(r.tableLen))
		rq.NAppend = append(rq.NAppend, uint32(nAppend))
		p.ents = append(p.ents, r)
		p.nin = append(p.nin, n)
		p.flags = append(p.flags, flags)
		if !r.stepped {
			r.stepped = true
			fresh++
		}
	}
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

// applyStep hands the tokens of a Step reply to the jobs: every entry that sampled produces one event, and the jobs that ended are
// retired, so a job that ended is never in the next Step. The tokens of a cancelled job count too (the device produced them).
func (e *Engine) applyStep(p *stepPlan, resp *pb.StepResponse) {
	sampled := 0
	for i, r := range p.ents {
		r.written += p.nin[i]
		r.tableLen = len(r.blocks)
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
			e.retire(r, retireFinished)
		}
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
	r.final = ev.Final
	e.send(r, ev)
}
