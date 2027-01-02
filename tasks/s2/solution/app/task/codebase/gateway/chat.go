// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// A long stream moves to another engine when it has been silent for this time. That is longer than the
// engine waits for a receipt, so the engine has stopped by then.
const streamSilence = 1500 * time.Millisecond

type Event struct {
	Kind    string `json:"kind"`
	Prompt  int    `json:"prompt_tokens"`
	Index   int    `json:"index"`
	TokenID uint32 `json:"token_id"`
	Final   bool   `json:"final"`
	Content string `json:"content"`
	Finish  string `json:"finish_reason"`
}

// outcome tells how the execution of a call ended.
type outcome int

const (
	refused   outcome = iota // nothing ran
	completed                // the engine delivered the whole answer
	broken                   // the engine stopped early or lost its lease
	abandoned                // the client left or its deadline passed, the engine may still be sampling
)

// over reports whether nobody waits for the call any more.
func over(ctx context.Context) bool {
	deadline, _ := ctx.Deadline()
	return ctx.Err() != nil || !time.Now().Before(deadline)
}

func flush(w http.ResponseWriter) error { return http.NewResponseController(w).Flush() }
func emit(w http.ResponseWriter, index int, v any) error {
	b, e := json.Marshal(v)
	if e != nil {
		return e
	}
	if index >= 0 {
		if _, e = fmt.Fprintf(w, "id: %d\n", index); e != nil {
			return e
		}
	}
	if _, e = fmt.Fprintf(w, "data: %s\n\n", b); e != nil {
		return e
	}
	return flush(w)
}
func chunk(u *Unit, delta any, finish any) map[string]any {
	return map[string]any{"id": u.ID, "object": "chat.completion.chunk", "created": u.Admitted / 1000, "model": u.Model, "choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": finish}}}
}
func begin(w http.ResponseWriter, u *Unit) error {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-IDD-Stream-Id", u.ID)
	w.Header().Set("X-IDD-Release", u.Model)
	w.WriteHeader(200)
	return emit(w, -1, chunk(u, map[string]string{"role": "assistant"}, nil))
}
func token(w http.ResponseWriter, u *Unit, index int, content string) error {
	return emit(w, index, chunk(u, map[string]string{"content": content}, nil))
}

// finish sends the end of a stream or a whole nonstream answer.
func finish(w http.ResponseWriter, c *call, u *Unit) {
	result := u.Output
	n := len(result.Tokens)
	use := map[string]int{"prompt_tokens": result.Prompt, "completion_tokens": n, "total_tokens": result.Prompt + n}
	if !c.stream {
		sendJSON(w, 200, map[string]any{"id": u.ID, "object": "chat.completion", "created": u.Admitted / 1000, "model": u.Model, "choices": []any{map[string]any{"index": 0, "message": map[string]string{"role": "assistant", "content": strings.Join(result.Tokens, "")}, "finish_reason": result.Finish}}, "usage": use})
		return
	}
	if emit(w, -1, chunk(u, map[string]string{}, result.Finish)) != nil {
		return
	}
	if c.usage {
		if emit(w, -1, map[string]any{"id": u.ID, "object": "chat.completion.chunk", "created": u.Admitted / 1000, "model": u.Model, "choices": []any{}, "usage": use}) != nil {
			return
		}
	}
	_, _ = io.WriteString(w, "data: [DONE]\n\n")
	_ = flush(w)
}

// replay sends the stored answer, to a resumed stream only the part that it lacks.
func replay(w http.ResponseWriter, c *call, u *Unit) {
	if c.stream {
		if begin(w, u) != nil {
			return
		}
		for i, content := range u.Output.Tokens {
			if i > c.cursor && token(w, u, i, content) != nil {
				return
			}
		}
	}
	finish(w, c, u)
}

// Only a nonterminal prefix can seed another generation. If "done" is
// lost after the final token, regenerate that token under the same seed.
// The SDK cursor suppresses it if the client already received it.
func (u *Unit) checkpointToken(e Event, restored int) bool {
	if e.Index < 0 || e.Index > len(u.Checkpoint) {
		return false
	}
	if e.Index < restored {
		return e.Index < len(u.Checkpoint) && !e.Final && e.TokenID == u.Checkpoint[e.Index]
	}
	u.Checkpoint = u.Checkpoint[:e.Index]
	if !e.Final {
		u.Checkpoint = append(u.Checkpoint, e.TokenID)
	}
	return true
}

// A receipt never starts execution. The engine asks for each new window
// using an unpredictable, per-dispatch capability. The callback may race
// the corresponding NDJSON in the ingress proxy.
func (s *Server) receipt(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("X-Cinder-Dispatch")
	count, err := strconv.ParseUint(r.Header.Get("X-Cinder-Count"), 10, 64)
	received, ok := s.progress.Load(key)
	if r.Method != "POST" || err != nil || count == 0 || !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	until := time.Now().Add(200 * time.Millisecond)
	for received.(*atomic.Uint64).Load() < count {
		if time.Now().After(until) || r.Context().Err() != nil {
			w.WriteHeader(http.StatusConflict)
			return
		}
		time.Sleep(time.Millisecond)
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) chat(w http.ResponseWriter, r *http.Request) {
	c := s.parse(w, r)
	if c == nil {
		return
	}
	// A stored answer or a conflict does not have to wait for the other calls of the unit.
	var u Unit
	if s.answered(w, c, &u) {
		return
	}
	ctx, cancel := context.WithDeadline(r.Context(), c.deadline)
	defer cancel()
	unlock, err := s.lockUnit(ctx, c.unit)
	if err != nil {
		fail(w, 408, "deadline")
		return
	}
	ended := refused
	defer func() {
		if ended != abandoned {
			unlock()
			return
		}
		// The next call of the unit can go to another engine, and the two must not sample at the same time.
		// An engine stops soon after its connection closes. One that lost its network does not notice that
		// and goes on until the deadline of the call or the end of its lease.
		left := max(0, min(time.Until(c.deadline), leaseTime))
		time.AfterFunc(left+stepMargin, unlock)
	}()
	if s.answered(w, c, &u) {
		return
	}
	admitted := time.Now()
	original, inherited := s.legacy[c.unit]
	inherited = inherited && admitted.UnixMilli() < original+unitPeriod.Milliseconds()
	fresh := u.ID == "" && !inherited
	if u.ID == "" {
		if fresh && !s.quotaAt(c.tenant, admitted) {
			reject(w, 429, "rate_limit", 60-int(time.Now().Unix()%60))
			return
		}
		if inherited {
			// The old release stored charges but no answer. Execute once using the original hour.
			admitted = time.UnixMilli(original)
		}
		u = Unit{Tenant: c.tenant.ID, Key: c.key, Tag: c.tag, Model: c.release, ID: "chatcmpl-" + identifier(), Admitted: admitted.UnixMilli(), Payload: c.payload}
	}
	avoid := ""
	if c.streamID != "" && !s.awaitRestart(ctx, &u) {
		avoid = u.LastNode
	}
	if d, wait := s.choose(ctx, c, avoid); d != nil {
		ended = s.run(ctx, w, r, c, &u, d)
	} else {
		reject(w, 503, "replicas_busy", wait)
	}
	if fresh && ended == refused {
		s.returnQuota(c.tenant, admitted)
	}
}

// answered loads the unit of the call and answers the call if that needs no execution.
func (s *Server) answered(w http.ResponseWriter, c *call, u *Unit) bool {
	err := s.load(c.unit, u)
	if err == nil && c.streamID == "" && time.Now().UnixMilli() >= u.Admitted+unitPeriod.Milliseconds() {
		*u = Unit{} // the key starts a new unit
	}
	switch {
	case err != nil:
		log.Printf("read unit: %v", err)
		fail(w, 500, "state_read")
	case c.streamID != "" && (!c.stream || u.ID != c.streamID || u.Model != c.pinned):
		fail(w, 409, "invalid_cursor")
	case u.ID != "" && !bytes.Equal(u.Payload, c.payload):
		fail(w, 409, "key_conflict")
	case u.Output != nil:
		replay(w, c, u)
	default:
		return false
	}
	return true
}

// run executes the call on the reserved replica and answers the client.
func (s *Server) run(ctx context.Context, w http.ResponseWriter, r *http.Request, c *call, u *Unit, d *dispatch) (ended outcome) {
	defer func() { s.release(d, ended == broken) }()
	u.LastNode, u.EnginePID = d.replica.Node, ""
	// A resumed stream continues after the tokens that arrived here. Any other call starts from the
	// first one, even if the unit has an interrupted stream.
	restored := 0
	if c.streamID != "" {
		restored = min(len(u.Checkpoint), c.maximum-1)
	}
	u.Checkpoint = u.Checkpoint[:restored]
	// Without an Idempotency-Key the HTTP client never sends this request a second time.
	req, _ := http.NewRequestWithContext(d.ctx, "POST", d.replica.URL+"/generate", bytes.NewReader(c.payload))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-IDD-Request-Id", c.tag)
	req.Header.Set("X-IDD-Deadline-Ms", strconv.FormatInt(c.deadline.UnixMilli(), 10))
	req.Header.Set("X-IDD-Retry-Remaining", "0")
	req.Header.Set("X-Cinder-Lease-Until-Ms", strconv.FormatInt(d.lease.UnixMilli(), 10))
	if restored > 0 {
		ids, _ := json.Marshal(u.Checkpoint)
		req.Header.Set("X-Cinder-Prefix", string(ids))
	}
	// Until its lease ends, an engine without network can sample hundreds of tokens that never arrive
	// here. A long stream therefore needs a receipt for every few of them. A short one would cost more
	// in receipts than it can lose.
	var received atomic.Uint64
	receipts := c.stream && c.maximum > 512
	if receipts {
		capability := identifier()
		s.progress.Store(capability, &received)
		defer s.progress.Delete(capability)
		req.Header.Set("X-Cinder-Dispatch", capability)
		req.Header.Set("X-Cinder-Receipt", fmt.Sprint(r.Context().Value(http.LocalAddrContextKey)))
	}
	s.requests.Add(1)
	response, err := s.http.Do(req)
	if err != nil {
		return interrupted(ctx, w, "backend_unavailable")
	}
	defer response.Body.Close()
	switch definite := response.Header.Get("X-IDD-Definite") == "true"; {
	case response.StatusCode == 200:
	case response.StatusCode == 503 && definite:
		if over(ctx) {
			fail(w, 408, "deadline")
		} else {
			reject(w, 503, "replicas_busy", 1)
		}
		return refused
	case response.StatusCode == 400:
		fail(w, 400, "invalid_request") // longer than the context of the model
		return refused
	default:
		return interrupted(ctx, w, "backend_error")
	}
	// Commit the first admission and the route before exposing the stream ID.
	if err := s.save(c.unit, u); err != nil {
		log.Printf("save unit: %v", err)
		fail(w, 500, "state_write")
		return abandoned
	}

	result := &Result{}
	written := 0 // content events sent to the client
	defer func() {
		if u.Output != nil {
			return
		}
		if err := s.charge(u, result.Prompt, written); err != nil {
			log.Printf("record usage: %v", err)
		}
		if c.stream && time.Now().Before(c.deadline) {
			if ended == broken {
				u.EnginePID = d.pid
			}
			if err := s.save(c.unit, u); err != nil {
				log.Printf("save interrupted stream: %v", err)
			}
		}
	}()
	silence := time.AfterFunc(streamSilence, d.stop)
	silence.Stop()
	defer silence.Stop()
	started := false
	var eighth time.Time // arrival of the latest token with an index divisible by 8
	lines := bufio.NewScanner(response.Body)
	lines.Buffer(make([]byte, 4096), 1<<20)
receive:
	for result.Finish == "" && lines.Scan() {
		silence.Stop()
		var e Event
		if json.Unmarshal(lines.Bytes(), &e) != nil {
			break
		}
		switch e.Kind {
		case "start":
			result.Prompt, started = e.Prompt, true
			if c.stream && begin(w, u) != nil {
				return abandoned
			}
		case "token":
			if !started || e.Index != len(result.Tokens) || c.stream && !u.checkpointToken(e, restored) {
				break receive
			}
			if e.Index >= restored && e.Index%8 == 0 {
				now := time.Now()
				if !eighth.IsZero() {
					s.sample(d.replica, now.Sub(eighth)/8)
				}
				eighth = now
			}
			result.Tokens = append(result.Tokens, e.Content)
			if c.stream && e.Index > c.cursor {
				if token(w, u, e.Index, e.Content) != nil {
					return abandoned
				}
				written = e.Index + 1
			}
			received.Store(uint64(e.Index + 1))
			// The prompt can take the engine longer, so the first new token starts the clock.
			if receipts && e.Index >= restored {
				silence.Reset(streamSilence)
			}
		case "done":
			result.Finish = e.Finish
		}
	}
	if result.Finish == "" {
		if !started || !c.stream {
			return interrupted(ctx, w, "engine_incomplete")
		}
		// The client sees a stream without its end and resumes it.
		if over(ctx) {
			return abandoned
		}
		return broken
	}
	if over(ctx) {
		// Too late. The unit owes only the events that were sent.
		if !c.stream {
			fail(w, 408, "deadline")
		}
		return completed
	}
	// Store the charge before the answer, and both before the client learns that the call succeeded.
	// A crash in between then never leaves an answer that was not charged.
	err = s.charge(u, result.Prompt, len(result.Tokens))
	if err == nil {
		u.Output, u.Checkpoint = result, nil
		err = s.save(c.unit, u)
	}
	if err != nil {
		log.Printf("complete unit: %v", err)
		if !c.stream {
			fail(w, 500, "state_write")
		}
		return completed
	}
	finish(w, c, u)
	return completed
}

// interrupted answers a call that ends without a result, unless a stream has already begun.
func interrupted(ctx context.Context, w http.ResponseWriter, code string) outcome {
	if over(ctx) {
		fail(w, 408, "deadline")
		return abandoned
	}
	fail(w, 502, code)
	return broken
}
