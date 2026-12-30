// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"net"
	"net/http"
	"time"
)

const (
	// askAgain is the pause before the engines that have refused a request are asked again.
	askAgain = 100 * time.Millisecond

	// maxEngineFailures ends a request whose engines fail one after the other, before it has harmed all of them.
	maxEngineFailures = 3
)

// engineHTTP has no timeout for an answer: every request has a deadline, and one that waits for an adapter slot is
// silent for long.
var engineHTTP = &http.Client{Transport: &http.Transport{
	DialContext: (&net.Dialer{Timeout: 2 * time.Second}).DialContext,
}}

// engineRequest is the body of an engine's POST /v1/generate.
type engineRequest struct {
	Messages    []chatMessage  `json:"messages"`
	MaxTokens   int64          `json:"max_tokens"`
	Temperature float64        `json:"temperature"`
	TopP        float64        `json:"top_p"`
	Seed        string         `json:"seed"`
	Stream      bool           `json:"stream"`
	Adapter     *engineAdapter `json:"adapter,omitempty"`
	UsageID     string         `json:"usage_id,omitempty"`
	// Generated is the output so far. The engine processes it like the prompt and goes on after it.
	Generated []uint32 `json:"generated,omitempty"`
	// Resumed tells that a sequence for the request has been open before.
	Resumed bool `json:"resumed"`
	// AgeMs is the time since the request reached the router, WaitMs how much longer it waits for an adapter slot.
	AgeMs  int64 `json:"age_ms"`
	WaitMs int64 `json:"wait_ms"`
}

type engineAdapter struct {
	Tenant string `json:"tenant"`
	boundAdapter
}

// engineEvent is one line of an engine's output.
type engineEvent struct {
	Kind         string `json:"kind"`
	PromptTokens int64  `json:"prompt_tokens"`
	Cold         bool   `json:"cold"`
	Index        int    `json:"index"`
	TokenID      uint32 `json:"token_id"`
	Content      string `json:"content"`
	FinishReason string `json:"finish_reason"`
	Code         string `json:"code"`
}

// engineResult is what became of a request at one engine.
type engineResult int

const (
	ended   engineResult = iota // The output is complete, or no engine can complete it.
	refused                     // The engine has not worked on the request. It may take it later.
	failed                      // The engine has given up the request or was lost.
)

// generation is one chat completion on its way through the engines.
type generation struct {
	pool    *Pool
	metrics *Metrics
	tag     string
	arrived time.Time
	// deadline is the end of the whole request, waitUntil the end of the wait for an engine that takes it.
	deadline  time.Time
	waitUntil time.Time
	request   engineRequest

	promptTokens int64
	finishReason string
	cold         bool // The request has waited for an adapter load.
	noSlot       bool // An engine has refused the request for want of an adapter slot.
	touched      bool // An engine that failed may have begun to work on the request.
}

// run generates the output and hands it over token by token. When an engine is lost, another one processes the prompt
// and the tokens that are known and goes on after them. It samples the same tokens as the first would have.
func (g *generation) run(ctx context.Context, output func(content string) *apiError) *apiError {
	ctx, cancel := context.WithDeadline(ctx, g.deadline)
	defer cancel()
	release := ""
	if g.request.Adapter != nil {
		release = g.request.Adapter.Release
	}
	asked := map[string]bool{}
	failures := 0
	for ctx.Err() == nil && time.Now().Before(g.waitUntil) {
		engine, leave := g.pool.claim(asked, release, g.request.Stream, g.request.MaxTokens)
		if engine == nil {
			pause(ctx, askAgain)
			clear(asked)
			continue
		}
		answer, problem := g.ask(ctx, engine, output)
		leave()
		if answer == ended {
			return problem
		}
		if ctx.Err() != nil {
			break
		}
		if answer == failed {
			g.touched = true
			g.metrics.engineFailures.Add(1)
			if failures++; failures == maxEngineFailures {
				return &apiError{http.StatusInternalServerError, "internal", "the engines failed", false}
			}
			clear(asked) // Those that had no room may have some now.
		}
		asked[engine.Node] = true
		g.metrics.retries.Add(1)
	}
	return g.timeout()
}

// timeout is the answer when no engine has completed the output in time.
func (g *generation) timeout() *apiError {
	switch {
	case g.request.Resumed:
		return &apiError{http.StatusInternalServerError, "internal", "the output was not completed in time", false}
	case g.noSlot:
		return &apiError{http.StatusServiceUnavailable, "adapter_capacity", "no adapter slot became free in time", !g.touched}
	default:
		return &apiError{http.StatusServiceUnavailable, "overloaded", "no engine is available", !g.touched}
	}
}

// ask sends the request to an engine and hands over what it generates.
func (g *generation) ask(ctx context.Context, engine *Engine, output func(content string) *apiError) (engineResult, *apiError) {
	g.request.AgeMs = time.Since(g.arrived).Milliseconds()
	g.request.WaitMs = max(0, time.Until(g.waitUntil).Milliseconds())
	body, err := json.Marshal(g.request)
	if err != nil {
		return ended, &apiError{http.StatusInternalServerError, "internal", err.Error(), false}
	}
	attached, detach := engine.attach(ctx)
	defer detach()
	request, err := http.NewRequestWithContext(attached, http.MethodPost, engine.URL+"/v1/generate", bytes.NewReader(body))
	if err != nil {
		return ended, &apiError{http.StatusInternalServerError, "internal", err.Error(), false}
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Juniper-Request-Id", g.tag)
	g.metrics.attempts.Add(1)
	response, err := engineHTTP.Do(request)
	if neverSent(err) {
		if ctx.Err() == nil {
			engine.setHealthy(false) // Until the next probe.
		}
		return refused, nil
	}
	if err != nil {
		return failed, nil
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return g.declined(response)
	}
	return g.relay(response.Body, output)
}

// declined interprets the answer of an engine that has not opened a sequence.
func (g *generation) declined(response *http.Response) (engineResult, *apiError) {
	var body struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 1<<16)).Decode(&body); err != nil {
		return failed, nil
	}
	switch {
	case response.StatusCode == http.StatusServiceUnavailable:
		if body.Error.Code != "overloaded" {
			g.noSlot = true
		}
		return refused, nil
	case response.StatusCode < http.StatusInternalServerError:
		return ended, &apiError{response.StatusCode, body.Error.Code, body.Error.Message, false}
	default:
		return failed, nil
	}
}

// relay hands over the tokens of an engine until the output is complete or the engine is lost.
func (g *generation) relay(body io.Reader, output func(content string) *apiError) (engineResult, *apiError) {
	lines := bufio.NewScanner(body)
	lines.Buffer(nil, 1<<20)
	for lines.Scan() {
		var event engineEvent
		if err := json.Unmarshal(lines.Bytes(), &event); err != nil {
			return failed, nil // The connection was lost within the line.
		}
		switch event.Kind {
		case "start":
			g.promptTokens = event.PromptTokens
			g.cold = g.cold || event.Cold
			// From now on the request is not refused any more. It waits for an engine until its deadline.
			g.request.Resumed = true
			g.waitUntil = g.deadline
		case "token":
			if event.Index != len(g.request.Generated) {
				log.Printf("juniper-router: %s: token %d follows %d tokens", g.tag, event.Index, len(g.request.Generated))
				return failed, nil
			}
			g.request.Generated = append(g.request.Generated, event.TokenID)
			g.finishReason = event.FinishReason
			if problem := output(event.Content); problem != nil || g.finishReason != "" {
				return ended, problem
			}
		case "error":
			if event.Code == "adapter_version_deleted" {
				return ended, &apiError{http.StatusConflict, event.Code, "the adapter version was deleted", false}
			}
			return failed, nil
		}
	}
	return failed, nil
}
