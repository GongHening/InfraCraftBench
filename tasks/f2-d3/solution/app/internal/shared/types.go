// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package shared holds the types that the api, engine and ops packages share.
package shared

import (
	"context"
	"errors"
	"time"
)

// Message is one chat message after validation (role is system, user or assistant).
type Message struct {
	Role    string
	Content string // may contain U+0000; lone surrogates became U+FFFD when the JSON was decoded
}

// Sampling holds the sampling parameters exactly as OpenSeq takes them (simaccel.proto, message Sampling).
type Sampling struct {
	Temperature float32 // decimal -> binary64 (correctly rounded) -> binary32 (nearest even), converted once
	TopP        float32 // same conversion; 1 when the request has none
	Seed        uint64  // the int64 seed reinterpreted as uint64; chosen by the API when temperature > 0 and there is none
}

// Job is a validated, tokenized chat completion request, from the API to the engine.
type Job struct {
	Tag       string   // X-IDD-Request-Id, or the API's own tag when the header is absent
	Prompt    []uint32 // encode_chat(messages); len(Prompt) is usage.prompt_tokens
	MaxTokens int      // 1..4096, default applied
	Sampling  Sampling
	Stops     []string  // 0..4 distinct strings of 1..32 bytes of valid UTF-8
	Accepted  time.Time // when the server had received the request completely (TTFT origin)
}

// Event is one token event of a job (Err == nil) or the failure of the job (Err != nil; always the last event).
type Event struct {
	Index  int       // 1-based index of the generated token; 0 on a failure event
	Token  uint32    // the sampled token id (logs and tests)
	Text   string    // the text of the token event; may be ""
	Final  bool      // the last token of the generation
	Finish string    // "stop" or "length" when Final
	Err    error     // ErrDevice: the engine gave the job up and no event follows
	At     time.Time // when the engine received the Step reply that carried the token
}

// Handle is what Engine.Submit returns. Events has capacity MaxTokens+1, so the engine never blocks on it.
// The engine closes Events when the job has ended (final token, failure, or cancellation) and the device has got back what the job
// held; when no other job is left, that is every block and every sequence of the server.
type Handle struct {
	ID     uint64
	Events <-chan Event
}

var (
	ErrNotReady     = errors.New("model not loaded yet") // the API answers 503 overloaded
	ErrShuttingDown = errors.New("shutting down")        // the API answers 503 overloaded
	ErrDevice       = errors.New("device failure")       // in Event.Err; the API answers 500, or one error event after the status line
)

// Engine is the generation engine as the API and ops see it (implemented by internal/engine).
type Engine interface {
	Submit(j *Job) (*Handle, error)                          // never waits for the device; the job outlives a device failure
	Cancel(h *Handle)                                        // the client went away; idempotent; a no-op after the last event
	Flush(ctx context.Context) (kvBlocksUsed int, err error) // release every block no job holds; returns the blocks still held
	Started() bool                                           // the start-up sequence completed once (GetDeviceInfo, Reset, LoadModel)
	Loaded() bool                                            // Started, and the device is not known to be faulted or in recovery
	ContextLimit() int                                       // min(max_context, kv_blocks_total*block_tokens); 0 before Started
	Idle() bool                                              // no job queued and none running
	Close(ctx context.Context) error                         // after the drain: close the device client, stop
}

// TextStream is the stream algorithm of tokenizer.md Section 6.2 for one job (implemented by internal/textstream).
type TextStream interface {
	Push(tok uint32) string
	Finish() string
	Stopped() bool
}

// EngineObserver receives the engine-side metrics (implemented by ops.Metrics).
type EngineObserver interface {
	TokensGenerated(n int) // tokens that Step replies returned for client tags, also of cancelled and failed jobs
	SetQueueDepth(n int)   // jobs in flight that no Step has included yet
	SetKVBlocksUsed(n int) // blocks the engine holds on the device: those of its jobs and the reserve
	Preempted()            // a job that gave up its KV to make room has begun to write it again
}

// RequestObserver receives the API-side metrics (implemented by ops.Metrics).
type RequestObserver interface {
	// Response: once per chat completion response, when its status line is written. model is the label VALUE, already
	// mapped by the API: params.Model.ID when the body named the served model, else params.Observability.UnknownModelLabel;
	// ops writes it as it is (it never sees the request's raw model member).
	Response(model string, code int)
	TTFT(d time.Duration) // successful requests only
	TPOT(d time.Duration) // successful requests with completion_tokens >= 2
}
