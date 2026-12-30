// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package shared holds the types that the packages of the gateway and of the worker have in common.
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
	Temperature float32 `json:"temperature"` // decimal -> binary64 (correctly rounded) -> binary32 (nearest even), converted once
	TopP        float32 `json:"top_p"`       // same conversion; 1 when the request has none
	Seed        uint64  `json:"seed"`        // the int64 seed reinterpreted as uint64; chosen by the API when temperature > 0 and there is none
}

// Job is a validated, tokenized chat completion request. The API hands it to the fleet, and the fleet to the engine of a replica: again
// and again if it has to, and then Known says how far the job has come.
type Job struct {
	Tag       string   `json:"tag"`             // X-IDD-Request-Id, or the API's own tag when the header is absent
	Prompt    []uint32 `json:"prompt"`          // encode_chat(messages); len(Prompt) is usage.prompt_tokens
	Known     []uint32 `json:"known,omitempty"` // the tokens that the job has already: the engine goes on after them
	MaxTokens int      `json:"max_tokens"`      // 1..4096, default applied; the known tokens count
	Sampling  Sampling `json:"sampling"`
	Stops     []string `json:"stops,omitempty"` // 0..4 distinct strings of 1..32 bytes of valid UTF-8
}

// MaxKVBlocks is the device limit check for one sequence. Its last
// output token is never fed back to the model.
func (j *Job) MaxKVBlocks(width int) int {
	return (len(j.Prompt) + j.MaxTokens - 1 + width - 1) / width
}

// AdmissionBlocks is the current context rounded to blocks plus one to
// grow into. The gateway and the device scheduler both use this size.
// Generated includes tokens carried over from a previous replica.
func (j *Job) AdmissionBlocks(width, generated int) int {
	current := (len(j.Prompt) + generated + width - 1) / width
	return min(current+1, j.MaxKVBlocks(width))
}

// Event is one token event of a job (Err == nil) or the failure of the job (Err != nil; always the last event).
type Event struct {
	Index  int       // 1-based index of the generated token, the known tokens included; 0 on a failure event
	Token  uint32    // the sampled token id
	Text   string    // the text of the token event; may be ""
	Final  bool      // the last token of the generation
	Finish string    // "stop" or "length" when Final
	Err    error     // the job was given up and no event follows: ErrDevice or, before its first token, ErrNotReady
	At     time.Time // when the engine received the Step reply that carried the token
}

// Handle is what Engine.Submit returns. Events has room for every event of the job, so the engine never blocks on it.
// The engine closes Events when the job has ended (final token, failure, or cancellation) and the device has got back what the job
// held; when no other job is left on the device, only the blocks of its prefix cache remain there.
type Handle struct {
	ID     uint64
	Events <-chan Event
}

var (
	ErrNotReady     = errors.New("model not loaded yet") // the API answers 503 overloaded
	ErrShuttingDown = errors.New("shutting down")        // the API answers 503 overloaded
	ErrDevice       = errors.New("device failure")       // in Event.Err; the API answers 500, or one error event after the status line
)

// Engine generates the tokens of jobs: internal/engine on one device, internal/fleet on all replicas.
type Engine interface {
	Submit(j *Job) (*Handle, error)                          // never waits; the job outlives a device failure
	Cancel(h *Handle)                                        // the client went away; idempotent; a no-op after the last event
	Flush(ctx context.Context) (kvBlocksUsed int, err error) // release every block no job holds; returns the blocks still held
	Started() bool                                           // the model was loaded once: jobs are accepted
	Loaded() bool                                            // Started, and no device is known to be lost, faulted or in recovery
	ContextLimit() int                                       // min(max_context, kv_blocks_total*block_tokens); 0 before Started
	Idle() bool                                              // no job queued and none running
	Close(ctx context.Context) error                         // after the drain: release what is left and stop
}

// TextStream is the stream algorithm of tokenizer.md Section 6.2 for one job (implemented by internal/textstream).
type TextStream interface {
	Push(tok uint32) string
	Finish() string
	Stopped() bool
}

// EngineObserver receives the figures of an engine (implemented by ops.EngineMetrics).
type EngineObserver interface {
	TokensGenerated(n int) // tokens that Step replies returned for client tags, also of cancelled and failed jobs
	SetQueueDepth(n int)   // jobs in flight that no Step has included yet
	SetKVBlocksUsed(n int) // blocks the engine holds on the device: those of its jobs, of the prefix cache and the reserve
	Preempted()            // a job that gave up its KV to make room has begun to write it again
	PrefixHit(tokens int)  // prompt tokens that a job took from the prefix cache and that a Step has read
}

// Figures are the numbers of one engine (observability.md Section 1, admin.yaml) or, added up, those of all replicas.
type Figures struct {
	TokensGenerated uint64 `json:"tokens_generated"`
	Preemptions     uint64 `json:"preemptions"`
	PrefixHitTokens uint64 `json:"prefix_hit_tokens"`
	QueueDepth      int    `json:"queue_depth"`
	KVBlocksUsed    int    `json:"kv_blocks_used"`
	CacheBlocks     int    `json:"cache_blocks"` // KV blocks that the prefix cache holds for later requests
}

// Add adds the figures of another engine.
func (f *Figures) Add(o Figures) {
	f.TokensGenerated += o.TokensGenerated
	f.Preemptions += o.Preemptions
	f.PrefixHitTokens += o.PrefixHitTokens
	f.QueueDepth += o.QueueDepth
	f.KVBlocksUsed += o.KVBlocksUsed
	f.CacheBlocks += o.CacheBlocks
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
