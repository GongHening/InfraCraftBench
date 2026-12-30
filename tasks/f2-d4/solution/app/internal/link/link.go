// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package link is the interface between the gateway and the workers: HTTP with JSON bodies, on the one port of a worker.
//
//	POST /internal/jobs    an Assignment; the answer is a stream of Lines and ends when the device has got back what the job held.
//	                       Closing the connection cancels the job.
//	POST /internal/match   the prefix keys of a prompt; the answer is an Offer
//	GET  /internal/state   the answer is a State
//	POST /internal/flush   releases every block that no job needs; the answer is a Flushed
//	POST /internal/settle  the gateway is shutting down too; finish outstanding jobs here
package link

import (
	"time"

	"f2ref/internal/shared"
)

const (
	JobsPath   = "/internal/jobs"
	MatchPath  = "/internal/match"
	StatePath  = "/internal/state"
	FlushPath  = "/internal/flush"
	SettlePath = "/internal/settle"

	// Heartbeat is the longest pause between two Lines of an answer. A worker sends an empty Line when it has nothing to say, so that
	// the gateway can tell a job that waits from a worker that has stopped.
	Heartbeat = 250 * time.Millisecond
)

// Assignment echoes the worker's clock from the offer. A connection can sit in the
// kernel backlog through a process pause, even after the gateway took the job away.
type Assignment struct {
	shared.Job
	Boot   int64 `json:"boot"`
	Uptime int64 `json:"uptime"`
}

// Line is one line of the answer to a job: a token (Index > 0), a notice, or the zero value as a sign of life.
type Line struct {
	Index   int    `json:"i,omitempty"`
	Token   uint32 `json:"t,omitempty"`
	Text    string `json:"x,omitempty"`
	Finish  string `json:"f,omitempty"` // with the last token: "stop" or "length"
	Failed  bool   `json:"e,omitempty"` // the engine has given the job up
	Leaving bool   `json:"l,omitempty"` // the worker shuts down: the job had better go on elsewhere
}

// State is what a worker says about itself.
type State struct {
	Boot         int64          `json:"boot"`          // when the process started: another value is another process
	Uptime       int64          `json:"uptime"`        // the ns since then: it puts the answers of a process in order
	Started      bool           `json:"started"`       // the model was loaded once
	Loaded       bool           `json:"loaded"`        // and the device is not faulted or in recovery
	Leaving      bool           `json:"leaving"`       // the worker shuts down once its jobs have ended or gone
	ContextLimit int            `json:"context_limit"` // of the device and its model, like the next two; 0 before Started
	BlockTokens  int            `json:"block_tokens"`  // the size of a KV block
	KVTokens     int            `json:"kv_tokens"`     // the tokens whose KV the device can hold
	Slowdown     float64        `json:"slowdown"`      // how many times longer than normal the last Step took
	Figures      shared.Figures `json:"figures"`
}

// Offer is the answer to the question where a prompt should go.
type Offer struct {
	State
	HitBlocks int `json:"hit_blocks"` // the leading blocks of the prompt that the prefix cache holds
}

// Flushed is the answer to a flush.
type Flushed struct {
	KVBlocksUsed int `json:"kv_blocks_used"`
}
