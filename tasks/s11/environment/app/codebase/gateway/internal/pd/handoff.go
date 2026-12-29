// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package pd holds what the 2.3 disaggregation pilot added to the gateway. Nothing in the
// request path uses it; see docs/pilot-notes.md.
package pd

import (
	"encoding/json"
	"errors"
)

// SamplingParams mirrors proto/fennel/handoff.proto (proto3 JSON names).
type SamplingParams struct {
	Temperature float32  `json:"temperature,omitempty"`
	TopP        float32  `json:"topP,omitempty"`
	Seed        int64    `json:"seed,string,omitempty"`
	MaxTokens   uint32   `json:"maxTokens,omitempty"`
	Stop        []string `json:"stop,omitempty"`
}

// KvHandoff is what a prefill engine returns for a decode engine (proto3 JSON names).
type KvHandoff struct {
	RequestID     string         `json:"requestId,omitempty"`
	ExportHandle  string         `json:"exportHandle,omitempty"`
	ExportID      uint64         `json:"exportId,string,omitempty"`
	PromptTokens  uint32         `json:"promptTokens,omitempty"`
	Blocks        uint32         `json:"blocks,omitempty"`
	BlockTokens   uint32         `json:"blockTokens,omitempty"`
	FirstToken    uint32         `json:"firstToken,omitempty"`
	Sampling      SamplingParams `json:"sampling"`
	SourceNode    string         `json:"sourceNode,omitempty"`
	SourceEpoch   uint64         `json:"sourceEpoch,string,omitempty"`
	ConfigVersion uint64         `json:"configVersion,string,omitempty"`
	Prompt        []uint32       `json:"prompt,omitempty"`
}

// ErrNotImplemented is returned by the planner: decode-side adoption was never merged.
var ErrNotImplemented = errors.New("disaggregated serving is not implemented")

// Plan would choose a (prefill, decode) pair for a request.
func Plan(promptBytes int) (prefill string, decode string, err error) {
	return "", "", ErrNotImplemented
}

// ForwardHandoff re-encodes a handoff produced by a prefill engine for the decode engine and
// stamps it with the gateway's relay marker.
func ForwardHandoff(raw json.RawMessage, configVersion int64) ([]byte, error) {
	var record map[string]any
	if err := json.Unmarshal(raw, &record); err != nil {
		return nil, err
	}
	record["relayed_by"] = "gateway"
	record["gateway_config_version"] = configVersion
	return json.Marshal(record)
}

// Decode parses a handoff in the proto3 JSON form.
func Decode(raw []byte) (KvHandoff, error) {
	var h KvHandoff
	err := json.Unmarshal(raw, &h)
	return h, err
}
