// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package params reads the server configuration embedded in f2ref.ParamsJSON.
// Only the keys below are read; every other key (device.*, model.path, limits.rss_budget_bytes,
// limits.overload_burst, errors.conflict, reserved.env, reserved.paths, platform.*, ...) is ignored.
package params

import (
	"encoding/json"
	"fmt"
	"strings"
)

// Params is the part of params.json that the server uses. Every field is required (Load).
type Params struct {
	Task          string        `json:"task"`
	Variant       string        `json:"variant"` // "p000"
	Model         Model         `json:"model"`
	Limits        Limits        `json:"limits"`
	Headers       Headers       `json:"headers"`
	Errors        Errors        `json:"errors"`
	Observability Observability `json:"observability"`
	Admin         Admin         `json:"admin"`
	Reserved      Reserved      `json:"reserved"`
}

// Model is the one model the service serves.
type Model struct {
	ID string `json:"id"` // "sim-7b-v1": the request's model must equal it; the metrics' model label value
}

// Limits are the API limits.
type Limits struct {
	MaxInFlight      int   `json:"max_in_flight"`      // 32: more requests in flight get 503
	MaxTokensDefault int   `json:"max_tokens_default"` // 256
	MaxTokensMax     int   `json:"max_tokens_max"`     // 4096
	MaxStopStrings   int   `json:"max_stop_strings"`   // 4
	MaxStopBytes     int   `json:"max_stop_bytes"`     // 32
	MaxBodyBytes     int64 `json:"max_body_bytes"`     // 4194304: larger bodies get 413
}

// Headers are the names of the headers the API reads.
type Headers struct {
	RequestID string `json:"request_id"` // "X-IDD-Request-Id"
}

// Errors are the error type strings that variants may change.
type Errors struct {
	Overloaded string `json:"overloaded"` // type of every 503
	Internal   string `json:"internal"`   // type of the 500 and of the mid-stream error event
}

// Observability holds the metric names.
type Observability struct {
	MetricPrefix      string            `json:"metric_prefix"`       // "llm_"
	Labels            map[string]string `json:"labels"`              // label key -> label name; the keys are "model" and "code"
	UnknownModelLabel string            `json:"unknown_model_label"` // "unknown"
}

// Admin holds the admin API prefix.
type Admin struct {
	Prefix string `json:"prefix"` // "/admin/v1": flush is POST Prefix+"/kv/flush"
}

// Reserved holds what the server must not use.
type Reserved struct {
	Ports       []int    `json:"ports"`        // never listened on
	TagPrefixes []string `json:"tag_prefixes"` // a request tag must not start with one of these
}

// Load decodes params.json. A required key that is missing or has a zero value is an error that names it.
func Load(raw []byte) (*Params, error) {
	var p Params
	if err := json.Unmarshal(raw, &p); err != nil {
		return nil, fmt.Errorf("params: %w", err)
	}
	var bad []string
	need := func(ok bool, key string) {
		if !ok {
			bad = append(bad, key)
		}
	}
	need(p.Task != "", "task")
	need(p.Variant != "", "variant")
	need(p.Model.ID != "", "model.id")
	need(p.Limits.MaxInFlight > 0, "limits.max_in_flight")
	need(p.Limits.MaxTokensDefault > 0, "limits.max_tokens_default")
	need(p.Limits.MaxTokensMax > 0, "limits.max_tokens_max")
	need(p.Limits.MaxStopStrings > 0, "limits.max_stop_strings")
	need(p.Limits.MaxStopBytes > 0, "limits.max_stop_bytes")
	need(p.Limits.MaxBodyBytes > 0, "limits.max_body_bytes")
	need(p.Headers.RequestID != "", "headers.request_id")
	need(p.Errors.Overloaded != "", "errors.overloaded")
	need(p.Errors.Internal != "", "errors.internal")
	need(p.Observability.MetricPrefix != "", "observability.metric_prefix")
	need(p.Observability.Labels["model"] != "", "observability.labels.model")
	need(p.Observability.Labels["code"] != "", "observability.labels.code")
	need(p.Observability.UnknownModelLabel != "", "observability.unknown_model_label")
	need(strings.HasPrefix(p.Admin.Prefix, "/"), "admin.prefix")
	need(len(p.Reserved.Ports) > 0, "reserved.ports")
	need(len(p.Reserved.TagPrefixes) > 0, "reserved.tag_prefixes")
	if len(bad) > 0 {
		return nil, fmt.Errorf("params: missing or invalid: %s", strings.Join(bad, ", "))
	}
	return &p, nil
}
