// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"sort"
	"sync"
)

type usageKey struct {
	Tenant string
	Model  string
}

type usageRow struct {
	Requests         int64
	PromptTokens     int64
	CompletionTokens int64
}

// Usage counts the generated responses per tenant and model since the process started (GET /v1/usage).
type Usage struct {
	mu   sync.Mutex
	rows map[usageKey]*usageRow
}

// NewUsage creates empty counters.
func NewUsage() *Usage {
	return &Usage{rows: map[usageKey]*usageRow{}}
}

// Record counts one finished or interrupted response, on however many engines it was generated.
func (u *Usage) Record(tenant, model string, prompt, completion int64) {
	u.mu.Lock()
	defer u.mu.Unlock()
	key := usageKey{tenant, model}
	row := u.rows[key]
	if row == nil {
		row = &usageRow{}
		u.rows[key] = row
	}
	row.Requests++
	row.PromptTokens += prompt
	row.CompletionTokens += completion
}

// Report lists the rows of one tenant in model order.
func (u *Usage) Report(tenant string) []map[string]any {
	u.mu.Lock()
	defer u.mu.Unlock()
	models := []string{}
	for key := range u.rows {
		if key.Tenant == tenant {
			models = append(models, key.Model)
		}
	}
	sort.Strings(models)
	out := make([]map[string]any, 0, len(models))
	for _, model := range models {
		row := u.rows[usageKey{tenant, model}]
		out = append(out, map[string]any{
			"model":             model,
			"requests":          row.Requests,
			"prompt_tokens":     row.PromptTokens,
			"completion_tokens": row.CompletionTokens,
			"total_tokens":      row.PromptTokens + row.CompletionTokens,
		})
	}
	return out
}
