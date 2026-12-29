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

// Usage counts the work the router dispatched, per tenant and model, since the process started.
type Usage struct {
	mu   sync.Mutex
	rows map[usageKey]*usageRow
}

// NewUsage creates empty counters.
func NewUsage() *Usage {
	return &Usage{rows: map[usageKey]*usageRow{}}
}

func (u *Usage) row(tenant, model string) *usageRow {
	key := usageKey{tenant, model}
	row, ok := u.rows[key]
	if !ok {
		row = &usageRow{}
		u.rows[key] = row
	}
	return row
}

// Attempt records one request sent to an engine.
func (u *Usage) Attempt(tenant, model string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.row(tenant, model).Requests++
}

// Tokens records the tokens of a finished or interrupted response.
func (u *Usage) Tokens(tenant, model string, prompt, completion int64) {
	u.mu.Lock()
	defer u.mu.Unlock()
	row := u.row(tenant, model)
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
