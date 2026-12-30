// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// UsageEvent is what the gateway reports to billing for a finished request. EventID identifies it: clients may
// use a request ID more than once.
type UsageEvent struct {
	EventID            string          `json:"event_id"`
	RequestID          string          `json:"request_id"`
	TenantID           int64           `json:"tenant_id"`
	PricesNano         json.RawMessage `json:"prices_nano"`
	Model              string          `json:"model"`
	AdmittedMS         int64           `json:"admitted_ms"`
	PromptTokens       int             `json:"prompt_tokens"`
	CompletionTokens   int             `json:"completion_tokens"`
	CachedTokens       int             `json:"cached_tokens"`
	SharedCachedTokens int             `json:"shared_cached_tokens"`
	PromptRef          string          `json:"prompt_ref,omitempty"`
	PromptVersion      int64           `json:"prompt_version,omitempty"`
}

// BillingClient talks to the billing service's internal API.
type BillingClient struct {
	base   string
	token  string
	client *http.Client
}

// NewBillingClient creates the client used for usage events and usage queries.
func NewBillingClient(cfg Config) *BillingClient {
	return &BillingClient{
		base:   strings.TrimRight(cfg.BillingURL, "/"),
		token:  cfg.InternalToken,
		client: &http.Client{Timeout: 3 * time.Second},
	}
}

func (b *BillingClient) call(method, path string, body []byte) (int, []byte, error) {
	request, err := http.NewRequest(method, b.base+path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-LF-Internal-Token", b.token)
	response, err := b.client.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	answer, err := io.ReadAll(response.Body)
	return response.StatusCode, answer, err
}

// Store hands over one usage event. Billing recognizes an event that it already has.
func (b *BillingClient) Store(event []byte) error {
	status, _, err := b.call(http.MethodPost, "/internal/v1/usage", event)
	if err == nil && status != http.StatusOK {
		err = fmt.Errorf("billing answered %d", status)
	}
	return err
}

func (g *Gateway) handleWhoami(w http.ResponseWriter, r *http.Request) {
	record, ok := g.authenticate(w, r)
	if !ok {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"tenant_id":     record.TenantID,
		"name":          record.TenantName,
		"shared_opt_in": record.SharedOptIn,
		"key_id":        record.KeyID,
	})
	g.metrics.Request(strconv.FormatInt(record.TenantID, 10), "200")
}

func (g *Gateway) handleUsage(w http.ResponseWriter, r *http.Request) {
	record, ok := g.authenticate(w, r)
	if !ok {
		return
	}
	tenant := strconv.FormatInt(record.TenantID, 10)
	query := r.URL.Query()
	if requested := query.Get("tenant_id"); requested != "" && requested != tenant {
		g.fail(w, tenant, http.StatusForbidden, "permission_denied", "tenant_id must match caller")
		return
	}
	path, startField, endField, maxRange := "/internal/v1/usage", "from", "to", int64(31*24*3600)
	if r.URL.Path == "/v1/audit/shared-hits" {
		path, startField, endField, maxRange = "/internal/v1/audit/shared-hits", "from_ms", "to_ms", math.MaxInt64
	}
	start, err1 := strconv.ParseInt(query.Get(startField), 10, 64)
	end, err2 := strconv.ParseInt(query.Get(endField), 10, 64)
	if err1 != nil || err2 != nil || start < 0 || start >= end || end-start > maxRange {
		g.fail(w, tenant, http.StatusBadRequest, "invalid_request", "invalid query window")
		return
	}
	params := url.Values{
		"tenant_id": {tenant},
		startField:  {strconv.FormatInt(start, 10)},
		endField:    {strconv.FormatInt(end, 10)},
	}
	status, answer, err := g.billing.call(http.MethodGet, path+"?"+params.Encode(), nil)
	if err != nil || status != http.StatusOK {
		g.fail(w, tenant, http.StatusServiceUnavailable, "overloaded", "the billing service is unavailable")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(answer)
	g.metrics.Request(tenant, "200")
}
