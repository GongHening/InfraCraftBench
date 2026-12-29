// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// UsageEvent is what the gateway reports to billing for a finished request.
type UsageEvent struct {
	RequestID        string `json:"request_id"`
	TenantID         int64  `json:"tenant_id"`
	KeyID            string `json:"key_id"`
	Model            string `json:"model"`
	AdmittedMS       int64  `json:"admitted_ms"`
	PromptTokens     int    `json:"prompt_tokens"`
	CompletionTokens int    `json:"completion_tokens"`
	CachedTokens     int    `json:"cached_tokens"`
	DiscountTenant   uint64 `json:"discount_tenant"`
	PromptRef        string `json:"prompt_ref,omitempty"`
	PromptVersion    int64  `json:"prompt_version,omitempty"`
}

// BillingClient talks to the billing service's internal API.
type BillingClient struct {
	base    string
	token   string
	client  *http.Client
	metrics *Metrics
}

// NewBillingClient creates the client used for usage events and usage queries.
func NewBillingClient(cfg Config, metrics *Metrics) *BillingClient {
	return &BillingClient{
		base:    strings.TrimRight(cfg.BillingURL, "/"),
		token:   cfg.InternalToken,
		client:  &http.Client{Timeout: 3 * time.Second},
		metrics: metrics,
	}
}

// Post delivers one usage event, retrying transient failures.
func (b *BillingClient) Post(event UsageEvent) {
	body, err := json.Marshal(event)
	if err != nil {
		log.Printf("usage: encode %s: %v", event.RequestID, err)
		return
	}
	for attempt := 0; attempt < 3; attempt++ {
		request, err := http.NewRequest(http.MethodPost, b.base+"/internal/v1/usage", bytes.NewReader(body))
		if err != nil {
			log.Printf("usage: %v", err)
			return
		}
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("X-LF-Internal-Token", b.token)
		response, err := b.client.Do(request)
		if err == nil {
			_, _ = io.Copy(io.Discard, response.Body)
			response.Body.Close()
			if response.StatusCode < 300 {
				return
			}
		}
		time.Sleep(time.Duration(100*(attempt+1)) * time.Millisecond)
	}
	b.metrics.UsageFailure()
	log.Printf("usage: giving up on %s", event.RequestID)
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
	g.metrics.Request(strconv.FormatInt(record.TenantID, 10), "200", "")
}

func (g *Gateway) handleUsage(w http.ResponseWriter, r *http.Request) {
	record, ok := g.authenticate(w, r)
	if !ok {
		return
	}
	tenantLabel := strconv.FormatInt(record.TenantID, 10)
	query := r.URL.Query()
	tenant := tenantLabel
	if requested := query.Get("tenant_id"); requested != "" {
		tenant = requested
	}
	from, to := query.Get("from"), query.Get("to")
	start, err1 := strconv.ParseInt(from, 10, 64)
	end, err2 := strconv.ParseInt(to, 10, 64)
	if err1 != nil || err2 != nil || start >= end || end-start > 31*24*3600 {
		g.fail(w, tenantLabel, http.StatusBadRequest, "invalid_request", "from and to must be epoch seconds with from < to and a range of at most 31 days")
		return
	}
	target := fmt.Sprintf("%s/internal/v1/usage?tenant_id=%s&from=%d&to=%d", g.billing.base, url.QueryEscape(tenant), start, end)
	request, err := http.NewRequest(http.MethodGet, target, nil)
	if err != nil {
		g.fail(w, tenantLabel, http.StatusInternalServerError, "internal", err.Error())
		return
	}
	request.Header.Set("X-LF-Internal-Token", g.billing.token)
	response, err := g.billing.client.Do(request)
	if err != nil {
		g.fail(w, tenantLabel, http.StatusServiceUnavailable, "overloaded", "billing unavailable")
		return
	}
	defer response.Body.Close()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(response.StatusCode)
	_, _ = io.Copy(w, io.LimitReader(response.Body, 1<<20))
	g.metrics.Request(tenantLabel, strconv.Itoa(response.StatusCode), "")
}
