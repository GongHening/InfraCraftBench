// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package billing ships usage records to the control plane's ledger.
package billing

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"
)

// Record is one usage record (fennel-api.md Section 9).
type Record struct {
	RequestID        string `json:"request_id"`
	Tenant           string `json:"tenant"`
	Model            string `json:"model"`
	AdmittedMs       int64  `json:"admitted_ms"`
	PromptTokens     int    `json:"prompt_tokens"`
	CompletionTokens int    `json:"completion_tokens"`
	Outcome          string `json:"outcome"`
}

// Reporter queues records and posts them in order. Delivery is retried; records that cannot be
// delivered after the retries are logged.
type Reporter struct {
	control string
	token   string
	client  *http.Client
	queue   chan Record
}

// NewReporter creates a reporter with a bounded queue.
func NewReporter(control, token string) *Reporter {
	return &Reporter{control: control, token: token, client: &http.Client{Timeout: 2 * time.Second}, queue: make(chan Record, 8192)}
}

// Record enqueues a record; it waits for queue space for at most one second.
func (r *Reporter) Record(rec Record) {
	select {
	case r.queue <- rec:
	case <-time.After(time.Second):
		log.Printf("billing: queue full, record for %s not queued", rec.RequestID)
	}
}

func (r *Reporter) post(ctx context.Context, rec Record) error {
	body, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.control+"/internal/v1/usage", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if r.token != "" {
		req.Header.Set("Authorization", "Bearer "+r.token)
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("ledger status %d", resp.StatusCode)
	}
	return nil
}

// Run delivers queued records until ctx ends.
func (r *Reporter) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case rec := <-r.queue:
			var err error
			for attempt := 0; attempt < 4; attempt++ {
				if err = r.post(ctx, rec); err == nil {
					break
				}
				time.Sleep(time.Duration(250*(attempt+1)) * time.Millisecond)
			}
			if err != nil {
				log.Printf("billing: dropping record %s: %v", rec.RequestID, err)
			}
		}
	}
}
