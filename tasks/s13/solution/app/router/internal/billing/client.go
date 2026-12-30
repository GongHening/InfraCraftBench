// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package billing sends the device-observed outcome of each attempt to the usage ledger.
package billing

import (
	"bytes"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"sync"
	"time"
)

const retryDelay = 100 * time.Millisecond

// Usage is one usage-event/2 (billing.md Section 2).
type Usage struct {
	Schema           string  `json:"schema"`
	EventID          string  `json:"event_id"`
	Tenant           string  `json:"tenant"`
	UnitKey          string  `json:"unit_key"`
	RequestID        string  `json:"request_id"`
	Attempt          int     `json:"attempt"`
	Outcome          string  `json:"outcome"`
	Release          string  `json:"release"`
	Adapter          *string `json:"adapter"`
	Template         string  `json:"template"`
	PromptTokens     int     `json:"prompt_tokens"`
	CompletionTokens int     `json:"completion_tokens"`
	DeliveredTokens  int     `json:"delivered_tokens"`
	AdmittedMS       int64   `json:"admitted_ms"`
	FinishedMS       int64   `json:"finished_ms"`
}

type delivery struct {
	usage    Usage
	answered func()
}

// Client delivers events one after the other and repeats each one until the ledger has answered it.
type Client struct {
	url, token string
	http       *http.Client
	added      chan struct{} // holds one signal while the queue may have events

	mu    sync.Mutex
	queue []delivery
}

// New starts the delivery to the billing service at url. With an empty url events go nowhere.
func New(url, token string) *Client {
	c := &Client{url: url, token: token, http: &http.Client{Timeout: 2 * time.Second}, added: make(chan struct{}, 1)}
	go c.run()
	return c
}

// Report queues an event and returns at once. answered is called when the ledger has stored the event or has refused
// it for good: only then may the caller forget the event.
func (c *Client) Report(usage Usage, answered func()) {
	if c.url == "" {
		answered()
		return
	}
	c.mu.Lock()
	c.queue = append(c.queue, delivery{usage, answered})
	c.mu.Unlock()
	select {
	case c.added <- struct{}{}:
	default:
	}
}

func (c *Client) run() {
	for range c.added {
		c.mu.Lock()
		batch := c.queue
		c.queue = nil
		c.mu.Unlock()
		for _, next := range batch {
			c.deliver(next.usage)
			next.answered()
		}
	}
}

// deliver repeats the event as long as an answer is missing. Its id keeps the ledger from counting it twice.
func (c *Client) deliver(usage Usage) {
	body, err := json.Marshal(usage)
	if err != nil {
		log.Printf("usage event %s: %v", usage.EventID, err)
		return
	}
	for failures := 0; ; failures++ {
		status, err := c.post(body)
		switch status {
		case http.StatusOK, http.StatusCreated:
			return
		case http.StatusBadRequest, http.StatusConflict:
			log.Printf("the ledger refused usage event %s with status %d", usage.EventID, status)
			return
		}
		if failures%100 == 0 {
			log.Printf("usage event %s waits for the ledger: status %d, error %v", usage.EventID, status, err)
		}
		time.Sleep(retryDelay)
	}
}

// post returns the status of the answer, 0 without one.
func (c *Client) post(body []byte) (int, error) {
	req, err := http.NewRequest(http.MethodPost, c.url+"/internal/v1/usage-events", bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.token)
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<16)) // An answer that was read leaves its connection open.
	return resp.StatusCode, nil
}
