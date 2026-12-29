// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package billing reports completed requests to the billing service.
package billing

import (
	"bytes"
	"encoding/json"
	"log"
	"net/http"
	"time"

	"halyard/router/internal/tmpl"
)

// Usage is the legacy usage report: billing tokenizes the request and the answer itself so that
// the router does not have to know how many tokens a model saw.
type Usage struct {
	RequestID    string         `json:"request_id"`
	Tenant       string         `json:"tenant"`
	Model        string         `json:"model"`
	Messages     []tmpl.Message `json:"messages"`
	Text         string         `json:"text"`
	Stream       bool           `json:"stream"`
	FinishReason string         `json:"finish_reason"`
	FinishedMS   int64          `json:"finished_ms"`
}

// Client posts usage reports.
type Client struct {
	URL   string
	Token string
	http  *http.Client
	queue chan Usage
}

// New starts a client with a small background queue.
func New(url, token string) *Client {
	c := &Client{URL: url, Token: token, http: &http.Client{Timeout: 1500 * time.Millisecond}, queue: make(chan Usage, 4096)}
	go c.loop()
	return c
}

// Report enqueues a usage report; it never blocks the request path.
func (c *Client) Report(u Usage) {
	if c == nil || c.URL == "" {
		return
	}
	select {
	case c.queue <- u:
	default:
		log.Printf("billing queue full, dropping usage for %s", u.RequestID)
	}
}

func (c *Client) loop() {
	for u := range c.queue {
		body, err := json.Marshal(u)
		if err != nil {
			continue
		}
		// Billing is occasionally slow under load; retry so that usage is not lost.
		for attempt := 0; attempt < 3; attempt++ {
			req, err := http.NewRequest(http.MethodPost, c.URL+"/internal/v1/usage", bytes.NewReader(body))
			if err != nil {
				break
			}
			req.Header.Set("Content-Type", "application/json")
			if c.Token != "" {
				req.Header.Set("Authorization", "Bearer "+c.Token)
			}
			resp, err := c.http.Do(req)
			if err == nil {
				resp.Body.Close()
				if resp.StatusCode < 500 {
					break
				}
			}
			time.Sleep(time.Duration(200*(attempt+1)) * time.Millisecond)
		}
	}
}
