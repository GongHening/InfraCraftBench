// Package billing sends the device-observed outcome of each attempt to the durable usage ledger.
package billing

import (
	"bytes"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"time"
)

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
type Client struct {
	URL, Token string
	http       *http.Client
	queue      chan Usage
}

func New(url, token string) *Client {
	c := &Client{url, token, &http.Client{Timeout: 2 * time.Second}, make(chan Usage, 4096)}
	go c.loop()
	return c
}
func (c *Client) Report(u Usage) {
	if c != nil && c.URL != "" {
		c.queue <- u
	}
}
func (c *Client) loop() {
	for u := range c.queue {
		body, err := json.Marshal(u)
		if err != nil {
			log.Print(err)
			continue
		}
		for {
			req, err := http.NewRequest(http.MethodPost, c.URL+"/internal/v1/usage-events", bytes.NewReader(body))
			if err != nil {
				log.Print(err)
				break
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+c.Token)
			resp, err := c.http.Do(req)
			if err == nil {
				io.Copy(io.Discard, io.LimitReader(resp.Body, 65536))
				resp.Body.Close()
				if resp.StatusCode == 200 || resp.StatusCode == 201 {
					break
				}
				if resp.StatusCode >= 400 && resp.StatusCode < 500 {
					log.Printf("billing rejected event %s (%d)", u.EventID, resp.StatusCode)
					break
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
}
