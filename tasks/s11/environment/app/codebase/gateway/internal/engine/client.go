// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package engine is the gateway's client of the engines' internal API (docs/architecture.md).
package engine

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"
)

// Message is one chat message as the engine receives it.
type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// Request is the body of POST /v1/engine/generate. Every sampling field is sent explicitly.
type Request struct {
	RequestID   string    `json:"request_id"`
	Model       string    `json:"model"`
	Messages    []Message `json:"messages"`
	MaxTokens   int       `json:"max_tokens"`
	Temperature float64   `json:"temperature"`
	TopP        float64   `json:"top_p"`
	Seed        *string   `json:"seed"`
	Stop        []string  `json:"stop,omitempty"`
}

// Event is one NDJSON line of an engine stream.
type Event struct {
	Kind             string          `json:"kind"`
	RequestID        string          `json:"request_id,omitempty"`
	Index            int             `json:"index"`
	TokenID          uint32          `json:"token_id"`
	Text             string          `json:"text"`
	FinishReason     string          `json:"finish_reason"`
	PromptTokens     int             `json:"prompt_tokens"`
	CompletionTokens int             `json:"completion_tokens"`
	Code             string          `json:"code"`
	Definite         bool            `json:"definite"`
	Message          string          `json:"message"`
	Release          string          `json:"release"`
	Node             string          `json:"node"`
	Handoff          json.RawMessage `json:"handoff,omitempty"`
}

// DispatchError describes a request that did not produce an engine stream.
type DispatchError struct {
	Status   int
	Code     string
	Definite bool
	Timeout  bool
	Connect  bool
	Err      error
}

func (e *DispatchError) Error() string {
	switch {
	case e.Timeout:
		return "engine did not start the request in time"
	case e.Connect:
		return "engine unreachable: " + e.Err.Error()
	default:
		return fmt.Sprintf("engine answered %d %s", e.Status, e.Code)
	}
}

// Retryable reports whether another replica may be tried.
func (e *DispatchError) Retryable() bool {
	return e.Definite || e.Timeout || e.Connect || e.Status == http.StatusServiceUnavailable
}

// Client talks to engines. It is safe for concurrent use.
type Client struct {
	http *http.Client
}

// NewClient returns a client without overall timeouts: streams last as long as generation.
func NewClient() *Client {
	transport := &http.Transport{
		DialContext:         (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConnsPerHost: 64,
		IdleConnTimeout:     30 * time.Second,
		DisableCompression:  true,
	}
	return &Client{http: &http.Client{Transport: transport}}
}

// Stream is an engine event stream whose first event has been read.
type Stream struct {
	First  Event
	resp   *http.Response
	reader *bufio.Reader
	cancel context.CancelFunc
}

// Next returns the next event; io.EOF when the engine closed the stream.
func (s *Stream) Next() (Event, error) {
	line, err := s.reader.ReadBytes('\n')
	if len(bytes.TrimSpace(line)) == 0 {
		if err == nil {
			return s.Next()
		}
		return Event{}, err
	}
	var ev Event
	if jerr := json.Unmarshal(line, &ev); jerr != nil {
		return Event{}, fmt.Errorf("malformed engine event: %w", jerr)
	}
	return ev, nil
}

// Close abandons the stream; the engine notices when it writes next.
func (s *Stream) Close() {
	s.cancel()
	_ = s.resp.Body.Close()
}

// Dispatch sends a request and waits until the engine has started it (its first event) or the
// first-event timeout expires.
func (c *Client) Dispatch(ctx context.Context, address string, req Request, firstEvent time.Duration) (*Stream, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+address+"/v1/engine/generate", bytes.NewReader(body))
	if err != nil {
		cancel()
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("X-Fennel-Request-Id", req.RequestID)

	type result struct {
		stream *Stream
		err    error
	}
	done := make(chan result, 1)
	go func() {
		resp, err := c.http.Do(httpReq)
		if err != nil {
			done <- result{err: &DispatchError{Connect: true, Err: err}}
			return
		}
		if resp.StatusCode != http.StatusOK {
			defer resp.Body.Close()
			raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
			var payload struct {
				Error struct {
					Code     string `json:"code"`
					Definite bool   `json:"definite"`
				} `json:"error"`
			}
			_ = json.Unmarshal(raw, &payload)
			done <- result{err: &DispatchError{Status: resp.StatusCode, Code: payload.Error.Code, Definite: payload.Error.Definite}}
			return
		}
		reader := bufio.NewReaderSize(resp.Body, 64<<10)
		s := &Stream{resp: resp, reader: reader, cancel: cancel}
		first, err := s.Next()
		if err != nil {
			_ = resp.Body.Close()
			done <- result{err: &DispatchError{Connect: true, Err: err}}
			return
		}
		s.First = first
		done <- result{stream: s}
	}()

	timer := time.NewTimer(firstEvent)
	defer timer.Stop()
	select {
	case r := <-done:
		if r.err != nil {
			cancel()
			return nil, r.err
		}
		return r.stream, nil
	case <-timer.C:
		cancel()
		return nil, &DispatchError{Timeout: true, Err: errors.New("first event timeout")}
	case <-ctx.Done():
		cancel()
		return nil, &DispatchError{Connect: true, Err: ctx.Err()}
	}
}

// Cancel asks an engine to stop a request. Best effort.
func (c *Client) Cancel(address, requestID string) error {
	body := strings.NewReader(`{"request_id":` + quote(requestID) + `}`)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+address+"/v1/engine/cancel", body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	return nil
}

// Flush asks an engine to drop its prefix cache.
func (c *Client) Flush(address string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+address+"/v1/engine/flush", nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("flush %s: status %d", address, resp.StatusCode)
	}
	return nil
}

func quote(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

// DecodeLoose decodes any engine line into a generic map (used for logging unknown events).
func DecodeLoose(line []byte) (map[string]any, error) {
	var m map[string]any
	err := json.Unmarshal(line, &m)
	return m, err
}
