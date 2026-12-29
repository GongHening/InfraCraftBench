// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package quarry is a thin raw HTTP client for the Quarry public API (task/interfaces/api.md).
//
// Every call sends exactly one HTTP request: no retries, no session tokens, no generated
// idempotency keys. 64-bit values (versions, scores, usage units) stay decimal strings. The SDK of
// task/interfaces/sdk.md is built on top of this package. Standard library only.
package quarry

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Response is one HTTP response with its complete body.
type Response struct {
	Status int
	Header http.Header
	Body   []byte
}

// OK reports a 2xx status.
func (r *Response) OK() bool { return r.Status >= 200 && r.Status < 300 }

// ErrorBody is the error object of every error response.
type ErrorBody struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Definite  bool   `json:"definite"`
	Retryable bool   `json:"retryable"`
	TraceID   string `json:"trace_id,omitempty"`
}

// ErrorObject returns the error object of an error response, if the body has one.
func (r *Response) ErrorObject() (*ErrorBody, bool) {
	if r.OK() {
		return nil, false
	}
	var envelope struct {
		Error *ErrorBody `json:"error"`
	}
	if err := json.Unmarshal(r.Body, &envelope); err != nil || envelope.Error == nil {
		return nil, false
	}
	return envelope.Error, true
}

// TransportError means no complete response head was received.
type TransportError struct{ Err error }

func (e *TransportError) Error() string { return "quarry transport: " + e.Err.Error() }

// Unwrap returns the underlying network error.
func (e *TransportError) Unwrap() error { return e.Err }

// Chunk is one entry of a document's chunk list.
type Chunk struct {
	ChunkID string `json:"chunk_id"`
	Ordinal int    `json:"ordinal"`
	Start   int    `json:"start"`
	End     int    `json:"end"`
}

// Document is the body of GET .../documents/{doc_id}.
type Document struct {
	Collection string            `json:"collection"`
	DocID      string            `json:"doc_id"`
	Version    string            `json:"version"`
	Text       string            `json:"text"`
	Labels     map[string]string `json:"labels"`
	Bytes      int               `json:"bytes"`
	Chunks     []Chunk           `json:"chunks"`
}

// Result is one retrieval result.
type Result struct {
	Rank       int    `json:"rank"`
	Collection string `json:"collection"`
	DocID      string `json:"doc_id"`
	DocVersion string `json:"doc_version"`
	ChunkID    string `json:"chunk_id"`
	Ordinal    int    `json:"ordinal"`
	Start      int    `json:"start"`
	End        int    `json:"end"`
	Score      string `json:"score"`
	Text       string `json:"text,omitempty"`
}

// Retrieval is the body of POST /v1/retrieve.
type Retrieval struct {
	EmbeddingModel  string   `json:"embedding_model"`
	IndexGeneration string   `json:"index_generation"`
	Partial         bool     `json:"partial"`
	MissingShards   []int    `json:"missing_shards"`
	Results         []Result `json:"results"`
}

// Filter is the retrieval filter; Labels values are a string or a []string.
type Filter struct {
	Collections []string       `json:"collections,omitempty"`
	Labels      map[string]any `json:"labels,omitempty"`
	DocIDPrefix string         `json:"doc_id_prefix,omitempty"`
}

// Client talks to one gateway.
type Client struct {
	BaseURL string
	Token   string
	HTTP    *http.Client
}

// New returns a client for http://host:port with a per-request timeout.
func New(baseURL, token string, timeout time.Duration) (*Client, error) {
	if !strings.HasPrefix(baseURL, "http://") {
		return nil, errors.New("quarry: base URL must be http://host:port")
	}
	return &Client{BaseURL: strings.TrimRight(baseURL, "/"), Token: token, HTTP: &http.Client{Timeout: timeout}}, nil
}

func (c *Client) newRequest(method, path string, body any, header map[string]string) (*http.Request, error) {
	var reader io.Reader
	if body != nil {
		raw, ok := body.([]byte)
		if !ok {
			encoded, err := json.Marshal(body)
			if err != nil {
				return nil, err
			}
			raw = encoded
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, c.BaseURL+path, reader)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "quarry-raw-go/0.1")
	req.Header.Set("Accept", "application/json")
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for name, value := range header {
		req.Header.Set(name, value)
	}
	return req, nil
}

// Do sends one request. body is nil, a []byte or a value for json.Marshal.
func (c *Client) Do(method, path string, body any, header map[string]string) (*Response, error) {
	req, err := c.newRequest(method, path, body, header)
	if err != nil {
		return nil, err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, &TransportError{Err: err}
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, &TransportError{Err: err}
	}
	return &Response{Status: resp.StatusCode, Header: resp.Header, Body: data}, nil
}

// Stream sends one request and calls onEvent for each server-sent event of a 200
// text/event-stream response. Other responses are returned with their body.
func (c *Client) Stream(method, path string, body any, header map[string]string,
	onEvent func(event string, data json.RawMessage) error) (*Response, error) {
	req, err := c.newRequest(method, path, body, header)
	if err != nil {
		return nil, err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, &TransportError{Err: err}
	}
	defer resp.Body.Close()
	head := &Response{Status: resp.StatusCode, Header: resp.Header}
	if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			return nil, &TransportError{Err: err}
		}
		head.Body = data
		return head, nil
	}
	reader := bufio.NewReader(resp.Body)
	event := "message"
	var data []string
	for {
		line, err := reader.ReadString('\n')
		if len(line) > 0 {
			line = strings.TrimRight(line, "\r\n")
			switch {
			case line == "":
				if len(data) > 0 {
					if cbErr := onEvent(event, json.RawMessage(strings.Join(data, "\n"))); cbErr != nil {
						return head, cbErr
					}
				}
				event, data = "message", nil
			case strings.HasPrefix(line, "event:"):
				event = strings.TrimSpace(line[len("event:"):])
			case strings.HasPrefix(line, "data:"):
				data = append(data, strings.TrimPrefix(line[len("data:"):], " "))
			}
		}
		if err == io.EOF {
			return head, nil
		}
		if err != nil {
			return head, err
		}
	}
}

func documentPath(collection, docID string) string {
	return "/v1/collections/" + url.PathEscape(collection) + "/documents/" + url.PathEscape(docID)
}

// PutDocument ingests or overwrites a document.
func (c *Client) PutDocument(collection, docID, text string, labels map[string]string, header map[string]string) (*Response, error) {
	body := map[string]any{"text": text}
	if len(labels) > 0 {
		body["labels"] = labels
	}
	return c.Do(http.MethodPut, documentPath(collection, docID), body, header)
}

// DeleteDocument removes the latest version of a document.
func (c *Client) DeleteDocument(collection, docID string, header map[string]string) (*Response, error) {
	return c.Do(http.MethodDelete, documentPath(collection, docID), nil, header)
}

// GetDocument reads the latest live version.
func (c *Client) GetDocument(collection, docID string, header map[string]string) (*Response, error) {
	return c.Do(http.MethodGet, documentPath(collection, docID), nil, header)
}

// GetChunk reads one chunk, optionally with its vector.
func (c *Client) GetChunk(collection, chunkID string, includeVector bool, header map[string]string) (*Response, error) {
	path := "/v1/collections/" + url.PathEscape(collection) + "/chunks/" + url.PathEscape(chunkID)
	if includeVector {
		path += "?include=vector"
	}
	return c.Do(http.MethodGet, path, nil, header)
}

// Retrieve runs a retrieval; k <= 0 means the configured default.
func (c *Client) Retrieve(query string, k int, filter *Filter, header map[string]string) (*Response, error) {
	body := map[string]any{"query": query}
	if k > 0 {
		body["k"] = k
	}
	if filter != nil {
		body["filter"] = filter
	}
	return c.Do(http.MethodPost, "/v1/retrieve", body, header)
}

// Answer runs a non-streaming answer with the given body fields.
func (c *Client) Answer(body map[string]any, header map[string]string) (*Response, error) {
	request := map[string]any{}
	for name, value := range body {
		request[name] = value
	}
	request["stream"] = false
	return c.Do(http.MethodPost, "/v1/answer", request, header)
}

// AnswerStream runs a streaming answer and delivers its events to onEvent.
func (c *Client) AnswerStream(body map[string]any, header map[string]string,
	onEvent func(event string, data json.RawMessage) error) (*Response, error) {
	request := map[string]any{}
	for name, value := range body {
		request[name] = value
	}
	request["stream"] = true
	return c.Stream(http.MethodPost, "/v1/answer", request, header, onEvent)
}

// Usage reads the caller's usage for [from, to) in Unix seconds.
func (c *Client) Usage(from, to int64, header map[string]string) (*Response, error) {
	return c.Do(http.MethodGet, fmt.Sprintf("/v1/usage?from=%d&to=%d", from, to), nil, header)
}

// Decode unmarshals a response body.
func Decode(r *Response, v any) error {
	return json.Unmarshal(r.Body, v)
}
