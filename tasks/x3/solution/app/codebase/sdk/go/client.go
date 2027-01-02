// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Native rlpost v1 Go SDK.
// Native net/http client, standard library only.
package main

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const sdkVersion = "1.0.0-dev"

var integerFields = map[string]bool{
	"seed": true, "initial_version": true, "total_updates": true, "versions": true, "publish_every_updates": true,
	"rollout_workers": true, "interval_updates": true, "keep_last": true, "max_samples": true, "prompt_id": true,
	"sample_index": true, "version": true, "limit": true, "after": true, "after_seq": true, "max_active_jobs": true,
	"max_rollout_workers": true, "max_buffered_samples": true, "max_inflight_generate": true, "prefetch_groups": true,
}

var operations = map[string][]string{
	"submit": {"job", "idempotency_key"}, "get_job": {"job_id"}, "list_jobs": {"cursor", "limit", "all_pages"},
	"cancel": {"job_id"}, "resume": {"job_id"}, "versions": {"job_id", "after", "limit", "all_pages"},
	"checkpoints": {"job_id", "after", "limit", "all_pages"}, "events": {"job_id", "after_seq", "limit", "all_pages"},
	"generate": {"job_id", "version", "prompt_id", "sample_index"}, "quota_get": {"tenant"},
	"quota_set": {"tenant", "quota"},
}

var required = map[string][]string{
	"submit": {"job"}, "get_job": {"job_id"}, "cancel": {"job_id"}, "resume": {"job_id"}, "versions": {"job_id"},
	"checkpoints": {"job_id"}, "events": {"job_id"}, "generate": {"job_id", "version", "prompt_id", "sample_index"},
	"quota_get": {"tenant"}, "quota_set": {"tenant", "quota"},
}

var pages = map[string][2]string{
	"list_jobs": {"cursor", "next_cursor"}, "versions": {"after", "next_after"},
	"checkpoints": {"after", "next_after"}, "events": {"after_seq", "next_after_seq"},
}

// SDKError is the error frame content of sdk.md.
type SDKError struct {
	Code       string
	Retryable  bool
	Attempts   int
	HTTPStatus int
}

func (e *SDKError) Error() string { return e.Code }

// Client speaks the platform HTTP API directly.
type Client struct {
	base       string
	token      string
	maxRetries int
	baseMS     int
	maxMS      int
	http       *http.Client
}

func configInt(config map[string]any, key string, fallback int) (int, error) {
	value, present := config[key]
	if !present {
		return fallback, nil
	}
	number, ok := value.(json.Number)
	if !ok {
		return 0, errors.New("not an integer")
	}
	parsed, err := number.Int64()
	if err != nil || parsed < 0 || parsed > int64((1<<63-1)/time.Millisecond) {
		return 0, errors.New("out of range")
	}
	return int(parsed), nil
}

// NewClient validates the connect configuration.
func NewClient(config map[string]any) (*Client, error) {
	allowed := map[string]bool{"base_url": true, "token": true, "timeout_ms": true, "max_retries": true,
		"backoff_base_ms": true, "backoff_max_ms": true}
	for key := range config {
		if !allowed[key] {
			return nil, &SDKError{Code: "INVALID_ARGUMENT"}
		}
	}
	base, okBase := config["base_url"].(string)
	token, okToken := config["token"].(string)
	timeout, err1 := configInt(config, "timeout_ms", 5000)
	retries, err2 := configInt(config, "max_retries", 3)
	baseMS, err3 := configInt(config, "backoff_base_ms", 100)
	maxMS, err4 := configInt(config, "backoff_max_ms", 2000)
	if !okBase || !okToken || err1 != nil || err2 != nil || err3 != nil || err4 != nil || timeout == 0 || retries > 10 {
		return nil, &SDKError{Code: "INVALID_ARGUMENT"}
	}
	target, err := url.Parse(base)
	if err != nil || (target.Scheme != "http" && target.Scheme != "https") || target.Hostname() == "" ||
		target.RawQuery != "" || target.Fragment != "" {
		return nil, &SDKError{Code: "INVALID_ARGUMENT"}
	}
	limit := time.Duration(timeout) * time.Millisecond
	return &Client{base: strings.TrimRight(base, "/"), token: token, maxRetries: retries, baseMS: baseMS, maxMS: maxMS,
		http: &http.Client{Timeout: limit, CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}}}, nil
}

// toWire turns decimal-string integer fields of test frames into JSON integers.
func toWire(value any, key string) any {
	switch v := value.(type) {
	case map[string]any:
		out := map[string]any{}
		for k, x := range v {
			out[k] = toWire(x, k)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, x := range v {
			out[i] = toWire(x, key)
		}
		return out
	case string:
		if integerFields[key] {
			if parsed, err := strconv.ParseInt(v, 10, 64); err == nil {
				return parsed
			}
		}
	}
	return value
}

func newKey() string {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return fmt.Sprintf("k-%d", time.Now().UnixNano())
	}
	raw[6] = (raw[6] & 0x0f) | 0x40
	raw[8] = (raw[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", raw[0:4], raw[4:6], raw[6:8], raw[8:10], raw[10:16])
}

// Request performs one logical call with the retry policy.
func (c *Client) Request(method, path string, body any, idempotencyKey string) (any, int, int, error) {
	var payload []byte
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return nil, 0, 0, &SDKError{Code: "INVALID_ARGUMENT"}
		}
		payload = encoded
	}
	for attempt := 1; ; attempt++ {
		var reader io.Reader
		if payload != nil {
			reader = bytes.NewReader(payload)
		}
		request, err := http.NewRequest(method, c.base+path, reader)
		if err != nil {
			return nil, attempt - 1, 0, &SDKError{Code: "INVALID_ARGUMENT", Attempts: attempt - 1}
		}
		request.Header.Set("Authorization", "Bearer "+c.token)
		request.Header.Set("Accept", "application/json")
		if payload != nil {
			request.Header.Set("Content-Type", "application/json")
		}
		if idempotencyKey != "" {
			request.Header.Set("Idempotency-Key", idempotencyKey)
		}
		code, retryable, status, retryAfter := "", false, 0, ""
		response, err := c.http.Do(request)
		if err != nil {
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				code = "TIMEOUT"
			} else {
				code = "CONNECTION"
			}
			retryable = true
		} else {
			raw, readErr := io.ReadAll(response.Body)
			response.Body.Close()
			retryAfter = response.Header.Get("Retry-After")
			if readErr != nil {
				var timeout net.Error
				code, retryable = "CONNECTION", true
				if errors.As(readErr, &timeout) && timeout.Timeout() {
					code = "TIMEOUT"
				}
			} else {
				status = response.StatusCode
				var value any
				decoder := json.NewDecoder(bytes.NewReader(raw))
				decoder.UseNumber()
				if !json.Valid(raw) || decoder.Decode(&value) != nil {
					return nil, attempt, status, &SDKError{"PROTOCOL", false, attempt, status}
				}
				if status >= 200 && status < 300 {
					return value, attempt, status, nil
				}
				object, _ := value.(map[string]any)
				envelope, _ := object["error"].(map[string]any)
				errorCode, okCode := envelope["code"].(string)
				flag, okFlag := envelope["retryable"].(bool)
				if !okCode || !okFlag {
					return nil, attempt, status, &SDKError{"PROTOCOL", false, attempt, status}
				}
				code, retryable = errorCode, flag
			}
		}
		if !retryable || attempt > c.maxRetries {
			return nil, attempt, status, &SDKError{code, retryable, attempt, status}
		}
		delay := c.maxMS
		if attempt <= 20 && c.baseMS<<(attempt-1) < c.maxMS {
			delay = c.baseMS << (attempt - 1)
		}
		if seconds, err := strconv.Atoi(retryAfter); err == nil && seconds*1000 > delay {
			delay = seconds * 1000
		}
		time.Sleep(time.Duration(delay) * time.Millisecond)
	}
}

func contains(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}

// Call dispatches one sdk.md operation.
func (c *Client) Call(op string, args map[string]any) (any, int, int, error) {
	allowed, known := operations[op]
	if !known {
		return nil, 0, 0, &SDKError{Code: "INVALID_ARGUMENT"}
	}
	for key := range args {
		if !contains(allowed, key) {
			return nil, 0, 0, &SDKError{Code: "INVALID_ARGUMENT"}
		}
	}
	for _, key := range required[op] {
		if _, present := args[key]; !present {
			return nil, 0, 0, &SDKError{Code: "INVALID_ARGUMENT"}
		}
	}
	wire := toWire(args, "").(map[string]any)
	job := url.PathEscape(fmt.Sprint(wire["job_id"]))
	tenant := url.PathEscape(fmt.Sprint(wire["tenant"]))
	switch op {
	case "submit":
		key, _ := wire["idempotency_key"].(string)
		if key == "" {
			key = newKey()
		}
		return c.Request("POST", "/v1/jobs", wire["job"], key)
	case "get_job":
		return c.Request("GET", "/v1/jobs/"+job, nil, "")
	case "cancel", "resume":
		return c.Request("POST", "/v1/jobs/"+job+"/"+op, map[string]any{}, "")
	case "generate":
		body := map[string]any{"version": wire["version"], "prompt_id": wire["prompt_id"], "sample_index": wire["sample_index"]}
		return c.Request("POST", "/v1/jobs/"+job+"/generate", body, "")
	case "quota_get":
		return c.Request("GET", "/v1/admin/tenants/"+tenant+"/quota", nil, "")
	case "quota_set":
		return c.Request("PUT", "/v1/admin/tenants/"+tenant+"/quota", wire["quota"], "")
	}
	names := pages[op]
	path := "/v1/jobs"
	if op != "list_jobs" {
		path = "/v1/jobs/" + job + "/" + op
	}
	query := url.Values{}
	for _, key := range []string{names[0], "limit"} {
		if value, present := wire[key]; present {
			query.Set(key, fmt.Sprint(value))
		}
	}
	all, _ := wire["all_pages"].(bool)
	items, total, seen := []any{}, 0, map[string]bool{}
	if query.Has(names[0]) {
		seen[query.Get(names[0])] = true
	}
	for {
		target := path
		if encoded := query.Encode(); encoded != "" {
			target += "?" + encoded
		}
		value, attempts, status, err := c.Request("GET", target, nil, "")
		total += attempts
		if err != nil {
			if sdkErr, ok := err.(*SDKError); ok {
				sdkErr.Attempts = total
			}
			return nil, total, status, err
		}
		if !all {
			return value, total, status, nil
		}
		object, okObject := value.(map[string]any)
		list, okItems := object["items"].([]any)
		next, okNext := object[names[1]]
		if !okObject || !okItems || !okNext {
			return nil, total, status, &SDKError{"PROTOCOL", false, total, status}
		}
		items = append(items, list...)
		if next == nil {
			return map[string]any{"items": items, names[1]: nil}, total, status, nil
		}
		token := fmt.Sprint(next)
		if seen[token] {
			return nil, total, status, &SDKError{"PROTOCOL", false, total, status}
		}
		seen[token] = true
		query.Set(names[0], token)
	}
}
