// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

type object = map[string]any

type client struct {
	config  object
	session any
	jitter  uint32
	http    *http.Client
}

func number(args object, key string, fallback float64) float64 {
	if n, ok := args[key].(float64); ok {
		return n
	}
	return fallback
}

func str(args object, key string) string {
	s, _ := args[key].(string)
	return s
}

func newClient(config object) *client {
	var random [4]byte
	_, _ = rand.Read(random[:])
	jitter := uint32(number(config, "jitter_seed", float64(binary.BigEndian.Uint32(random[:]))))
	if jitter == 0 {
		jitter = 1
	}
	return &client{config: config, jitter: jitter, http: &http.Client{
		// Avoid replaying reset requests inside net/http. The SDK owns all attempts.
		Transport:     &http.Transport{DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

func uuid() string {
	var id [16]byte
	_, _ = rand.Read(id[:])
	id[6] = 0x40 | id[6]&0xf
	id[8] = 0x80 | id[8]&0x3f
	return fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:])
}

func success(value object, attempts int) object {
	return object{"result": "ok", "value": value, "attempts": attempts}
}

func failure(kind string, attempts int, code string, retryable bool) object {
	return object{"result": "error", "kind": kind, "attempts": attempts, "code": code, "retryable": retryable}
}

func (c *client) wait(attempt int, after int) time.Duration {
	c.jitter ^= c.jitter << 13
	c.jitter ^= c.jitter >> 17
	c.jitter ^= c.jitter << 5
	ceiling := math.Min(number(c.config, "backoff_max_ms", 2000),
		math.Ldexp(number(c.config, "backoff_base_ms", 100), attempt-1))
	delay := max(after, int(float64(c.jitter)*ceiling/(1<<32)))
	return time.Duration(delay) * time.Millisecond
}

func parseEvents(scanner *bufio.Scanner) (object, bool) {
	scanner.Buffer(make([]byte, 4096), maxFrame)
	tokens := make([]string, 0)
	var meta, done object
	var event string
	var lines []string
	for scanner.Scan() {
		line := scanner.Text()
		switch {
		case strings.HasPrefix(line, "event:"):
			event = strings.TrimSpace(line[6:])
		case strings.HasPrefix(line, "data:"):
			lines = append(lines, strings.TrimPrefix(line[5:], " "))
		case line == "" && len(lines) > 0:
			var data object
			if json.Unmarshal([]byte(strings.Join(lines, "\n")), &data) != nil {
				return nil, false
			}
			switch {
			case event == "meta" && meta == nil:
				meta = data
			case event == "token" && meta != nil && done == nil && data["index"] == float64(len(tokens)):
				token, ok := data["text"].(string)
				if !ok {
					return nil, false
				}
				tokens = append(tokens, token)
			case event == "done" && meta != nil && done == nil:
				done = data
			default:
				return nil, false
			}
			event, lines = "", nil
		}
	}
	if done == nil || scanner.Err() != nil {
		return nil, false
	}
	value := object{"answer": strings.Join(tokens, ""), "token_events": tokens, "citations": meta["citations"],
		"template_version": meta["template_version"], "finish_reason": done["finish_reason"], "usage": done["usage"]}
	if view, ok := meta["view"]; ok {
		value["view"] = view
	}
	return value, true
}

func (c *client) operate(op string, args object) object {
	switch op {
	case "session_set":
		c.session = args["token"]
		return success(object{"token": c.session}, 0)
	case "session_clear":
		c.session = nil
		return success(object{"token": nil}, 0)
	case "session_get":
		return success(object{"token": c.session}, 0)
	case "compare_versions":
		a, okA := new(big.Int).SetString(str(args, "a"), 10)
		b, okB := new(big.Int).SetString(str(args, "b"), 10)
		if !okA || !okB {
			return failure("protocol", 0, "", false)
		}
		return success(object{"order": a.Cmp(b)}, 0)
	case "citation_text":
		text := str(args, "text")
		start, end := number(args, "start", -1), number(args, "end", -1)
		if start < 0 || start > end || end > float64(len(text)) || math.Trunc(start) != start || math.Trunc(end) != end ||
			!utf8.ValidString(text[:int(start)]) || !utf8.ValidString(text[int(start):int(end)]) {
			return failure("invalid_offsets", 0, "", false)
		}
		return success(object{"text": text[int(start):int(end)]}, 0)
	}

	deadline := time.Now().Add(time.Duration(number(c.config, "timeout_ms", 10000)) * time.Millisecond)
	header := http.Header{}
	header.Set("Authorization", "Bearer "+str(c.config, "api_key"))
	rid := str(args, "request_id")
	if rid == "" {
		rid = uuid()
	}
	header.Set("X-Quarry-Request-Id", rid)
	header.Set("X-Quarry-Deadline-Ms", strconv.FormatInt(deadline.UnixMilli(), 10))
	if c.config["session"] != false && c.session != nil {
		header.Set("X-Quarry-Session", fmt.Sprint(c.session))
	}
	if op == "ingest" || op == "delete" || op == "retrieve" || op == "answer" {
		key := str(args, "idempotency_key")
		if key == "" {
			key = uuid()
		}
		header.Set("Idempotency-Key", key)
	}
	method := "GET"
	path := "/v1/collections/" + url.PathEscape(str(args, "collection")) + "/documents/" + url.PathEscape(str(args, "doc_id"))
	var body object
	streaming := op == "answer" && args["stream"] == true
	switch op {
	case "ingest":
		method = "PUT"
		body = object{"text": args["text"]}
		if args["labels"] != nil {
			body["labels"] = args["labels"]
		}
	case "get":
	case "delete":
		method = "DELETE"
	case "usage":
		path = fmt.Sprintf("/v1/usage?from=%.0f&to=%.0f", number(args, "from", 0), number(args, "to", 0))
	case "retrieve", "answer":
		method, path = "POST", "/v1/"+op
		body = object{}
		for key, value := range args {
			if key != "idempotency_key" && key != "request_id" {
				body[key] = value
			}
		}
		if op == "answer" {
			body["stream"] = streaming
		}
	default:
		return failure("protocol", 0, "", false)
	}

	var raw []byte
	if body != nil {
		raw, _ = json.Marshal(body)
		header.Set("Content-Type", "application/json")
	}
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	for attempt := 1; ; attempt++ {
		if ctx.Err() != nil {
			return failure("timeout", attempt-1, "", false)
		}
		req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(str(c.config, "base_url"), "/")+path, bytes.NewReader(raw))
		if err != nil {
			return failure("protocol", attempt-1, "", false)
		}
		req.Header = header
		res, err := c.http.Do(req)
		if ctx.Err() != nil && err != nil {
			return failure("timeout", attempt, "", false)
		}
		reply, retry, after := failure("connection", attempt, "", false), true, 0
		if err == nil {
			reply, retry, after = c.handle(res, op, streaming, attempt)
		}
		if !retry || attempt > int(number(c.config, "max_retries", 2)) {
			return reply
		}
		delay := c.wait(attempt, after)
		if !time.Now().Add(delay).Before(deadline) {
			return reply
		}
		time.Sleep(delay)
	}
}

func (c *client) handle(res *http.Response, op string, streaming bool, attempt int) (object, bool, int) {
	defer res.Body.Close()
	if res.StatusCode >= 200 && res.StatusCode < 300 {
		if token := res.Header.Get("X-Quarry-Session"); c.config["session"] != false && token != "" {
			c.session = token
		}
		if streaming {
			if value, ok := parseEvents(bufio.NewScanner(res.Body)); ok {
				return success(value, attempt), false, 0
			}
			return failure("stream_error", attempt, "", false), false, 0
		}
		var value object
		if err := json.NewDecoder(res.Body).Decode(&value); err != nil || value == nil {
			if res.Request.Context().Err() != nil {
				return failure("timeout", attempt, "", false), false, 0
			}
			return failure("protocol", attempt, "", false), false, 0
		}
		if op == "answer" {
			value["token_events"] = nil
		}
		return success(value, attempt), false, 0
	}

	var envelope struct{ Error object }
	_ = json.NewDecoder(res.Body).Decode(&envelope)
	if res.Request.Context().Err() != nil {
		return failure("timeout", attempt, "", false), false, 0
	}
	code := str(envelope.Error, "code")
	definiteRetry := envelope.Error["definite"] == true && envelope.Error["retryable"] == true
	retry := definiteRetry || envelope.Error == nil && (res.StatusCode == 502 || res.StatusCode == 503)
	kind := "protocol"
	if envelope.Error != nil || retry {
		kinds := map[int]string{400: "invalid_request", 401: "authentication", 403: "permission", 404: "not_found",
			409: "conflict", 413: "payload_too_large", 429: "rate_limited", 500: "internal",
			502: "unavailable", 503: "unavailable", 504: "timeout"}
		if mapped := kinds[res.StatusCode]; mapped != "" {
			kind = mapped
		}
		if res.StatusCode == 400 && code == "INVALID_SESSION" {
			kind = "invalid_session"
		}
		if res.StatusCode == 409 && code == "QUOTA_EXCEEDED" {
			kind = "quota_exceeded"
		}
	}
	after, _ := strconv.Atoi(res.Header.Get("Retry-After-Ms"))
	return failure(kind, attempt, code, definiteRetry), retry, after
}
