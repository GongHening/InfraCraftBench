// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"syscall"
	"testing"
)

type engines func(attempt int) (*http.Response, error)

// roundTripper counts the dispatches of one request.
type roundTripper struct {
	engines  engines
	attempts int
}

func (rt *roundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	req.Body.Close()
	rt.attempts++
	return rt.engines(rt.attempts)
}

func reached(status int, body string) (*http.Response, error) {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
}

func refused() (*http.Response, error) {
	return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
}

func testGateway(t *testing.T, answers engines) (*Gateway, *roundTripper) {
	t.Helper()
	var calls int64
	gateway, err := NewGateway(Config{
		ControlURL: fakeControl(t, &calls).URL, InternalToken: "internal", MaxBodyBytes: 4096, DataDir: t.TempDir(),
		Engines: []EngineAddr{{Node: "d1", URL: "http://d1"}, {Node: "d2", URL: "http://d2"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	transport := &roundTripper{engines: answers}
	gateway.engineClient.Transport = transport
	return gateway, transport
}

func chat(gateway *Gateway, key, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	reply := httptest.NewRecorder()
	gateway.handleChat(reply, req)
	return reply
}

const (
	hello   = `{"messages":[{"role":"user","content":"hello"}]}`
	started = `{"kind":"start","prompt_tokens":33,"cached_blocks":1,"shared_cached_blocks":0,"block_tokens":16}
{"kind":"token","index":0,"token_id":5,"text":"Hi"}
`
	finished = started + `{"kind":"done","prompt_tokens":33,"completion_tokens":1,"finish_reason":"length"}
`
)

func TestRequestRunsAtMostOnce(t *testing.T) {
	const rejection = `{"error":{"code":"overloaded","message":"queue full","definite":true}}`
	for name, test := range map[string]struct {
		engines  engines
		attempts int
		status   int
		definite string
	}{
		"rejected by the engine": {
			func(int) (*http.Response, error) { return reached(503, rejection) }, 1, 503, "true"},
		"no connection to the first engine": {
			func(attempt int) (*http.Response, error) {
				if attempt == 1 {
					return refused()
				}
				return reached(200, finished)
			}, 2, 200, ""},
		"no connection to any engine": {
			func(int) (*http.Response, error) { return refused() }, 2, 503, "true"},
		"connection lost after the request was sent": {
			func(int) (*http.Response, error) { return nil, io.ErrUnexpectedEOF }, 1, 500, ""},
		"refusal by something between gateway and engine": {
			func(int) (*http.Response, error) { return reached(503, "busy") }, 1, 500, ""},
		"answer without its end": {
			func(int) (*http.Response, error) { return reached(200, started) }, 1, 500, ""},
	} {
		t.Run(name, func(t *testing.T) {
			gateway, transport := testGateway(t, test.engines)
			reply := chat(gateway, "lf-test-key", hello)
			if reply.Code != test.status || reply.Header().Get("X-LF-Definite") != test.definite ||
				transport.attempts != test.attempts {
				t.Fatalf("status %d, headers %v, %d attempts", reply.Code, reply.Header(), transport.attempts)
			}
			if (reply.Header().Get("Retry-After") != "") != (test.status == 503) {
				t.Fatalf("Retry-After %q", reply.Header().Get("Retry-After"))
			}
			if charged := gateway.outbox.Pending(); (charged == 1) != (test.status == 200) {
				t.Fatalf("%d usage events", charged)
			}
		})
	}
}

func TestStreamEndsWithDoneOnlyWhenItIsCharged(t *testing.T) {
	for body, complete := range map[string]bool{started: false, finished: true} {
		gateway, _ := testGateway(t, func(int) (*http.Response, error) { return reached(200, body) })
		reply := chat(gateway, "lf-test-key", strings.TrimSuffix(hello, "}")+`,"stream":true}`)
		text := reply.Body.String()
		if strings.HasSuffix(text, "data: [DONE]\n\n") != complete || strings.Contains(text, `"error"`) == complete {
			t.Fatalf("stream %s", text)
		}
		if charged := gateway.outbox.Pending(); (charged == 1) != complete {
			t.Fatalf("%d usage events", charged)
		}
	}
}

func TestEveryCompletionHasItsOwnUsageEvent(t *testing.T) {
	gateway, _ := testGateway(t, func(int) (*http.Response, error) { return reached(200, finished) })
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(hello))
		req.Header.Set("Authorization", "Bearer lf-test-key")
		req.Header.Set("X-LF-Request-Id", "chosen-twice")
		gateway.handleChat(httptest.NewRecorder(), req)
	}
	names := map[string]bool{}
	for _, name := range gateway.outbox.pending {
		data, err := os.ReadFile(gateway.outbox.path(name))
		var event UsageEvent
		if err != nil || json.Unmarshal(data, &event) != nil {
			t.Fatalf("event %s: %v", data, err)
		}
		if event.EventID != name || event.RequestID != "chosen-twice" || event.TenantID != 9007199254740993 ||
			event.PromptTokens != 33 || event.CachedTokens != 16 || event.CompletionTokens != 1 {
			t.Fatalf("event %+v", event)
		}
		names[name] = true
	}
	if len(names) != 2 {
		t.Fatalf("%d usage events", len(names))
	}
}

func TestRefusalsAreDefinite(t *testing.T) {
	gateway, transport := testGateway(t, func(int) (*http.Response, error) { return reached(200, finished) })
	for _, test := range []struct {
		key, body string
		want      int
	}{
		{"lf-test-key", `{"messages":[]}`, http.StatusBadRequest},
		{"lf-test-key", `{"model":"other","messages":[{"role":"user","content":"hello"}]}`, http.StatusNotFound},
		{"lf-revoked-key", hello, http.StatusUnauthorized},
		{"", hello, http.StatusUnauthorized},
	} {
		reply := chat(gateway, test.key, test.body)
		if reply.Code != test.want || reply.Header().Get("X-LF-Definite") != "true" || transport.attempts > 0 {
			t.Fatalf("status %d, headers %v, %d attempts", reply.Code, reply.Header(), transport.attempts)
		}
	}
}
