// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type overloadTransport func(*http.Request) (*http.Response, error)

func (transport overloadTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return transport(req)
}

func TestOverloadIsDefiniteOnlyAfterConfirmedRejection(t *testing.T) {
	var controlCalls int64
	control := fakeControl(t, &controlCalls)
	defer control.Close()

	const rejection = `{"error":{"code":"overloaded","definite":true}}`
	for _, test := range []struct {
		name     string
		reply    string
		retry    bool
		want     string
		attempts int
	}{
		{name: "queue rejected", reply: rejection, want: "true", attempts: 1},
		{name: "intermediary failure", reply: `{"error":{"code":"overloaded"}}`, attempts: 1},
		{name: "unconfirmed earlier attempt", reply: rejection, retry: true, attempts: 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			gateway := NewGateway(Config{
				ControlURL: control.URL, InternalToken: "internal", MaxBodyBytes: 4096,
				Engines: []EngineAddr{{Node: "d1", URL: "http://d1"}, {Node: "d2", URL: "http://d2"}},
			})
			attempts := 0
			gateway.engineClient.Transport = overloadTransport(func(req *http.Request) (*http.Response, error) {
				req.Body.Close()
				attempts++
				if test.retry && attempts == 1 {
					return nil, io.ErrUnexpectedEOF
				}
				return &http.Response{StatusCode: http.StatusServiceUnavailable,
					Body: io.NopCloser(strings.NewReader(test.reply))}, nil
			})
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
				strings.NewReader(`{"messages":[{"role":"user","content":"hello"}]}`))
			req.Header.Set("Authorization", "Bearer lf-test-key")
			reply := httptest.NewRecorder()
			gateway.handleChat(reply, req)
			if reply.Code != http.StatusServiceUnavailable || reply.Header().Get("Retry-After") != "1" ||
				reply.Header().Get("X-LF-Definite") != test.want || attempts != test.attempts {
				t.Fatalf("status %d, headers %v, attempts %d", reply.Code, reply.Header(), attempts)
			}
		})
	}
}

func TestRefusalsAreDefinite(t *testing.T) {
	var controlCalls int64
	control := fakeControl(t, &controlCalls)
	defer control.Close()
	gateway := NewGateway(Config{ControlURL: control.URL, InternalToken: "internal", MaxBodyBytes: 4096})
	for body, want := range map[string]int{
		`{"messages":[]}`: http.StatusBadRequest,
		`{"model":"other","messages":[{"role":"user","content":"hello"}]}`: http.StatusNotFound,
	} {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer lf-test-key")
		reply := httptest.NewRecorder()
		gateway.handleChat(reply, req)
		if reply.Code != want || reply.Header().Get("X-LF-Definite") != "true" {
			t.Fatalf("status %d, headers %v", reply.Code, reply.Header())
		}
	}
	reply := httptest.NewRecorder()
	gateway.handleChat(reply, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))
	if reply.Code != http.StatusUnauthorized || reply.Header().Get("X-LF-Definite") != "true" {
		t.Fatalf("status %d, headers %v", reply.Code, reply.Header())
	}
}
