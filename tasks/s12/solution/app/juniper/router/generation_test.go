// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
)

type engineScript func(w http.ResponseWriter, request engineRequest)

// newFleet returns a router with an engine for each script. The first request goes to the first engine.
func newFleet(t *testing.T, scripts ...engineScript) *Server {
	t.Helper()
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"name":"guide","latest":1,"versions":[{"version":1,"release":"guide-v1","deleted":false}]}`))
	}))
	t.Cleanup(registry.Close)
	var refs []EngineRef
	for i, script := range scripts {
		engine := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var request engineRequest
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Error(err)
			}
			script(w, request)
		}))
		t.Cleanup(engine.Close)
		refs = append(refs, EngineRef{Node: fmt.Sprintf("d%d", i+1), URL: engine.URL})
	}
	usage, err := openAdapterUsage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { usage.file.Close() })
	s := &Server{
		cfg:          Config{RegistryURL: registry.URL, BackendTimeoutMs: 20000, SlotWaitMs: 300},
		keys:         indexTenants([]Tenant{{ID: "acme", APIKey: "sk-acme"}}),
		pool:         NewPool(refs),
		metrics:      NewMetrics(),
		usage:        NewUsage(),
		adapterUsage: usage,
	}
	for _, engine := range s.pool.engines {
		engine.setHealthy(true)
	}
	return s
}

func chat(s *Server, w http.ResponseWriter, stream bool) {
	body := fmt.Sprintf(`{"model":"sim-7b-v1","adapter":"guide","messages":[{"role":"user","content":"hi"}],
		"max_tokens":4,"stream":%t,"stream_options":{"include_usage":true}}`, stream)
	request := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body))
	request.Header.Set("Authorization", "Bearer sk-acme")
	s.handleChat(w, request)
}

const start = `{"kind":"start","prompt_tokens":5,"cold":false}`

func token(index int, id uint32, content, finish string) string {
	reason := "null"
	if finish != "" {
		reason = strconv.Quote(finish)
	}
	return fmt.Sprintf(`{"kind":"token","index":%d,"token_id":%d,"content":%q,"finish_reason":%s}`, index, id, content, reason)
}

func say(w http.ResponseWriter, lines ...string) {
	_, _ = w.Write([]byte(strings.Join(lines, "\n") + "\n"))
	w.(http.Flusher).Flush()
}

func decline(w http.ResponseWriter, status int, code string) {
	writeError(w, &apiError{status: status, code: code})
}

// killed ends an engine in the middle of its answer.
func killed() { panic(http.ErrAbortHandler) }

// summary shortens the events of a stream.
func summary(t *testing.T, body string) []string {
	t.Helper()
	var out []string
	for _, event := range strings.Split(strings.TrimSpace(body), "\n\n") {
		data := strings.TrimPrefix(event, "data: ")
		if data == "[DONE]" {
			out = append(out, data)
			continue
		}
		var value struct {
			Choices []struct {
				Delta struct {
					Role    string  `json:"role"`
					Content *string `json:"content"`
				} `json:"delta"`
				FinishReason *string `json:"finish_reason"`
			} `json:"choices"`
			Usage map[string]int64       `json:"usage"`
			Error *struct{ Code string } `json:"error"`
		}
		if err := json.Unmarshal([]byte(data), &value); err != nil {
			t.Fatalf("%s: %v", data, err)
		}
		switch {
		case value.Error != nil:
			out = append(out, "error "+value.Error.Code)
		case value.Usage != nil:
			out = append(out, fmt.Sprintf("usage %d %d", value.Usage["prompt_tokens"], value.Usage["completion_tokens"]))
		case value.Choices[0].FinishReason != nil:
			out = append(out, "finish "+*value.Choices[0].FinishReason)
		case value.Choices[0].Delta.Content != nil:
			out = append(out, strconv.Quote(*value.Choices[0].Delta.Content))
		default:
			out = append(out, value.Choices[0].Delta.Role)
		}
	}
	return out
}

func TestAnotherEngineCompletesTheResponse(t *testing.T) {
	first := func(w http.ResponseWriter, request engineRequest) {
		if request.Resumed || request.Adapter.Tenant != "acme" || request.Adapter.Release != "guide-v1" {
			t.Errorf("first request: %+v", request)
		}
		say(w, start, token(0, 70, "Hel", ""), token(1, 71, "", ""))
		killed()
	}
	second := func(w http.ResponseWriter, request engineRequest) {
		if !request.Resumed || !slices.Equal(request.Generated, []uint32{70, 71}) || request.MaxTokens != 4 {
			t.Errorf("continued request: %+v", request)
		}
		say(w, start, token(2, 72, "lo", ""), token(3, 73, "!", "length"))
	}
	s := newFleet(t, first, second)
	answer := httptest.NewRecorder()
	chat(s, answer, true)
	want := []string{"assistant", `"Hel"`, `""`, `"lo"`, `"!"`, "finish length", "usage 5 4", "[DONE]"}
	if got := summary(t, answer.Body.String()); !slices.Equal(got, want) {
		t.Errorf("stream %q, want %q", got, want)
	}
	if got := answer.Header().Get("X-Juniper-Adapter-Release"); got != "guide-v1" {
		t.Errorf("release header %q", got)
	}

	s = newFleet(t, first, second)
	answer = httptest.NewRecorder()
	chat(s, answer, false)
	if answer.Code != 200 || !strings.Contains(answer.Body.String(), `"content":"Hello!"`) {
		t.Errorf("document: %d %s", answer.Code, answer.Body)
	}
	rows := s.adapterUsage.report("acme", 0, math.MaxInt64, nil)
	if len(rows) != 1 || rows[0].Requests != 1 || rows[0].PromptTokens != 5 || rows[0].CompletionTokens != 4 {
		t.Errorf("usage: %+v", rows)
	}
}

func TestARequestLeavesAnEngineThatHangs(t *testing.T) {
	var s *Server
	end := make(chan struct{})
	defer close(end)
	hanging := func(w http.ResponseWriter, _ engineRequest) {
		say(w, start, token(0, 70, "Hel", ""))
		engine := s.pool.engines[0]
		engine.setHealthy(false)
		engine.down = engine.down.Add(-recoveryOutage)
		engine.setHealthy(false)
		<-end
	}
	next := func(w http.ResponseWriter, request engineRequest) {
		if len(request.Generated) == 0 { // The router left before it had read the first token.
			say(w, start, token(0, 70, "Hel", ""), token(1, 71, "lo", "stop"))
			return
		}
		say(w, start, token(1, 71, "lo", "stop"))
	}
	s = newFleet(t, hanging, next)
	answer := httptest.NewRecorder()
	chat(s, answer, false)
	if !strings.Contains(answer.Body.String(), `"content":"Hello"`) {
		t.Errorf("%d %s", answer.Code, answer.Body)
	}
	s.pool.engines[0].setHealthy(true)
	if s.pool.engines[0].up.Err() != nil {
		t.Error("an engine that is back loses its requests at once")
	}
}

func TestDeletionEndsTheResponse(t *testing.T) {
	const deleted = `{"kind":"error","status":409,"code":"adapter_version_deleted"}`
	running := newFleet(t, func(w http.ResponseWriter, _ engineRequest) { say(w, start, token(0, 70, "Hel", ""), deleted) })
	answer := httptest.NewRecorder()
	chat(running, answer, true)
	want := []string{"assistant", `"Hel"`, "error adapter_version_deleted"}
	if got := summary(t, answer.Body.String()); !slices.Equal(got, want) {
		t.Errorf("stream %q, want %q", got, want)
	}
	for name, script := range map[string]engineScript{
		"waiting": func(w http.ResponseWriter, _ engineRequest) { decline(w, 409, "adapter_version_deleted") },
		"opened":  func(w http.ResponseWriter, _ engineRequest) { say(w, start, deleted) },
	} {
		answer = httptest.NewRecorder()
		chat(newFleet(t, script), answer, true)
		if answer.Code != 409 || !strings.Contains(answer.Body.String(), "adapter_version_deleted") {
			t.Errorf("%s: %d %s", name, answer.Code, answer.Body)
		}
	}
}

func TestARefusedRequestLooksForAnotherEngine(t *testing.T) {
	full := func(w http.ResponseWriter, _ engineRequest) { decline(w, 503, "no_slot") }
	free := func(w http.ResponseWriter, request engineRequest) {
		if request.Resumed {
			t.Error("nothing has been opened yet")
		}
		say(w, start, token(0, 70, "Hi", "stop"))
	}
	answer := httptest.NewRecorder()
	chat(newFleet(t, full, free), answer, true)
	if answer.Code != 200 {
		t.Errorf("%d %s", answer.Code, answer.Body)
	}

	answer = httptest.NewRecorder()
	chat(newFleet(t, full, full), answer, true)
	if answer.Code != 503 || !strings.Contains(answer.Body.String(), "adapter_capacity") ||
		answer.Header().Get("X-Juniper-Definite") != "true" || answer.Header().Get("Retry-After") == "" {
		t.Errorf("full fleet: %d %v %s", answer.Code, answer.Header(), answer.Body)
	}
}

func TestARequestDoesNotVisitEveryEngineWhenEachFails(t *testing.T) {
	var visits atomic.Int64
	crash := func(w http.ResponseWriter, _ engineRequest) {
		visits.Add(1)
		killed()
	}
	answer := httptest.NewRecorder()
	chat(newFleet(t, crash, crash, crash, crash), answer, true)
	if answer.Code != 500 || answer.Header().Get("X-Juniper-Definite") != "" || visits.Load() != maxEngineFailures {
		t.Errorf("%d %v after %d engines", answer.Code, answer.Header(), visits.Load())
	}
}

// auditedClient compares what it receives with the usage journal.
type auditedClient struct {
	*httptest.ResponseRecorder
	t     *testing.T
	usage *adapterUsage
}

func (c auditedClient) Flush() {
	received := int64(strings.Count(c.Body.String(), `"content":`))
	for _, request := range c.usage.requests {
		if request.delivered < received {
			c.t.Errorf("the client has %d tokens, the journal %d", received, request.delivered)
		}
	}
}

func TestATokenIsAccountedBeforeItIsSent(t *testing.T) {
	s := newFleet(t, func(w http.ResponseWriter, _ engineRequest) {
		say(w, start, token(0, 70, "a", ""), token(1, 71, "b", ""), token(2, 72, "c", "stop"))
	})
	client := auditedClient{httptest.NewRecorder(), t, s.adapterUsage}
	chat(s, client, true)
	if got := summary(t, client.Body.String()); len(got) != 7 {
		t.Errorf("stream %q", got)
	}
}
