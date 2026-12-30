// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"fennel/gateway/internal/billing"
	"fennel/gateway/internal/config"
	"fennel/gateway/internal/engine"
	"fennel/gateway/internal/metrics"
	"fennel/gateway/internal/route"
)

// An attempt is what an engine does with a request that it receives after the known tokens.
type attempt func(w http.ResponseWriter, known []uint32)

const answerTokens = 4

func writeTokens(w http.ResponseWriter, known []uint32, end int) {
	fmt.Fprintln(w, `{"kind":"start","prompt_tokens":3}`)
	for i := len(known); i < end; i++ {
		fmt.Fprintf(w, "{\"kind\":\"token\",\"index\":%d,\"token_id\":%d,\"text\":\"t%d \"}\n", i, 300+i, i)
	}
}

func finishes(w http.ResponseWriter, known []uint32) {
	writeTokens(w, known, answerTokens)
	fmt.Fprintf(w, "{\"kind\":\"done\",\"finish_reason\":\"length\",\"prompt_tokens\":3,\"completion_tokens\":%d}\n", answerTokens)
}

func failsAfter(end int) attempt {
	return func(w http.ResponseWriter, known []uint32) {
		writeTokens(w, known, end)
		fmt.Fprintln(w, `{"kind":"error","code":"device_error"}`)
	}
}

func breaksAfter(end int) attempt {
	return func(w http.ResponseWriter, known []uint32) {
		writeTokens(w, known, end)
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}
}

func disappears(http.ResponseWriter, []uint32) {
	panic(http.ErrAbortHandler)
}

func refuses(status int, code string) attempt {
	return func(w http.ResponseWriter, _ []uint32) {
		w.WriteHeader(status)
		fmt.Fprintf(w, `{"error":{"code":%q,"definite":true}}`, code)
	}
}

// startGateway runs a gateway in front of two engines, which act out the attempts in order.
func startGateway(t *testing.T, attempts ...attempt) string {
	t.Helper()
	var mu sync.Mutex
	next := 0
	act := func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/engine/generate" {
			return
		}
		var req struct {
			Known []uint32 `json:"known"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("engine request: %v", err)
		}
		for i, token := range req.Known {
			if token != uint32(300+i) {
				t.Errorf("known tokens %v", req.Known)
			}
		}
		mu.Lock()
		number := next
		next++
		mu.Unlock()
		if number >= len(attempts) {
			t.Errorf("unexpected attempt %d", number)
			disappears(w, nil)
		}
		attempts[number](w, req.Known)
	}
	var replicas []route.Replica
	for _, node := range []string{"n1", "n2"} {
		srv := httptest.NewServer(http.HandlerFunc(act))
		t.Cleanup(srv.Close)
		replicas = append(replicas, route.Replica{Node: node, Address: strings.TrimPrefix(srv.URL, "http://"), Ready: true})
	}
	control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/internal/v1/replicas" {
			_ = json.NewEncoder(w).Encode(map[string]any{"replicas": replicas})
			return
		}
		_ = json.NewEncoder(w).Encode(route.ServingView{Version: 1, Mode: "colocated"})
	}))
	t.Cleanup(control.Close)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	reg := route.NewRegistry(control.URL, "")
	go reg.Run(ctx, time.Second)
	for deadline := time.Now().Add(5 * time.Second); reg.ReadyCount() < len(replicas); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the registry never listed the engines")
		}
	}
	cfg := config.Config{Release: "sim-7b-v1", Alias: "sim-7b", MaxBodyBytes: 1 << 20, DispatchTimeout: 5 * time.Second,
		Tenants: []config.Tenant{{ID: "acme", APIKey: "k"}}}
	server := New(cfg, reg, route.NewRouter(reg), engine.NewClient(), billing.NewReporter(control.URL, ""), metrics.New())
	front := httptest.NewServer(server.Handler())
	t.Cleanup(front.Close)
	return front.URL
}

func ask(t *testing.T, url string) *http.Response {
	t.Helper()
	body := `{"model":"sim-7b","messages":[{"role":"user","content":"hi"}]}`
	req, err := http.NewRequest(http.MethodPost, url+"/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer k")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func TestRequestSurvivesEngineFailures(t *testing.T) {
	tests := []struct {
		name     string
		attempts []attempt
	}{
		{"connection lost before the first event", []attempt{disappears, finishes}},
		{"device failed before the first event", []attempt{refuses(500, "device_error"), finishes}},
		{"every engine failed before the first event", []attempt{disappears, refuses(500, "device_error"), finishes}},
		{"two devices failed in the stream", []attempt{failsAfter(2), failsAfter(3), finishes}},
		{"the relief engine failed without progress", []attempt{breaksAfter(1), failsAfter(1), finishes}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp := ask(t, startGateway(t, tt.attempts...))
			var answer struct {
				Choices []struct {
					Message struct {
						Content string `json:"content"`
					} `json:"message"`
				} `json:"choices"`
				Usage struct {
					CompletionTokens int `json:"completion_tokens"`
				} `json:"usage"`
			}
			if err := json.NewDecoder(resp.Body).Decode(&answer); err != nil {
				t.Fatal(err)
			}
			if resp.StatusCode != http.StatusOK || len(answer.Choices) != 1 ||
				answer.Choices[0].Message.Content != "t0 t1 t2 t3 " || answer.Usage.CompletionTokens != answerTokens {
				t.Fatalf("status %d, answer %+v", resp.StatusCode, answer)
			}
		})
	}
}

func TestRefusalOfAllEnginesIsDefinite(t *testing.T) {
	overloaded := refuses(http.StatusServiceUnavailable, "overloaded")
	resp := ask(t, startGateway(t, overloaded, overloaded))
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("X-Fennel-Definite") != "true" {
		t.Fatalf("status %d, headers %v", resp.StatusCode, resp.Header)
	}
}
