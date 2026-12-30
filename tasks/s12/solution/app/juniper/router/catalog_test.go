// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestResolutionBindsTheVersion(t *testing.T) {
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Juniper-Tenant") != "acme" || r.URL.Path != "/internal/v2/adapters/guide" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(`{"name":"guide","latest":2,"pinned":null,"versions":[
			{"version":1,"release":"ja-1-r1","deleted":true},{"version":2,"release":"ja-1-r2","deleted":false}]}`))
	}))
	defer registry.Close()
	s := &Server{cfg: Config{RegistryURL: registry.URL}}
	for ref, want := range map[string]string{
		"guide": "ja-1-r2", "guide@latest": "ja-1-r2", "guide@2": "ja-1-r2",
		"guide@1": "adapter_version_deleted", "guide@3": "adapter_version_not_found", "guide@02": "invalid_adapter_ref",
		"notes": "adapter_not_found",
	} {
		adapter, problem := s.resolveAdapter(context.Background(), "acme", ref, time.Now())
		var got string
		if problem != nil {
			got = problem.code
		} else {
			got = adapter.Release
		}
		if got != want {
			t.Errorf("%s resolved to %s, want %s", ref, got, want)
		}
	}
	if _, problem := s.resolveAdapter(context.Background(), "birch", "guide", time.Now()); problem == nil || problem.status != 404 {
		t.Errorf("another tenant's adapter: %+v", problem)
	}
}

// cutOff is a registry that dies after it has received its first request.
func cutOff(requests *atomic.Int64) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			panic(http.ErrAbortHandler)
		}
		_, _ = w.Write([]byte(`{"name":"guide","latest":1,"versions":[{"version":1,"release":"guide-v1","deleted":false}]}`))
	}))
}

func TestResolutionOutlastsARegistryRestart(t *testing.T) {
	var requests atomic.Int64
	registry := cutOff(&requests)
	defer registry.Close()
	s := &Server{cfg: Config{RegistryURL: registry.URL}}
	adapter, problem := s.resolveAdapter(context.Background(), "acme", "guide", time.Now())
	if problem != nil || adapter.Release != "guide-v1" {
		t.Fatalf("got %+v, %+v", adapter, problem)
	}
}

func TestAChangeWithALostAnswerIsNotDefinite(t *testing.T) {
	var requests atomic.Int64
	registry := cutOff(&requests)
	defer registry.Close()
	s := &Server{cfg: Config{RegistryURL: registry.URL}, keys: indexTenants([]Tenant{{ID: "acme", APIKey: "sk-acme"}})}
	request := httptest.NewRequest("PUT", "/v1/adapters/guide/aliases/latest", strings.NewReader(`{"version":2}`))
	request.Header.Set("Authorization", "Bearer sk-acme")
	answer := httptest.NewRecorder()
	s.handleAdapters(answer, request)
	if answer.Code != 503 || answer.Header().Get("X-Juniper-Definite") != "" {
		t.Errorf("got %d %v", answer.Code, answer.Header())
	}
	if got := requests.Load(); got != 1 {
		t.Errorf("the change was sent %d times", got)
	}
	registry.Close()
	if _, _, err := s.askRegistryOnce(context.Background(), "acme", "PUT", "/guide/pin", nil); !neverSent(err) {
		t.Errorf("a refused connection counts as a sent change: %v", err)
	}
}
