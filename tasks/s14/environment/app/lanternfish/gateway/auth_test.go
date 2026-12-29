// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func fakeControl(t *testing.T, calls *int64) *httptest.Server {
	t.Helper()
	known := hashKey("lf-test-key")
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(calls, 1)
		if r.Header.Get("X-LF-Internal-Token") != "internal" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if !strings.HasSuffix(r.URL.Path, "/"+known) {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(KeyRecord{KeyID: "k1", TenantID: 9007199254740993, TenantName: "acme", Status: "active"})
	}))
}

func TestLookupCachesActiveKeys(t *testing.T) {
	var calls int64
	control := fakeControl(t, &calls)
	defer control.Close()
	cache := NewKeyCache(Config{ControlURL: control.URL, InternalToken: "internal", KeyCacheTTLSec: 600})
	for i := 0; i < 3; i++ {
		record, err := cache.Lookup("lf-test-key")
		if err != nil {
			t.Fatalf("lookup %d: %v", i, err)
		}
		if record.TenantID != 9007199254740993 {
			t.Fatalf("tenant id changed: %d", record.TenantID)
		}
	}
	if atomic.LoadInt64(&calls) != 1 {
		t.Fatalf("expected one control call, got %d", calls)
	}
}

func TestLookupRejectsUnknownKeys(t *testing.T) {
	var calls int64
	control := fakeControl(t, &calls)
	defer control.Close()
	cache := NewKeyCache(Config{ControlURL: control.URL, InternalToken: "internal", KeyCacheTTLSec: 600})
	if _, err := cache.Lookup("lf-other"); err != errUnknownKey {
		t.Fatalf("expected errUnknownKey, got %v", err)
	}
}

func TestBearer(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/v1/whoami", nil)
	if _, ok := bearer(r); ok {
		t.Fatal("missing header accepted")
	}
	r.Header.Set("Authorization", "Bearer lf-abc")
	if key, ok := bearer(r); !ok || key != "lf-abc" {
		t.Fatalf("bearer parsing: %q %v", key, ok)
	}
}
