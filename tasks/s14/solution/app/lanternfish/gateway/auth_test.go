// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// fakeControl knows the active key lf-test-key and the revoked key lf-revoked-key.
func fakeControl(t *testing.T, calls *int64) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(calls, 1)
		if r.Header.Get("X-LF-Internal-Token") != "internal" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		record := KeyRecord{
			KeyID: "k1", TenantID: 9007199254740993, TenantName: "acme",
			PricesNano: json.RawMessage(`{"input":3000,"cached":750,"shared_cached":300,"output":12000}`),
		}
		switch {
		case strings.HasSuffix(r.URL.Path, "/"+hashKey("lf-test-key")):
			record.Status = "active"
		case strings.HasSuffix(r.URL.Path, "/"+hashKey("lf-revoked-key")):
			record.Status = "revoked"
		default:
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(record)
	}))
	t.Cleanup(server.Close)
	return server
}

func testKeyCache(t *testing.T, calls *int64) *KeyCache {
	control := fakeControl(t, calls)
	cache := NewKeyCache(newControlClient(Config{ControlURL: control.URL, InternalToken: "internal"}))
	start := time.Now()
	cache.leases.now = func() time.Time { return start }
	return cache
}

func TestLookupCachesActiveKeys(t *testing.T) {
	var calls int64
	cache := testKeyCache(t, &calls)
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

func TestLookupRejectsOtherKeys(t *testing.T) {
	var calls int64
	cache := testKeyCache(t, &calls)
	for key, want := range map[string]error{"lf-other": errUnknownKey, "lf-revoked-key": errRevokedKey} {
		if _, err := cache.Lookup(key); err != want {
			t.Fatalf("%s: expected %v, got %v", key, want, err)
		}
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
