// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestCatalogRefresh(t *testing.T) {
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/internal/v1/snapshot" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"revision":7,"adapters":[{"name":"summarizer","latest":1,"versions":[{"version":1,"release":"summarizer-v1","deleted":false}]}]}`))
	}))
	defer registry.Close()
	catalog := NewCatalog(registry.URL, time.Minute)
	if catalog.Ready() {
		t.Fatal("ready before the first refresh")
	}
	if err := catalog.refresh(); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	adapter, ok := catalog.Lookup("summarizer")
	if !ok || adapter.Latest != 1 || catalog.Revision() != 7 {
		t.Fatalf("unexpected snapshot: %+v %v", adapter, ok)
	}
	if _, ok := catalog.Lookup("unknown"); ok {
		t.Fatal("unknown adapter found")
	}
}

func TestPoolSkipsExcludedEngines(t *testing.T) {
	pool := NewPool([]EngineRef{{Node: "d1", URL: "http://a"}, {Node: "d2", URL: "http://b"}})
	first := pool.Pick(map[string]bool{})
	second := pool.Pick(map[string]bool{first.Node: true})
	if second == nil || second.Node == first.Node {
		t.Fatal("pool returned an excluded engine")
	}
	if pool.Pick(map[string]bool{"d1": true, "d2": true}) != nil {
		t.Fatal("pool returned an engine although all were excluded")
	}
}
