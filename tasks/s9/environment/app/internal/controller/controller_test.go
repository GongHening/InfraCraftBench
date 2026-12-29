// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package controller

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func fakeOrigin(t *testing.T) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/models/m/versions" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		json.NewEncoder(w).Encode(map[string]interface{}{"model": "m", "versions": []map[string]interface{}{
			{"version": "v1", "sealed": true, "total_bytes": 10},
			{"version": "draft", "sealed": false, "total_bytes": 0},
		}})
	}))
}

func TestRolloutCompletesWhenAllNodesReport(t *testing.T) {
	origin := fakeOrigin(t)
	defer origin.Close()
	var mu sync.Mutex
	announced := map[string]int{}
	daemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		announced[r.URL.Path]++
		mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	defer daemon.Close()
	c, err := New(Config{StateDir: t.TempDir(), OriginURL: origin.URL,
		Nodes: []NodeRef{{ID: "n01", URL: daemon.URL}, {ID: "n02", URL: daemon.URL}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Create("m", "draft"); !errors.Is(err, ErrNotSealed) {
		t.Fatalf("draft accepted: %v", err)
	}
	if _, err := c.Create("m", "nope"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown accepted: %v", err)
	}
	r, err := c.Create("m", "v1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Create("m", "v1"); !errors.Is(err, ErrRolloutActive) {
		t.Fatalf("second rollout: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		mu.Lock()
		n := announced["/v1/announce"]
		mu.Unlock()
		if n >= 2 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	for _, node := range []string{"n01", "n02"} {
		if err := c.Apply(Report{Node: node, Model: "m", Version: "v1", State: "ready", Bytes: 10}); err != nil {
			t.Fatal(err)
		}
	}
	got, err := c.Get(r.ID)
	if err != nil || got.State != "completed" {
		t.Fatalf("rollout %+v %v", got, err)
	}
	if err := c.Apply(Report{Node: "n99", Model: "m", Version: "v1", State: "ready"}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown node accepted: %v", err)
	}
}
