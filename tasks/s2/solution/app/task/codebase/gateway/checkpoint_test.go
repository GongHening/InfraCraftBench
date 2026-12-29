// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"
)

func TestCheckpointBeforeMissingDone(t *testing.T) {
	var u Unit
	if !u.checkpointToken(Event{Index: 0, TokenID: 42}, 0) {
		t.Fatal("first token rejected")
	}
	var last Event
	if err := json.Unmarshal([]byte(`{"kind":"token","token_id":7,"index":1,"final":true,"content":""}`), &last); err != nil {
		t.Fatal(err)
	}
	if !u.checkpointToken(last, 0) || len(u.Checkpoint) != 1 || u.Checkpoint[0] != 42 {
		t.Fatal("terminal token must never be included in prefill")
	}
	if u.checkpointToken(Event{Index: 0, TokenID: 9}, 1) {
		t.Fatal("changed prefix accepted on resume")
	}
	if !u.checkpointToken(Event{Index: 0, TokenID: 42}, 1) || !u.checkpointToken(last, 1) {
		t.Fatal("failed to restore prefix and reproduce the last token")
	}
}

func TestPinnedRestartRouting(t *testing.T) {
	for _, tc := range []struct {
		model, pid, resident, want string
	}{
		{"sim-7b-v2", "21", "sim-7b-v2", "original"},
		{"sim-7b-v2", "20", "sim-7b-v2", "spare"},
		{"sim-7b-v2", "21", "sim-7b-v1", "spare"},
		{"sim-7b-v1", "21", "sim-7b-v1", "spare"},
	} {
		deadline := time.Now().Add(time.Minute)
		old := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if tc.model != "sim-7b-v2" || r.Method != "GET" || r.URL.Path != "/healthz" ||
				r.Header.Get("X-IDD-Request-Id") != "req" ||
				r.Header.Get("X-IDD-Deadline-Ms") != strconv.FormatInt(deadline.UnixMilli(), 10) {
				t.Error("unexpected health request")
			}
			w.Header().Set("X-Cinder-Engine-Pid", tc.pid)
			w.Header().Set("X-IDD-Release", tc.resident)
			w.WriteHeader(http.StatusOK)
		}))
		s := &Server{cfg: Config{Replicas: []Replica{{Node: "spare"}, {Node: "original", URL: old.URL}}},
			http: old.Client(), state: make(map[string]*replicaState)}
		for _, r := range s.cfg.Replicas {
			s.state[r.Node] = &replicaState{active: make(map[*time.Time]string)}
		}
		s.state["original"].unavailable = time.Now().Add(2 * time.Second)
		u := &Unit{Model: tc.model, LastNode: "original", EnginePID: "20"}
		restarted := s.restartedV2(context.Background(), u, "req", deadline)
		old.Close()
		got, wait := s.choose(u.Model, "interactive", u.LastNode, true, restarted, &deadline)
		if wait != 0 || got.Node != tc.want {
			t.Errorf("%+v: selected %q, wait %d", tc, got.Node, wait)
		}
	}
}
