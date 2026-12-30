// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package agent

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"heron/internal/agentapi"
	"heron/internal/topology"
)

// newAgent returns an agent whose stage processes only sleep, and the exit
// reports that its controller accepts. The controller refuses the first one.
func newAgent(t *testing.T) (*Agent, <-chan agentapi.StageReport) {
	t.Helper()
	python := filepath.Join(t.TempDir(), "python")
	if err := os.WriteFile(python, []byte("#!/bin/sh\nexec sleep 60\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	exits, refused := make(chan agentapi.StageReport, 16), false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var report agentapi.StageReport
		if err := json.NewDecoder(r.Body).Decode(&report); err != nil {
			t.Errorf("report: %v", err)
		}
		if report.Kind == agentapi.ReportExited {
			if !refused {
				refused = true
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			exits <- report
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	a := New(Config{NodeID: "worker-0", StateDir: t.TempDir(),
		Topology: &topology.Topology{ControllerAPI: server.URL, Python: python}})
	t.Cleanup(a.StopAll)
	return a, exits
}

func post(t *testing.T, a *Agent, path string, body, answer any) int {
	t.Helper()
	data, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	recorder := httptest.NewRecorder()
	a.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, path, bytes.NewReader(data)))
	if answer != nil && recorder.Code == http.StatusOK {
		if err := json.Unmarshal(recorder.Body.Bytes(), answer); err != nil {
			t.Fatal(err)
		}
	}
	return recorder.Code
}

func launch(attempt int) agentapi.LaunchRequest {
	return agentapi.LaunchRequest{JobID: "j-1", Attempt: attempt, AttemptID: "j-1-a", Stage: 0,
		Nodes: []string{"worker-0"}, Spec: json.RawMessage(`{}`)}
}

func TestRepeatedAndLateRequests(t *testing.T) {
	a, exits := newAgent(t)
	var first, again, second agentapi.LaunchResponse
	if code := post(t, a, "/v1/launch", launch(1), &first); code != http.StatusOK || !first.Started {
		t.Fatalf("launch answered %d %+v", code, first)
	}
	if code := post(t, a, "/v1/launch", launch(1), &again); code != http.StatusOK || again.Started || again.PID != first.PID {
		t.Fatalf("repeated launch answered %d %+v", code, again)
	}
	if code := post(t, a, "/v1/launch", launch(2), nil); code != http.StatusConflict {
		t.Fatalf("launch beside a running stage answered %d", code)
	}
	stop := agentapi.StopRequest{JobID: "j-1", Attempt: 1}
	if code := post(t, a, "/v1/stop", stop, nil); code != http.StatusNoContent {
		t.Fatalf("stop answered %d", code)
	}
	select {
	case report := <-exits:
		if report.PID != first.PID || report.Signal != 9 || report.NodeID != "worker-0" {
			t.Fatalf("exit report %+v", report)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the exit report was not repeated after it had been refused")
	}
	if code := post(t, a, "/v1/launch", launch(1), &again); code != http.StatusOK || again.Started {
		t.Fatalf("launch of a finished process answered %d %+v", code, again)
	}

	if code := post(t, a, "/v1/launch", launch(2), &second); code != http.StatusOK || !second.Started {
		t.Fatalf("launch of the next attempt answered %d %+v", code, second)
	}
	if code := post(t, a, "/v1/stop", stop, nil); code != http.StatusNoContent {
		t.Fatalf("late stop answered %d", code)
	}
	if status, err := os.ReadFile(filepath.Join(a.cfg.StateDir, "jobs/j-1/spec.json")); err != nil || string(status) != "{}" {
		t.Fatalf("job specification %q %v", status, err)
	}
	a.mu.Lock()
	running := len(a.procs)
	a.mu.Unlock()
	if running != 1 {
		t.Fatal("a late stop of the old attempt ended the new one")
	}
}

func TestStopOvertakesLaunch(t *testing.T) {
	a, _ := newAgent(t)
	if code := post(t, a, "/v1/stop", agentapi.StopRequest{JobID: "j-1", Attempt: 2}, nil); code != http.StatusNoContent {
		t.Fatalf("stop answered %d", code)
	}
	if code := post(t, a, "/v1/launch", launch(2), nil); code != http.StatusGone {
		t.Fatalf("launch of a stopped attempt answered %d", code)
	}
}
