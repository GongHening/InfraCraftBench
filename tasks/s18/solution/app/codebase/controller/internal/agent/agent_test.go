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

	"osprey/controller/internal/wire"
)

// node returns the configuration of a worker whose ranks are shell loops, and the exit reports that its agents send.
func node(t *testing.T) (Config, <-chan wire.ExitReport) {
	t.Helper()
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "logs"), 0o755); err != nil {
		t.Fatal(err)
	}
	script := []byte("echo > started; while :; do sleep 0.05; done\n")
	if err := os.WriteFile(filepath.Join(root, "train.py"), script, 0o644); err != nil {
		t.Fatal(err)
	}
	reports := make(chan wire.ExitReport, 8)
	controller := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var report wire.ExitReport
		if err := json.NewDecoder(r.Body).Decode(&report); err != nil {
			t.Errorf("exit report: %v", err)
		}
		reports <- report
	}))
	t.Cleanup(controller.Close)
	return Config{NodeID: "worker-0", Python: "/bin/sh", Workload: root, AppRoot: root, DataDir: root, CkptRoot: root,
		ControllerURL: controller.URL}, reports
}

func request(t *testing.T, a *Agent, method, path string, body, reply any) int {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	recorder := httptest.NewRecorder()
	a.Handler().ServeHTTP(recorder, httptest.NewRequest(method, path, bytes.NewReader(raw)))
	if reply != nil {
		if err := json.Unmarshal(recorder.Body.Bytes(), reply); err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
	}
	return recorder.Code
}

func launch(attempt string, rank int) wire.LaunchRequest {
	return wire.LaunchRequest{JobID: "j-000000000001", AttemptID: attempt, Rank: rank, WorldSize: 4,
		Job: json.RawMessage(`{"name":"test"}`)}
}

func expect(t *testing.T, what string, got, want int) {
	t.Helper()
	if got != want {
		t.Fatalf("%s: got %d, want %d", what, got, want)
	}
}

func TestLaunchStopAndKill(t *testing.T) {
	config, reports := node(t)
	a := New(config)
	attempt := wire.AttemptRequest{JobID: "j-000000000001", AttemptID: "a1"}
	expect(t, "stop before the launch", request(t, a, "POST", "/v1/stop", attempt, nil), http.StatusNotFound)

	var first, repeated wire.Process
	expect(t, "launch", request(t, a, "POST", "/v1/launch", launch("a1", 2), &first), http.StatusOK)
	expect(t, "same launch", request(t, a, "POST", "/v1/launch", launch("a1", 2), &repeated), http.StatusOK)
	expect(t, "PID of the same launch", repeated.Pid, first.Pid)
	expect(t, "launch on an occupied node", request(t, a, "POST", "/v1/launch", launch("a2", 0), nil), http.StatusConflict)
	var listed []wire.Process
	expect(t, "list", request(t, a, "GET", "/v1/processes", nil, &listed), http.StatusOK)
	if len(listed) != 1 || listed[0] != first {
		t.Fatalf("listed %v, want %v", listed, first)
	}

	expect(t, "stop", request(t, a, "POST", "/v1/stop", attempt, nil), http.StatusOK)
	if _, err := os.Stat(filepath.Join(config.DataDir, "jobs", "j-000000000001", "a1", "stop")); err != nil {
		t.Fatal(err)
	}
	expect(t, "kill", request(t, a, "POST", "/v1/kill", attempt, nil), http.StatusOK)
	if exists(first.Pid) {
		t.Fatal("the kill was confirmed while the rank existed")
	}
	if report := <-reports; report.Process != first || report.Signal != "killed" {
		t.Fatalf("exit report %+v of %+v", report, first)
	}
	expect(t, "launch of a killed attempt", request(t, a, "POST", "/v1/launch", launch("a1", 2), nil), http.StatusConflict)
	expect(t, "launch of the next attempt", request(t, a, "POST", "/v1/launch", launch("a2", 0), nil), http.StatusOK)
	attempt.AttemptID = "a2"
	expect(t, "last kill", request(t, a, "POST", "/v1/kill", attempt, nil), http.StatusOK)
}

func TestSuccessorEndsTheRanksOfADeadAgent(t *testing.T) {
	config, reports := node(t)
	var orphan wire.Process
	expect(t, "launch", request(t, New(config), "POST", "/v1/launch", launch("a1", 3), &orphan), http.StatusOK)
	// A launch returns before the kernel shows the arguments of the new process.
	started := filepath.Join(config.DataDir, "jobs", orphan.JobID, orphan.AttemptID, "started")
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
		if _, err := os.Stat(started); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the rank does not run")
		}
	}

	successor := New(config)
	info, ok := successor.identify(orphan.Pid)
	info.StartedMs = orphan.StartedMs
	if !ok || info != orphan {
		t.Fatalf("identified %+v as %+v", orphan, info)
	}
	if err := successor.Reclaim(); err != nil {
		t.Fatal(err)
	}
	if report := <-reports; report.Signal != "killed" {
		t.Fatalf("exit report %+v", report)
	}
	expect(t, "kill of the attempt", request(t, successor, "POST", "/v1/kill",
		wire.AttemptRequest{JobID: orphan.JobID, AttemptID: orphan.AttemptID}, nil), http.StatusOK)
	if exists(orphan.Pid) {
		t.Fatal("the rank of the dead agent is still there")
	}
	expect(t, "launch of its attempt", request(t, successor, "POST", "/v1/launch", launch("a1", 3), nil), http.StatusConflict)
}
