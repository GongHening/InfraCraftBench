// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package agent runs on every worker node and manages local rank processes.
package agent

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"syscall"
	"time"

	"osprey/controller/internal/wire"
)

// Config holds node-local paths and endpoints.
type Config struct {
	NodeID        string
	Python        string
	Workload      string
	AppRoot       string
	DataDir       string
	CkptRoot      string
	CkptdSocket   string
	ControllerURL string
}

type process struct {
	info wire.Process
	cmd  *exec.Cmd
}

// Agent launches and kills rank processes on request of the controller.
type Agent struct {
	cfg    Config
	client *http.Client
	mu     sync.Mutex
	procs  map[string]*process
}

// New creates an agent.
func New(cfg Config) *Agent {
	return &Agent{cfg: cfg, client: &http.Client{Timeout: 10 * time.Second}, procs: map[string]*process{}}
}

func key(attempt string, rank int) string { return attempt + "/" + strconv.Itoa(rank) }

func writeJSON(w http.ResponseWriter, status int, value interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		log.Printf("write response: %v", err)
	}
}

// Handler exposes the agent API.
func (a *Agent) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/launch", a.launch)
	mux.HandleFunc("POST /v1/kill", a.kill)
	mux.HandleFunc("POST /v1/stop", a.stop)
	mux.HandleFunc("GET /v1/processes", a.list)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]interface{}{"ok": true, "node_id": a.cfg.NodeID})
	})
	return mux
}

func (a *Agent) environment(req wire.LaunchRequest, jobFile string) []string {
	env := []string{
		"PATH=/usr/local/bin:/usr/bin:/bin",
		"LANG=C.UTF-8",
		"HOME=" + a.cfg.DataDir,
		"OMP_NUM_THREADS=1",
		"MKL_NUM_THREADS=1",
		"MKL_CBWR=AVX2",
		"ATEN_CPU_CAPABILITY=avx2",
		"ONEDNN_MAX_CPU_ISA=AVX2",
		"PYTHONHASHSEED=0",
		"PYTHONPATH=" + filepath.Join(a.cfg.AppRoot, "codebase"),
		"OSPREY_JOB_FILE=" + jobFile,
		"OSPREY_RANK=" + strconv.Itoa(req.Rank),
		"OSPREY_WORLD_SIZE=" + strconv.Itoa(req.WorldSize),
		"OSPREY_MASTER_ADDR=" + req.MasterAddr,
		"OSPREY_MASTER_PORT=" + strconv.Itoa(req.MasterPort),
		"OSPREY_NODE_ID=" + a.cfg.NodeID,
		"OSPREY_API=" + a.cfg.ControllerURL,
		"OSPREY_CKPT_ROOT=" + a.cfg.CkptRoot,
		"OSPREY_CKPTD_SOCKET=" + a.cfg.CkptdSocket,
		"OSPREY_CONTROL_DIR=" + filepath.Join(a.cfg.DataDir, "control"),
	}
	if req.ResumeStep != nil {
		env = append(env, "OSPREY_RESUME_STEP="+strconv.Itoa(*req.ResumeStep))
	}
	return env
}

func (a *Agent) launch(w http.ResponseWriter, r *http.Request) {
	var req wire.LaunchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := os.Remove(filepath.Join(a.cfg.DataDir, "control", req.JobID+".stop")); err != nil && !os.IsNotExist(err) {
        writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
        return
    }
    dir := filepath.Join(a.cfg.DataDir, "jobs", req.JobID, req.AttemptID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	jobFile := filepath.Join(dir, "job.json")
	raw, err := json.MarshalIndent(req.Job, "", "  ")
	if err == nil {
		err = os.WriteFile(jobFile, raw, 0o644)
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	logDir := filepath.Join(a.cfg.DataDir, "logs")
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	logPath := filepath.Join(logDir, fmt.Sprintf("%s-%s-r%d.log", req.JobID, req.AttemptID, req.Rank))
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	cmd := exec.Command(a.cfg.Python, filepath.Join(a.cfg.Workload, "train.py"), "--job", jobFile)
	cmd.Env = a.environment(req, jobFile)
	cmd.Dir = dir
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		logFile.Close()
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	p := &process{cmd: cmd, info: wire.Process{JobID: req.JobID, AttemptID: req.AttemptID, Rank: req.Rank,
		Pid: cmd.Process.Pid, StartedMs: time.Now().UnixMilli()}}
	a.mu.Lock()
	a.procs[key(req.AttemptID, req.Rank)] = p
	a.mu.Unlock()
	go a.wait(p, logFile)
	writeJSON(w, http.StatusCreated, p.info)
}

func (a *Agent) wait(p *process, logFile *os.File) {
	err := p.cmd.Wait()
	logFile.Close()
	report := wire.ExitReport{JobID: p.info.JobID, AttemptID: p.info.AttemptID, Rank: p.info.Rank,
		Node: a.cfg.NodeID, Pid: p.info.Pid}
	if err != nil {
		if exitErr, ok := err.(*exec.ExitError); ok {
			if status, ok := exitErr.Sys().(syscall.WaitStatus); ok && status.Signaled() {
				report.Signal = status.Signal().String()
			} else {
				report.ExitCode = exitErr.ExitCode()
			}
		} else {
			report.ExitCode = -1
			report.Signal = err.Error()
		}
	}
	a.mu.Lock()
	delete(a.procs, key(p.info.AttemptID, p.info.Rank))
	a.mu.Unlock()
	raw, err := json.Marshal(report)
	if err != nil {
		return
	}
	url := a.cfg.ControllerURL + "/internal/jobs/" + p.info.JobID + "/exits"
	for attempt := 0; attempt < 5; attempt++ {
		resp, err := a.client.Post(url, "application/json", bytes.NewReader(raw))
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode/100 == 2 {
				return
			}
		}
		time.Sleep(time.Duration(attempt+1) * time.Second)
	}
	log.Printf("could not report exit of %s rank %d", p.info.AttemptID, p.info.Rank)
}

func (a *Agent) kill(w http.ResponseWriter, r *http.Request) {
	var req wire.KillRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	a.mu.Lock()
	var targets []int
	for _, p := range a.procs {
		if p.info.JobID == req.JobID && (req.AttemptID == "" || p.info.AttemptID == req.AttemptID) {
			targets = append(targets, p.info.Pid)
		}
	}
	a.mu.Unlock()
	for _, pid := range targets {
		group := pid
		if err := syscall.Kill(-group, syscall.SIGKILL); err != nil && err != syscall.ESRCH {
            log.Printf("SIGKILL %d: %v", group, err)
        }
	}
	writeJSON(w, http.StatusOK, map[string]int{"signalled": len(targets)})
}

func (a *Agent) stop(w http.ResponseWriter, r *http.Request) {
	var req wire.StopRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.JobID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "job_id required"})
		return
	}
	dir := filepath.Join(a.cfg.DataDir, "control")
	err := os.MkdirAll(dir, 0o755)
	if err == nil {
		err = os.WriteFile(filepath.Join(dir, req.JobID+".stop"), []byte(time.Now().UTC().Format(time.RFC3339)), 0o644)
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"stopping": true})
}

func (a *Agent) list(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	out := make([]wire.Process, 0, len(a.procs))
	for _, p := range a.procs {
		out = append(out, p.info)
	}
	a.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Pid < out[j].Pid })
	writeJSON(w, http.StatusOK, out)
}
