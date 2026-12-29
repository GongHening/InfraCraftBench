// clock.go adds the per-process CLOCK_REALTIME offset fault primitive (spec
// §19.4 "clock skew") to idnode, backed by internal/clockskew.
//
//	POST /grader/clock {"offset_ms": N}   |N| <= 200; shift every process of
//	                                      every service by N ms and remember it
//	GET  /grader/clock                    current offset and the per-process
//	                                      reports, including call counters
//
// The injection (ptrace stop + vDSO rewrite) runs in a short-lived HELPER
// subprocess (idnode re-exec'd with clockHelperArg), never in idnode itself.
// The reason is a hard interaction: idnode supervises each service with Go's
// os/exec cmd.Wait(), and a ptrace stop taken by idnode's own thread is also
// observed by that cmd.Wait(), which then returns a spurious "trace/breakpoint
// trap" and breaks supervision. A separate tracer process keeps the ptrace
// stops away from idnode's waiter: the service's stops are reported to the
// helper (its tracer), while the service's eventual real exit still reaches
// idnode (its parent). In the grading VM the helper inherits idnode's
// CAP_SYS_PTRACE and so can trace the uid-1000 service processes.
//
// GET uses clockskew.Probe in-process: it only reads /proc/<pid>/mem, needs no
// ptrace stop, and so does not disturb supervision.
//
// After idnode (re)starts a service while an offset is in effect, it re-applies
// the offset over the first ~2 s of the process's life so a wrapper script that
// execs the real server (which gets a fresh, unpatched vDSO on exec) is still
// caught. clockskew.Apply is idempotent: a re-apply to an already-patched
// process just rewrites the offset word.
package main

import (
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"time"

	"infracraftbench/tools/internal/clockskew"
)

const clockHelperArg = "__clockskew-apply"

type clockController struct {
	mu       sync.Mutex // serializes injection sessions
	offsetNs int64      // offset currently in effect (0 = real time)
}

var clk = &clockController{}

func (c *clockController) currentNs() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.offsetNs
}

// clockHelperMain is the helper entry point: idnode re-exec'd as
//
//	idnode __clockskew-apply <offsetNs> <pid> [pid...]
//
// It applies the offset to each pid and prints a JSON array of
// clockskew.Report to stdout. It has no os/exec children of its own, so its
// ptrace waits never race with a supervisor.
func clockHelperMain(args []string) {
	if len(args) < 2 {
		os.Exit(2)
	}
	offsetNs, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil {
		os.Exit(2)
	}
	reps := []clockskew.Report{}
	for _, ps := range args[1:] {
		pid, err := strconv.Atoi(ps)
		if err != nil {
			continue
		}
		r, err := clockskew.Apply(pid, offsetNs)
		if err != nil {
			r.Err = err.Error()
		}
		reps = append(reps, r)
	}
	json.NewEncoder(os.Stdout).Encode(reps)
}

// applyTree applies offsetNs to pid and all its descendants via one helper
// subprocess, returning a report per pid. The caller holds c.mu.
func applyTree(pid int, offsetNs int64) []clockskew.Report {
	pids := append([]int{pid}, descendants(pid)...)
	args := make([]string, 0, len(pids)+2)
	args = append(args, clockHelperArg, strconv.FormatInt(offsetNs, 10))
	for _, p := range pids {
		args = append(args, strconv.Itoa(p))
	}
	out, err := exec.Command("/proc/self/exe", args...).Output()
	if err != nil {
		reps := make([]clockskew.Report, 0, len(pids))
		for _, p := range pids {
			reps = append(reps, clockskew.Report{PID: p, Err: "clock helper: " + err.Error()})
		}
		return reps
	}
	var reps []clockskew.Report
	if jerr := json.Unmarshal(out, &reps); jerr != nil {
		return []clockskew.Report{{PID: pid, Err: "clock helper output: " + jerr.Error()}}
	}
	return reps
}

// onStart is invoked by agent.start after a service process is (re)started. If
// an offset is in effect it re-applies it over the first ~2 s so that a wrapper
// that execs the real server, and any children spawned at startup, are covered.
func (c *clockController) onStart(s *service) {
	if c.currentNs() == 0 {
		return
	}
	go func() {
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			off := c.currentNs()
			if off == 0 {
				return
			}
			s.mu.Lock()
			pid, state := s.pid, s.state
			s.mu.Unlock()
			if state == "running" && pid > 0 {
				c.mu.Lock()
				applyTree(pid, off)
				c.mu.Unlock()
			}
			time.Sleep(200 * time.Millisecond)
		}
	}()
}

func (a *agent) runningPids() map[string]int {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := map[string]int{}
	for name, s := range a.svcs {
		v := s.view()
		if v.State == "running" && v.Pid > 0 {
			out[name] = v.Pid
		}
	}
	return out
}

// clockSet handles POST /grader/clock: set and apply the offset to every
// process of every running service.
func (a *agent) clockSet(w http.ResponseWriter, r *http.Request) {
	var req struct {
		OffsetMs int `json:"offset_ms"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	if req.OffsetMs < -200 || req.OffsetMs > 200 {
		http.Error(w, "offset_ms out of range (|offset_ms| <= 200)", 400)
		return
	}
	offsetNs := int64(req.OffsetMs) * 1_000_000
	pids := a.runningPids()
	clk.mu.Lock()
	clk.offsetNs = offsetNs
	services := map[string][]clockskew.Report{}
	for name, pid := range pids {
		services[name] = applyTree(pid, offsetNs)
	}
	clk.mu.Unlock()
	a.event("", "clock", 0, jsonField("offset_ms", req.OffsetMs))
	writeJSON(w, 200, map[string]any{"offset_ms": req.OffsetMs, "services": services,
		"time_ms": time.Now().UnixMilli()})
}

// clockGet handles GET /grader/clock: report the current offset and the live
// per-process hook state (including call counters) without stopping anything.
func (a *agent) clockGet(w http.ResponseWriter, r *http.Request) {
	pids := a.runningPids()
	clk.mu.Lock()
	offsetNs := clk.offsetNs
	clk.mu.Unlock()
	services := map[string][]clockskew.Report{}
	for name, pid := range pids {
		reps := []clockskew.Report{}
		for _, p := range append([]int{pid}, descendants(pid)...) {
			rp, err := clockskew.Probe(p)
			if err != nil {
				rp.Err = err.Error()
			}
			reps = append(reps, rp)
		}
		services[name] = reps
	}
	writeJSON(w, 200, map[string]any{"offset_ms": offsetNs / 1_000_000, "services": services,
		"time_ms": time.Now().UnixMilli()})
}

func jsonField(k string, v int) string {
	b, _ := json.Marshal(map[string]int{k: v})
	return string(b)
}
