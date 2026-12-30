// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package agent

import (
	"encoding/binary"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"heron/internal/agentapi"
)

const (
	sampleInterval   = 250 * time.Millisecond
	watchdogInterval = 500 * time.Millisecond
)

var determinismEnv = []string{
	"OMP_NUM_THREADS=1", "MKL_NUM_THREADS=1", "MKL_CBWR=AVX2",
	"ATEN_CPU_CAPABILITY=avx2", "ONEDNN_MAX_CPU_ISA=AVX2", "PYTHONHASHSEED=0",
}

// phases are the names of the phase byte written by trainer/heron/beacon.py.
var phases = []string{"init", "rendezvous", "compute", "send", "recv", "collective", "checkpoint", "eval", "idle"}

// BeaconRoot is where stage processes publish their progress beacons.
const BeaconRoot = "/dev/shm/heron"

func (a *Agent) stageEnv(req agentapi.LaunchRequest, specPath, beaconDir string) []string {
	env := []string{
		"PATH=/usr/local/bin:/usr/bin:/bin",
		"LANG=C.UTF-8",
		"PYTHONDONTWRITEBYTECODE=1",
		"TORCH_HOME=/data/heron/torch",
		"HOME=/data/heron",
		"HERON_JOB_ID=" + req.JobID,
		"HERON_ATTEMPT_ID=" + req.AttemptID,
		"HERON_STAGE=" + strconv.Itoa(req.Stage),
		"HERON_STAGES=" + strconv.Itoa(len(req.Nodes)),
		"HERON_INCARNATION=" + strconv.Itoa(req.Incarnation),
		"HERON_NODE_ID=" + a.cfg.NodeID,
		"HERON_JOB_SPEC=" + specPath,
		"HERON_MASTER_ADDR=" + req.MasterAddr,
		"HERON_MASTER_PORT=" + strconv.Itoa(req.MasterPort),
		"HERON_CKPT_ROOT=" + req.CkptRoot,
		"HERON_DATASET=" + a.cfg.Topology.Dataset,
		"HERON_RUNTIME_LOCK=" + a.cfg.Topology.RuntimeLock,
		"HERON_BEACON_DIR=" + beaconDir,
		"HERON_AGENT_URL=http://127.0.0.1:" + strconv.Itoa(agentapi.AgentPort),
		"PYTHONPATH=" + a.cfg.Topology.WorkloadDir + ":" + a.cfg.TrainerDir,
	}
	if sock := a.cfg.Topology.AuditSocket; sock != "" {
		env = append(env, "HERON_AUDIT_SOCKET="+sock)
	}
	return append(env, determinismEnv...)
}

// start creates the stage process and its watchdog sidecar.
func (a *Agent) start(id launchID, req agentapi.LaunchRequest) (*stageProc, error) {
	if req.Stage < 0 || req.Stage >= len(req.Nodes) {
		return nil, fmt.Errorf("stage %d of %d", req.Stage, len(req.Nodes))
	}
	jobDir := filepath.Join(a.cfg.StateDir, "jobs", req.JobID)
	if err := os.MkdirAll(jobDir, 0o755); err != nil {
		return nil, err
	}
	specPath := filepath.Join(jobDir, "spec.json")
	if err := os.WriteFile(specPath, req.Spec, 0o644); err != nil {
		return nil, err
	}
	logPath := filepath.Join(jobDir, fmt.Sprintf("stage-%d.log", req.Stage))
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	defer logFile.Close() // the children have their own descriptors
	beaconDir := filepath.Join(BeaconRoot, req.JobID, req.AttemptID)
	cmd := exec.Command(a.cfg.Topology.Python, "-m", "heron.stage_main")
	cmd.Env = a.stageEnv(req, specPath, beaconDir)
	cmd.Dir = jobDir
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	proc := &stageProc{launchID: id, attemptID: req.AttemptID, nodes: req.Nodes, cmd: cmd, started: time.Now(),
		done: make(chan struct{})}
	beacon := filepath.Join(beaconDir, fmt.Sprintf("stage-%d.beacon", req.Stage))
	proc.watchdog = a.startWatchdog(proc, beacon, logFile)
	log.Printf("started %s stage %d incarnation %d pid %d", req.AttemptID, req.Stage, req.Incarnation, proc.pid())
	go a.sample(proc, beacon)
	go a.wait(proc)
	return proc, nil
}

func (a *Agent) startWatchdog(proc *stageProc, beacon string, logFile *os.File) *exec.Cmd {
	if a.cfg.WatchdogBin == "" {
		return nil
	}
	cmd := exec.Command(a.cfg.WatchdogBin,
		"--beacon", beacon,
		"--job", proc.job,
		"--stage", strconv.Itoa(proc.stage),
		"--stall-timeout-ms", strconv.FormatInt(a.cfg.StallTimeout.Milliseconds(), 10),
		"--poll-ms", strconv.FormatInt(watchdogInterval.Milliseconds(), 10),
		"--report-url", fmt.Sprintf("http://127.0.0.1:%d/v1/watchdog", agentapi.AgentPort))
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		log.Printf("watchdog for %s stage %d did not start: %v", proc.attemptID, proc.stage, err)
		return nil
	}
	go func() {
		_ = cmd.Wait()
	}()
	return cmd
}

// kill ends the process group, also when it is stopped, and the sidecar.
func (p *stageProc) kill() {
	if err := syscall.Kill(-p.pid(), syscall.SIGKILL); err != nil && err != syscall.ESRCH {
		log.Printf("killing %s stage %d pid %d: %v", p.attemptID, p.stage, p.pid(), err)
	}
	if p.watchdog != nil {
		_ = p.watchdog.Process.Kill()
	}
}

// wait reaps the process and reports how it ended.
func (a *Agent) wait(proc *stageProc) {
	_ = proc.cmd.Wait()
	report := proc.report(agentapi.ReportExited)
	report.ExitCode = proc.cmd.ProcessState.ExitCode()
	if status, ok := proc.cmd.ProcessState.Sys().(syscall.WaitStatus); ok && status.Signaled() {
		report.Signal = int(status.Signal())
	}
	proc.kill() // whatever is left of its group, and the sidecar
	a.mu.Lock()
	delete(a.procs, proc.pid())
	a.mu.Unlock()
	close(proc.done)
	log.Printf("%s stage %d pid %d exited code=%d signal=%d", proc.attemptID, proc.stage, proc.pid(),
		report.ExitCode, report.Signal)
	a.deliver(report)
}

type processStatus struct {
	stopped bool  // state T: SIGSTOP or another stop signal
	peak    int64 // VmHWM in bytes
}

func readStatus(pid int) (processStatus, error) {
	var status processStatus
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return status, err
	}
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		switch fields[0] {
		case "State:":
			status.stopped = fields[1] == "T"
		case "VmHWM:":
			kib, _ := strconv.ParseInt(fields[1], 10, 64)
			status.peak = kib * 1024
		}
	}
	return status, nil
}

// sample reports memory, phase and progress of a stage for as long as it lives.
// It works from outside the process, so it also sees one that is still importing
// torch and one that is frozen.
func (a *Agent) sample(proc *stageProc, beacon string) {
	ticker := time.NewTicker(sampleInterval)
	defer ticker.Stop()
	progress, changed := uint64(0), proc.started
	var stopped time.Time // begin of the current stop, zero while the process runs
	for {
		select {
		case <-proc.done:
			return
		case <-ticker.C:
		}
		status, err := readStatus(proc.pid())
		if err != nil {
			continue
		}
		report := proc.report(agentapi.ReportSample)
		report.PeakRSSBytes, report.Phase = status.peak, "init"
		data, err := os.ReadFile(beacon)
		if err == nil && len(data) >= 38 && string(data[:4]) == "HBCN" &&
			binary.LittleEndian.Uint32(data[8:12]) == uint32(proc.pid()) {
			if now := binary.LittleEndian.Uint64(data[28:36]); now != progress {
				progress, changed = now, time.Now()
			}
			if int(data[36]) < len(phases) {
				report.Phase = phases[data[36]]
			}
			if peer := int(data[37]) - 1; peer >= 0 && peer < len(proc.nodes) {
				report.Peer = &peer
			}
		}
		report.ProgressAgeMs = float64(time.Since(changed).Milliseconds())
		a.send(report)
		switch {
		case !status.stopped:
			stopped = time.Time{}
		case stopped.IsZero():
			stopped = time.Now()
		case time.Since(stopped) >= a.cfg.StallTimeout:
			report.Kind, report.Reason = agentapi.ReportHung, agentapi.ReasonFrozen
			a.send(report)
		}
	}
}
