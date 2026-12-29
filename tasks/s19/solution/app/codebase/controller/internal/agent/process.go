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

var determinismEnv = []string{
	"OMP_NUM_THREADS=1", "MKL_NUM_THREADS=1", "MKL_CBWR=AVX2",
	"ATEN_CPU_CAPABILITY=avx2", "ONEDNN_MAX_CPU_ISA=AVX2", "PYTHONHASHSEED=0",
}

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
		"HERON_STAGES=" + strconv.Itoa(req.Stages),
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
	if req.ReplacesPID != 0 {
		env = append(env, "HERON_REPLACES_PID="+strconv.Itoa(req.ReplacesPID))
	}
	if sock := a.cfg.Topology.AuditSocket; sock != "" {
		env = append(env, "HERON_AUDIT_SOCKET="+sock)
	}
	if value := os.Getenv("HERON_EXPERIMENTAL_RECOMPUTE"); value != "" {
		env = append(env, "HERON_EXPERIMENTAL_RECOMPUTE="+value)
	}
	return append(env, determinismEnv...)
}

// launch starts the stage process and its watchdog sidecar.
func (a *Agent) launch(req agentapi.LaunchRequest) (*stageProc, error) {
	if req.Stage < 0 || req.Stage >= req.Stages {
		return nil, fmt.Errorf("stage %d of %d", req.Stage, req.Stages)
	}
	jobDir := filepath.Join(a.cfg.StateDir, "jobs", req.JobID)
	if err := os.MkdirAll(jobDir, 0o755); err != nil {
		return nil, err
	}
	specPath := filepath.Join(jobDir, "spec.json")
	if err := os.WriteFile(specPath, req.Spec, 0o644); err != nil {
		return nil, err
	}
	beaconDir := filepath.Join(BeaconRoot, req.JobID, req.AttemptID)
	logPath := filepath.Join(jobDir, fmt.Sprintf("stage-%d.log", req.Stage))
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(a.cfg.Topology.Python, "-m", "heron.stage_main")
	cmd.Env = a.stageEnv(req, specPath, beaconDir)
	cmd.Dir = jobDir
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		logFile.Close()
		return nil, err
	}
	proc := &stageProc{jobID: req.JobID, attemptID: req.AttemptID, stage: req.Stage, cmd: cmd, started: time.Now(), done: make(chan struct{})}
	proc.watchdog = a.startWatchdog(req, beaconDir, logFile)
	a.mu.Lock()
	a.procs[procKey(req.JobID, req.Stage)] = proc
	a.mu.Unlock()
	log.Printf("started %s stage %d attempt %s pid %d", req.JobID, req.Stage, req.AttemptID, cmd.Process.Pid)
	go a.sample(proc, beaconDir)
	go a.wait(proc, logFile)
	go a.report(agentapi.StageReport{Kind: agentapi.ReportStarted, JobID: req.JobID, AttemptID: req.AttemptID,
		Stage: req.Stage, PID: cmd.Process.Pid})
	return proc, nil
}

func (a *Agent) startWatchdog(req agentapi.LaunchRequest, beaconDir string, logFile *os.File) *exec.Cmd {
	if a.cfg.WatchdogBin == "" {
		return nil
	}
	beacon := filepath.Join(beaconDir, fmt.Sprintf("stage-%d.beacon", req.Stage))
	cmd := exec.Command(a.cfg.WatchdogBin,
		"--beacon", beacon,
		"--job", req.JobID,
		"--stage", strconv.Itoa(req.Stage),
		"--stall-timeout-ms", strconv.FormatInt(a.cfg.StallTimeout.Milliseconds(), 10),
		"--poll-ms", "1000",
		"--report-url", fmt.Sprintf("http://127.0.0.1:%d/v1/watchdog", agentapi.AgentPort))
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		log.Printf("watchdog for %s stage %d did not start: %v", req.JobID, req.Stage, err)
		return nil
	}
	go func() {
		_ = cmd.Wait()
	}()
	return cmd
}

func (a *Agent) wait(proc *stageProc, logFile *os.File) {
	_ = proc.cmd.Wait()
	exitCode, signal := 0, 0
	if state := proc.cmd.ProcessState; state != nil {
		if status, ok := state.Sys().(syscall.WaitStatus); ok && status.Signaled() {
			exitCode, signal = -1, int(status.Signal())
		} else {
			exitCode = state.ExitCode()
		}
	}
	if proc.watchdog != nil && proc.watchdog.Process != nil {
		_ = proc.watchdog.Process.Kill()
	}
	logFile.Close()
	key := procKey(proc.jobID, proc.stage)
	a.mu.Lock()
	if current, ok := a.procs[key]; ok && current == proc {
		delete(a.procs, key)
	}
	a.mu.Unlock()
	close(proc.done)
	log.Printf("%s stage %d pid %d exited code=%d signal=%d", proc.jobID, proc.stage, proc.cmd.Process.Pid,
		exitCode, signal)
	a.report(agentapi.StageReport{Kind: agentapi.ReportExited, JobID: proc.jobID, AttemptID: proc.attemptID,
		Stage: proc.stage, PID: proc.cmd.Process.Pid, ExitCode: exitCode, Signal: signal})
}

// Sample the registered child's VmHWM even while it imports torch or is stopped.
func (a *Agent) sample(proc *stageProc, beaconDir string) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	last := uint64(0)
	changed := proc.started
	for {
		select {
		case <-proc.done:
			return
		case <-ticker.C:
		}
		var peak int64
		data, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", proc.cmd.Process.Pid))
		if err != nil {
			continue
		}
		for _, line := range strings.Split(string(data), "\n") {
			fields := strings.Fields(line)
			if len(fields) > 1 && fields[0] == "VmHWM:" {
				peak, _ = strconv.ParseInt(fields[1], 10, 64)
				peak *= 1024
				break
			}
		}
		phase := "init"
		var peer *int
		beacon, err := os.ReadFile(filepath.Join(beaconDir, fmt.Sprintf("stage-%d.beacon", proc.stage)))
		if err == nil && len(beacon) >= 38 && string(beacon[:4]) == "HBCN" && binary.LittleEndian.Uint32(beacon[8:12]) == uint32(proc.cmd.Process.Pid) {
			tag := binary.LittleEndian.Uint64(beacon[28:36])
			if tag != last {
				last = tag
				changed = time.Now()
			}
			phases := []string{"init", "rendezvous", "compute", "send", "recv", "collective", "checkpoint", "eval", "idle"}
			if int(beacon[36]) < len(phases) {
				phase = phases[beacon[36]]
			}
			if beacon[37] > 0 && beacon[37] <= 4 {
				v := int(beacon[37]) - 1
				peer = &v
			}
		}
		a.report(agentapi.StageReport{Kind: "sample", PID: proc.cmd.Process.Pid, JobID: proc.jobID, AttemptID: proc.attemptID, Stage: proc.stage, PeakRSSBytes: peak, ProgressAgeMs: float64(time.Since(changed).Milliseconds()), Phase: phase, Peer: peer})
	}
}
