// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package agentapi defines the controller <-> node agent wire format.
package agentapi

import "encoding/json"

// AgentPort is the HTTP port of every node agent.
const AgentPort = 7401

// ExitPeerLost is the exit status of a stage process whose transfer or
// collective failed because another stage went away (trainer/heron/comm.py).
const ExitPeerLost = 75

// LaunchRequest asks an agent to start one stage process. Job, attempt, stage
// and incarnation identify the launch, and an agent executes each identity at
// most once, however often and however late the request arrives.
type LaunchRequest struct {
	JobID       string          `json:"job_id"`
	Attempt     int             `json:"attempt"`
	AttemptID   string          `json:"attempt_id"`
	Stage       int             `json:"stage"`
	Incarnation int             `json:"incarnation"`
	Nodes       []string        `json:"nodes"` // worker of every stage
	Spec        json.RawMessage `json:"spec"`
	MasterAddr  string          `json:"master_addr"`
	MasterPort  int             `json:"master_port"`
	CkptRoot    string          `json:"ckpt_root"`
}

// LaunchResponse names the process of a launch. Started is false when an
// earlier copy of the request had started it.
type LaunchResponse struct {
	PID     int    `json:"pid"`
	NodeID  string `json:"node_id"`
	Started bool   `json:"started"`
}

// StopRequest ends the attempts of a job up to and including Attempt. The agent
// answers when their processes are gone and refuses their launches from then on.
type StopRequest struct {
	JobID   string `json:"job_id"`
	Attempt int    `json:"attempt"`
}

// Report kinds sent by agents to the controller.
const (
	ReportExited  = "exited"
	ReportHung    = "hung"
	ReportMetrics = "metrics"
	ReportSample  = "sample"
)

// Reasons of a ReportHung.
const (
	ReasonFrozen    = "process_frozen"
	ReasonLinkStall = "link_stall"
)

// StageReport is an agent observation forwarded to the controller.
type StageReport struct {
	Kind          string  `json:"kind"`
	JobID         string  `json:"job_id"`
	AttemptID     string  `json:"attempt_id"`
	Stage         int     `json:"stage"`
	Incarnation   int     `json:"incarnation"`
	NodeID        string  `json:"node_id"`
	PID           int     `json:"pid,omitempty"`
	ExitCode      int     `json:"exit_code,omitempty"`
	Signal        int     `json:"signal,omitempty"`
	Reason        string  `json:"reason,omitempty"`
	Link          []int   `json:"link,omitempty"`
	Phase         string  `json:"phase,omitempty"`
	Peer          *int    `json:"peer,omitempty"`
	ProgressAgeMs float64 `json:"progress_age_ms,omitempty"`
	Step          int     `json:"step,omitempty"`
	StepTimeMs    float64 `json:"step_time_ms,omitempty"`
	BusyMs        float64 `json:"busy_ms,omitempty"`
	PeakRSSBytes  int64   `json:"peak_rss_bytes,omitempty"`
}

// WatchdogReport is what the heron-watchdog sidecar posts to its agent.
type WatchdogReport struct {
	Job          string `json:"job"`
	Stage        int    `json:"stage"`
	PID          int    `json:"pid"`
	Step         uint64 `json:"step"`
	StalledForMs int64  `json:"stalled_for_ms"`
	State        string `json:"state"`
}

// StageMetrics is what a stage process pushes to its agent after each step.
type StageMetrics struct {
	JobID        string  `json:"job_id"`
	AttemptID    string  `json:"attempt_id"`
	Stage        int     `json:"stage"`
	Step         int     `json:"step"`
	StepTimeMs   float64 `json:"step_time_ms"`
	BusyMs       float64 `json:"busy_ms"`
	PeakRSSBytes int64   `json:"peak_rss_bytes"`
}
