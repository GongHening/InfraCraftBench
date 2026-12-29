// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package agentapi defines the controller <-> node agent wire format.
package agentapi

import "encoding/json"

// AgentPort is the HTTP port of every node agent.
const AgentPort = 7401

// LaunchRequest asks an agent to start one stage process.
type LaunchRequest struct {
	JobID       string          `json:"job_id"`
	AttemptID   string          `json:"attempt_id"`
	Stage       int             `json:"stage"`
	Stages      int             `json:"stages"`
	Spec        json.RawMessage `json:"spec"`
	MasterAddr  string          `json:"master_addr"`
	MasterPort  int             `json:"master_port"`
	CkptRoot    string          `json:"ckpt_root"`
	ReplacesPID int             `json:"replaces_pid,omitempty"`
}

// LaunchResponse reports the started process.
type LaunchResponse struct {
	PID     int    `json:"pid"`
	NodeID  string `json:"node_id"`
	Started bool   `json:"started"`
}

// KillRequest asks an agent to signal a stage process.
type KillRequest struct {
	AttemptID string `json:"attempt_id"`
	JobID     string `json:"job_id"`
	Stage     int    `json:"stage"`
	Signal    int    `json:"signal"`
}

// Report kinds sent by agents to the controller.
const (
	ReportStarted = "started"
	ReportExited  = "exited"
	ReportHung    = "hung"
	ReportMetrics = "metrics"
)

// StageReport is an agent observation forwarded to the controller.
type StageReport struct {
	Phase         string   `json:"phase,omitempty"`
	Peer          *int     `json:"peer,omitempty"`
	Kind          string   `json:"kind"`
	Reason        string   `json:"reason,omitempty"`
	Link          []int    `json:"link,omitempty"`
	ProgressAgeMs float64  `json:"progress_age_ms,omitempty"`
	NodeID        string   `json:"node_id"`
	JobID         string   `json:"job_id"`
	AttemptID     string   `json:"attempt_id"`
	Stage         int      `json:"stage"`
	PID           int      `json:"pid,omitempty"`
	ExitCode      int      `json:"exit_code,omitempty"`
	Signal        int      `json:"signal,omitempty"`
	StalledForMs  int64    `json:"stalled_for_ms,omitempty"`
	Step          int      `json:"step,omitempty"`
	StepTimeMs    float64  `json:"step_time_ms,omitempty"`
	BusyMs        float64  `json:"busy_ms,omitempty"`
	PeakRSSBytes  int64    `json:"peak_rss_bytes,omitempty"`
	Loss          *float64 `json:"loss,omitempty"`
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
	JobID        string   `json:"job_id"`
	AttemptID    string   `json:"attempt_id"`
	Stage        int      `json:"stage"`
	Step         int      `json:"step"`
	StepTimeMs   float64  `json:"step_time_ms"`
	BusyMs       float64  `json:"busy_ms"`
	PeakRSSBytes int64    `json:"peak_rss_bytes"`
	Loss         *float64 `json:"loss"`
}
