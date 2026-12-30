// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package wire holds the JSON messages exchanged between controller and agents.
package wire

import "encoding/json"

// LaunchRequest asks an agent to start one rank of an attempt.
type LaunchRequest struct {
	JobID      string          `json:"job_id"`
	AttemptID  string          `json:"attempt_id"`
	Rank       int             `json:"rank"`
	WorldSize  int             `json:"world_size"`
	MasterAddr string          `json:"master_addr"`
	MasterPort int             `json:"master_port"`
	ResumePath string          `json:"resume_path"` // a step directory, empty for the canonical initialization
	Job        json.RawMessage `json:"job"`         // the content of the job file
}

// AttemptRequest asks an agent to stop or to kill the rank of an attempt.
type AttemptRequest struct {
	JobID     string `json:"job_id"`
	AttemptID string `json:"attempt_id"`
}

// Process describes a rank process on the node of an agent.
type Process struct {
	JobID     string `json:"job_id"`
	AttemptID string `json:"attempt_id"`
	Rank      int    `json:"rank"`
	Pid       int    `json:"pid"`
	StartedMs int64  `json:"started_unix_ms"`
}

// ExitReport is posted by an agent when a rank process has ended.
type ExitReport struct {
	Process
	ExitCode int    `json:"exit_code"`
	Signal   string `json:"signal"`
}
