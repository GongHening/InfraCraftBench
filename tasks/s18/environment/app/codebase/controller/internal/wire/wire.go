// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package wire holds the JSON messages exchanged between controller and agents.
package wire

// LaunchRequest asks an agent to start one rank of an attempt.
type LaunchRequest struct {
	JobID      string                 `json:"job_id"`
	AttemptID  string                 `json:"attempt_id"`
	Rank       int                    `json:"rank"`
	WorldSize  int                    `json:"world_size"`
	MasterAddr string                 `json:"master_addr"`
	MasterPort int                    `json:"master_port"`
	ResumeStep *int                   `json:"resume_step"`
	Job        map[string]interface{} `json:"job"`
}

// KillRequest terminates every local rank of an attempt (or of the job when AttemptID is empty).
type KillRequest struct {
	JobID     string `json:"job_id"`
	AttemptID string `json:"attempt_id"`
}

// StopRequest asks running ranks to stop at their next step boundary.
type StopRequest struct {
	JobID string `json:"job_id"`
}

// ExitReport is posted by an agent when a rank process ends.
type ExitReport struct {
	JobID     string `json:"job_id"`
	AttemptID string `json:"attempt_id"`
	Rank      int    `json:"rank"`
	Node      string `json:"node"`
	Pid       int    `json:"pid"`
	ExitCode  int    `json:"exit_code"`
	Signal    string `json:"signal"`
}

// Process describes a rank process known to an agent.
type Process struct {
	JobID     string `json:"job_id"`
	AttemptID string `json:"attempt_id"`
	Rank      int    `json:"rank"`
	Pid       int    `json:"pid"`
	StartedMs int64  `json:"started_unix_ms"`
}
