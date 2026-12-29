// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package jobs holds the persisted job model of the Osprey controller.
package jobs

// State is the lifecycle state of a job.
type State string

// Job states.
const (
	Queued    State = "QUEUED"
	Running   State = "RUNNING"
	Completed State = "COMPLETED"
	Failed    State = "FAILED"
	Cancelled State = "CANCELLED"
)

// Terminal reports whether no further attempts will run.
func (s State) Terminal() bool {
	return s == Completed || s == Failed || s == Cancelled
}

// ModelSpec selects the model size.
type ModelSpec struct {
	MemoryLog2Rows    int `json:"memory_log2_rows"`
	MemoryWarmupSteps int `json:"memory_warmup_steps"`
}

// CheckpointSpec configures periodic checkpoints.
type CheckpointSpec struct {
	IntervalSteps int `json:"interval_steps"`
	KeepLast      int `json:"keep_last"`
}

// InitFrom names a checkpoint to start a new job from.
type InitFrom struct {
	Format string `json:"format"`
	Path   string `json:"path"`
}

// Spec is the submitted job description.
type Spec struct {
	Name       string         `json:"name"`
	Seed       int64          `json:"seed"`
	MaxSteps   int            `json:"max_steps"`
	WorldSize  int            `json:"world_size"`
	Model      ModelSpec      `json:"model"`
	Checkpoint CheckpointSpec `json:"checkpoint"`
	InitFrom   *InitFrom      `json:"init_from,omitempty"`
}

// Attempt is one launch of the full rank cohort.
type Attempt struct {
	ID         string   `json:"id"`
	WorldSize  int      `json:"world_size"`
	ResumeStep *int     `json:"resume_step"`
	Nodes      []string `json:"nodes"`
	StartedMs  int64    `json:"started_unix_ms"`
	EndedMs    int64    `json:"ended_unix_ms,omitempty"`
	Outcome    string   `json:"outcome,omitempty"`
}

// Job is the controller record for a submitted job.
type Job struct {
	ID              string    `json:"id"`
	Spec            Spec      `json:"spec"`
	State           State     `json:"state"`
	Attempts        []Attempt `json:"attempts"`
	Restarts        int       `json:"restarts"`
	LastStep        int       `json:"last_completed_step"`
	CancelRequested bool      `json:"cancel_requested"`
	CreatedMs       int64     `json:"created_unix_ms"`
	Reason          string    `json:"reason,omitempty"`
}

// Current returns the newest attempt, if any.
func (j *Job) Current() *Attempt {
	if len(j.Attempts) == 0 {
		return nil
	}
	return &j.Attempts[len(j.Attempts)-1]
}

// Event is one entry of the job event log.
type Event struct {
	Seq       int64                  `json:"seq"`
	Type      string                 `json:"type"`
	AtMs      int64                  `json:"at_unix_ms"`
	AttemptID string                 `json:"attempt_id,omitempty"`
	Detail    map[string]interface{} `json:"detail"`
}

func (j Job) clone() Job {
	out := j
	out.Attempts = make([]Attempt, len(j.Attempts))
	for i, attempt := range j.Attempts {
		copied := attempt
		copied.Nodes = append([]string(nil), attempt.Nodes...)
		if attempt.ResumeStep != nil {
			step := *attempt.ResumeStep
			copied.ResumeStep = &step
		}
		out.Attempts[i] = copied
	}
	if j.Spec.InitFrom != nil {
		from := *j.Spec.InitFrom
		out.Spec.InitFrom = &from
	}
	return out
}
