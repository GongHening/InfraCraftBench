// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Package spec validates job documents without converting their 63-bit seeds to floats.
package spec

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"slices"
)

const GlobalBatch = 32

var validName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,47}$`)

type Checkpoint struct {
	Interval int `json:"interval_steps"`
	Keep     int `json:"keep_last"`
}

type JobSpec struct {
	APIVersion             string     `json:"api_version"`
	Name                   string     `json:"name"`
	Seed                   uint64     `json:"seed"`
	MaxSteps               int        `json:"max_steps"`
	SeqLen                 int        `json:"seq_len"`
	MicroBatchSize         int        `json:"micro_batch_size,omitempty"`
	CheckpointEverySeconds int        `json:"checkpoint_every_seconds,omitempty"`
	KeepLast               int        `json:"keep_last,omitempty"`
	Stages                 int        `json:"stages,omitempty"`
	Batch                  int        `json:"global_batch,omitempty"`
	Count                  int        `json:"micro_batches,omitempty"`
	Schedule               string     `json:"schedule,omitempty"`
	RecoveryMode           string     `json:"recovery_mode,omitempty"`
	Recompute              bool       `json:"activation_recompute"`
	Checkpoint             Checkpoint `json:"checkpoint"`
}

type ValidationError struct{ Reason string }

func (e *ValidationError) Error() string { return "invalid job spec: " + e.Reason }
func invalid(format string, args ...any) error {
	return &ValidationError{Reason: fmt.Sprintf(format, args...)}
}

func fields(body map[string]json.RawMessage, required, optional []string) error {
	for key, raw := range body {
		if !slices.Contains(required, key) && !slices.Contains(optional, key) {
			return invalid("unexpected field %s", key)
		}
		if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return invalid("null %s", key)
		}
	}
	for _, key := range required {
		if _, ok := body[key]; !ok {
			return invalid("missing %s", key)
		}
	}
	return nil
}

func Parse(body []byte) (*JobSpec, error) {
	var values map[string]json.RawMessage
	if err := json.Unmarshal(body, &values); err != nil || values == nil {
		return nil, invalid("expected job object")
	}
	spec := JobSpec{APIVersion: "heron/v1", Schedule: "1f1b", CheckpointEverySeconds: 60}
	if err := json.Unmarshal(body, &spec); err != nil {
		return nil, invalid("%v", err)
	}
	required := []string{"name", "seed", "max_steps", "seq_len"}
	if !validName.MatchString(spec.Name) || spec.Seed > math.MaxInt64 || spec.MaxSteps < 1 || spec.MaxSteps > 100000 || !slices.Contains([]int{128, 256, 512, 1024}, spec.SeqLen) {
		return nil, invalid("invalid job identity, step count or sequence length")
	}
	switch spec.APIVersion {
	case "heron/v1":
		if err := fields(values, append(required, "micro_batch_size", "keep_last"), []string{"api_version", "checkpoint_every_seconds"}); err != nil {
			return nil, err
		}
		if !slices.Contains([]int{1, 2, 4, 8, 16, 32}, spec.MicroBatchSize) || spec.KeepLast < 1 || spec.KeepLast > 16 || spec.CheckpointEverySeconds < 1 || spec.CheckpointEverySeconds > 86400 {
			return nil, invalid("invalid legacy batch or checkpoint parameters")
		}
	case "heron/v2":
		if err := fields(values, append(required, "api_version", "stages", "global_batch", "micro_batches", "checkpoint"), []string{"schedule", "activation_recompute", "recovery_mode"}); err != nil {
			return nil, err
		}
		if _, supplied := values["recovery_mode"]; supplied {
			if spec.RecoveryMode != "pipeline" && spec.RecoveryMode != "local_stage" {
				return nil, invalid("unsupported recovery_mode")
			}
			if spec.RecoveryMode == "local_stage" && spec.Schedule != "1f1b" {
				return nil, invalid("local stage recovery requires 1f1b")
			}
		}
		var ckpt map[string]json.RawMessage
		if err := json.Unmarshal(values["checkpoint"], &ckpt); err != nil {
			return nil, invalid("invalid checkpoint object")
		}
		if err := fields(ckpt, []string{"interval_steps", "keep_last"}, nil); err != nil {
			return nil, err
		}
		if spec.Stages != 4 || spec.Batch != GlobalBatch || spec.Count < 1 || spec.Count > 32 || (spec.Schedule != "1f1b" && spec.Schedule != "gpipe") || spec.Checkpoint.Interval < 1 || spec.Checkpoint.Interval > 10000 || spec.Checkpoint.Keep < 1 || spec.Checkpoint.Keep > 16 {
			return nil, invalid("invalid pipeline or checkpoint parameters")
		}
	default:
		return nil, invalid("unsupported api_version %q", spec.APIVersion)
	}
	return &spec, nil
}

func (s JobSpec) MicroBatches() int {
	if s.Count != 0 {
		return s.Count
	}
	if s.MicroBatchSize <= 0 {
		return 0
	}
	return GlobalBatch / s.MicroBatchSize
}

func (s JobSpec) Normalized() JobSpec {
	if s.APIVersion != "heron/v2" {
		s.Count = s.MicroBatches()
		s.Stages, s.Batch, s.Schedule = 4, GlobalBatch, "1f1b"
		s.Checkpoint = Checkpoint{Interval: 20, Keep: s.KeepLast}
	}
	s.APIVersion = "heron/v2"
	s.CheckpointEverySeconds, s.KeepLast, s.MicroBatchSize = 0, 0, 0
	return s
}
