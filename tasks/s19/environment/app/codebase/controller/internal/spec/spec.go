// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package spec parses and validates Heron job specifications.
package spec

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// GlobalBatch is the number of samples in one optimizer step.
const GlobalBatch = 32

var supportedSeqLens = map[int]bool{128: true, 256: true, 512: true, 1024: true}

// JobSpec is the heron/v1 job specification accepted by the controller.
type JobSpec struct {
	APIVersion             string `json:"api_version,omitempty"`
	Name                   string `json:"name"`
	Seed                   uint64 `json:"seed"`
	MaxSteps               int    `json:"max_steps"`
	MicroBatchSize         int    `json:"micro_batch_size"`
	SeqLen                 int    `json:"seq_len"`
	CheckpointEverySeconds int    `json:"checkpoint_every_seconds,omitempty"`
	KeepLast               int    `json:"keep_last,omitempty"`
}

// ValidationError marks a client error in a submitted specification.
type ValidationError struct {
	Reason string
}

func (e *ValidationError) Error() string {
	return "invalid job spec: " + e.Reason
}

func invalid(format string, args ...any) error {
	return &ValidationError{Reason: fmt.Sprintf(format, args...)}
}

// Parse decodes a JSON body strictly and applies defaults.
func Parse(body []byte) (*JobSpec, error) {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	var s JobSpec
	if err := dec.Decode(&s); err != nil {
		return nil, invalid("%v", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, invalid("trailing data after the specification")
	}
	if err := s.normalize(); err != nil {
		return nil, err
	}
	return &s, nil
}

func (s *JobSpec) normalize() error {
	if s.APIVersion == "" {
		s.APIVersion = "heron/v1"
	}
	if s.APIVersion != "heron/v1" {
		return invalid("unsupported api_version %q", s.APIVersion)
	}
	if s.Name == "" || len(s.Name) > 64 {
		return invalid("name must have 1..64 characters")
	}
	if s.MaxSteps < 1 || s.MaxSteps > 100000 {
		return invalid("max_steps must be in 1..100000")
	}
	if s.MicroBatchSize < 1 || s.MicroBatchSize > GlobalBatch {
		return invalid("micro_batch_size must be in 1..%d", GlobalBatch)
	}
	if s.SeqLen == 0 {
		s.SeqLen = 128
	}
	if !supportedSeqLens[s.SeqLen] {
		return invalid("unsupported seq_len %d", s.SeqLen)
	}
	if s.CheckpointEverySeconds == 0 {
		s.CheckpointEverySeconds = 60
	}
	if s.CheckpointEverySeconds < 1 {
		return invalid("checkpoint_every_seconds must be positive")
	}
	if s.KeepLast == 0 {
		s.KeepLast = 3
	}
	if s.KeepLast < 1 || s.KeepLast > 16 {
		return invalid("keep_last must be in 1..16")
	}
	return nil
}

// MicroBatches is the number of micro-batches per optimizer step; the last one
// carries the remainder when micro_batch_size does not divide the global batch.
func (s *JobSpec) MicroBatches() int {
	return (GlobalBatch + s.MicroBatchSize - 1) / s.MicroBatchSize
}
