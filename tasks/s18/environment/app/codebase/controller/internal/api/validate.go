// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"errors"
	"strings"

	"osprey/controller/internal/jobs"
)

// validateSpec checks a submitted job and fills defaults.
func validateSpec(spec *jobs.Spec, workers int) error {
	if spec.WorldSize < 1 || spec.WorldSize > workers {
		return errors.New("world_size must be between 1 and the number of workers")
	}
	if spec.MaxSteps <= 0 {
		return errors.New("max_steps must be positive")
	}
	if spec.Seed < 0 {
		return errors.New("seed must be non-negative")
	}
	if spec.Checkpoint.IntervalSteps <= 0 {
		return errors.New("checkpoint.interval_steps must be positive")
	}
	if spec.Checkpoint.KeepLast == 0 {
		spec.Checkpoint.KeepLast = 3
	}
	if spec.Model.MemoryLog2Rows == 0 {
		spec.Model.MemoryLog2Rows = 18
	}
	if spec.Model.MemoryWarmupSteps == 0 {
		spec.Model.MemoryWarmupSteps = 20
	}
	spec.Name = strings.TrimSpace(spec.Name)
	if spec.Name == "" {
		spec.Name = "osprey"
	}
	return nil
}
