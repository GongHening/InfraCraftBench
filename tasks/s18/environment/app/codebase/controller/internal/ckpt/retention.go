// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ckpt

import (
	"log"
	"os"
	"path/filepath"
	"time"
)

// KeepPolicy reports the keep_last setting of every job that may own checkpoints.
type KeepPolicy func() map[string]int

// Retention deletes old checkpoint directories in the background.
type Retention struct {
	catalog  *Catalog
	policy   KeepPolicy
	interval time.Duration
}

// NewRetention creates a pruner that runs every interval.
func NewRetention(catalog *Catalog, policy KeepPolicy, interval time.Duration) *Retention {
	return &Retention{catalog: catalog, policy: policy, interval: interval}
}

// Run prunes until stop is closed.
func (r *Retention) Run(stop <-chan struct{}) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			for jobID, keep := range r.policy() {
				if removed, err := r.Prune(jobID, keep); err != nil {
					log.Printf("retention %s: %v", jobID, err)
				} else if removed > 0 {
					log.Printf("retention %s: removed %d checkpoint(s)", jobID, removed)
				}
			}
		}
	}
}

// Prune keeps the newest `keep` step directories of a job.
func (r *Retention) Prune(jobID string, keep int) (int, error) {
	if keep < 1 {
		keep = 1
	}
	names, err := stepDirs(r.catalog.JobDir(jobID))
	if err != nil || len(names) <= keep {
		return 0, err
	}
	removed := 0
	for _, name := range names[:len(names)-keep] {
		if err := os.RemoveAll(filepath.Join(r.catalog.JobDir(jobID), name)); err != nil {
			return removed, err
		}
		removed++
	}
	return removed, nil
}
