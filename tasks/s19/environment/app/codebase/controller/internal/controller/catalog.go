// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package controller

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"heron/internal/store"
)

type stageCheckpoint struct {
	Stage      int  `json:"stage"`
	LatestStep *int `json:"latest_step"`
}

func (c *Controller) stageDir(job store.Job, stage int) string {
	return filepath.Join(c.cfg.Topology.CkptRoot, job.Spec.Name, fmt.Sprintf("stage-%d", stage))
}

func readLatest(dir string) (int, bool) {
	data, err := os.ReadFile(filepath.Join(dir, "LATEST"))
	if err != nil {
		return 0, false
	}
	step, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil {
		return 0, false
	}
	return step, true
}

func (c *Controller) stageCheckpoints(job store.Job) []stageCheckpoint {
	out := make([]stageCheckpoint, 0, stages)
	for stage := 0; stage < stages; stage++ {
		entry := stageCheckpoint{Stage: stage}
		if step, ok := readLatest(c.stageDir(job, stage)); ok {
			value := step
			entry.LatestStep = &value
		}
		out = append(out, entry)
	}
	return out
}

// latestCheckpoint is the newest step that any stage of the job has saved.
func (c *Controller) latestCheckpoint(job store.Job) (int, bool) {
	best, found := 0, false
	for stage := 0; stage < stages; stage++ {
		if step, ok := readLatest(c.stageDir(job, stage)); ok && (!found || step > best) {
			best, found = step, true
		}
	}
	return best, found
}
