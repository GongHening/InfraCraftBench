// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package controller

import (
	"encoding/json"
	"fmt"
	"heron/internal/store"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

type checkpoint struct {
	Step     int    `json:"step"`
	Attempt  string `json:"attempt_id"`
	Manifest string `json:"manifest"`
	Created  int64  `json:"committed_unix_ms"`
}

func (c *Controller) catalog(job store.Job) []checkpoint {
	root := filepath.Join(c.cfg.Topology.CkptRoot, job.ID)
	files, _ := filepath.Glob(filepath.Join(root, "manifests", "????????.json"))
	out := []checkpoint{}
	for _, path := range files {
		var m struct {
			Step    int    `json:"step"`
			Attempt string `json:"attempt_id"`
			Created int64  `json:"created_unix_ms"`
		}
		body, err := os.ReadFile(path)
		if err != nil || json.Unmarshal(body, &m) != nil || m.Attempt == "" || fmt.Sprintf("%08d.json", m.Step) != filepath.Base(path) {
			continue
		}
		out = append(out, checkpoint{m.Step, m.Attempt, "manifests/" + filepath.Base(path), m.Created})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Step < out[j].Step })
	return out
}
func (c *Controller) latestCheckpoint(job store.Job) (int, bool) {
	rows := c.catalog(job)
	if len(rows) == 0 {
		return 0, false
	}
	return rows[len(rows)-1].Step, true
}

func (c *Controller) reconcileCatalog(job store.Job) {
	root := filepath.Join(c.cfg.Topology.CkptRoot, job.ID)
	commits := c.catalog(job)
	keep := job.Spec.Normalized().Checkpoint.Keep
	previous, _ := c.events.Page(job.ID, 0, 1<<30)
	seen := map[string]bool{}
	for _, e := range previous {
		if e.AttemptID != nil {
			seen[fmt.Sprintf("%s/%s/%v", e.Type, *e.AttemptID, e.Details["step"])] = true
		}
	}
	retained := map[string]bool{}
	// A recovery attempt can recreate an earlier step while a manifest
	// from a previous attempt is still retained. Only this attempt's own
	// commits establish which of its step directories are finished.
	publishedByCurrentAttempt := -1
	for n, row := range commits {
		if row.Attempt == job.AttemptID {
			publishedByCurrentAttempt = row.Step
		}
		key := fmt.Sprintf("checkpoint_committed/%s/%d", row.Attempt, row.Step)
		if !seen[key] {
			c.events.Append(job.ID, row.Attempt, "checkpoint_committed", map[string]any{"step": row.Step, "manifest": row.Manifest})
		}
		dir := fmt.Sprintf("shards/%08d/%s", row.Step, row.Attempt)
		if n < len(commits)-keep {
			if os.Remove(filepath.Join(root, row.Manifest)) == nil {
				f, err := os.Open(filepath.Join(root, "manifests"))
				if err == nil {
					_ = f.Sync()
					f.Close()
				}
			}
		} else {
			retained[dir] = true
		}
	}
	notices, _ := filepath.Glob(filepath.Join(root, "meta", "rejected-*.json"))
	for _, path := range notices {
		var n struct {
			Step    int    `json:"step"`
			Attempt string `json:"attempt_id"`
			Reason  string `json:"reason"`
		}
		data, err := os.ReadFile(path)
		if err != nil || json.Unmarshal(data, &n) != nil {
			continue
		}
		key := fmt.Sprintf("checkpoint_rejected/%s/%d", n.Attempt, n.Step)
		if !seen[key] {
			c.events.Append(job.ID, n.Attempt, "checkpoint_rejected", map[string]any{"step": n.Step, "reason": n.Reason})
		}
		os.Remove(path)
	}
	dirs, _ := filepath.Glob(filepath.Join(root, "shards", "????????", "*"))
	for _, dir := range dirs {
		relative, err := filepath.Rel(root, dir)
		if err != nil || retained[relative] {
			continue
		}
		attempt := filepath.Base(dir)
		step, err := strconv.Atoi(filepath.Base(filepath.Dir(dir)))
		if err != nil {
			continue
		}
		if job.State.Terminal() || attempt != job.AttemptID || step <= publishedByCurrentAttempt {
			os.RemoveAll(dir)
		}
	}
	temps, _ := filepath.Glob(filepath.Join(root, "manifests", ".tmp-*"))
	for _, path := range temps {
		if job.State.Terminal() || !strings.HasSuffix(path, "-"+job.AttemptID) {
			os.Remove(path)
		}
	}
}
