// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package ckpt discovers and prunes checkpoints on the shared volume.
package ckpt

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// Checkpoint is one committed checkpoint directory.
type Checkpoint struct {
	Step        int    `json:"step"`
	WorldSize   int    `json:"world_size"`
	Format      string `json:"format"`
	Path        string `json:"path"`
	CommittedMs int64  `json:"committed_unix_ms"`
}

// Catalog lists checkpoints below <root>/<job_id>/step-<n>.
type Catalog struct {
	root string
}

// NewCatalog returns a catalog rooted at the shared checkpoint directory.
func NewCatalog(root string) *Catalog { return &Catalog{root: root} }

// Root is the shared checkpoint root.
func (c *Catalog) Root() string { return c.root }

// JobDir is the per-job checkpoint directory.
func (c *Catalog) JobDir(jobID string) string { return filepath.Join(c.root, jobID) }

func stepDirs(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var names []string
	for _, entry := range entries {
		if entry.IsDir() && strings.HasPrefix(entry.Name(), "step-") {
			names = append(names, entry.Name())
		}
	}
	sort.Strings(names)
	return names, nil
}

// List returns the job's checkpoints that have a manifest, oldest first.
func (c *Catalog) List(jobID string) ([]Checkpoint, error) {
	names, err := stepDirs(c.JobDir(jobID))
	if err != nil {
		return nil, err
	}
	out := []Checkpoint{}
	for _, name := range names {
		step, err := strconv.Atoi(strings.TrimPrefix(name, "step-"))
		if err != nil {
			continue
		}
		dir := filepath.Join(c.JobDir(jobID), name)
		manifestPath := filepath.Join(dir, "manifest.json")
		info, err := os.Stat(manifestPath)
		if err != nil {
			continue
		}
		cp := Checkpoint{Step: step, Path: dir, CommittedMs: info.ModTime().UnixMilli()}
		if raw, err := os.ReadFile(manifestPath); err == nil {
			var manifest struct {
				Format    string `json:"format"`
				WorldSize int    `json:"world_size"`
			}
			if json.Unmarshal(raw, &manifest) == nil {
				cp.Format = manifest.Format
				cp.WorldSize = manifest.WorldSize
			}
		}
		out = append(out, cp)
	}
	return out, nil
}

// LatestStep is the newest listed checkpoint, or nil when there is none.
func (c *Catalog) LatestStep(jobID string) *int {
	list, err := c.List(jobID)
	if err != nil || len(list) == 0 {
		return nil
	}
	step := list[len(list)-1].Step
	return &step
}
