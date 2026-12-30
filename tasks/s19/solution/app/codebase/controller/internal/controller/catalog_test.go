// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package controller

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"heron/internal/store"
)

func write(t *testing.T, path string, value any) {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

// listing returns the paths below root that match a pattern.
func listing(t *testing.T, root, pattern string) []string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(root, pattern))
	if err != nil {
		t.Fatal(err)
	}
	for n := range paths {
		if paths[n], err = filepath.Rel(root, paths[n]); err != nil {
			t.Fatal(err)
		}
	}
	return paths
}

func TestCheckpointHistoryAndRetention(t *testing.T) {
	agents := &fakeAgents{}
	c := newController(t, newConfig(t), agents)
	job := running(t, c, agents, "pipeline")
	root, current := c.jobDir(job), job.AttemptID
	commit := func(step int, attempt string) {
		write(t, filepath.Join(root, fmt.Sprintf("manifests/%08d.json", step)),
			map[string]any{"step": step, "attempt_id": attempt, "created_unix_ms": 1})
	}
	shard := func(step int, attempt string) {
		write(t, filepath.Join(root, fmt.Sprintf("shards/%08d/%s/stage-0/extra.json", step, attempt)), nil)
	}
	// The current attempt went on from step 3 of an older one after 5 had been
	// rejected. It has committed 5, 7 and 9 and is writing 11.
	for _, step := range []int{3, 5, 11} {
		shard(step, "old")
	}
	commit(3, "old")
	for _, step := range []int{5, 7, 9, 11} {
		shard(step, current)
	}
	for _, step := range []int{5, 7, 9} {
		commit(step, current)
	}
	write(t, filepath.Join(root, "manifests/.tmp-00000011-old"), nil)
	write(t, filepath.Join(root, "manifests/.tmp-00000011-"+current), nil)
	write(t, filepath.Join(root, "meta/rejected-x-00000005.json"),
		rejection{Step: 5, Attempt: current, Reason: "checksum_mismatch"})

	c.schedule()
	if got := listing(t, root, "manifests/*.json"); !slices.Equal(got, []string{
		"manifests/00000005.json", "manifests/00000007.json", "manifests/00000009.json"}) {
		t.Errorf("manifests %v", got)
	}
	if got := listing(t, root, "shards/*/*"); !slices.Equal(got, []string{"shards/00000005/" + current,
		"shards/00000007/" + current, "shards/00000009/" + current, "shards/00000011/" + current}) {
		t.Errorf("shards %v", got)
	}
	if got := listing(t, root, "shards/*"); len(got) != 4 {
		t.Errorf("step directories %v", got)
	}
	if got := listing(t, root, "manifests/.tmp-*"); !slices.Equal(got, []string{"manifests/.tmp-00000011-" + current}) {
		t.Errorf("temporary manifests %v", got)
	}
	c.schedule()
	want := []string{"job_submitted", "attempt_started", rejected, committed, committed, committed, committed}
	if got := history(c, job.ID); !slices.Equal(got, want) {
		t.Errorf("events %v", got)
	}

	// Nothing but the retained checkpoints is left of a finished job.
	if _, err := c.jobs.Change(job.ID, func(tx *store.Tx) { finish(tx, store.Cancelled, "") }); err != nil {
		t.Fatal(err)
	}
	c.schedule()
	if got := listing(t, root, "shards/*"); len(got) != 3 {
		t.Errorf("step directories of a finished job %v", got)
	}
	if left := append(listing(t, root, "manifests/.tmp-*"), listing(t, root, "meta")...); len(left) != 0 {
		t.Errorf("left behind %v", left)
	}
}
