// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package controller

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"heron/internal/store"
)

const (
	committed = "checkpoint_committed"
	rejected  = "checkpoint_rejected"
)

// checkpoint is one committed manifest as the API lists it.
type checkpoint struct {
	Step     int    `json:"step"`
	Attempt  string `json:"attempt_id"`
	Manifest string `json:"manifest"`
	Created  int64  `json:"committed_unix_ms"`
}

// rejection is the note a restoring stage leaves about a damaged checkpoint.
type rejection struct {
	Step    int    `json:"step"`
	Attempt string `json:"attempt_id"`
	Reason  string `json:"reason"`
}

func (c *Controller) jobDir(job store.Job) string {
	return filepath.Join(c.cfg.Topology.CkptRoot, job.ID)
}

func readJSON(path string, value any) bool {
	data, err := os.ReadFile(path)
	return err == nil && json.Unmarshal(data, value) == nil
}

// catalog lists the committed manifests in step order. The directory is the
// only source, because stages publish without the controller.
func (c *Controller) catalog(job store.Job) []checkpoint {
	paths, _ := filepath.Glob(filepath.Join(c.jobDir(job), "manifests", "????????.json"))
	commits := []checkpoint{}
	for _, path := range paths {
		var manifest struct {
			Step    int    `json:"step"`
			Attempt string `json:"attempt_id"`
			Created int64  `json:"created_unix_ms"`
		}
		name := filepath.Base(path)
		if !readJSON(path, &manifest) || manifest.Attempt == "" || fmt.Sprintf("%08d.json", manifest.Step) != name {
			continue
		}
		commits = append(commits, checkpoint{manifest.Step, manifest.Attempt, "manifests/" + name, manifest.Created})
	}
	sort.Slice(commits, func(a, b int) bool { return commits[a].Step < commits[b].Step })
	return commits
}

func (c *Controller) latestCheckpoint(job store.Job) (int, bool) {
	commits := c.catalog(job)
	if len(commits) == 0 {
		return 0, false
	}
	return commits[len(commits)-1].Step, true
}

// recordCheckpoints adds an event for every manifest and every rejection that
// has none yet. It returns the manifests, or false when an event is not stored.
func (c *Controller) recordCheckpoints(job store.Job) ([]checkpoint, bool) {
	key := func(typ, attempt string, step int) string { return fmt.Sprintf("%s/%s/%d", typ, attempt, step) }
	known := map[string]bool{}
	for _, event := range c.jobs.Events(job.ID) {
		if event.AttemptID != nil && (event.Type == committed || event.Type == rejected) {
			known[key(event.Type, *event.AttemptID, event.Int("step"))] = true
		}
	}
	paths, _ := filepath.Glob(filepath.Join(c.jobDir(job), "meta", "rejected-*.json"))
	notes, rejections := []string{}, []rejection{}
	for _, path := range paths {
		var note rejection
		if !readJSON(path, &note) {
			continue
		}
		notes = append(notes, path)
		if !known[key(rejected, note.Attempt, note.Step)] {
			rejections = append(rejections, note)
		}
	}
	// A restore looks at the newest checkpoint first.
	sort.Slice(rejections, func(a, b int) bool { return rejections[a].Step > rejections[b].Step })
	commits, news := c.catalog(job), []checkpoint{}
	for _, commit := range commits {
		if !known[key(committed, commit.Attempt, commit.Step)] {
			news = append(news, commit)
		}
	}
	if len(rejections)+len(news) > 0 && !c.change(job.ID, func(tx *store.Tx) {
		for _, note := range rejections {
			tx.Record(note.Attempt, rejected, map[string]any{"step": note.Step, "reason": note.Reason})
		}
		for _, commit := range news {
			tx.Record(commit.Attempt, committed, map[string]any{"step": commit.Step, "manifest": commit.Manifest})
		}
	}) {
		return nil, false
	}
	for _, path := range notes {
		os.Remove(path)
	}
	return commits, true
}

// prune removes the superseded ones of commits, and every directory and
// temporary file that neither a retained manifest nor a live writer needs. The
// caller has recorded commits, so no manifest disappears without its event.
func (c *Controller) prune(job store.Job, commits []checkpoint) {
	root := c.jobDir(job)
	manifests := filepath.Join(root, "manifests")
	over := job.State.Terminal() || job.Fenced() // nobody writes any more
	superseded := len(commits) - job.Spec.Normalized().Checkpoint.Keep
	retained := map[string]bool{}
	// An attempt can write a step again whose manifest of an earlier attempt
	// is still retained. Only its own commits show which steps it is done with.
	finished := -1
	for n, commit := range commits {
		if commit.Attempt == job.AttemptID {
			finished = commit.Step
		}
		if n < superseded {
			os.Remove(filepath.Join(root, commit.Manifest))
			continue
		}
		step := fmt.Sprintf("%08d", commit.Step)
		retained[step], retained[step+"/"+commit.Attempt] = true, true
	}
	if superseded > 0 {
		if err := syncDir(manifests); err != nil {
			log.Printf("syncing %s: %v", manifests, err)
		}
	}
	steps, _ := filepath.Glob(filepath.Join(root, "shards", "????????"))
	for _, dir := range steps {
		step, err := strconv.Atoi(filepath.Base(dir))
		if err != nil {
			continue
		}
		done := over || step <= finished
		attempts, _ := filepath.Glob(filepath.Join(dir, "*"))
		for _, shards := range attempts {
			attempt := filepath.Base(shards)
			if !retained[filepath.Base(dir)+"/"+attempt] && (done || attempt != job.AttemptID) {
				os.RemoveAll(shards)
			}
		}
		if done && !retained[filepath.Base(dir)] {
			os.Remove(dir) // refused while something is left in it
		}
	}
	temporary, _ := filepath.Glob(filepath.Join(manifests, ".tmp-*"))
	for _, path := range temporary {
		if over || !strings.HasSuffix(path, "-"+job.AttemptID) {
			os.Remove(path)
		}
	}
	if over {
		os.RemoveAll(filepath.Join(root, "meta"))
		return
	}
	markers, _ := filepath.Glob(filepath.Join(root, "meta", "local-*"))
	for _, dir := range markers {
		if dir != c.localDir(job) {
			os.RemoveAll(dir)
		}
	}
}

func syncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
