// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"heron/internal/agentapi"
	"heron/internal/spec"
	"heron/internal/store"
	"heron/internal/topology"
)

// fakeAgents executes requests like the agents of all four workers, without
// starting processes. It outlives the controllers of a test.
type fakeAgents struct {
	mu       sync.Mutex
	launches []agentapi.LaunchRequest // executed, in order
	fenced   int
	lost     string // "launch" or "stop": requests of this kind do not arrive
}

func (f *fakeAgents) lose(kind string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lost = kind
}

func (f *fakeAgents) executed() []agentapi.LaunchRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.launches)
}

func (f *fakeAgents) Launch(_ context.Context, _ string, req agentapi.LaunchRequest) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lost == "launch" {
		return errors.New("launch request lost")
	}
	for _, old := range f.launches {
		if old.Attempt == req.Attempt && old.Stage == req.Stage && old.Incarnation == req.Incarnation {
			return nil
		}
	}
	if req.Attempt <= f.fenced {
		return errors.New("attempt was stopped")
	}
	f.launches = append(f.launches, req)
	return nil
}

func (f *fakeAgents) Stop(_ context.Context, _ string, req agentapi.StopRequest) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lost == "stop" {
		return errors.New("stop request lost")
	}
	f.fenced = max(f.fenced, req.Attempt)
	return nil
}

func (f *fakeAgents) Reach(context.Context, string, string) error {
	return nil
}

func newConfig(t *testing.T) Config {
	topo := &topology.Topology{CkptRoot: t.TempDir()}
	for n := 0; n < stages; n++ {
		topo.Nodes = append(topo.Nodes, topology.Node{ID: fmt.Sprintf("worker-%d", n), Role: "worker"})
	}
	return Config{StateDir: t.TempDir(), Topology: topo}
}

func newController(t *testing.T, cfg Config, agents Agents) *Controller {
	t.Helper()
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	c.agents = agents
	return c
}

// until makes rounds until the only job satisfies the condition.
func until(t *testing.T, c *Controller, what string, reached func(store.Job) bool) store.Job {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		c.schedule()
		if job := c.jobs.List()[0]; reached(job) {
			return job
		}
	}
	t.Fatalf("no %s: %+v", what, c.jobs.List()[0])
	return store.Job{}
}

// running submits a job, waits for its first attempt and makes that attempt old
// enough for an immediate relaunch.
func running(t *testing.T, c *Controller, agents *fakeAgents, mode string) store.Job {
	t.Helper()
	job, err := c.jobs.Create(spec.JobSpec{APIVersion: "heron/v2", Name: "demo", MaxSteps: 12, SeqLen: 128, Count: 6,
		RecoveryMode: mode, Checkpoint: spec.Checkpoint{Interval: 2, Keep: 3}})
	if err != nil {
		t.Fatal(err)
	}
	until(t, c, "first attempt", func(store.Job) bool { return len(agents.executed()) == stages })
	job, err = c.jobs.Change(job.ID, func(tx *store.Tx) { tx.Launches[0] -= 60_000 })
	if err != nil {
		t.Fatal(err)
	}
	return job
}

func exit(job store.Job, stage, signal, code int) agentapi.StageReport {
	return agentapi.StageReport{Kind: agentapi.ReportExited, JobID: job.ID, AttemptID: job.AttemptID, Stage: stage,
		Incarnation: job.Incarnation[stage], NodeID: job.Nodes[stage], PID: 100 + stage, Signal: signal, ExitCode: code}
}

func history(c *Controller, id string) []string {
	types := []string{}
	for _, event := range c.jobs.Events(id) {
		types = append(types, event.Type)
	}
	return types
}

// A new controller takes over from one that was killed while the attempt was
// being fenced or while the next one was being launched.
func TestRecoverySurvivesTheController(t *testing.T) {
	want := []string{"job_submitted", "attempt_started", "worker_failed", "attempt_fenced", "peer_aborted",
		"peer_aborted", "peer_aborted", "restart_scheduled", "attempt_started"}
	for lost, stuck := range map[string]func(store.Job) bool{
		"stop":   func(job store.Job) bool { return job.Incident != nil },
		"launch": func(job store.Job) bool { return job.Attempt == 2 },
	} {
		cfg, agents := newConfig(t), &fakeAgents{}
		first := newController(t, cfg, agents)
		job := running(t, first, agents, "pipeline")
		agents.lose(lost)
		death := exit(job, 2, 9, -1)
		if !first.HandleReport(death) {
			t.Fatalf("lost %s: exit report refused", lost)
		}
		until(t, first, "recovery without "+lost, stuck)

		agents.lose("")
		second := newController(t, cfg, agents)
		if !second.HandleReport(death) {
			t.Fatalf("lost %s: the repeated report was refused", lost)
		}
		until(t, second, "second attempt", func(store.Job) bool { return len(agents.executed()) == 2*stages })
		if got := history(second, job.ID); !slices.Equal(got, want) {
			t.Fatalf("lost %s: events %v", lost, got)
		}
		for n, launch := range agents.executed() {
			if launch.Attempt != 1+n/stages {
				t.Fatalf("lost %s: launch %d belongs to attempt %d", lost, n, launch.Attempt)
			}
		}
	}
}

// Cancelling wins over a recovery, also over a launch that is still on its way
// and over a controller that starts later.
func TestCancelDuringRecovery(t *testing.T) {
	cfg, agents := newConfig(t), &fakeAgents{}
	c := newController(t, cfg, agents)
	job := running(t, c, agents, "pipeline")
	agents.lose("launch")
	c.HandleReport(exit(job, 0, 9, -1))
	job = until(t, c, "second attempt", func(job store.Job) bool { return job.Attempt == 2 })

	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go c.Run(ctx)
	cancelled, err := c.Cancel(job.ID)
	if err != nil || cancelled.State != store.Cancelled {
		t.Fatalf("cancel returned %s %v", cancelled.State, err)
	}
	agents.lose("")
	if agents.Launch(ctx, job.Nodes[1], c.launchRequest(job, 1)) == nil {
		t.Fatal("a delayed launch was still accepted")
	}
	if again, err := c.Cancel(job.ID); err != nil || again.State != store.Cancelled {
		t.Fatalf("repeated cancel returned %s %v", again.State, err)
	}

	next := newController(t, cfg, agents)
	for round := 0; round < 3; round++ {
		next.schedule()
	}
	types := history(next, job.ID)
	if types[len(types)-1] != "job_cancelled" || slices.Index(types, "job_cancelled") != len(types)-1 {
		t.Fatalf("events %v", types)
	}
	if started := len(agents.executed()); started != stages {
		t.Fatalf("%d launches were executed", started)
	}
}

// The loss of one stage makes the others fail, and their reports can be first.
func TestExitIsAttributedToItsCause(t *testing.T) {
	agents := &fakeAgents{}
	c := newController(t, newConfig(t), agents)
	job := running(t, c, agents, "pipeline")
	echo := exit(job, 1, 0, agentapi.ExitPeerLost)
	if c.HandleReport(echo) {
		t.Fatal("an exit over a lost peer was accepted before its cause was known")
	}
	if !c.HandleReport(exit(job, 2, 9, -1)) || !c.HandleReport(echo) {
		t.Fatal("report refused")
	}
	job, _ = c.jobs.Get(job.ID)
	if job.Incident == nil || job.Incident.Type != workerFailed || job.Incident.Stage != 2 {
		t.Fatalf("incident %+v", job.Incident)
	}
	if types := history(c, job.ID); !slices.Equal(types, []string{"job_submitted", "attempt_started", workerFailed}) {
		t.Fatalf("events %v", types)
	}
}

func TestNextLaunch(t *testing.T) {
	now := time.UnixMilli(2_000_000_000_000)
	ago := func(seconds ...int64) []int64 {
		times := []int64{}
		for _, s := range seconds {
			times = append(times, now.UnixMilli()-1000*s)
		}
		return times
	}
	for _, test := range []struct {
		launches []int64
		chain    int
		wait     time.Duration
		allowed  bool
	}{
		{ago(60), 0, 0, true},
		{ago(2), 0, minSpacing + spacingMargin - 2*time.Second, true},
		{ago(500, 7), 1, 2*minSpacing + spacingMargin - 7*time.Second, true},
		{ago(500, 7), 9, maxSpacing + spacingMargin - 7*time.Second, true},
		{ago(890, 800, 700, 600, 500), 0, 0, false},
		{ago(9000, 901, 700, 600, 500), 0, 0, true},
	} {
		when, allowed := nextLaunch(store.Job{Launches: test.launches, Chain: test.chain}, now)
		if when.Sub(now) != test.wait || allowed != test.allowed {
			t.Errorf("%+v: wait %v, allowed %v", test, when.Sub(now), allowed)
		}
	}
}
