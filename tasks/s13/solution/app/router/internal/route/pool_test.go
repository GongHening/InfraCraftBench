// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package route

import (
	"errors"
	"maps"
	"os"
	"testing"
	"time"

	"halyard/router/internal/config"
	"halyard/router/internal/tmpl"
)

const (
	v1 = "sim-7b-v1"
	v2 = "sim-7b-v2"
)

// openPool starts a pool on the state in dir. Without any, r1, r2 and r3 serve v1.
func openPool(t *testing.T, dir string) *Pool {
	t.Helper()
	t.Setenv("HALYARD_CATALOG", "../../../task/interfaces/release-catalog.json")
	catalog, err := tmpl.LoadCatalog()
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{Stable: v1, DataDir: dir}
	for _, name := range []string{"r3", "r1", "r2"} {
		cfg.Replicas = append(cfg.Replicas, config.Replica{Name: name, URL: "http://" + name})
	}
	pool, err := NewPool(cfg, catalog)
	if err != nil {
		t.Fatal(err)
	}
	return pool
}

// change applies the next revision of the routing.
func change(t *testing.T, pool *Pool, edit func(*Routing)) {
	t.Helper()
	next := pool.Status().Routing
	next.Replicas = maps.Clone(next.Replicas)
	next.Revision++
	edit(&next)
	if err := pool.Apply(next); err != nil {
		t.Fatal(err)
	}
}

func setWeight(t *testing.T, pool *Pool, weight int) {
	t.Helper()
	change(t, pool, func(r *Routing) { r.Canary = Canary{v2, weight} })
}

func rollBack(t *testing.T, pool *Pool) {
	t.Helper()
	change(t, pool, func(r *Routing) { r.Generation, r.Canary = r.Generation+1, Canary{} })
}

func place(t *testing.T, pool *Pool, replica, release string, state State) {
	t.Helper()
	change(t, pool, func(r *Routing) { r.Replicas[replica] = Placement{release, state} })
}

func (p *Pool) named(name string) *Replica {
	for _, r := range p.replicas {
		if r.Name == name {
			return r
		}
	}
	return nil
}

func TestRoutingSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	pool := openPool(t, dir)
	setWeight(t, pool, 50)
	place(t, pool, "r2", v2, Loading)
	restarted := openPool(t, dir).Status()
	if restarted.Canary != (Canary{v2, 50}) || restarted.Replicas["r2"] != (Placement{v2, Loading}) ||
		restarted.Replicas["r1"] != (Placement{v1, Active}) || restarted.Revision != 2 {
		t.Fatalf("restarted with %+v", restarted)
	}
}

func TestDamagedRoutingIsReplaced(t *testing.T) {
	dir := t.TempDir()
	pool := openPool(t, dir)
	setWeight(t, pool, 50)
	if err := os.WriteFile(pool.file, []byte(`{"revision":`), 0o600); err != nil {
		t.Fatal(err)
	}
	if status := openPool(t, dir).Status(); status.Revision != 0 || status.Stable != v1 {
		t.Fatalf("started with %+v", status)
	}
}

func TestOlderRoutingChangesNothing(t *testing.T) {
	pool := openPool(t, t.TempDir())
	setWeight(t, pool, 20)
	late := pool.Status().Routing
	setWeight(t, pool, 80)
	late.Canary.Weight = 0
	if err := pool.Apply(late); err != nil {
		t.Fatal(err)
	}
	if weight := pool.Status().Canary.Weight; weight != 80 {
		t.Fatalf("weight %d after a late request", weight)
	}
}

func TestInvalidRoutingIsRefused(t *testing.T) {
	pool := openPool(t, t.TempDir())
	for name, edit := range map[string]func(*Routing){
		"stable":  func(r *Routing) { r.Stable = "v1" },
		"canary":  func(r *Routing) { r.Canary = Canary{"", 10} },
		"weight":  func(r *Routing) { r.Canary = Canary{v2, 101} },
		"missing": func(r *Routing) { r.Replicas = map[string]Placement{"r1": {v1, Active}} },
		"state": func(r *Routing) {
			r.Replicas = map[string]Placement{"r1": {v1, "up"}, "r2": {v1, Active}, "r3": {v1, Active}}
		},
	} {
		next := pool.Status().Routing
		next.Revision = 9
		edit(&next)
		if err := pool.Apply(next); !errors.Is(err, ErrInvalidRouting) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if revision := pool.Status().Revision; revision != 0 {
		t.Fatalf("revision %d", revision)
	}
}

func TestDrainingReplicaKeepsRunningRequestsOnly(t *testing.T) {
	pool := openPool(t, t.TempDir())
	r1 := pool.named("r1")
	if !pool.Reserve(r1, v1) || pool.Reserve(r1, v2) {
		t.Fatal("an active replica takes requests for its release only")
	}
	place(t, pool, "r1", v1, Draining)
	if pool.Reserve(r1, v1) {
		t.Fatal("a draining replica took a request")
	}
	if n := pool.Status().Inflight["r1"]; n != 1 {
		t.Fatalf("%d requests in flight", n)
	}
	r1.Done()
	if n := pool.Status().Inflight["r1"]; n != 0 {
		t.Fatalf("%d requests in flight", n)
	}
}

func TestSlowReplicaIsComparedWithItsRelease(t *testing.T) {
	pool := openPool(t, t.TempDir())
	place(t, pool, "r1", v2, Active)
	place(t, pool, "r2", v1, Draining)
	r1, r2, r3 := pool.named("r1"), pool.named("r2"), pool.named("r3")
	pool.ObserveCadence(r1, time.Millisecond)
	pool.ObserveCadence(r3, 40*time.Millisecond)
	if r3.avoidedUntil.Load() != 0 {
		t.Fatal("avoided the only active replica of a release")
	}
	place(t, pool, "r2", v1, Active)
	pool.ObserveCadence(r2, 9*time.Millisecond)
	pool.ObserveCadence(r3, 40*time.Millisecond)
	if r3.avoidedUntil.Load() == 0 || r2.avoidedUntil.Load() != 0 {
		t.Fatal("did not avoid the slow replica")
	}
}
