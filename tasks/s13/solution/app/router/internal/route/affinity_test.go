// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package route

import (
	"context"
	"testing"
	"time"

	"halyard/router/internal/config"
)

func testPool() *Pool {
	cfg := &config.Config{Stable: "sim-7b-v1", Replicas: []config.Replica{
		{Name: "r1", URL: "http://r1", Release: "sim-7b-v1"},
		{Name: "r2", URL: "http://r2", Release: "sim-7b-v1"},
		{Name: "r3", URL: "http://r3", Release: "sim-7b-v1"},
	}}
	return NewPool(cfg)
}

func TestChainHashesFullBlocksOnly(t *testing.T) {
	tokens := make([]uint32, 47)
	for i := range tokens {
		tokens[i] = uint32(100 + i)
	}
	hashes := ChainHashes(tokens, 0)
	if len(hashes) != 2 {
		t.Fatalf("got %d hashes, want 2", len(hashes))
	}
	again := ChainHashes(tokens[:32], 0)
	if again[0] != hashes[0] || again[1] != hashes[1] {
		t.Fatal("chain must depend only on the prefix")
	}
	if capped := ChainHashes(tokens, 1); len(capped) != 1 {
		t.Fatal("maxBlocks cap ignored")
	}
}

func TestChooseLongestPrefix(t *testing.T) {
	pool := testPool()
	index := NewDigestIndex()
	tokens := make([]uint32, 64)
	hashes := ChainHashes(tokens, 0)
	index.sets["r2"] = map[Hash]struct{}{hashes[0]: {}, hashes[1]: {}}
	index.sets["r3"] = map[Hash]struct{}{hashes[0]: {}}
	r, n := pool.Choose("sim-7b-v1", hashes, index)
	if r.Name != "r2" || n != 2 {
		t.Fatalf("chose %s with %d blocks", r.Name, n)
	}
}

func TestDrainingReplicaIsNotEligible(t *testing.T) {
	pool := testPool()
	if err := pool.SetReplica("r1", Draining, ""); err != nil {
		t.Fatal(err)
	}
	for _, r := range pool.Eligible("sim-7b-v1") {
		if r.Name == "r1" {
			t.Fatal("draining replica eligible")
		}
	}
}

func TestUnknownModel(t *testing.T) {
	pool := testPool()
	if _, err := pool.PickRelease("sim-7b-v9"); err != ErrUnknownModel {
		t.Fatalf("got %v", err)
	}
	if release, err := pool.PickRelease("sim-7b"); err != nil || release != "sim-7b-v1" {
		t.Fatalf("got %q %v", release, err)
	}
}

func TestChooseUsesActivePeerWhenAllAvoided(t *testing.T) {
	pool := testPool()
	if err := pool.SetReplica("r1", Draining, ""); err != nil {
		t.Fatal(err)
	}
	pool.byName["r2"].Avoid(10 * time.Second)
	pool.byName["r3"].Avoid(20 * time.Second)
	replica, _ := pool.Choose("sim-7b-v1", nil, NewDigestIndex())
	if replica == nil || replica.Name != "r2" {
		t.Fatalf("choose = %v, want the active peer with the soonest cooldown", replica)
	}
}

func TestCadenceUsesActivePeersOfSameRelease(t *testing.T) {
	pool := testPool()
	if err := pool.SetReplica("r1", Active, "sim-7b-v2"); err != nil {
		t.Fatal(err)
	}
	if err := pool.SetReplica("r2", Draining, ""); err != nil {
		t.Fatal(err)
	}
	pool.ObserveCadence(pool.byName["r1"], time.Millisecond)
	pool.ObserveCadence(pool.byName["r3"], 40*time.Millisecond)
	if until := pool.byName["r3"].unhealthyUntil.Load(); until != 0 {
		t.Fatalf("only active v1 replica was avoided until %d", until)
	}
}

func TestOnlySuccessfulAdmissionsBindSessions(t *testing.T) {
	pool := testPool()
	if err := pool.SetCanary("sim-7b-v2", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.PickRelease("sim-7b", "existing"); err != nil {
		t.Fatal(err)
	}
	_, finish, err := pool.BeginSession(context.Background(), "sim-7b:support", "rejected")
	if err != nil {
		t.Fatal(err)
	}
	finish(false)
	if err := pool.SetCanary("sim-7b-v2", 100); err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]string{"existing": "sim-7b-v1", "rejected": "sim-7b-v2", "new": "sim-7b-v2"} {
		if got, err := pool.PickRelease("sim-7b", key); err != nil || got != want {
			t.Fatalf("%s got %s (%v), want %s", key, got, err, want)
		}
	}
	if err := pool.SetCanary("", 0); err != nil {
		t.Fatal(err)
	}
	if got, err := pool.PickRelease("sim-7b", "new"); err != nil || got != "sim-7b-v1" {
		t.Fatalf("session retained a retired release: %s (%v)", got, err)
	}
}

// Signal when the second admission reaches its wait, without relying on sleep.
type sessionWaitContext struct {
	context.Context
	waiting chan struct{}
}

func (ctx sessionWaitContext) Done() <-chan struct{} {
	select {
	case ctx.waiting <- struct{}{}:
	default:
	}
	return ctx.Context.Done()
}

func TestWeightChangeDuringFirstAdmission(t *testing.T) {
	for _, tc := range []struct {
		name string
		want string
		err  error
	}{
		{"refusal", "sim-7b-v2", nil},
		{"success", "sim-7b-v1", nil},
		{"rollback", "sim-7b-v1", nil},
		{"cancel", "", context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := testPool()
			if err := pool.SetCanary("sim-7b-v2", 0); err != nil {
				t.Fatal(err)
			}
			release, finish, err := pool.BeginSession(context.Background(), "sim-7b", "s")
			if err != nil || release != "sim-7b-v1" {
				t.Fatalf("first admission: %s (%v)", release, err)
			}
			if err := pool.SetCanary("sim-7b-v2", 100); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			waiting := make(chan struct{}, 1)
			type result struct {
				release string
				err     error
			}
			done := make(chan result, 1)
			go func() {
				got, complete, err := pool.BeginSession(sessionWaitContext{ctx, waiting}, "sim-7b:support", "s")
				if err == nil {
					complete(true)
				}
				done <- result{got, err}
			}()
			select {
			case <-waiting:
			case got := <-done:
				t.Fatalf("inherited an unresolved choice: %+v", got)
			case <-time.After(2 * time.Second):
				t.Fatal("second admission stalled before waiting")
			}
			switch tc.name {
			case "rollback":
				if err := pool.SetCanary("", 0); err != nil {
					t.Fatal(err)
				}
				defer finish(true)
			case "cancel":
				cancel()
				defer finish(false)
			default:
				finish(tc.name == "success")
			}
			select {
			case got := <-done:
				if got.release != tc.want || got.err != tc.err {
					t.Fatalf("second admission: %+v, want %s (%v)", got, tc.want, tc.err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("second admission did not resume")
			}
		})
	}
}
