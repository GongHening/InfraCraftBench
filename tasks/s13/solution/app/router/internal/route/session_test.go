// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package route

import (
	"context"
	"testing"
	"time"
)

func admit(t *testing.T, pool *Pool, model, key string) *Admission {
	t.Helper()
	a, err := pool.Admit(context.Background(), model, key, "")
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// succeed runs one request to its end and returns the release that served it.
func succeed(t *testing.T, pool *Pool, key string) string {
	t.Helper()
	a := admit(t, pool, "sim-7b", key)
	a.Confirm()
	a.End()
	return a.Release.Name
}

func TestModels(t *testing.T) {
	pool := openPool(t, t.TempDir())
	for _, model := range []string{"sim-7b-v9", "sim-7b/v1", "v1", "", v2} {
		if _, err := pool.Admit(context.Background(), model, "", ""); err != ErrUnknownModel {
			t.Errorf("%q: %v", model, err)
		}
	}
	setWeight(t, pool, 0)
	for model, want := range map[string][2]string{
		"sim-7b": {v1, ""}, "sim-7b:support": {v1, "support-r5"}, v1: {v1, ""}, v2: {v2, ""},
	} {
		if a := admit(t, pool, model, ""); a.Release.Name != want[0] || a.Adapter != want[1] {
			t.Errorf("%s is served by %s with adapter %q", model, a.Release.Name, a.Adapter)
		}
	}
}

func TestShareFollowsWeight(t *testing.T) {
	pool := openPool(t, t.TempDir())
	setWeight(t, pool, 20)
	share := 0
	for i := 0; i < 100; i++ {
		if admit(t, pool, "sim-7b", "").Release.Name == v2 {
			share++
		}
	}
	if share < 17 || share > 23 {
		t.Fatalf("%d of 100 sessions got the new release", share)
	}
}

func TestOnlyConfirmedRequestsBindASession(t *testing.T) {
	pool := openPool(t, t.TempDir())
	setWeight(t, pool, 0)
	succeed(t, pool, "existing")
	admit(t, pool, "sim-7b:support", "refused").End()
	setWeight(t, pool, 100)
	for key, want := range map[string]string{"existing": v1, "refused": v2, "new": v2} {
		if got := succeed(t, pool, key); got != want {
			t.Errorf("%s got %s, want %s", key, got, want)
		}
	}
	rollBack(t, pool)
	if got := succeed(t, pool, "new"); got != v1 {
		t.Fatalf("a session kept %s after the rollback", got)
	}
}

func TestEveryRequestKeepsASessionAlive(t *testing.T) {
	pool := openPool(t, t.TempDir())
	succeed(t, pool, "s")
	s := pool.sessions["s"]
	s.seen = s.seen.Add(-sessionLifetime / 2)
	admit(t, pool, "sim-7b", "s").End() // without success
	if s.expired(time.Now().Add(sessionLifetime / 2)) {
		t.Fatal("the session expires although a request has just ended")
	}
	if !s.expired(time.Now().Add(sessionLifetime)) {
		t.Fatal("the session never expires")
	}
}

func TestResumeRefreshesOnlyMatchingLiveSession(t *testing.T) {
	pool := openPool(t, t.TempDir())
	setWeight(t, pool, 100)
	succeed(t, pool, "live")
	setWeight(t, pool, 0)
	succeed(t, pool, "changed")
	for _, key := range []string{"live", "changed", "absent"} {
		a, err := pool.Admit(context.Background(), "sim-7b:support", key, v2)
		if err != nil || a.Release.Name != v2 || a.Adapter != "support-r6" {
			t.Fatalf("resume %q: %v, %v", key, a, err)
		}
		if (a.Binding() != nil) != (key == "live") {
			t.Fatalf("resume %q: unexpected binding %v", key, a.Binding())
		}
		a.Confirm()
		a.End()
	}
	if succeed(t, pool, "changed") != v1 || succeed(t, pool, "absent") != v1 {
		t.Fatal("an old retry changed a later session")
	}
}

func TestBindingsSurviveRestart(t *testing.T) {
	dir := t.TempDir()
	pool := openPool(t, dir)
	setWeight(t, pool, 100)
	a := admit(t, pool, "sim-7b", "s")
	bound := *a.Binding()
	setWeight(t, pool, 0)
	older, gone := bound, bound
	older.Release, older.Seen = v1, bound.Seen.Add(-time.Minute)
	gone.Session, gone.Seen = "gone", bound.Seen.Add(-sessionLifetime)

	restarted := openPool(t, dir)
	restarted.Restore([]Binding{bound, older, gone})
	if got := succeed(t, restarted, "s"); got != v2 {
		t.Fatalf("the session moved to %s", got)
	}
	if got := succeed(t, restarted, "gone"); got != v1 {
		t.Fatalf("an expired session got %s", got)
	}

	rollBack(t, restarted)
	again := openPool(t, dir)
	again.Restore([]Binding{bound})
	if got := succeed(t, again, "s"); got != v1 {
		t.Fatalf("a restart brought back %s after the rollback", got)
	}
}

func TestRequestWithoutSessionHasNoBinding(t *testing.T) {
	pool := openPool(t, t.TempDir())
	for _, model := range []string{"sim-7b", v1} {
		a := admit(t, pool, model, "")
		if a.Binding() != nil {
			t.Fatalf("%s has a binding", model)
		}
		a.Confirm()
		a.End()
	}
}

// waitSignal tells when Admit starts to wait, which it does only for an open choice.
type waitSignal struct {
	context.Context
	waiting chan struct{}
}

func (ctx waitSignal) Done() <-chan struct{} {
	select {
	case ctx.waiting <- struct{}{}:
	default:
	}
	return ctx.Context.Done()
}

func TestWeightChangeDuringFirstRequest(t *testing.T) {
	for _, tc := range []struct {
		name string
		want string // "" for a request that is given up
	}{{"refused", v2}, {"succeeded", v1}, {"rolled back", v1}, {"cancelled", ""}} {
		t.Run(tc.name, func(t *testing.T) {
			pool := openPool(t, t.TempDir())
			setWeight(t, pool, 0)
			first := admit(t, pool, "sim-7b", "s")
			setWeight(t, pool, 100)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			waiting := make(chan struct{}, 1)
			second := make(chan string, 1)
			go func() {
				a, err := pool.Admit(waitSignal{ctx, waiting}, "sim-7b:support", "s", "")
				if err != nil {
					second <- ""
					return
				}
				a.End()
				second <- a.Release.Name
			}()
			select {
			case <-waiting:
			case got := <-second:
				t.Fatalf("the second request got %q before the first one ended", got)
			case <-time.After(5 * time.Second):
				t.Fatal("the second request neither waits nor runs")
			}
			switch tc.name {
			case "succeeded":
				first.Confirm()
			case "rolled back":
				rollBack(t, pool)
			case "cancelled":
				cancel()
			case "refused":
				first.End()
			}
			select {
			case got := <-second:
				if got != tc.want {
					t.Fatalf("the second request got %q, want %q", got, tc.want)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the second request still waits")
			}
		})
	}
}
