// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// fleet returns a gateway whose engines run as process 20, hold a lease and have v1 loaded.
func fleet(t *testing.T, nodes ...string) *Server {
	t.Helper()
	var cfg Config
	for _, node := range nodes {
		cfg.Replicas = append(cfg.Replicas, Replica{Node: node, URL: "http://" + node + ":8100"})
	}
	s, err := newServer(cfg, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range s.replicas {
		r.lease, r.pid, r.resident = time.Now().Add(time.Minute), "20", releaseV1
	}
	return s
}

func newCall(release string) *call {
	return &call{release: release, class: "interactive", deadline: time.Now().Add(10 * time.Second), maximum: 64, cursor: -1}
}

func TestInterruptedStreamRouting(t *testing.T) {
	for _, tc := range []struct {
		model, broke, pid, resident, want string
	}{
		{releaseV2, "20", "21", releaseV2, "original"},
		{releaseV2, "20", "20", releaseV2, "spare"},
		{releaseV2, "20", "21", releaseV1, "spare"},
		{releaseV2, "", "20", releaseV2, "original"},
		{releaseV1, "20", "21", releaseV1, "spare"},
	} {
		s := fleet(t, "spare", "original")
		original := s.replicas[1]
		original.pid, original.resident = tc.pid, tc.resident
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		u := &Unit{Model: tc.model, LastNode: "original", EnginePID: tc.broke}
		avoid := "original"
		if s.awaitRestart(ctx, u) {
			avoid = ""
		}
		c := newCall(tc.model)
		c.streamID = "stream"
		d, wait := s.choose(context.Background(), c, avoid)
		if d == nil || d.replica.Node != tc.want {
			t.Errorf("%+v: got %+v, wait %d", tc, d, wait)
		}
	}
}

func TestLoadedReplicasComeFirst(t *testing.T) {
	s := fleet(t, "a", "b")
	s.replicas[0].resident = releaseV2
	for i := 0; i < 13; i++ {
		if d, _ := s.choose(context.Background(), newCall(releaseV1), ""); d == nil || d.replica.Node != "b" {
			t.Fatalf("call %d: got %+v", i, d)
		}
	}
	if d, _ := s.choose(context.Background(), newCall(releaseV1), ""); d == nil || d.replica.Node != "a" {
		t.Fatalf("the last free replica was not used: %+v", d)
	}
}

func TestV2TakesOverAnIdleReplica(t *testing.T) {
	s := fleet(t, "only")
	running, _ := s.choose(context.Background(), newCall(releaseV1), "")
	if d, wait := s.choose(context.Background(), newCall(releaseV2), ""); d != nil || wait < 9 || wait > 10 {
		t.Fatalf("busy with v1: got %+v, wait %d", d, wait)
	}
	if d, _ := s.choose(context.Background(), newCall(releaseV1), ""); d != nil {
		t.Fatal("v1 keeps the replica from running out of calls")
	}
	s.release(running, false)
	if d, _ := s.choose(context.Background(), newCall(releaseV2), ""); d == nil {
		t.Fatal("the idle replica was not used")
	}
}

func TestBrokenDispatchPausesItsProcess(t *testing.T) {
	s := fleet(t, "only")
	d, _ := s.choose(context.Background(), newCall(releaseV1), "")
	s.release(d, true)
	if d, wait := s.choose(context.Background(), newCall(releaseV1), ""); d != nil || wait != 2 {
		t.Fatalf("got %+v, wait %d", d, wait)
	}
	s = fleet(t, "only")
	d, _ = s.choose(context.Background(), newCall(releaseV1), "")
	s.replicas[0].pid = "21"
	s.release(d, true)
	if d, _ := s.choose(context.Background(), newCall(releaseV1), ""); d == nil {
		t.Fatal("the new process was paused for the failure of the old one")
	}
}

func TestLostEngine(t *testing.T) {
	var silent atomic.Bool
	engine := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if silent.Load() {
			panic(http.ErrAbortHandler)
		}
		w.Header().Set("X-Cinder-Engine-Pid", "20")
		w.Header().Set("X-IDD-Release", releaseV1)
	}))
	defer engine.Close()
	s := fleet(t, "only")
	r := s.replicas[0]
	r.control, r.lease = engine.URL, time.Time{}
	known := make(chan struct{}, 1)
	go s.watch(r, func() {
		select {
		case known <- struct{}{}:
		default:
		}
	})
	<-known
	d, _ := s.choose(context.Background(), newCall(releaseV1), "")
	if d == nil {
		t.Fatal("no dispatch under a lease")
	}
	silent.Store(true)
	lost := time.Now()
	select {
	case <-d.ctx.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("the dispatch was never given up")
	}
	// The renewals were 200 ms apart, so the lease could last for nearly its whole time.
	if after := time.Since(lost); after < leaseTime+stepMargin-2*renewInterval {
		t.Fatalf("given up after %v, while the engine could still be sampling", after)
	}
	if d, _ := s.choose(context.Background(), newCall(releaseV1), ""); d != nil || s.ready() {
		t.Fatal("the lost engine is still in use")
	}
	silent.Store(false)
	for back := time.Now().Add(5 * time.Second); !s.ready(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(back) {
			t.Fatal("the engine did not come back")
		}
	}
}
