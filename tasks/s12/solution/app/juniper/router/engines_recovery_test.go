package main

import (
	"testing"
	"time"
)

func residentState(releases ...string) *engineState {
	state := &engineState{Ready: true}
	for _, release := range releases {
		state.Adapters = append(state.Adapters, struct {
			Release string `json:"release"`
			Loaded  bool   `json:"loaded"`
		}{release, true})
	}
	return state
}

func TestRecoveredEngineReceivesAShareOfAdapterRequests(t *testing.T) {
	pool := NewPool([]EngineRef{{Node: "d1", URL: "http://d1"}, {Node: "d2", URL: "http://d2"}})
	d1, d2 := pool.engines[0], pool.engines[1]
	d1.state.Store(residentState("guide-r1"))
	d2.state.Store(residentState())
	d1.setHealthy(true)
	d2.setHealthy(true)
	count := func() int {
		chosen := 0
		for i := 0; i < 16; i++ {
			if pool.PickAdapter(map[string]bool{}, "guide-r1") == d2 {
				chosen++
			}
		}
		return chosen
	}
	if got := count(); got != 0 {
		t.Fatalf("an engine that never went down took %d requests for an adapter resident elsewhere", got)
	}
	d2.setHealthy(false)
	d2.setHealthy(true)
	if got := count(); got != 0 {
		t.Fatalf("an engine that missed one probe took %d requests", got)
	}
	d2.setHealthy(false)
	d2.down.Store(time.Now().Add(-recoveryOutage).UnixNano())
	d2.setHealthy(true)
	if got := count(); got != 16/recoveryShare {
		t.Fatalf("recovered engine took %d of 16 requests, want %d", got, 16/recoveryShare)
	}
	d2.state.Store(&engineState{Ready: true, ColdBlocked: true})
	if got := count(); got != 0 {
		t.Fatalf("a cold-blocked recovered engine took %d requests", got)
	}
	fresh := NewPool([]EngineRef{{Node: "d3", URL: "http://d3"}})
	fresh.engines[0].setHealthy(false)
	fresh.engines[0].setHealthy(true)
	if fresh.engines[0].recovering(time.Now()) {
		t.Fatal("an engine that was never healthy must not count as recovered")
	}
}
