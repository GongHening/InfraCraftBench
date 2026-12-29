// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"net/http"
	"reflect"
	"testing"
	"time"
)

func TestRestartPreservesReplayAndOriginalExpiry(t *testing.T) {
	dir := t.TempDir()
	var before, after replayStore
	if err := before.init(dir); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	body := []byte("{\"stream\":true}")
	u, ok := before.begin("unit.json", body, now)
	if !ok {
		t.Fatal("first request rejected")
	}
	if _, ok := before.begin("unit.json", body, now); ok {
		t.Fatal("concurrent request accepted")
	}
	expected := &cachedResponse{
		Header: http.Header{"Content-Type": {"text/event-stream"}, "X-Halyard-Release": {"sim-7b-v2"}},
		Model:  "sim-7b", Prompt: 32, Completion: 1,
		Body: []byte("data: {\"id\":\"original\"}\n\ndata: [DONE]\n\n"),
	}
	if err := before.commit("unit.json", u, expected); err != nil {
		t.Fatal(err)
	}
	before.end("unit.json", u, true)
	if err := after.init(dir); err != nil {
		t.Fatal(err)
	}
	last := now.Add(time.Hour - time.Second)
	if _, ok := after.begin("unit.json", append(body, ' '), last); ok {
		t.Fatal("different bytes under the same key accepted")
	}
	if replay, ok := after.begin("unit.json", body, last); !ok || !reflect.DeepEqual(replay.Response, expected) {
		t.Fatalf("did not restore the original response: %+v", replay)
	}
	if fresh, ok := after.begin("unit.json", []byte("{}"), now.Add(time.Hour)); !ok || fresh.Response != nil {
		t.Fatal("a replay extended the billing window")
	}
}

func TestRefusalDoesNotReserveKey(t *testing.T) {
	var store replayStore
	if err := store.init(""); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	first, _ := store.begin("unit.json", []byte("invalid"), now)
	store.end("unit.json", first, false)
	if next, ok := store.begin("unit.json", []byte("corrected"), now); !ok || next.Attempt != 1 {
		t.Fatal("first admission blocked by a rejected request")
	}
}
