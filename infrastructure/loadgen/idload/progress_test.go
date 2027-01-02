package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"infracraftbench/tools/internal/kvp"
)

func TestProgressFlushAndReply(t *testing.T) {
	path := filepath.Join(t.TempDir(), "progress.jsonl")
	log, err := startProgress(path)
	if err != nil {
		t.Fatal(err)
	}
	get := &pending{req: kvp.Request{Op: "GET"}}
	put := &pending{req: kvp.Request{Op: "PUT"}}
	dropped := &pending{req: kvp.Request{Op: "PUT"}}
	for _, p := range []*pending{get, put, dropped} {
		log.schedule(p.req.Op)
	}
	log.complete(get, "OK")
	log.flushed([]*pending{get, put})
	log.complete(put, "OVERLOADED")
	log.complete(dropped, "")
	if err := log.finish(); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	dec := json.NewDecoder(f)
	var first, last progressPoint
	for dec.More() {
		var row progressPoint
		if err := dec.Decode(&row); err != nil {
			t.Fatal(err)
		}
		if first.At == 0 {
			first = row
		}
		last = row
	}
	if first.At <= 0 || first.At >= last.At || first.GET.Scheduled != 0 || first.PUT.Scheduled != 0 {
		t.Fatal("invalid progress interval", first, last)
	}
	if last.GET != (progressCounts{Scheduled: 1, Sent: 1, Answered: 1, OK: 1}) ||
		last.PUT != (progressCounts{Scheduled: 2, Sent: 1, Answered: 1, Failed: 2}) {
		t.Fatal("a dropped request, refusal or early reply was miscounted", last)
	}
}
