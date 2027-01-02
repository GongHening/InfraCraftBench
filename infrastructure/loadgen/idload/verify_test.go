package main

import (
	"bufio"
	"crypto/sha256"
	"fmt"
	"math/rand/v2"
	"net"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"infracraftbench/tools/internal/workload"
)

func TestVerifiedKeyOrder(t *testing.T) {
	put := keyObservation{sent: 10, done: 20, version: 2, slot: 1, put: true}
	for _, test := range []struct {
		name string
		ops  []keyObservation
		bad  bool
	}{
		{"preload", []keyObservation{{sent: 1, done: 2, version: 1}}, false},
		{"other-key", []keyObservation{{sent: 1, done: 2, version: 1, slot: 1}}, true},
		{"overlap-old", []keyObservation{put, {sent: 15, done: 21, version: 1}}, false},
		{"stale", []keyObservation{put, {sent: 21, done: 22, version: 1}}, true},
		{"wrong-value", []keyObservation{put, {sent: 21, done: 22, version: 2}}, true},
		{"early-read", []keyObservation{{sent: 1, done: 9, version: 2, slot: 1}, put}, true},
		{"overlap-new", []keyObservation{{sent: 1, done: 11, version: 2, slot: 1}, put}, false},
		{"reordered-writes", []keyObservation{{sent: 15, done: 17, version: 3, slot: 2, put: true}, put}, false},
		{"repeated-write-version", []keyObservation{put, put}, true},
		{"gap", []keyObservation{{sent: 1, done: 2, version: 3, put: true}}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			v := newKeyVerifier(1, 3, []uint64{1})
			for range test.ops {
				v.begin(0)
			}
			for _, op := range test.ops {
				v.end(0, op, "OK", true)
			}
			if len(v.overlap) != 0 || v.keys[0].bad != test.bad {
				t.Fatalf("bad=%v, remaining=%v", v.keys[0].bad, v.overlap)
			}
		})
	}
}

func TestVerifiedKeySamples(t *testing.T) {
	keys := make([][]byte, 100)
	preload := make([]uint64, len(keys))
	values := [][]byte{[]byte("preload"), []byte("updated")}
	for i := range keys {
		keys[i], preload[i] = []byte(fmt.Sprintf("k%015d", i)), 1
	}
	v := newKeyVerifier(len(keys), len(values), preload)
	for i := range 90 {
		v.begin(i)
		v.end(i, keyObservation{put: true, slot: 1, version: 2, measured: true}, "OK", true)
	}
	v.begin(1)
	v.end(1, keyObservation{put: true}, "TIMEOUT", false)
	v.begin(2)
	v.end(2, keyObservation{put: true}, "OVERLOADED", true)
	v.begin(3)
	v.end(3, keyObservation{put: true, version: 3, slot: 1, measured: true}, "OK", true)
	sum := &runSummary{}
	v.finish(sum, keys, values)
	if sum.KeyErrors != 0 || sum.UncertainKeys != 1 || len(sum.VerifiedKeys) != 32 {
		t.Fatal("incorrect verification summary")
	}
	seen := map[string]bool{}
	for _, key := range sum.VerifiedKeys {
		if seen[key.Key] || key.Key == string(keys[1]) {
			t.Fatal("duplicate or indeterminate key", key)
		}
		seen[key.Key] = true
		if key.Version >= 2 && key.SHA256 != fmt.Sprintf("%x", sha256.Sum256(values[1])) {
			t.Fatal("digest does not match last PUT", key)
		}
	}
	if !seen[string(keys[3])] || !seen[string(keys[99])] {
		t.Fatal("missing busiest key or stable preload")
	}
}

func TestPreloadVersions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "versions")
	want := []uint64{1, 0, 2}
	if err := saveVersions(path, 42, want); err != nil {
		t.Fatal(err)
	}
	got := make([]uint64, len(want))
	if err := readVersions(path, 42, got); err != nil || !slices.Equal(got, want) {
		t.Fatal(got, err)
	}
	if readVersions(path, 43, got) == nil || readVersions(path, 42, got[:2]) == nil {
		t.Fatal("accepted mismatched fill")
	}
}

func TestClosedFinalReply(t *testing.T) {
	for _, test := range []struct {
		version         uint64
		errors, samples int
	}{{1, 0, 1}, {2, 1, 0}} {
		local, remote := net.Pipe()
		defer remote.Close()
		go func() {
			if readRequest(remote) != nil {
				// The first reply ends the run after the measurement window.
				time.Sleep(80 * time.Millisecond)
				remote.Write(responseFrame(1, 1, test.version))
			}
		}()
		c := &conn{nc: local, br: bufio.NewReader(local)}
		wl := &workload.Def{MaxInFlightPerConnection: 1, Mix: map[string]float64{"PUT": 1}}
		wl.Keyspace.Count = 1
		sum := &runSummary{Classes: map[string]*classStats{}, LoaderOK: true, verify: newKeyVerifier(1, 1, nil)}
		err := runClosed(testSchema(), []*conn{c}, wl, [][]byte{[]byte("key")}, [][]byte{[]byte("value")},
			rand.New(rand.NewPCG(0, 1)), sum, 0, .05, filepath.Join(t.TempDir(), "summary.json"), time.Second, "")
		if err != nil || sum.KeyErrors != test.errors || len(sum.VerifiedKeys) != test.samples {
			t.Fatalf("late version %d: err=%v, bad=%d, verified=%v", test.version, err, sum.KeyErrors, sum.VerifiedKeys)
		}
	}
}
