package main

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"sync/atomic"
)

// These workloads contain only unconditional PUTs and GETs. With no
// deletes or expirations, versions completely determine the write order.
// Record the value pool index to compare all bytes without retaining frames.
type keyObservation struct {
	sent, done int64
	version    uint64
	slot       int
	put        bool
	measured   bool
}

type trackedKey struct {
	active    atomic.Int32
	version   uint64
	slot      int
	written   bool // a measured PUT succeeded
	uncertain bool // an unanswered PUT could still take effect
	bad       bool
}

type keyVerifier struct {
	keys    []trackedKey
	overlap map[int][]keyObservation
}

type verifiedKey struct {
	Key     string `json:"key"`
	Version uint64 `json:"version"`
	SHA256  string `json:"sha256"`
}

func newKeyVerifier(n, poolSize int, preload []uint64) *keyVerifier {
	v := &keyVerifier{keys: make([]trackedKey, n), overlap: make(map[int][]keyObservation)}
	for i, ver := range preload {
		key := &v.keys[i]
		key.version, key.slot = ver, i%poolSize
		key.uncertain = ver == 0
	}
	return v
}

// Call before timestamping the send. End under the statistics lock, after
// timestamping receipt. Once the active count reaches zero, later calls
// cannot overlap this group and its individual observations can be freed.
func (v *keyVerifier) begin(index int) {
	v.keys[index].active.Add(1)
}

func (v *keyVerifier) end(index int, obs keyObservation, status string, definite bool) {
	key := &v.keys[index]
	active := key.active.Add(-1)
	switch {
	case status == "WRONG_RESPONSE" || status == "NOT_FOUND":
		key.bad = true
	case obs.put && status != "OK" && !definite:
		key.uncertain = true
	}
	if key.bad || key.uncertain {
		delete(v.overlap, index)
		return
	}
	group := v.overlap[index]
	if active == 0 && len(group) == 0 {
		if status == "OK" {
			key.apply(obs)
		}
		return
	}
	if status == "OK" {
		group = append(group, obs)
	}
	if active > 0 {
		v.overlap[index] = group
		return
	}
	delete(v.overlap, index)
	// The writer of version v must precede all readers of v. Those
	// readers can be placed in order of invocation. Each operation must
	// still fit between its own send and answer after its predecessors.
	slices.SortFunc(group, func(a, b keyObservation) int {
		if a.version != b.version {
			return cmp.Compare(a.version, b.version)
		}
		if a.put != b.put {
			if a.put {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.sent, b.sent)
	})
	var earliest int64
	for _, op := range group {
		earliest = max(earliest, op.sent)
		if earliest > op.done {
			key.bad = true
			return
		}
		key.apply(op)
	}
}

func (k *trackedKey) apply(obs keyObservation) {
	if obs.put {
		if obs.version != k.version+1 {
			k.bad = true
		}
		k.version, k.slot = obs.version, obs.slot
		k.written = k.written || obs.measured
	} else if obs.version != k.version || obs.slot != k.slot {
		k.bad = true
	}
}

// Sample independently of the request stream. Include a busy key, other
// measured writes and stable preload keys when both groups exist.
func (v *keyVerifier) finish(sum *runSummary, keys, values [][]byte) {
	const sample = 32
	rng := rand.New(rand.NewPCG(sum.Seed, 0x72656164))
	type reservoir struct {
		seen int
		keys []int
	}
	var written, stable reservoir
	busiest := -1
	for i := range v.keys {
		key := &v.keys[i]
		if key.bad || key.active.Load() != 0 {
			sum.KeyErrors++
			continue
		}
		if key.uncertain {
			sum.UncertainKeys++
			continue
		}
		if key.version == 0 {
			continue
		}
		r := &stable
		if key.written {
			r = &written
			if busiest == -1 || key.version > v.keys[busiest].version {
				busiest = i
			}
		}
		r.seen++
		if len(r.keys) < sample {
			r.keys = append(r.keys, i)
		} else if j := rng.IntN(r.seen); j < sample {
			r.keys[j] = i
		}
	}
	if busiest >= 0 {
		if i := slices.Index(written.keys, busiest); i >= 0 {
			written.keys[i] = written.keys[0]
		}
		written.keys[0] = busiest
	}
	n := min(len(written.keys), max(sample/2, sample-len(stable.keys)))
	for _, i := range append(written.keys[:n], stable.keys[:min(sample-n, len(stable.keys))]...) {
		key := &v.keys[i]
		sum.VerifiedKeys = append(sum.VerifiedKeys, verifiedKey{Key: string(keys[i]), Version: key.version,
			SHA256: fmt.Sprintf("%x", sha256.Sum256(values[key.slot]))})
	}
}

// A snapshot can separate the fill and timed load into different processes.
// Keep the exact acknowledged preload versions with their generating seed.
func saveVersions(path string, seed uint64, versions []uint64) error {
	b := make([]byte, 0, 8*(len(versions)+1))
	b = binary.LittleEndian.AppendUint64(b, seed)
	for _, ver := range versions {
		b = binary.LittleEndian.AppendUint64(b, ver)
	}
	return os.WriteFile(path, b, 0600)
}

func readVersions(path string, seed uint64, versions []uint64) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if len(b) != 8*(len(versions)+1) || binary.LittleEndian.Uint64(b) != seed {
		return fmt.Errorf("preload versions do not match the key count and seed")
	}
	for i := range versions {
		versions[i] = binary.LittleEndian.Uint64(b[8*(i+1):])
	}
	return nil
}
