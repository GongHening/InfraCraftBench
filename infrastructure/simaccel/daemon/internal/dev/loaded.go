package dev

import (
	"fmt"

	"infracraftbench/simaccel/daemon/internal/sac"
	"infracraftbench/simaccel/daemon/internal/timing"
)

// The record of the loads and unloads of models and adapters, for the admin plane (ListLoaded, loads.log; interface 0.2). One
// record per load: it is LOADING from the moment the load is accepted, LOADED when it ends, UNLOADED when the model or adapter
// is unloaded or wiped, FAILED when the load ended without one (BAD_WEIGHTS, a Reset, a fault). Everything here runs under the
// device lock.

// LoadedState is the state of a record; the numbers are those of simaccel.admin.v0.LoadedState.
type LoadedState int32

const (
	LoadLoading  LoadedState = 1
	LoadLoaded   LoadedState = 2
	LoadUnloaded LoadedState = 3
	LoadFailed   LoadedState = 4
)

// Unload causes (simaccel.admin.v0.UnloadCause).
const (
	UnloadNone = 0
	UnloadCall = 1
	UnloadWipe = 2
)

// Kinds of a record.
const (
	KindModel   = "model"
	KindAdapter = "adapter"
)

// historyLimit is how many records of loads that are over (unloaded or failed) are kept.
const historyLimit = 4096

// LoadedRec is one load of a model or an adapter and, if there was one, its unload. The admin plane reads copies.
type LoadedRec struct {
	Kind       string
	State      LoadedState
	Release    string // "sim-7b-v1", "lora-alpha-v1"
	Name       string
	Version    string
	Base       string // adapters: the release of the base model
	Handle     uint32
	ReleaseID  uint64 // sac_version_id of the release
	TLoadStart int64
	TLoadEnd   int64
	TUnload    int64
	ModelledNs uint64
	LateNs     uint64
	UnloadedBy int
	Failure    string
	Epoch      uint64
}

// versionKind is the kind that the core hashes into the release id of a model ("model") or an adapter ("lora").
func versionKind(kind string) string {
	if kind == KindAdapter {
		return "lora"
	}
	return "model"
}

func (d *Device) epochLocked() uint64 {
	if s := d.snap.Load(); s != nil {
		return s.Info.Epoch
	}
	return 0
}

// recStartLocked records a load that has been accepted.
func (d *Device) recStartLocked(kind, name, version, base string, modelledNs uint64) *LoadedRec {
	r := &LoadedRec{Kind: kind, State: LoadLoading, Release: name + "-" + version, Name: name, Version: version, Base: base,
		ReleaseID: sac.VersionID(versionKind(kind), name, version), TLoadStart: timing.Now(), ModelledNs: modelledNs, Epoch: d.epochLocked()}
	d.recs = append(d.recs, r)
	d.log.LoadEvent(r.TLoadStart, "load_start", kind, r.Release, 0, r.Epoch, fmt.Sprintf("model_ns=%d", modelledNs))
	return r
}

// recEndLocked records the end of a load whose model or adapter now exists; lateNs is how far past the modelled end the load
// went (0: not at all).
func (d *Device) recEndLocked(r *LoadedRec, handle uint32, lateNs int64) {
	now := timing.Now()
	r.State, r.Handle, r.TLoadEnd = LoadLoaded, handle, now
	if lateNs > 0 {
		r.LateNs = uint64(lateNs)
		d.Ctr.LoadsLate.Add(1)
		d.log.LoadEvent(now, "load_late", r.Kind, r.Release, handle, d.epochLocked(), fmt.Sprintf("late_ns=%d", lateNs))
	}
	d.log.LoadEvent(now, "load_end", r.Kind, r.Release, handle, d.epochLocked(), fmt.Sprintf("late_ns=%d", r.LateNs))
}

// recFailLocked records a load that ended without a model or adapter.
func (d *Device) recFailLocked(r *LoadedRec, reason string, lateNs int64) {
	if r == nil || r.State != LoadLoading {
		return
	}
	now := timing.Now()
	r.State, r.TLoadEnd, r.Failure = LoadFailed, now, reason
	if lateNs > 0 {
		r.LateNs = uint64(lateNs)
		d.Ctr.LoadsLate.Add(1)
		d.log.LoadEvent(now, "load_late", r.Kind, r.Release, 0, d.epochLocked(), fmt.Sprintf("late_ns=%d", lateNs))
	}
	d.log.LoadEvent(now, "load_failed", r.Kind, r.Release, 0, d.epochLocked(), "reason="+reason)
	d.trimRecsLocked()
}

// recUnloadLocked records the unload of the model or adapter with this handle and returns its record (nil if there is none).
func (d *Device) recUnloadLocked(kind string, handle uint32, cause int) *LoadedRec {
	for _, r := range d.recs {
		if r.Kind == kind && r.State == LoadLoaded && r.Handle == handle {
			now := timing.Now()
			r.State, r.TUnload, r.UnloadedBy = LoadUnloaded, now, cause
			c := "CALL"
			if cause == UnloadWipe {
				c = "WIPE"
			}
			d.log.LoadEvent(now, "unload", kind, r.Release, handle, d.epochLocked(), "cause="+c)
			cp := *r
			d.trimRecsLocked()
			return &cp
		}
	}
	return nil
}

// trimRecsLocked drops the oldest records of loads that are over when there are more than historyLimit of them.
func (d *Device) trimRecsLocked() {
	over := 0
	for _, r := range d.recs {
		if r.State == LoadUnloaded || r.State == LoadFailed {
			over++
		}
	}
	if over <= historyLimit {
		return
	}
	drop := over - historyLimit
	kept := d.recs[:0]
	for _, r := range d.recs {
		if drop > 0 && (r.State == LoadUnloaded || r.State == LoadFailed) {
			drop--
			d.recsTruncated = true
			continue
		}
		kept = append(kept, r)
	}
	for i := len(kept); i < len(d.recs); i++ {
		d.recs[i] = nil
	}
	d.recs = kept
}

// ListLoaded returns copies of the records: the loads that are in progress or done first, in the order of the loads, then,
// with includeOver, the history (unloaded and failed), oldest first. truncated reports that history has been dropped.
func (d *Device) ListLoaded(includeOver bool) (items []LoadedRec, truncated bool) {
	d.L.Lock()
	defer d.L.Unlock()
	for _, r := range d.recs {
		if r.State == LoadLoading || r.State == LoadLoaded {
			items = append(items, *r)
		}
	}
	if includeOver {
		for _, r := range d.recs {
			if r.State == LoadUnloaded || r.State == LoadFailed {
				items = append(items, *r)
			}
		}
	}
	return items, d.recsTruncated
}
