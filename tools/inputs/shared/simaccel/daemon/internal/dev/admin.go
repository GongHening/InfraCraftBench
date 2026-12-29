package dev

import (
	"fmt"

	"infracraftbench/simaccel/daemon/internal/sac"
	"infracraftbench/simaccel/daemon/internal/timing"
)

// FreshSnapshot reads the core's state under the device lock (the snapshot of GetStats can be older than the last
// completed Step by one core call at most, but the admin plane asks for the number itself).
func (d *Device) FreshSnapshot() *Snapshot {
	d.L.Lock()
	defer d.L.Unlock()
	d.refreshLocked(false)
	return d.snap.Load()
}

// TagEntry is the accounting of one tag.
type TagEntry struct {
	Name  string
	Stats sac.TagStats
	KV    sac.TagKVStats // interface 0.3: the KV that moved for the tag's sequences
}

// TagPage returns the accounting of the tag ids first .. first+limit-1 (fewer at the end) and the number of tags.
func (d *Device) TagPage(first, limit uint32) ([]TagEntry, uint32) {
	d.L.Lock()
	defer d.L.Unlock()
	total := d.core.TagCount()
	var out []TagEntry
	for id := first; id < total && uint32(len(out)) < limit; id++ {
		name, st, ok := d.core.TagAt(id)
		if !ok {
			break
		}
		kv, _ := d.core.TagKVStatsByID(id)
		out = append(out, TagEntry{Name: name, Stats: st, KV: kv})
	}
	return out, total
}

// TagsByName returns the accounting of the named tags, one entry per name in the order given; Known is false for a
// tag that was never used.
func (d *Device) TagsByName(names []string) []TagEntry {
	d.L.Lock()
	defer d.L.Unlock()
	out := make([]TagEntry, len(names))
	for i, n := range names {
		out[i] = TagEntry{Name: n, Stats: d.core.TagStatsByName(n)}
		if out[i].Stats.Known {
			out[i].KV, _ = d.core.TagKVStatsByID(out[i].Stats.TagID)
		}
	}
	return out
}

// WipeResult is what Wipe did.
type WipeResult struct {
	Status   Status
	Epoch    uint64
	Unloaded []LoadedRec // adapters first, then models
	TNs      int64
}

// Wipe is what the grader's fault controller does to the device of a node that goes down: a Reset, then the unload of every
// adapter and every model, so that the next GetDeviceInfo shows nothing loaded. The daemon runs on the grader's side of the
// node and does not go down with it. SLOW and LINK faults stay, as after a Reset.
func (d *Device) Wipe() WipeResult {
	d.L.Lock()
	defer d.L.Unlock()
	if st := d.resetLocked("Wipe"); !st.OK() {
		return WipeResult{Status: st}
	}
	var out []LoadedRec
	fail := func(e *sac.Err) WipeResult {
		d.refreshLocked(true)
		return WipeResult{Status: d.st(e), Epoch: d.snap.Load().Info.Epoch, Unloaded: out, TNs: timing.Now()}
	}
	for _, l := range append([]sac.LoraInfo(nil), d.loras...) {
		if e := d.core.UnloadLora(l.Handle); e != nil {
			return fail(e)
		}
		if r := d.recUnloadLocked(KindAdapter, l.Handle, UnloadWipe); r != nil {
			out = append(out, *r)
		}
	}
	for _, m := range append([]sac.ModelInfo(nil), d.loaded...) {
		if e := d.core.Unload(m.Handle); e != nil {
			return fail(e)
		}
		if r := d.recUnloadLocked(KindModel, m.Handle, UnloadWipe); r != nil {
			out = append(out, *r)
		}
	}
	d.refreshLocked(true)
	now := timing.Now()
	s := d.snap.Load()
	d.log.LoadEvent(now, "wipe", "-", "-", 0, s.Info.Epoch, fmt.Sprintf("unloaded=%d", len(out)))
	return WipeResult{Status: ok(), Epoch: s.Info.Epoch, Unloaded: out, TNs: now}
}
