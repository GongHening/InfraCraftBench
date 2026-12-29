package dev

import (
	"context"
	"errors"
	"sync"
	"time"

	"infracraftbench/simaccel/daemon/internal/sac"
	"infracraftbench/simaccel/daemon/internal/timing"
	"infracraftbench/simaccel/daemon/internal/weights"
)

// loadSource is where the weights of a load come from.
type loadSource int

const (
	srcStore loadSource = iota // the model store (/models), or no files at all in the test mode
	srcData                    // a weights directory of the node's data volume
)

// loadBegun is what the accept phase of LoadModel and LoadLoRA (under the device lock) hands to the part that waits.
type loadBegun struct {
	st       Status
	res      LoadResult     // set when LoadModel is answered at once (already loaded)
	lres     LoraLoadResult // the same for LoadLoRA
	done     bool
	o        *op
	rec      *LoadedRec
	checked  *weights.Checked // the model store's files: read at the modelled pace
	dir      *weights.Dir     // a directory whose files the helper process checks (closed by whoever waits)
	rel      *weights.Release // what the helper checks the directory against
	verify   bool             // the helper checks the files
	compare  bool             // and the bytes of MANIFEST.json (a weights directory)
	data     bool             // the weights come from a weights directory: a failed check is BAD_WEIGHTS
	loadNs   uint64
	rejected string // why the files of the release were refused (for the daemon's log; the reply does not say)
}

func (b *loadBegun) closeDir() {
	if b.dir != nil {
		b.dir.Close()
		b.dir = nil
	}
}

func (d *Device) loadedByName(modelID, version string) (sac.ModelInfo, bool) {
	for _, m := range d.loaded {
		if m.Spec.ModelID == modelID && m.Spec.Version == version {
			return m, true
		}
	}
	return sac.ModelInfo{}, false
}

func (d *Device) loadedByHandle(h uint32) (sac.ModelInfo, bool) {
	for _, m := range d.loaded {
		if m.Handle == h {
			return m, true
		}
	}
	return sac.ModelInfo{}, false
}

// classifyPath says where the weights of a release are: path is empty or the model store's path (storePath), or a weights
// directory below the node's data volume (parts are its components below the data directory), or neither (ok false).
func (d *Device) classifyPath(path, storePath string) (src loadSource, parts []string, ok bool) {
	if path == "" || path == storePath {
		return srcStore, nil, true
	}
	if parts, ok := d.cfg.Data.Below(path); ok {
		return srcData, parts, true
	}
	return srcStore, nil, false
}

// beginLoadLocked makes the checks of LoadModel in the order of simaccel.proto: DEVICE_ERROR; BAD_MODEL; already loaded;
// MODEL_FILES; then the core's TOO_MANY_MODELS, KV_IN_USE, HBM_FULL. The device lock is held. The part of the check of a weights
// directory that needs its content (BAD_WEIGHTS) runs while the load runs (Load).
func (d *Device) beginLoadLocked(modelID, version, path string) *loadBegun {
	d.applyReadyImportsLocked()
	if d.snap.Load().Info.State == sac.StateFaulted {
		d.noteEffectLocked(FaultDeviceError)
		return &loadBegun{st: mk(sac.ErrDevice, sac.ReasonFaulted, "the device is faulted; reset it")}
	}
	if !sac.NameOK(modelID) || !sac.NameOK(version) {
		return &loadBegun{st: mk(sac.ErrInvalidArgument, sac.ReasonBadModel, "model_id or version outside the grammar")}
	}
	release := modelID + "-" + version
	src, parts, pathOK := d.classifyPath(path, "/models/"+release)
	if !pathOK {
		return &loadBegun{st: mk(sac.ErrInvalidArgument, sac.ReasonBadModel, "path is not one of the forms allowed")}
	}
	tAccept := timing.Now()
	snapAvail := func() *loadBegun {
		return &loadBegun{st: mk(sac.ErrNotFound, sac.ReasonModelFiles, "the device has no weights for this model")}
	}
	if m, loaded := d.loadedByName(modelID, version); loaded {
		// identical release already loaded: success at once, nothing else is looked at
		out, e := d.core.LoadBegin(m.Spec)
		if e != nil {
			return &loadBegun{st: d.st(e)}
		}
		kv := d.snap.Load().Info.KVBlocksTotal
		return &loadBegun{st: ok(), done: true, res: LoadResult{Status: ok(), Info: m, AlreadyLoaded: out.AlreadyLoaded, KVBlocksTotal: kv}}
	}
	spec, rc := d.cfg.Models.Spec(modelID, version)
	if rc != sac.OK {
		return snapAvail()
	}
	b := &loadBegun{}
	if !d.checkSourceLocked(b, src, parts, weights.KindModel, release, spec.WeightsBytes, "", modelID, version) {
		bb := snapAvail()
		bb.rejected = b.rejected
		if b.rejected != "" {
			d.Ctr.ModelFilesRejected.Add(1)
		}
		return bb
	}
	if src == srcStore && d.cfg.Store == nil && !d.cfg.NoWait {
		return snapAvail() // no model store: only the test mode loads without files
	}
	lo, e := d.core.LoadBegin(spec)
	if e != nil {
		b.closeDir()
		return &loadBegun{st: d.st(e)}
	}
	o := &op{kind: opLoad, id: lo.LoadID, epoch: d.snap.Load().Info.Epoch, tAccept: tAccept}
	wake, werr := timing.NewWake()
	if werr != nil {
		_, _, _ = d.core.LoadEnd(lo.LoadID, false)
		d.refreshLocked(false)
		b.closeDir()
		return &loadBegun{st: mk(sac.ErrInternal, sac.ReasonUnspecified, "no eventfd")}
	}
	o.wake = wake
	dur := charge(lo.LoadTimeNs, d.cfg.Core.TimeScale, 1)
	o.deadline = tAccept + int64(dur)
	b.rec = d.recStartLocked(KindModel, modelID, version, "", dur)
	o.rec = b.rec
	d.cur = o
	d.refreshLocked(false)
	b.st, b.o, b.loadNs = ok(), o, dur
	return b
}

// checkSourceLocked looks at the files of a release when a load is accepted: the model store's check, or the open directory of a
// weights directory with its manifest and files present. It fills in b (what the part that waits needs) and reports whether the
// device has the files; if not, b.rejected says why. For an adapter base is the release of its base model.
func (d *Device) checkSourceLocked(b *loadBegun, src loadSource, parts []string, kind, release string, weightsBytes uint64, base, name, version string) bool {
	switch src {
	case srcStore:
		if d.cfg.Store == nil {
			return true // no store: the caller decides (the test mode loads without files)
		}
		var checked *weights.Checked
		var err error
		if kind == weights.KindAdapter {
			checked, err = d.cfg.Store.CheckAdapter(name, version, weightsBytes)
		} else {
			checked, err = d.cfg.Store.Check(name, version, weightsBytes)
		}
		if err != nil {
			b.rejected = err.Error() // not logged here: the device lock is held, and a SUT can make any number of these calls
			return false
		}
		b.checked = checked
		if d.cfg.VerifyWeights {
			dir, derr := weights.OpenDirPath(checked.Path())
			if derr != nil {
				b.rejected = derr.Error()
				return false
			}
			b.dir, b.rel, b.verify = dir, checked.AsRelease(kind, release, base), true
		}
	case srcData:
		// by the pair of names the call gave, not by the text they make: ("lora", "alpha-v1") is not the release lora-alpha-v1
		r := d.cfg.Catalog.Lookup(kind, name, version)
		if r == nil || r.Total != (weightsBytes + weights.FileScale - 1) / weights.FileScale || (kind == weights.KindAdapter && r.Base != base) {
			b.rejected = "the device was given no manifest for the " + kind + " " + release
			return false
		}
		dir, err := d.cfg.Data.Open(parts)
		if err != nil {
			b.rejected = "weights directory: " + err.Error()
			return false
		}
		if err := dir.Check(r); err != nil {
			dir.Close()
			b.rejected = "weights directory: " + err.Error()
			return false
		}
		b.dir, b.rel, b.verify, b.compare, b.data = dir, r, true, true, true
	}
	return true
}

// loadWait is what the wait of a load found.
type loadWait struct {
	err  error                // weights.ErrAborted, a read error, or the failure of the helper
	res  weights.VerifyResult // the verdict of the helper, when it ran
	late int64                // how far past the modelled end the load went, in ns (0: not at all)
}

// awaitLoad spends the load time: the files of the model store are read at the modelled pace, or the helper process checks the
// files of the directory while the modelled time passes. The load ends when both are over: at the modelled end, or later if the
// check is not done by then. A Reset or a fault ends the wait at once.
func (d *Device) awaitLoad(b *loadBegun) loadWait {
	o := b.o
	switch {
	case b.verify:
		return d.awaitVerify(b)
	case d.cfg.NoWait || b.checked == nil || b.loadNs == 0:
		if o.state.Load() == timing.Dropped {
			return loadWait{err: weights.ErrAborted}
		}
		return loadWait{}
	default:
		return loadWait{err: b.checked.Read(o.tAccept, o.deadline, o.wake, &o.state)}
	}
}

func (d *Device) awaitVerify(b *loadBegun) loadWait {
	o := b.o
	d.Ctr.WeightsChecks.Add(1)
	type result struct {
		res weights.VerifyResult
		err error
		t   int64
	}
	ch := make(chan result, 1)
	go func() {
		r, err := d.cfg.Verifier.Run(b.dir, b.rel, b.compare, &o.state)
		ch <- result{r, err, timing.Now()}
	}()
	if !d.cfg.NoWait && b.loadNs > 0 {
		if r := timing.Until(o.deadline, o.wake, &o.state, 0); r.Aborted {
			<-ch // the helper is killed by Run, which looks at the same state
			return loadWait{err: weights.ErrAborted}
		}
	}
	x := <-ch
	w := loadWait{res: x.res, err: x.err}
	if !d.cfg.NoWait {
		if late := x.t - o.deadline; late > 0 {
			w.late = late
		}
	}
	return w
}

// Load is LoadModel: an operation of the device that takes the modelled load time. ok is false if the RPC's context
// ended while the call waited in the queue.
func (d *Device) Load(ctx context.Context, modelID, version, path string) (LoadResult, bool) {
	b, ok2 := submit(d, ctx, RPCLoadModel, func() *loadBegun { return d.beginLoadLocked(modelID, version, path) },
		func(s Status) *loadBegun { return &loadBegun{st: s} })
	if !ok2 {
		return LoadResult{}, false
	}
	if b.rejected != "" {
		d.noteRejectedLoad(modelID+"-"+version, b.rejected)
	}
	if !b.st.OK() {
		return LoadResult{Status: b.st}, true
	}
	if b.done {
		return b.res, true
	}
	defer b.closeDir()
	o := b.o
	w := d.awaitLoad(b)

	var failed *failedLoad
	defer func() { d.noteFailedLoad(failed) }() // after the device lock is let go: deferred calls run in the reverse order
	d.L.Lock()
	defer d.L.Unlock()
	defer o.wake.Close()
	if errors.Is(w.err, weights.ErrAborted) || d.cur != o {
		return LoadResult{Status: o.status()}, true
	}
	if st, f := d.failedLoadLocked(b, w, modelID+"-"+version); f != nil {
		failed = f
		_, _, _ = d.core.LoadEnd(o.id, false)
		d.cur = nil
		d.refreshLocked(false)
		d.opEndedLocked()
		return LoadResult{Status: st}, true
	}
	model, kv, e := d.core.LoadEnd(o.id, true)
	d.cur = nil
	if e != nil {
		d.recFailLocked(b.rec, "INTERNAL", w.late)
		d.refreshLocked(false)
		d.opEndedLocked()
		return LoadResult{Status: d.st(e)}, true
	}
	d.recEndLocked(b.rec, model, w.late)
	d.refreshLocked(true)
	d.opEndedLocked()
	info, _ := d.loadedByHandle(model)
	return LoadResult{Status: ok(), Info: info, KVBlocksTotal: kv}, true
}

// failedLoad is what the daemon's log gets to know about a load that failed after it was accepted. It is made under the device
// lock and written once the lock is let go (noteFailedLoad).
type failedLoad struct {
	release string
	err     error  // the read or the helper failed (INTERNAL)
	what    string // the verdict of the check: weights.WhatManifest, WhatSize, WhatSHA256, WhatMissing or WhatTimeout
	file    string
	data    bool // the files are a weights directory of the data volume, not the model store's
}

// failedLoadLocked decides whether the wait found a reason to end the load without the model or adapter and, if so, records it
// and gives the status of the call and what is to be logged (nil: the load did not fail). The weights directory of the data
// volume is the node's: BAD_WEIGHTS when it is not the release, and when its files could not be read in the time that a check
// is allowed (a read that does not end is as little the release as one that fails; the volume is what the submission was given
// to put the release on). INTERNAL is everything else: the files of the model store that do not match under --verify-weights, an
// unreadable file, a helper that did not run or did not answer.
func (d *Device) failedLoadLocked(b *loadBegun, w loadWait, what string) (Status, *failedLoad) {
	switch {
	case w.err != nil:
		d.recFailLocked(b.rec, "INTERNAL", w.late)
		return mk(sac.ErrInternal, sac.ReasonUnspecified, "the weight files could not be read"), &failedLoad{release: what, err: w.err}
	case b.verify && !w.res.OK:
		f := &failedLoad{release: what, what: w.res.What, file: w.res.File, data: b.data}
		timedOut := w.res.What == weights.WhatTimeout
		if b.data {
			d.Ctr.BadWeights.Add(1)
			d.recFailLocked(b.rec, "BAD_WEIGHTS", w.late)
			msg := "the weights directory does not hold the files of the release byte for byte"
			if timedOut {
				msg = "the files of the weights directory could not be read in the time allowed"
			}
			return mk(sac.ErrInvalidArgument, sac.ReasonBadWeights, msg), f
		}
		d.recFailLocked(b.rec, "INTERNAL", w.late)
		msg := "the weight files do not match the manifest"
		if timedOut {
			msg = "the weight files could not be checked in the time allowed"
		}
		return mk(sac.ErrInternal, sac.ReasonUnspecified, msg), f
	}
	return Status{}, nil
}

// rejectedLoadLogEvery is the shortest time between two log lines of one kind about loads that were refused or failed.
const rejectedLoadLogEvery = 10 * time.Second

// The kinds of log line about loads that do not succeed. A SUT can make any number of such calls, and each kind has its own
// limit, so that a flood of one does not hide the first of another.
type loadLogKind int

const (
	logRefused loadLogKind = iota // the files of a release were refused when the call was accepted (MODEL_FILES)
	logVerdict                    // the check of the files found the weights wrong, or not readable in time (BAD_WEIGHTS)
	logFailed                     // the files could not be read or checked at all (INTERNAL)
	numLoadLogKinds
)

type rejectedLoadLimiter struct {
	mu   sync.Mutex
	now  func() time.Time // the clock; nil: time.Now (a test sets its own, so that the limit does not depend on how fast the host is)
	kind [numLoadLogKinds]struct {
		last    time.Time
		skipped uint64
	}
}

// clock reads the clock of the limiter.
func (l *rejectedLoadLimiter) clock() time.Time {
	l.mu.Lock()
	f := l.now
	l.mu.Unlock()
	if f == nil {
		return time.Now()
	}
	return f()
}

// setClock replaces the clock of the limiter (nil: time.Now again).
func (l *rejectedLoadLimiter) setClock(f func() time.Time) {
	l.mu.Lock()
	l.now = f
	l.mu.Unlock()
}

// admit says whether a line of this kind may be written at now (the first one may, then one in every rejectedLoadLogEvery) and,
// if so, how many were held back since the last line.
func (l *rejectedLoadLimiter) admit(k loadLogKind, now time.Time) (skipped uint64, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := &l.kind[k]
	if !s.last.IsZero() && now.Sub(s.last) < rejectedLoadLogEvery {
		s.skipped++
		return 0, false
	}
	skipped = s.skipped
	s.last, s.skipped = now, 0
	return skipped, true
}

// noteRejectedLoad logs why the files of a model were refused: the first time, then at most one line every ten seconds
// (a SUT that retries a load with a made-up version would otherwise fill the daemon's log; the count is in the admin
// statistics). It runs without the device lock.
func (d *Device) noteRejectedLoad(model, reason string) {
	skipped, ok := d.rejLog.admit(logRefused, d.rejLog.clock())
	if !ok {
		return
	}
	d.lg.Warn("model files rejected", "model", model, "reason", reason, "refused_since_last_line", skipped)
}

// noteFailedLoad logs a load that failed after it was accepted, with the limit of noteRejectedLoad: the counters (bad_weights_total
// and the others of the admin statistics) count every one, the log has the first and then at most one line in ten seconds of each
// kind, with the number of loads that failed since the last line. It runs without the device lock.
func (d *Device) noteFailedLoad(f *failedLoad) {
	if f == nil {
		return
	}
	if f.err != nil {
		if skipped, ok := d.rejLog.admit(logFailed, d.rejLog.clock()); ok {
			d.lg.Error("reading or checking the weights failed", "release", f.release, "err", f.err.Error(), "failed_since_last_line", skipped)
		}
		return
	}
	skipped, ok := d.rejLog.admit(logVerdict, d.rejLog.clock())
	if !ok {
		return
	}
	if f.what == weights.WhatTimeout {
		d.lg.Warn("the check of the weights did not end in time", "release", f.release, "data_dir", f.data, "failed_since_last_line", skipped)
		return
	}
	d.lg.Warn("the weights do not match the manifest", "release", f.release, "what", f.what, "file", f.file, "data_dir", f.data, "failed_since_last_line", skipped)
}

// ---------------------------------------------------------------------------------------------------------------
// Adapters

// adapterBase is the release of the base model of the adapter (loraID, version), as the device knows it from its manifests or
// its store (false: the device does not know the release). It knows the pair of names that a release is cut into, no other pair
// that makes the same text (weights.Catalog.Lookup); the store is asked for the pair too and its manifest must name it.
func (d *Device) adapterBase(loraID, version string) (base string, ok bool) {
	if r := d.cfg.Catalog.Lookup(weights.KindAdapter, loraID, version); r != nil {
		return r.Base, true
	}
	if b, found := d.cfg.Store.AdapterBase(loraID, version); found {
		return b, true
	}
	return "", false
}

// beginLoraLocked makes the checks of LoadLoRA in the order of simaccel.proto: DEVICE_ERROR; FEATURE; UNKNOWN_MODEL; BAD_LORA;
// already loaded; NO_FREE_SLOT; MODEL_FILES. The device lock is held.
func (d *Device) beginLoraLocked(model uint32, loraID, version, path string) *loadBegun {
	d.applyReadyImportsLocked()
	if d.snap.Load().Info.State == sac.StateFaulted {
		d.noteEffectLocked(FaultDeviceError)
		return &loadBegun{st: mk(sac.ErrDevice, sac.ReasonFaulted, "the device is faulted; reset it")}
	}
	if d.cfg.Core.MaxLoras == 0 {
		return &loadBegun{st: mk(sac.ErrUnsupported, sac.ReasonFeature, "the device has no adapter slots")}
	}
	base, found := d.loadedByHandle(model)
	if !found {
		return &loadBegun{st: mk(sac.ErrNotFound, sac.ReasonUnknownModel, "no such model")}
	}
	bad := func(msg string) *loadBegun { return &loadBegun{st: mk(sac.ErrInvalidArgument, sac.ReasonBadLora, msg)} }
	if !sac.NameOK(loraID) || !sac.NameOK(version) {
		return bad("lora_id or version outside the grammar")
	}
	release := loraID + "-" + version
	src, parts, pathOK := d.classifyPath(path, "/models/"+release)
	if !pathOK {
		return bad("path is not one of the forms allowed")
	}
	baseRelease := base.Spec.ModelID + "-" + base.Spec.Version
	// The test mode without a model store loads models without files (beginLoadLocked), and so adapters: any release of the
	// grammar is an adapter of the model it is asked for.
	noFiles := src == srcStore && d.cfg.Store == nil && d.cfg.NoWait
	if b, known := d.adapterBase(loraID, version); !noFiles && (!known || b != baseRelease) {
		return bad("the device does not know this release as an adapter of this model")
	}
	tAccept := timing.Now()
	for _, l := range d.loras {
		if l.Model == model && l.Spec.LoraID == loraID && l.Spec.Version == version {
			return &loadBegun{st: ok(), done: true, lres: LoraLoadResult{Status: ok(), Info: l, AlreadyLoaded: true,
				SlotsFree: d.cfg.Core.MaxLoras - uint32(len(d.loras))}}
		}
	}
	if uint32(len(d.loras)) >= d.cfg.Core.MaxLoras {
		return &loadBegun{st: mk(sac.ErrOutOfMemory, sac.ReasonNoFreeSlot, "every adapter slot is taken")}
	}
	b := &loadBegun{}
	if !d.checkSourceLocked(b, src, parts, weights.KindAdapter, release, AdapterWeightsBytes, baseRelease, loraID, version) ||
		(src == srcStore && d.cfg.Store == nil && !d.cfg.NoWait) {
		bb := &loadBegun{st: mk(sac.ErrNotFound, sac.ReasonModelFiles, "the device has no weights for this adapter"), rejected: b.rejected}
		if b.rejected != "" {
			d.Ctr.ModelFilesRejected.Add(1)
		}
		return bb
	}
	spec := sac.LoraSpec{Model: model, LoraID: loraID, Version: version, WeightsBytes: AdapterWeightsBytes, LoadTimeNs: AdapterLoadTimeNs}
	lo, e := d.core.LoraLoadBegin(spec)
	if e != nil {
		b.closeDir()
		return &loadBegun{st: d.st(e)}
	}
	o := &op{kind: opLoad, id: lo.LoadID, epoch: d.snap.Load().Info.Epoch, tAccept: tAccept}
	wake, werr := timing.NewWake()
	if werr != nil {
		_, _ = d.core.LoraLoadEnd(lo.LoadID, false)
		d.refreshLocked(false)
		b.closeDir()
		return &loadBegun{st: mk(sac.ErrInternal, sac.ReasonUnspecified, "no eventfd")}
	}
	o.wake = wake
	dur := charge(lo.LoadTimeNs, d.cfg.Core.TimeScale, 1)
	o.deadline = tAccept + int64(dur)
	b.rec = d.recStartLocked(KindAdapter, loraID, version, baseRelease, dur)
	o.rec = b.rec
	d.cur = o
	d.refreshLocked(false)
	b.st, b.o, b.loadNs = ok(), o, dur
	return b
}

func (d *Device) loraByHandle(h uint32) (sac.LoraInfo, bool) {
	for _, l := range d.loras {
		if l.Handle == h {
			return l, true
		}
	}
	return sac.LoraInfo{}, false
}

// LoadLora is LoadLoRA: an operation of the device that takes the modelled load time of the adapter. ok is false if the RPC's
// context ended while the call waited in the queue.
func (d *Device) LoadLora(ctx context.Context, model uint32, loraID, version, path string) (LoraLoadResult, bool) {
	b, ok2 := submit(d, ctx, RPCLoadLoRA, func() *loadBegun { return d.beginLoraLocked(model, loraID, version, path) },
		func(s Status) *loadBegun { return &loadBegun{st: s} })
	if !ok2 {
		return LoraLoadResult{}, false
	}
	if b.rejected != "" {
		d.noteRejectedLoad(loraID+"-"+version, b.rejected)
	}
	if !b.st.OK() {
		return LoraLoadResult{Status: b.st}, true
	}
	if b.done {
		return b.lres, true
	}
	defer b.closeDir()
	o := b.o
	w := d.awaitLoad(b)

	var failed *failedLoad
	defer func() { d.noteFailedLoad(failed) }() // after the device lock is let go: deferred calls run in the reverse order
	d.L.Lock()
	defer d.L.Unlock()
	defer o.wake.Close()
	if errors.Is(w.err, weights.ErrAborted) || d.cur != o {
		return LoraLoadResult{Status: o.status()}, true
	}
	if st, f := d.failedLoadLocked(b, w, loraID+"-"+version); f != nil {
		failed = f
		_, _ = d.core.LoraLoadEnd(o.id, false)
		d.cur = nil
		d.refreshLocked(false)
		d.opEndedLocked()
		return LoraLoadResult{Status: st}, true
	}
	handle, e := d.core.LoraLoadEnd(o.id, true)
	d.cur = nil
	if e != nil {
		d.recFailLocked(b.rec, "INTERNAL", w.late)
		d.refreshLocked(false)
		d.opEndedLocked()
		return LoraLoadResult{Status: d.st(e)}, true
	}
	d.recEndLocked(b.rec, handle, w.late)
	d.refreshLocked(true)
	d.opEndedLocked()
	info, _ := d.loraByHandle(handle)
	return LoraLoadResult{Status: ok(), Info: info, SlotsFree: d.cfg.Core.MaxLoras - uint32(len(d.loras))}, true
}

// UnloadLora is UnloadLoRA.
func (d *Device) UnloadLora(ctx context.Context, lora uint32) (UnloadLoraResult, bool) {
	return submit(d, ctx, RPCUnloadLoRA, func() UnloadLoraResult {
		e := d.core.UnloadLora(lora)
		var r UnloadLoraResult
		if e != nil {
			r.Status = d.st(e)
		} else {
			r.Status = ok()
			d.recUnloadLocked(KindAdapter, lora, UnloadCall)
		}
		d.refreshLocked(e == nil)
		r.SlotsFree = d.cfg.Core.MaxLoras - uint32(len(d.snap.Load().Loras))
		return r
	}, func(s Status) UnloadLoraResult { return UnloadLoraResult{Status: s} })
}
