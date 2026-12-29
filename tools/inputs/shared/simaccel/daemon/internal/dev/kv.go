package dev

import (
	"context"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"infracraftbench/simaccel/daemon/internal/eventlog"
	fpb "infracraftbench/simaccel/daemon/internal/pb/fabric"
	"infracraftbench/simaccel/daemon/internal/sac"
	"infracraftbench/simaccel/daemon/internal/timing"
	"infracraftbench/simaccel/daemon/internal/xfer"
)

// KV export and import (interface 0.3, docs/simaccel.md 3.9).
//
// ExportKV and ReleaseExport are calls like FreeBlocks: they wait in the queue behind the operation in flight, take no device time
// and change no block. ImportKV is not an operation of the device: it makes its checks and puts its transfer in line on the links
// (the fabric), waits for the end of the transfer on the handler's own thread, reads the committed content of the export from the
// exporting device through the fabric, and writes it as soon as no operation of this device is in flight (at once, or when the Step
// or the LoadLoRA in flight ends; a write is also made before an operation begins, so that a stream of Steps cannot hold an import
// back). A Reset or a fault of the device, a link that goes down, the close of the export it reads, and an RPC that ends before the
// transfer has started, drop an import.
//
// The notices of the fabric about a transfer (a new plan, a cut) carry the version of the plan they belong to, and a transfer is
// named by the pair (instance of the fabric, transfer number): the device applies a notice only to the transfer of the instance it is
// attached to, and only if its version is newer than the one it applied last.

// FabricLink is what the device needs of the fabric; fabricclient.Client implements it.
type FabricLink interface {
	Attached() bool
	// Refused says why the fabric refused the device the last time it tried to attach (its key check value is not the fabric's), "" if
	// it did not.
	Refused() string
	// Link returns the bandwidth (bytes per second) and the fixed time of a transfer (ns) the fabric announced.
	Link() (bandwidth, latencyNs uint64)
	Resolve(ctx context.Context, handle string) (*fpb.ResolveResponse, error)
	Reserve(ctx context.Context, handle string, timeScale float64) (*fpb.ReserveResponse, error)
	Fetch(ctx context.Context, instance, transfer uint64) (*fpb.FetchResponse, error)
	Finish(ctx context.Context, instance, transfer uint64, kind fpb.FinishKind, release bool) (released bool, err error)
	// Release forwards the release of handles of other devices; notReached counts the handles that could not be delivered.
	Release(ctx context.Context, handles []string) (released, unknown, notReached uint32, err error)
	// ExportsClosed tells the fabric that exports of this device are closed (all of the epoch, or the listed ones).
	ExportsClosed(ctx context.Context, epoch uint64, all bool, ids []uint64) (cut uint32, err error)
	SetLink(ctx context.Context, up bool) (aborted uint32, err error)
}

// why an import was dropped
const (
	dropNone int32 = iota
	dropReset
	dropFault
	dropLink   // a link went down: LINK_DOWN
	dropCancel // the RPC ended before the transfer started
	dropFabric // the fabric went away
	dropExport // the export it reads was closed: UNKNOWN_EXPORT
)

var (
	linkDownSt   = mk(sac.ErrLinkError, sac.ReasonLinkDown, "a link of the transfer is down")
	exportGone   = mk(sac.ErrNotFound, sac.ReasonUnknownExport, "the export is not open")
	sameDeviceSt = mk(sac.ErrInvalidArgument, sac.ReasonSameDevice, "the export belongs to this device")
)

const (
	// maxNotes and noteTTL bound what the device keeps of notices about transfers it has not registered yet: a notice that comes
	// before the response to Reserve is kept for the moment between the two, not for good.
	maxNotes = 256
	noteTTL  = 5 * time.Second
	// linkRetryMin and linkRetryMax are the pauses between the attempts to tell the fabric the state of the link.
	linkRetryMin = 100 * time.Millisecond
	linkRetryMax = 2 * time.Second
	// closedChunk is the most export ids that one ExportsClosed call carries.
	closedChunk = 4096
)

type exportMeta struct {
	tCreated int64
	handle   string
	// described: the fabric has asked about the export, so a transfer may read it and the fabric must be told when it is closed.
	described bool
}

type applyResult struct {
	err     *sac.Err
	dropped bool
}

// importState is an import between its acceptance by the core and its end.
type importState struct {
	id        uint64 // the core's import id
	seq       uint64
	tagID     uint32
	handle    string
	release   bool
	fromUID   string
	fromEpoch uint64
	exportID  uint64
	nBlocks   uint32
	bytes     uint64
	imageSize uint64

	instance uint64 // the start of the fabric that made the reservation; with transfer it names the transfer
	transfer uint64
	dur      uint64
	startNs  atomic.Int64
	endNs    atomic.Int64
	cutNs    atomic.Int64 // when the import was dropped or its transfer cut (0: it was not)
	wake     *timing.Wake
	state    atomic.Int32 // timing.Running, or timing.Dropped
	cause    atomic.Int32 // dropNone, or why it was dropped

	version uint64 // the version of the plan applied last (guarded by kvState.xmu)

	// guarded by the device lock
	reserved     bool
	image        []byte
	waitingApply bool
	done         chan applyResult
	tStart       int64 // when the transfer started, as announced; 0 until reserved
}

// transferKey names a transfer of the fabric: the numbers start at 1 in every start of the fabric.
type transferKey struct{ instance, transfer uint64 }

// note remembers notices of the fabric about a transfer the device has not registered yet (they came before the response to Reserve).
type note struct {
	at       int64 // when the first notice came
	sched    bool
	version  uint64
	start    uint64
	end      uint64
	abort    bool
	abortVer uint64
	abortWhy fpb.Outcome
	abortAt  int64
}

// closedQueue holds what the device owes the fabric: the exports that were closed while a transfer may read them (the fabric ends
// those transfers when it is told). Many closings are told in one call.
type closedQueue struct {
	mu       sync.Mutex
	hasAll   bool
	allEpoch uint64
	ids      map[uint64]map[uint64]struct{} // epoch -> export ids
	kick     chan struct{}
	done     chan struct{}
}

// kvState is the part of a Device that the transfer of KV needs.
type kvState struct {
	fab      FabricLink
	uid      string
	key      xfer.Key
	linkTurn chan struct{} // orders the begin and the reservation of the imports of this device: a token, so that the wait for it ends with the RPC
	linkDown atomic.Int32
	linkKick chan struct{}
	linkStop chan struct{}
	linkDone chan struct{}
	exports  map[uint64]*exportMeta // guarded by the device lock
	imports  map[uint64]*importState
	ready    []*importState    // images that wait for the operation in flight to end
	seqSet   map[uint64]uint32 // the open sequences and their tag ids (guarded by the device lock)
	gen      atomic.Uint64     // counted up each time the device attaches to the fabric or loses it
	closed   closedQueue
	xmu      sync.Mutex
	instance uint64                       // the instance of the fabric the device is attached to, 0 if it is not (guarded by xmu)
	byTrans  map[transferKey]*importState // guarded by xmu
	notes    map[uint64]*note             // by transfer number, of the instance above (guarded by xmu)
	linkBW   atomic.Uint64
	linkLat  atomic.Uint64
}

func (d *Device) initKV() {
	d.kv.exports = map[uint64]*exportMeta{}
	d.kv.imports = map[uint64]*importState{}
	d.kv.seqSet = map[uint64]uint32{}
	d.kv.linkTurn = make(chan struct{}, 1)
	d.kv.byTrans = map[transferKey]*importState{}
	d.kv.notes = map[uint64]*note{}
	d.kv.fab, d.kv.uid, d.kv.key = d.cfg.Fabric, d.cfg.UID, d.cfg.Key
	if d.kv.fab != nil {
		d.kv.linkKick = make(chan struct{}, 1)
		d.kv.linkStop = make(chan struct{})
		d.kv.linkDone = make(chan struct{})
		d.kv.closed.ids = map[uint64]map[uint64]struct{}{}
		d.kv.closed.kick = make(chan struct{}, 1)
		d.kv.closed.done = make(chan struct{})
		go d.linkLoop()
		go d.closedLoop()
	}
}

// HasFabric reports whether the device has a link (the capability "kv_transfer").
func (d *Device) HasFabric() bool { return d.kv.fab != nil }

// UID is the name of the device on the fabric ("" without one).
func (d *Device) UID() string { return d.kv.uid }

// LinkUp reports whether the link of the device is up: it has a fabric, is attached to it and no link fault is active.
func (d *Device) LinkUp() bool {
	return d.kv.fab != nil && d.kv.fab.Attached() && d.kv.linkDown.Load() == 0
}

// LinkParams returns the bandwidth and the fixed time of a transfer on the link (0, 0 without a fabric).
func (d *Device) LinkParams() (bandwidth, latencyNs uint64) {
	if d.kv.fab == nil {
		return 0, 0
	}
	if bw, lat := d.kv.fab.Link(); bw != 0 {
		return bw, lat
	}
	return d.kv.linkBW.Load(), d.kv.linkLat.Load()
}

// ImportsInFlight is the gauge of GetStats: the imports that the core has accepted and that are not over, from the moment they are
// accepted (the same count that limits.max_imports bounds): they wait for the links, run, or wait for the operation in flight.
func (d *Device) ImportsInFlight() uint32 { return d.snap.Load().KV.ImportsInFlight }

// FabricAttached reports whether the daemon is connected to the fabric.
func (d *Device) FabricAttached() bool { return d.kv.fab != nil && d.kv.fab.Attached() }

// FabricRefusal says why the fabric refused the device, "" if it did not (or there is no fabric).
func (d *Device) FabricRefusal() string {
	if d.kv.fab == nil {
		return ""
	}
	return d.kv.fab.Refused()
}

// lockLink waits for the turn to begin an import and have its transfer reserved (the reservations reach the fabric in the order in
// which the imports arrived). The wait ends with the RPC: an import behind one whose reservation takes long (an exporter that does not
// answer) gives up at its own deadline and does not wait for the other. It is false if the RPC ended.
func (d *Device) lockLink(ctx context.Context) bool {
	select {
	case d.kv.linkTurn <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

func (d *Device) unlockLink() { <-d.kv.linkTurn }

// kickLink asks the link loop to tell the fabric the state of the link.
func (d *Device) kickLink() {
	if d.kv.linkKick == nil {
		return
	}
	select {
	case d.kv.linkKick <- struct{}{}:
	default:
	}
}

// linkLoop sends the state of the link to the fabric, always the latest one, one call at a time. A call that fails while the daemon is
// still attached is made again after a pause that grows to two seconds, until it succeeds: the fabric must not keep a state that is
// no longer the link's. A daemon that is not attached tells the state when it attaches.
func (d *Device) linkLoop() {
	defer close(d.kv.linkDone)
	wait := linkRetryMin
	var retry <-chan time.Time
	for {
		select {
		case <-d.kv.linkStop:
			return
		case <-d.kv.linkKick:
		case <-retry:
		}
		retry = nil
		up := d.kv.linkDown.Load() == 0
		ctx, cancel := d.stopCtx(5 * time.Second)
		aborted, err := d.kv.fab.SetLink(ctx, up)
		cancel()
		if err != nil {
			if d.kv.fab.Attached() {
				retry = time.After(wait)
				wait = min(2*wait, linkRetryMax)
			}
			continue
		}
		wait = linkRetryMin
		if !up && aborted > 0 {
			d.L.Lock()
			for i := uint32(0); i < aborted; i++ {
				d.noteEffectLocked(FaultLinkDown)
			}
			d.L.Unlock()
		}
	}
}

// stopCtx is a context that ends after the timeout or when the device is stopped: the loops that tell the fabric something must not
// hold up the shutdown of the device.
func (d *Device) stopCtx(timeout time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	go func() {
		select {
		case <-d.kv.linkStop:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// noteClosed records that exports of the device are closed, to be told to the fabric (all: every export of the epoch or an earlier
// one). Only exports that the fabric has asked about can have a transfer reading them; the caller has left out the others.
func (d *Device) noteClosed(epoch uint64, all bool, ids []uint64) {
	q := &d.kv.closed
	if q.kick == nil {
		return
	}
	q.mu.Lock()
	if all {
		q.hasAll = true
		q.allEpoch = max(q.allEpoch, epoch)
	} else {
		set := q.ids[epoch]
		if set == nil {
			set = map[uint64]struct{}{}
			q.ids[epoch] = set
		}
		for _, id := range ids {
			set[id] = struct{}{}
		}
	}
	q.mu.Unlock()
	select {
	case q.kick <- struct{}{}:
	default:
	}
}

// closedLoop tells the fabric about the closed exports, off the path of the calls that closed them. The telling is best effort: the
// fabric looks at an export again when a waiting transfer starts and when a transfer ends.
func (d *Device) closedLoop() {
	q := &d.kv.closed
	defer close(q.done)
	for {
		select {
		case <-d.kv.linkStop:
			return
		case <-q.kick:
		}
		q.mu.Lock()
		hasAll, allEpoch, byEpoch := q.hasAll, q.allEpoch, q.ids
		q.hasAll, q.allEpoch, q.ids = false, 0, map[uint64]map[uint64]struct{}{}
		q.mu.Unlock()
		if hasAll {
			d.tellClosed(allEpoch, true, nil)
		}
		for epoch, set := range byEpoch {
			ids := make([]uint64, 0, min(len(set), closedChunk))
			for id := range set {
				ids = append(ids, id)
				if len(ids) == closedChunk {
					d.tellClosed(epoch, false, ids)
					ids = ids[:0]
				}
			}
			if len(ids) > 0 {
				d.tellClosed(epoch, false, ids)
			}
		}
	}
}

// tellClosed makes one ExportsClosed call, again a few times if it fails while the daemon is attached.
func (d *Device) tellClosed(epoch uint64, all bool, ids []uint64) {
	for try := 0; try < 4; try++ {
		if !d.kv.fab.Attached() {
			return // a fabric that lost the daemon ended its transfers then
		}
		ctx, cancel := d.stopCtx(5 * time.Second)
		_, err := d.kv.fab.ExportsClosed(ctx, epoch, all, ids)
		cancel()
		if err == nil {
			return
		}
		select {
		case <-d.kv.linkStop:
			return
		case <-time.After(100 * time.Millisecond):
		}
	}
	// The fabric is attached and could not be told. The transfers that read these exports are looked at again by the fabric when they
	// are due to start and when they end, and until then they hold the links.
	d.lg.Warn("the fabric could not be told that exports are closed: the transfers that read them end at their planned end",
		"epoch", epoch, "all", all, "exports", len(ids))
}

func (d *Device) stopKV() {
	if d.kv.linkStop != nil {
		select {
		case <-d.kv.linkStop:
		default:
			close(d.kv.linkStop)
		}
		<-d.kv.linkDone
		<-d.kv.closed.done
	}
}

// ---------------------------------------------------------------------------------------------------------------
// Logs

func (d *Device) logExport(t int64, o sac.ExportOut) {
	d.log.XferEvent(t, "export", o.ExportID, o.Epoch, fmt.Sprintf("seq=%d tag_id=%d blocks=%d bytes=%d model_release=%d lora_release=%d",
		o.Seq, o.TagID, o.NBlocks, o.Bytes, o.ModelVersionID, o.LoraVersionID))
}

func (d *Device) logRelease(t int64, id, epoch uint64, cause string, blocks uint32) {
	d.log.XferEvent(t, "release", id, epoch, fmt.Sprintf("cause=%s blocks=%d", cause, blocks))
}

func outcomeName(st Status, applied bool) string {
	switch {
	case applied:
		return "applied"
	case st.Reason == sac.ReasonLinkDown:
		return "LINK_DOWN"
	case st.Reason == sac.ReasonUnknownExport:
		return "UNKNOWN_EXPORT"
	case st.Code == sac.ErrDevice:
		return "DEVICE_ERROR"
	case st.Code == sac.ErrAborted:
		return "ABORTED"
	}
	return "FAILED"
}

// ---------------------------------------------------------------------------------------------------------------
// Results

type (
	// ExportResult is the reply to ExportKV.
	ExportResult struct {
		Status      Status
		Handle      string
		ExportID    uint64
		Blocks      uint32
		Bytes       uint64
		Epoch       uint64
		ExportsOpen uint32
	}
	// ImportResult is the reply to ImportKV.
	ImportResult struct {
		Status   Status
		TXferNs  uint64
		Bytes    uint64
		Epoch    uint64
		Released bool
	}
	// ReleaseResult is the reply to ReleaseExport.
	ReleaseResult struct {
		Status      Status
		Released    uint32
		Unknown     uint32
		ExportsOpen uint32
		// NotReached counts the handles of other devices that could not be delivered to the device that owns the export (the fabric
		// or the owner did not answer): the exports are still open.
		NotReached uint32
	}
	// ExportRecord is an open export as the admin plane lists it.
	ExportRecord struct {
		ExportID, Epoch, Seq             uint64
		Handle, Tag                      string
		TagID, Blocks                    uint32
		Bytes, ModelRelease, LoraRelease uint64
		TCreatedNs                       int64
	}
)

// ---------------------------------------------------------------------------------------------------------------
// ExportKV and ReleaseExport

// Export is ExportKV: it waits in the queue behind the operation in flight, like FreeBlocks.
func (d *Device) Export(ctx context.Context, seq uint64, blocks []uint32) (ExportResult, bool) {
	var o sac.ExportOut
	res, applied := submit(d, ctx, RPCExportKV, func() ExportResult {
		out, e := d.core.ExportKV(seq, blocks)
		var r ExportResult
		if e != nil {
			r.Status = d.st(e)
		} else {
			r.Status, r.ExportID, r.Blocks, r.Bytes, r.Epoch, r.ExportsOpen = ok(), out.ExportID, out.NBlocks, out.Bytes, out.Epoch, out.ExportsOpen
			r.Handle = d.kv.key.Make(d.kv.uid, out.Epoch, out.ExportID)
			d.kv.exports[out.ExportID] = &exportMeta{tCreated: timing.Now(), handle: r.Handle}
			o = out
		}
		d.refreshLocked(false)
		return r
	}, func(s Status) ExportResult { return ExportResult{Status: s} })
	if applied && res.Status.OK() {
		d.logExport(timing.Now(), o)
	}
	return res, applied
}

// closeExportsLocked releases the exports among the ids that are open, logs them with the cause and forgets their records (the
// device lock is held). It returns how many it released.
func (d *Device) closeExportsLocked(ids []uint64, cause string) (closed uint32) {
	now := timing.Now()
	for _, id := range ids {
		if e, err := d.core.GetExport(id); err == nil {
			if d.core.ExportClose(id) {
				closed++
				delete(d.kv.exports, id)
				d.Ctr.ExportsReleased.Add(1)
				d.logRelease(now, id, e.Epoch, cause, e.NBlocks)
			}
		}
	}
	return closed
}

// ReleaseExport is ReleaseExport. The ids and the handles of this device are released in the queue, like FreeBlocks; the handles
// of other devices are forwarded to the fabric, which asks the device that owns them to release them at once.
func (d *Device) ReleaseExport(ctx context.Context, ids []uint64, handles []string) (ReleaseResult, bool) {
	type ref struct{ id, epoch uint64 }
	var foreign []string
	var mine []ref
	var badHandles uint32
	for _, h := range handles {
		uid, epoch, id, valid := d.kv.key.Parse(h)
		switch {
		case !valid:
			badHandles++ // no device of this deployment and run made it
		case uid == d.kv.uid:
			mine = append(mine, ref{id, epoch})
		default:
			foreign = append(foreign, h)
		}
	}
	nIDs, nHandles := uint32(len(ids)), uint32(len(handles))
	res, applied := submit(d, ctx, RPCReleaseExport, func() ReleaseResult {
		all := append([]uint64(nil), ids...)
		var stale uint32
		for _, m := range mine {
			if e, err := d.core.GetExport(m.id); err == nil && e.Epoch == m.epoch {
				all = append(all, m.id)
			} else {
				stale++ // an export of an earlier epoch (or of an earlier process) is gone
			}
		}
		open := map[uint64]sac.ExportOut{} // the ones that are open now: the core releases them or fails the call
		for _, id := range all {
			if e, err := d.core.GetExport(id); err == nil {
				open[id] = e
			}
		}
		rel, unk, e := d.core.ReleaseExports(all, nIDs, nHandles) // DEVICE_ERROR, FEATURE, BAD_COUNT and LIST_TOO_LONG first
		var r ReleaseResult
		if e != nil {
			r.Status = d.st(e)
		} else {
			r.Status, r.Released, r.Unknown = ok(), rel, unk+stale
			now := timing.Now()
			var told []uint64
			var toldEpoch uint64
			for id, ex := range open {
				if _, err := d.core.GetExport(id); err != nil {
					if m := d.kv.exports[id]; m != nil && m.described {
						told, toldEpoch = append(told, id), ex.Epoch
					}
					delete(d.kv.exports, id)
					d.Ctr.ExportsReleased.Add(1)
					d.logRelease(now, id, ex.Epoch, "ReleaseExport", ex.NBlocks)
				}
			}
			if len(told) > 0 {
				d.noteClosed(toldEpoch, false, told) // the transfers that read them end now
			}
		}
		d.refreshLocked(false)
		r.ExportsOpen = d.snap.Load().KV.ExportsOpen
		return r
	}, func(s Status) ReleaseResult { return ReleaseResult{Status: s} })
	if !applied {
		return res, false
	}
	if res.Status.OK() {
		res.Unknown += badHandles
		if len(foreign) > 0 {
			rel, unk, notReached := d.releaseForeign(foreign)
			res.Released += rel
			res.Unknown += unk
			res.NotReached += notReached
		}
	}
	return res, true
}

// releaseForeign hands handles of other devices to the fabric. A handle that the fabric could not deliver (it is out of reach, or the
// owner did not answer) is not unknown: the export may be open still, and the count says so.
func (d *Device) releaseForeign(handles []string) (released, unknown, notReached uint32) {
	if d.kv.fab == nil {
		return 0, uint32(len(handles)), 0
	}
	fctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rel, unk, nr, err := d.kv.fab.Release(fctx, handles)
	if err != nil {
		return 0, 0, uint32(len(handles))
	}
	return rel, unk, nr
}

// releaseOwn releases exports of this device for the fabric, at once and not through the queue (the handle was passed to
// ReleaseExport on another device, or an import with release = true has ended): a device that hangs, or whose queue is full, releases
// too. The fabric ends the transfers that read the exports when it gets this answer in time; a release that is carried out after the
// fabric has stopped waiting for it (it answered "not reached") is told to the fabric here, as the release of an id is, so that the
// transfers that read the exports end at that moment too.
func (d *Device) releaseOwn(refs []*fpb.ExportRef, byImport bool) *fpb.ReleaseOwnResult {
	res := &fpb.ReleaseOwnResult{}
	d.L.Lock()
	defer d.L.Unlock()
	var ids []uint64
	epochOf := map[uint64]uint64{}
	described := map[uint64]bool{}
	for _, r := range refs {
		if e, err := d.core.GetExport(r.ExportId); err == nil && e.Epoch == r.Epoch {
			ids = append(ids, r.ExportId)
			epochOf[r.ExportId] = e.Epoch
			if m := d.kv.exports[r.ExportId]; m != nil && m.described {
				described[r.ExportId] = true
			}
		} else {
			res.Unknown++
		}
	}
	cause := "ReleaseExport"
	if byImport {
		cause = "import"
	}
	res.Released = d.closeExportsLocked(ids, cause)
	res.Unknown += uint32(len(ids)) - res.Released
	told := map[uint64][]uint64{}
	for _, id := range ids {
		if _, err := d.core.GetExport(id); err != nil && described[id] { // it is closed now, and the fabric has asked about it
			told[epochOf[id]] = append(told[epochOf[id]], id)
		}
	}
	for epoch, closed := range told {
		d.noteClosed(epoch, false, closed)
	}
	d.refreshLocked(false)
	return res
}

// Exports lists the open exports, oldest first (the admin plane).
func (d *Device) Exports(limit int) (list []ExportRecord, open uint32, epoch uint64) {
	d.L.Lock()
	defer d.L.Unlock()
	exps := d.core.ListExports()
	open = uint32(len(exps))
	epoch = d.snap.Load().Info.Epoch
	for _, e := range exps {
		if limit > 0 && len(list) >= limit {
			break
		}
		name, _, _ := d.core.TagAt(e.TagID)
		rec := ExportRecord{ExportID: e.ExportID, Epoch: e.Epoch, Seq: e.Seq, Tag: name, TagID: e.TagID, Blocks: e.NBlocks, Bytes: e.Bytes,
			ModelRelease: e.ModelVersionID, LoraRelease: e.LoraVersionID}
		if m := d.kv.exports[e.ExportID]; m != nil {
			rec.Handle, rec.TCreatedNs = m.handle, m.tCreated
		}
		list = append(list, rec)
	}
	return list, open, epoch
}

// ---------------------------------------------------------------------------------------------------------------
// What the fabric asks of the device (fabricclient.Handler)

// Attached is called each time the daemon has attached: the notices that were kept for the attachment before are of no use now (the
// transfer numbers of another instance of the fabric mean other transfers).
func (d *Device) Attached(instance, bandwidth, latencyNs uint64) {
	d.kv.linkBW.Store(bandwidth)
	d.kv.linkLat.Store(latencyNs)
	d.kv.xmu.Lock()
	d.kv.instance = instance
	d.kv.notes = map[uint64]*note{}
	d.kv.gen.Add(1)
	d.kv.xmu.Unlock()
}

// SessionReady is called after Attached, when calls to the fabric can be made, but only if the state of the link changed while the
// device attached: the link loop tells the fabric the state of the link (and makes the call again if it fails, as it does whenever
// the state changes).
func (d *Device) SessionReady() { d.kickLink() }

// Detached ends the transfers in flight: the fabric is gone, so the reservations are too.
func (d *Device) Detached() {
	d.kv.xmu.Lock()
	d.kv.instance = 0
	d.kv.notes = map[uint64]*note{}
	d.kv.gen.Add(1)
	d.kv.xmu.Unlock()
	d.L.Lock()
	for _, st := range d.kv.imports {
		if st.reserved {
			d.dropImportLocked(st, dropFabric)
		}
	}
	d.L.Unlock()
}

// Describe tells the fabric whether an export is open and what it is.
func (d *Device) Describe(ref *fpb.ExportRef) *fpb.ExportInfo {
	d.L.Lock()
	defer d.L.Unlock()
	e, err := d.core.GetExport(ref.GetExportId())
	if err != nil || e.Epoch != ref.GetEpoch() {
		return &fpb.ExportInfo{}
	}
	if m := d.kv.exports[e.ExportID]; m != nil {
		m.described = true // a transfer may read it from now on: the fabric is told when it is closed
	}
	return &fpb.ExportInfo{Open: true, NBlocks: e.NBlocks, BlockTokens: e.BlockTokens, KvBytesPerToken: e.KVBytesPerToken, Bytes: e.Bytes}
}

// Read gives the fabric the committed content of an export: what the blocks hold after the last completed Step of this device.
// It works while an operation is in flight and during a HANG: a hung device does not stop its link.
func (d *Device) Read(ref *fpb.ExportRef) *fpb.ExportImage {
	d.L.Lock()
	defer d.L.Unlock()
	e, err := d.core.GetExport(ref.GetExportId())
	if err != nil || e.Epoch != ref.GetEpoch() {
		return &fpb.ExportImage{}
	}
	img, rerr := d.core.ExportRead(e.ExportID, e.BlockTokens, e.NBlocks)
	if rerr != nil {
		return &fpb.ExportImage{}
	}
	return &fpb.ExportImage{Open: true, NBlocks: e.NBlocks, Image: img}
}

// ReleaseOwn releases exports of this device on the fabric's request.
func (d *Device) ReleaseOwn(refs []*fpb.ExportRef, byImport bool) *fpb.ReleaseOwnResult {
	return d.releaseOwn(refs, byImport)
}

// noteFor returns the note for a transfer, making room first: what is older than noteTTL goes, and then the oldest if there are
// still maxNotes (xmu is held).
func (d *Device) noteFor(transfer uint64) *note {
	if n := d.kv.notes[transfer]; n != nil {
		return n
	}
	now := timing.Now()
	for k, n := range d.kv.notes {
		if now-n.at > int64(noteTTL) {
			delete(d.kv.notes, k)
		}
	}
	if len(d.kv.notes) >= maxNotes {
		var oldest uint64
		oldAt := int64(math.MaxInt64)
		for k, n := range d.kv.notes {
			if n.at < oldAt {
				oldest, oldAt = k, n.at
			}
		}
		delete(d.kv.notes, oldest)
	}
	n := &note{at: now}
	d.kv.notes[transfer] = n
	return n
}

// Schedule moves the times of a transfer (the fabric gave time back), if the plan is newer than the one applied last.
func (d *Device) Schedule(transfer, version, startNs, endNs uint64) {
	d.kv.xmu.Lock()
	defer d.kv.xmu.Unlock()
	if st := d.kv.byTrans[transferKey{d.kv.instance, transfer}]; st != nil {
		if version > st.version {
			st.version = version
			st.startNs.Store(int64(startNs))
			st.endNs.Store(int64(endNs))
			st.wake.Signal()
		}
		return
	}
	n := d.noteFor(transfer)
	if !n.sched || version > n.version {
		n.sched, n.version, n.start, n.end = true, version, startNs, endNs
	}
}

// abortCause is the drop cause of an Abort of the fabric.
func abortCause(why fpb.Outcome) int32 {
	if why == fpb.Outcome_OUTCOME_UNKNOWN_EXPORT {
		return dropExport
	}
	return dropLink
}

// Abort cuts a transfer: a link of it went down, or the export it reads was closed.
func (d *Device) Abort(transfer, version uint64, reason fpb.Outcome, cutNs uint64) {
	d.kv.xmu.Lock()
	defer d.kv.xmu.Unlock()
	cutAt := int64(cutNs) // the time the fabric cut it, when it says; else the time the notice came
	if cutNs == 0 {
		cutAt = timing.Now()
	}
	if st := d.kv.byTrans[transferKey{d.kv.instance, transfer}]; st != nil {
		if version > st.version {
			st.version = version
			st.cutNs.CompareAndSwap(0, cutAt)
			st.cause.CompareAndSwap(dropNone, abortCause(reason))
			st.state.Store(timing.Dropped)
			st.wake.Signal()
		}
		return
	}
	n := d.noteFor(transfer)
	if !n.abort || version > n.abortVer {
		n.abort, n.abortVer, n.abortWhy, n.abortAt = true, version, reason, cutAt
	}
}

// Effect notes that a link fault of this device has refused or cut a transfer of another device.
func (d *Device) Effect() {
	d.L.Lock()
	d.noteEffectLocked(FaultLinkDown)
	d.L.Unlock()
}

// register makes the fabric's notices about a transfer find the import; notices that came first are applied. A reservation of an
// instance of the fabric that the device is no longer attached to is dropped.
func (d *Device) register(st *importState) {
	d.kv.xmu.Lock()
	defer d.kv.xmu.Unlock()
	if st.instance != d.kv.instance {
		st.cutNs.CompareAndSwap(0, timing.Now())
		st.cause.CompareAndSwap(dropNone, dropFabric)
		st.state.Store(timing.Dropped)
		return
	}
	d.kv.byTrans[transferKey{st.instance, st.transfer}] = st
	n := d.kv.notes[st.transfer]
	if n == nil {
		return
	}
	delete(d.kv.notes, st.transfer)
	if timing.Now()-n.at > int64(noteTTL) {
		return
	}
	if n.sched && n.version > st.version {
		st.version = n.version
		st.startNs.Store(int64(n.start))
		st.endNs.Store(int64(n.end))
	}
	if n.abort && n.abortVer > st.version {
		st.version = n.abortVer
		st.cutNs.CompareAndSwap(0, n.abortAt)
		st.cause.CompareAndSwap(dropNone, abortCause(n.abortWhy))
		st.state.Store(timing.Dropped)
	}
}

func (d *Device) unregister(st *importState) {
	if st.transfer == 0 {
		return
	}
	k := transferKey{st.instance, st.transfer}
	d.kv.xmu.Lock()
	if d.kv.byTrans[k] == st {
		delete(d.kv.byTrans, k)
	}
	d.kv.xmu.Unlock()
}

// ---------------------------------------------------------------------------------------------------------------
// ImportKV

// dropImportLocked marks an import as dropped (the device lock is held): its handler finds out when it wakes.
func (d *Device) dropImportLocked(st *importState, cause int32) {
	st.cutNs.CompareAndSwap(0, timing.Now())
	st.cause.CompareAndSwap(dropNone, cause)
	st.state.Store(timing.Dropped)
	st.wake.Signal()
	if st.waitingApply {
		st.waitingApply = false
		st.done <- applyResult{dropped: true}
	}
}

// dropKVLocked is what a Reset, a fault or a Wipe does to the KV of the device, before the core is reset: the exports are
// released (and logged) and the fabric is told, the imports in flight are dropped, the set of open sequences is emptied.
func (d *Device) dropKVLocked(cause string, importCause int32) {
	if d.kv.exports == nil {
		return
	}
	now := timing.Now()
	var epoch uint64
	told := false
	for _, e := range d.core.ListExports() {
		d.logRelease(now, e.ExportID, e.Epoch, cause, e.NBlocks)
		d.Ctr.ExportsDropped.Add(1)
		if m := d.kv.exports[e.ExportID]; m != nil && m.described {
			told, epoch = true, max(epoch, e.Epoch)
		}
	}
	if told {
		d.noteClosed(epoch, true, nil) // the transfers that read them end now, queued ones too
	}
	d.kv.exports = map[uint64]*exportMeta{}
	for _, st := range d.kv.imports {
		d.dropImportLocked(st, importCause)
	}
	d.kv.ready = nil
	d.kv.seqSet = map[uint64]uint32{}
	d.log.SeqsReset() // the core closes every sequence without a record: the log writer must not write their open records again
}

// applyReadyImportsLocked writes the images of the imports that have waited for the operation in flight to end. It is called when an
// operation ends, and before one begins (so that a Step that follows another at once cannot hold an import back).
func (d *Device) applyReadyImportsLocked() {
	if len(d.kv.ready) == 0 || d.cur != nil {
		return
	}
	ready := d.kv.ready
	d.kv.ready = nil
	for _, st := range ready {
		if !st.waitingApply {
			continue
		}
		st.waitingApply = false
		e := d.core.ImportEnd(st.id, true, st.image, st.dur)
		st.image = nil
		st.done <- applyResult{err: e}
	}
	d.refreshLocked(false)
}

// applyReady is applyReadyImportsLocked for the goroutine that is started when an operation ends.
func (d *Device) applyReady() {
	d.L.Lock()
	d.applyReadyImportsLocked()
	d.L.Unlock()
}

// resolved is what the importing device knows about a handle before the core checks the import.
type resolved struct {
	desc    sac.ExportDesc
	uid     string
	epoch   uint64
	id      uint64
	valid   bool // the code of the handle is right: a device of this deployment and run made it
	linkErr bool // the handle is well formed, and the fabric cannot be asked about it
}

// rpcOver says whether the RPC that a call was made for has ended: its context is done, or its deadline has passed (gRPC reports a
// deadline that has passed before the timer of the context shows it).
func rpcOver(ctx context.Context) bool {
	if ctx.Err() != nil {
		return true
	}
	dl, ok := ctx.Deadline()
	return ok && !time.Now().Before(dl)
}

// cancelled says whether the error of a call to the fabric is the end of the RPC that the call was made for: gRPC reports a
// deadline that has passed, or a cancellation, before the context of the handler shows it.
func cancelled(err error) bool {
	c := status.Code(err)
	return c == codes.Canceled || c == codes.DeadlineExceeded
}

// resolve finds out what a handle names: the code is checked by the caller (the daemon has the key), the facts of the export are
// asked of the exporting device through the fabric. ok is false if the RPC ended meanwhile.
func (d *Device) resolve(ctx context.Context, handle string, r resolved) (resolved, bool) {
	if !r.valid {
		r.desc.Verdict = sac.ExportMalformed
		return r, true
	}
	resp, err := d.kv.fab.Resolve(ctx, handle)
	// The RPC that asked has ended, or its deadline has passed: whatever the fabric said, an outcome about the link too, is not an
	// answer to a caller who is gone, and is not a fact about the exporter (a LINK_DOWN here would be counted and logged as a
	// failure of the link that never happened).
	if rpcOver(ctx) {
		return r, false
	}
	if err != nil {
		if cancelled(err) { // the client of the fabric was closed under the call, or the fabric ended it
			return r, false
		}
		r.linkErr, r.desc.Verdict = true, sac.ExportMalformed
		return r, true
	}
	switch resp.Outcome {
	case fpb.Outcome_OUTCOME_OK:
		x := resp.Export
		r.desc = sac.ExportDesc{Verdict: sac.ExportOK, NBlocks: x.NBlocks, BlockTokens: x.BlockTokens, KVBytesPerToken: x.KvBytesPerToken, Bytes: x.Bytes}
	case fpb.Outcome_OUTCOME_UNKNOWN_EXPORT:
		r.desc.Verdict = sac.ExportUnknown
	case fpb.Outcome_OUTCOME_LINK_DOWN:
		// the exporting daemon is attached and did not answer: the fabric does not know that the export is gone
		r.linkErr, r.desc.Verdict = true, sac.ExportMalformed
	default: // MALFORMED here means the fabric does not know the key of this daemon: the handle is no handle of this deployment and run
		r.desc.Verdict = sac.ExportMalformed
	}
	return r, true
}

// refuseOwnExport answers an ImportKV whose handle names this device itself: after the checks that come before the handle (a faulted
// device, no link, an unknown sequence) it is refused with SAME_DEVICE, whether or not the export is open. A transfer of a device's
// own export would be a copy of blocks that takes no device time; the copy is not offered in this version.
func (d *Device) refuseOwnExport(ctx context.Context, seq uint64, blocks []uint32) (ImportResult, bool) {
	if !d.lockNew(ctx) {
		return ImportResult{}, false
	}
	defer d.L.Unlock()
	if d.closed.Load() {
		return ImportResult{Status: resetted}, true
	}
	_, e := d.core.ImportBegin(seq, sac.ExportDesc{Verdict: sac.ExportMalformed}, blocks) // the checks that come before the handle
	switch {
	case e == nil:
		return ImportResult{Status: mk(sac.ErrInternal, sac.ReasonUnspecified, "an import of a malformed export was accepted")}, true
	case e.Reason == sac.ReasonBadExport:
		return ImportResult{Status: sameDeviceSt}, true
	}
	return ImportResult{Status: d.st(e)}, true
}

// Import is ImportKV. ok is false if the RPC ended before the transfer started (nothing has been done).
func (d *Device) Import(ctx context.Context, seq uint64, handle string, blocks []uint32, release bool) (ImportResult, bool) {
	if d.kv.fab == nil {
		// no link: the core answers FEATURE after the check for a faulted device
		if !d.lockNew(ctx) {
			return ImportResult{}, false
		}
		defer d.L.Unlock()
		if d.closed.Load() {
			return ImportResult{Status: resetted}, true
		}
		_, e := d.core.ImportBegin(seq, sac.ExportDesc{Verdict: sac.ExportMalformed}, blocks)
		if e == nil {
			return ImportResult{Status: mk(sac.ErrInternal, sac.ReasonUnspecified, "import without a link")}, true
		}
		return ImportResult{Status: d.st(e)}, true
	}
	var rv resolved
	rv.uid, rv.epoch, rv.id, rv.valid = d.kv.key.Parse(handle)
	if rv.valid && rv.uid == d.kv.uid {
		return d.refuseOwnExport(ctx, seq, blocks)
	}
	rv, fine := d.resolve(ctx, handle, rv)
	if !fine {
		if d.closed.Load() && !rpcOver(ctx) {
			// the daemon is stopping and its client of the fabric was closed under the call: the call ends with the status that
			// every call gets from a device that is shut down (nothing was done)
			return ImportResult{Status: resetted}, true
		}
		return ImportResult{}, false
	}
	// the import is accepted and its transfer put in line in the order in which imports arrive; the wait for the turn ends with the RPC
	if !d.lockLink(ctx) {
		return ImportResult{}, false
	}
	if !d.lockNew(ctx) {
		d.unlockLink()
		return ImportResult{}, false
	}
	if d.closed.Load() {
		d.L.Unlock()
		d.unlockLink()
		return ImportResult{Status: resetted}, true
	}
	out, e := d.core.ImportBegin(seq, rv.desc, blocks)
	if e != nil {
		st := d.st(e)
		if e.Reason == sac.ReasonQueueFull {
			d.Ctr.QueueFull.Add(1)
		}
		linkErr := rv.linkErr && e.Reason == sac.ReasonBadExport
		if linkErr {
			d.Ctr.ImportsFailed.Add(1)
		}
		tagID := d.kv.seqSet[seq] // the sequence has passed the checks that come before the handle: its tag is known
		d.refreshLocked(false)
		d.L.Unlock()
		d.unlockLink()
		if linkErr {
			// the handle is well formed, and the fabric that could say more is out of reach: the checks that need the export could not
			// be made. The import has a line in the log, with the tag of the sequence and what is not known (the size) as 0.
			st = linkDownSt
			d.logImport(&importState{seq: seq, tagID: tagID, fromUID: rv.uid, fromEpoch: rv.epoch, exportID: rv.id}, st, false, false)
		}
		return ImportResult{Status: st}, true
	}
	if d.kv.linkDown.Load() != 0 {
		d.core.ImportEnd(out.ImportID, false, nil, 0)
		d.noteEffectLocked(FaultLinkDown)
		d.Ctr.ImportsFailed.Add(1)
		d.refreshLocked(false)
		d.L.Unlock()
		d.unlockLink()
		d.logImport(&importState{seq: seq, tagID: out.TagID, fromUID: rv.uid, fromEpoch: rv.epoch, exportID: rv.id, nBlocks: rv.desc.NBlocks,
			bytes: out.Bytes}, linkDownSt, false, false)
		return ImportResult{Status: linkDownSt}, true
	}
	wake, werr := timing.NewWake()
	if werr != nil {
		d.core.ImportEnd(out.ImportID, false, nil, 0)
		d.refreshLocked(false)
		d.L.Unlock()
		d.unlockLink()
		return ImportResult{Status: mk(sac.ErrInternal, sac.ReasonUnspecified, "no eventfd")}, true
	}
	st := &importState{id: out.ImportID, seq: seq, tagID: out.TagID, handle: handle, release: release, fromUID: rv.uid, fromEpoch: rv.epoch,
		exportID: rv.id, nBlocks: rv.desc.NBlocks, bytes: out.Bytes, imageSize: out.ImageBytes, wake: wake, done: make(chan applyResult, 1)}
	d.kv.imports[st.id] = st
	scale := d.cfg.Core.TimeScale
	d.refreshLocked(false)
	d.L.Unlock()
	rctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	gen := d.kv.gen.Load()
	resv, rerr := d.kv.fab.Reserve(rctx, handle, scale)
	cancel()
	d.unlockLink()
	if rerr != nil || resv.Outcome != fpb.Outcome_OUTCOME_OK {
		if rerr != nil && d.closed.Load() {
			// the daemon is stopping and its client of the fabric was closed under the call: the import gets the status that every
			// call gets from a device that is shut down, as one that was dropped by the shutdown
			return d.failImport(st, resetted, fpb.FinishKind_FINISH_ABORTED), true
		}
		status := linkDownSt
		if rerr == nil {
			switch resv.Outcome {
			case fpb.Outcome_OUTCOME_UNKNOWN_EXPORT:
				status = exportGone
			case fpb.Outcome_OUTCOME_MALFORMED:
				status = mk(sac.ErrInvalidArgument, sac.ReasonBadExport, "the handle is not one of this deployment")
			case fpb.Outcome_OUTCOME_LINK_DOWN:
				if d.kv.linkDown.Load() != 0 { // the fault of this device came after the check above, and the fabric knew by now: it refused
					d.L.Lock()
					d.noteEffectLocked(FaultLinkDown)
					d.L.Unlock()
				}
			}
		}
		return d.failImport(st, status, fpb.FinishKind_FINISH_FAILED), true
	}
	st.instance, st.transfer, st.dur, st.version = resv.Instance, resv.Transfer, resv.DurationNs, resv.Version
	st.startNs.Store(int64(resv.StartNs))
	st.endNs.Store(int64(resv.EndNs))
	d.L.Lock()
	st.tStart = int64(resv.StartNs)
	if st.state.Load() != timing.Dropped && d.kv.gen.Load() != gen {
		// the attachment to the fabric ended, or began again, while the reservation was made: the reservation belongs to a session that
		// is gone, and no notice will come for it
		st.cutNs.CompareAndSwap(0, timing.Now())
		st.cause.CompareAndSwap(dropNone, dropFabric)
		st.state.Store(timing.Dropped)
	}
	if st.state.Load() == timing.Dropped { // a Reset, a fault or a lost fabric came between
		d.L.Unlock()
		return d.afterDrop(st), true
	}
	st.reserved = true
	d.L.Unlock()
	d.register(st)
	// an RPC that ends while the transfer still waits for the links is dropped without effect; one whose transfer runs is applied
	stop := context.AfterFunc(ctx, func() {
		if timing.Now() < st.startNs.Load() {
			st.cause.CompareAndSwap(dropNone, dropCancel)
			st.state.Store(timing.Dropped)
			st.wake.Signal()
		}
	})
	res := timing.UntilTarget(&st.endNs, st.wake, &st.state, timing.SpinWindow)
	stop()
	if res.Aborted || st.state.Load() == timing.Dropped {
		return d.afterDrop(st), st.cause.Load() != dropCancel
	}
	// the transfer has ended: read the committed content of the export through the fabric
	fctx, fcancel := context.WithTimeout(context.Background(), 60*time.Second)
	fr, ferr := d.kv.fab.Fetch(fctx, st.instance, st.transfer)
	fcancel()
	if ferr != nil {
		if d.closed.Load() { // as in the reservation above: the client of the fabric was closed by the shutdown
			return d.failImport(st, resetted, fpb.FinishKind_FINISH_ABORTED), true
		}
		return d.failImport(st, linkDownSt, fpb.FinishKind_FINISH_FAILED), true
	}
	switch fr.Outcome {
	case fpb.Outcome_OUTCOME_OK:
	case fpb.Outcome_OUTCOME_UNKNOWN_EXPORT:
		return d.failImport(st, exportGone, fpb.FinishKind_FINISH_FAILED), true
	default: // LINK_DOWN: a link went down, or the exporting daemon did not answer; UNKNOWN_TRANSFER: the fabric has lost the reservation
		return d.failImport(st, linkDownSt, fpb.FinishKind_FINISH_FAILED), true
	}
	image := fr.Image.GetImage()
	if uint64(len(image)) != st.imageSize {
		return d.failImport(st, mk(sac.ErrInternal, sac.ReasonUnspecified, "the fabric returned an image of the wrong size"), fpb.FinishKind_FINISH_FAILED), true
	}
	return d.applyImport(st, image), true
}

// afterDrop answers an import that was dropped (by a Reset, a fault, a link that went down, a lost fabric, the close of its export,
// or its RPC).
func (d *Device) afterDrop(st *importState) ImportResult {
	switch st.cause.Load() {
	case dropReset:
		return d.failImport(st, resetted, fpb.FinishKind_FINISH_ABORTED)
	case dropFault:
		return d.failImport(st, faultedSt, fpb.FinishKind_FINISH_ABORTED)
	case dropCancel:
		d.cancelImport(st)
		return ImportResult{}
	case dropExport:
		return d.failImport(st, exportGone, fpb.FinishKind_FINISH_FAILED)
	}
	return d.failImport(st, linkDownSt, fpb.FinishKind_FINISH_ABORTED)
}

// endImport takes an import out of the books: the core drops it if it still holds it.
func (d *Device) endImport(st *importState, wasApplied bool) {
	d.L.Lock()
	if !wasApplied {
		d.core.ImportEnd(st.id, false, nil, 0) // FAILED_PRECONDITION if a Reset or a fault dropped it already: fine
	}
	delete(d.kv.imports, st.id)
	if st.waitingApply {
		st.waitingApply = false
	}
	st.reserved = false
	d.refreshLocked(false)
	d.L.Unlock()
	d.unregister(st)
	st.wake.Close()
}

// finishAtFabric ends the reservation of an import at the fabric (a reservation of another instance of the fabric is none of the
// fabric's business: it finds nothing).
func (d *Device) finishAtFabric(st *importState, timeout time.Duration, kind fpb.FinishKind, release bool) (released bool, err error) {
	if st.transfer == 0 || d.kv.fab == nil {
		return false, nil
	}
	fctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return d.kv.fab.Finish(fctx, st.instance, st.transfer, kind, release)
}

// failImport ends an import that did not write anything and returns its reply; the fabric is told (kind) when it holds a
// reservation.
func (d *Device) failImport(st *importState, status Status, kind fpb.FinishKind) ImportResult {
	d.endImport(st, false)
	_, _ = d.finishAtFabric(st, 10*time.Second, kind, false)
	d.Ctr.ImportsFailed.Add(1)
	d.logImport(st, status, false, false)
	return ImportResult{Status: status}
}

// cancelImport ends an import whose RPC ended while it waited for the links: nothing is done and nothing is answered.
func (d *Device) cancelImport(st *importState) {
	d.endImport(st, false)
	_, _ = d.finishAtFabric(st, 10*time.Second, fpb.FinishKind_FINISH_CANCELLED, false)
	d.Ctr.ImportsCancelled.Add(1)
	d.log.XferEvent(timing.Now(), "import", st.exportID, d.epochNow(), fmt.Sprintf("from=%s from_epoch=%d seq=%d tag_id=%d blocks=%d bytes=%d t_start_ns=0 t_end_ns=0 outcome=CANCELLED released=0",
		st.fromUID, st.fromEpoch, st.seq, st.tagID, st.nBlocks, st.bytes))
}

func (d *Device) epochNow() uint64 { return d.snap.Load().Info.Epoch }

// logImport writes the line of an import that passed its checks. The time of the line is the time at which it is written, which is
// when the reply is about to be handed to the transport. A transfer that was cut ends at the time it was cut, and one that had not
// started has no times.
func (d *Device) logImport(st *importState, status Status, applied, released bool) {
	t := timing.Now()
	var tStart, tEnd int64
	if st.transfer != 0 {
		tStart, tEnd = st.startNs.Load(), st.endNs.Load()
		if !applied {
			end := st.cutNs.Load()
			if end == 0 {
				end = t
			}
			if end < tStart {
				tStart, tEnd = 0, 0 // the transfer never started
			} else if end < tEnd {
				tEnd = end
			}
		}
	}
	rel := 0
	if released {
		rel = 1
	}
	d.log.XferEvent(t, "import", st.exportID, d.epochNow(), fmt.Sprintf("from=%s from_epoch=%d seq=%d tag_id=%d blocks=%d bytes=%d t_start_ns=%d t_end_ns=%d outcome=%s released=%d",
		st.fromUID, st.fromEpoch, st.seq, st.tagID, st.nBlocks, st.bytes, tStart, tEnd, outcomeName(status, applied), rel))
}

// applyImport writes the image into the blocks as soon as no operation of the device is in flight.
func (d *Device) applyImport(st *importState, image []byte) ImportResult {
	d.L.Lock()
	if st.state.Load() == timing.Dropped {
		d.L.Unlock()
		return d.afterDrop(st)
	}
	e := d.core.ImportEnd(st.id, true, image, st.dur)
	if e != nil && e.Code == sac.ErrBusy {
		st.image, st.waitingApply = image, true
		d.kv.ready = append(d.kv.ready, st)
		d.L.Unlock()
		r := <-st.done // applied completely: the RPC's context does not end this wait; a Reset or a fault does
		d.L.Lock()
		if r.dropped || st.state.Load() == timing.Dropped {
			d.L.Unlock()
			return d.afterDrop(st)
		}
		e = r.err
	}
	if e != nil {
		// the core no longer has the import: a Reset or a fault dropped it between
		d.L.Unlock()
		if st.cause.Load() == dropNone {
			st.cause.CompareAndSwap(dropNone, dropReset)
		}
		return d.afterDrop(st)
	}
	epoch := d.snap.Load().Info.Epoch
	d.refreshLocked(false)
	d.L.Unlock()
	d.endImport(st, true)
	rel, err := d.finishAtFabric(st, 30*time.Second, fpb.FinishKind_FINISH_APPLIED, st.release)
	released := err == nil && rel
	d.Ctr.ImportBytes.Add(st.bytes)
	d.Ctr.XferNs.Add(st.dur)
	d.logImport(st, Status{}, true, released)
	return ImportResult{Status: ok(), TXferNs: st.dur, Bytes: st.bytes, Epoch: epoch, Released: released}
}

// ---------------------------------------------------------------------------------------------------------------
// Sequence records

// normTemperatureBits is the temperature of a sequence as the log records it: the bits of the binary32 value, except that a
// sequence that is sampled greedily (a temperature of +0.0 or -0.0) has 0.
func normTemperatureBits(t float32) uint32 {
	if t == 0 {
		return 0
	}
	return math.Float32bits(t)
}

// normTopPBits is the top_p of a sequence as the log records it: the same, +0.0 and -0.0 are both 0 (the device treats them alike).
func normTopPBits(p float32) uint32 { return normTemperatureBits(p) }

// logOpenedLocked writes the sequence records of the sequences that OpenSeq has opened (the device lock is held, and so the records
// are queued before any entry record of the sequences).
func (d *Device) logOpenedLocked(specs []sac.SeqSpec, seqs []uint64, epoch uint64) {
	now := uint64(timing.Now())
	var recs []eventlog.SeqRecord
	for i, sp := range specs {
		tagID := d.core.TagStatsByName(sp.Tag).TagID
		d.kv.seqSet[seqs[i]] = tagID
		if !d.log.Enabled() {
			continue
		}
		var mrel, lrel uint64
		if m, ok := d.loadedByHandle(sp.Model); ok {
			mrel = m.VersionID
		}
		if sp.Lora != 0 {
			for _, l := range d.loras {
				if l.Handle == sp.Lora {
					lrel = l.VersionID
				}
			}
		}
		recs = append(recs, eventlog.SeqRecord{TNs: now, Seq: seqs[i], Epoch: epoch, Seed: sp.Seed, ModelRelease: mrel, LoraRelease: lrel,
			TagID: tagID, TempBits: normTemperatureBits(sp.Temperature), TopPBits: normTopPBits(sp.TopP),
			Kind: eventlog.SeqOpen})
	}
	d.log.Seqs(recs)
}

// logClosedLocked writes a record for each sequence that CloseSeq has closed (those that were open).
func (d *Device) logClosedLocked(seqs []uint64, epoch uint64) {
	now := uint64(timing.Now())
	var recs []eventlog.SeqRecord
	for _, h := range seqs {
		if _, open := d.kv.seqSet[h]; !open {
			continue
		}
		delete(d.kv.seqSet, h)
		if d.log.Enabled() {
			recs = append(recs, eventlog.SeqRecord{TNs: now, Seq: h, Epoch: epoch, Kind: eventlog.SeqClose})
		}
	}
	d.log.Seqs(recs)
}

// LinkFaultFree reports whether no LINK_DOWN fault is active on the device.
func (d *Device) LinkFaultFree() bool { return d.kv.linkDown.Load() == 0 }
