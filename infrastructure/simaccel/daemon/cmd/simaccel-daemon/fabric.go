package main

import (
	"sync/atomic"

	"infracraftbench/simaccel/daemon/internal/dev"
	fpb "infracraftbench/simaccel/daemon/internal/pb/fabric"
)

// lateHandler passes the requests and the notices of the fabric on to the device. The connection to the fabric is made before the
// device (the device is made with it), so the device is set afterwards; until then every request finds nothing open.
type lateHandler struct{ d atomic.Pointer[dev.Device] }

func (h *lateHandler) Attached(instance, bandwidth, latencyNs uint64) {
	if d := h.d.Load(); d != nil {
		d.Attached(instance, bandwidth, latencyNs)
	}
}

func (h *lateHandler) Detached() {
	if d := h.d.Load(); d != nil {
		d.Detached()
	}
}

func (h *lateHandler) Describe(ref *fpb.ExportRef) *fpb.ExportInfo {
	if d := h.d.Load(); d != nil {
		return d.Describe(ref)
	}
	return &fpb.ExportInfo{}
}

func (h *lateHandler) Read(ref *fpb.ExportRef) *fpb.ExportImage {
	if d := h.d.Load(); d != nil {
		return d.Read(ref)
	}
	return &fpb.ExportImage{}
}

func (h *lateHandler) ReleaseOwn(refs []*fpb.ExportRef, byImport bool) *fpb.ReleaseOwnResult {
	if d := h.d.Load(); d != nil {
		return d.ReleaseOwn(refs, byImport)
	}
	return &fpb.ReleaseOwnResult{Unknown: uint32(len(refs))}
}

func (h *lateHandler) Schedule(transfer, version, startNs, endNs uint64) {
	if d := h.d.Load(); d != nil {
		d.Schedule(transfer, version, startNs, endNs)
	}
}

func (h *lateHandler) Abort(transfer, version uint64, reason fpb.Outcome, cutNs uint64) {
	if d := h.d.Load(); d != nil {
		d.Abort(transfer, version, reason, cutNs)
	}
}

func (h *lateHandler) SessionReady() {
	if d := h.d.Load(); d != nil {
		d.SessionReady()
	}
}

func (h *lateHandler) Effect() {
	if d := h.d.Load(); d != nil {
		d.Effect()
	}
}

// linkFree says whether no link fault is active on the device (true before the device exists).
func (h *lateHandler) linkFree() bool {
	d := h.d.Load()
	return d == nil || d.LinkFaultFree()
}
