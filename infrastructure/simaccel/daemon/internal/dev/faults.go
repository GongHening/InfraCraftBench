package dev

import (
	"errors"
	"fmt"
	"math"
	"time"

	"infracraftbench/simaccel/daemon/internal/timing"
)

// FaultKind has the numbers of simaccel.admin.v0.FaultKind.
type FaultKind int32

const (
	FaultDeviceError FaultKind = 1
	FaultHang        FaultKind = 2
	FaultSlow        FaultKind = 3
	FaultLinkDegrade FaultKind = 4
	FaultLinkDown    FaultKind = 5
)

// FaultPhase and FaultEnd have the numbers of simaccel.admin.v0.FaultPhase and FaultEnd.
type FaultPhase int32

const (
	PhaseScheduled FaultPhase = 1
	PhaseActive    FaultPhase = 2
	PhaseEnded     FaultPhase = 3
)

type FaultEnd int32

const (
	EndNone    FaultEnd = 0
	EndWindow  FaultEnd = 1
	EndCleared FaultEnd = 2
	EndReset   FaultEnd = 3
)

// Fault is a fault as reported.
type Fault struct {
	ID                 uint64
	Kind               FaultKind
	Factor             float64
	StartNs, EndNs     uint64
	Label              string
	Phase              FaultPhase
	AppliedNs, EndedNs uint64
	EndedBy            FaultEnd
	FirstEffectNs      uint64
	Effects            uint64
}

type fault struct {
	Fault
	first        chan struct{} // closed at the first effect
	startT, endT *time.Timer
}

// InjectRequest describes a fault to inject.
type InjectRequest struct {
	Kind           FaultKind
	Factor         float64
	StartNs, EndNs uint64
	Label          string
}

// ErrBadFault is returned by Inject for a request that is not valid.
var ErrBadFault = errors.New("bad fault request")

// Inject schedules or applies a fault. It returns the fault as it stands when Inject returns, and a channel that is
// closed at the first call the fault affects (nil if it has no effect in v0).
func (d *Device) Inject(r InjectRequest) (Fault, <-chan struct{}, error) {
	switch r.Kind {
	case FaultDeviceError, FaultHang, FaultLinkDown:
		if r.Factor != 0 && r.Factor != 1 {
			return Fault{}, nil, fmt.Errorf("%w: factor must be 0 or 1 for this kind", ErrBadFault)
		}
	case FaultSlow, FaultLinkDegrade:
		if !(r.Factor >= 1 && r.Factor <= 1000) || math.IsNaN(r.Factor) {
			return Fault{}, nil, fmt.Errorf("%w: factor must be in [1, 1000]", ErrBadFault)
		}
	default:
		return Fault{}, nil, fmt.Errorf("%w: unknown kind", ErrBadFault)
	}
	now := uint64(timing.Now())
	start := r.StartNs
	if start != 0 && start <= now {
		start = 0
	}
	if r.EndNs != 0 && r.EndNs <= max64u(now, start) {
		return Fault{}, nil, fmt.Errorf("%w: the end is not after the start", ErrBadFault)
	}
	if len(r.Label) > 256 {
		return Fault{}, nil, fmt.Errorf("%w: label longer than 256 bytes", ErrBadFault)
	}
	d.L.Lock()
	defer d.L.Unlock()
	d.nextID++
	f := &fault{Fault: Fault{ID: d.nextID, Kind: r.Kind, Factor: r.Factor, StartNs: r.StartNs, EndNs: r.EndNs, Label: r.Label},
		first: make(chan struct{})}
	d.faults = append(d.faults, f)
	if start == 0 {
		d.applyLocked(f, timing.Now())
	} else {
		f.Phase = PhaseScheduled
		f.startT = time.AfterFunc(time.Duration(int64(start)-timing.Now()), func() {
			d.L.Lock()
			defer d.L.Unlock()
			if f.Phase == PhaseScheduled {
				d.applyLocked(f, timing.Now())
			}
		})
	}
	if r.EndNs != 0 && r.Kind != FaultDeviceError { // a DEVICE_ERROR ends with a Reset, whatever the window says
		f.endT = time.AfterFunc(time.Duration(int64(r.EndNs)-timing.Now()), func() {
			d.L.Lock()
			defer d.L.Unlock()
			d.endLocked(f, EndWindow)
		})
	}
	var ch <-chan struct{} = f.first
	if r.Kind == FaultLinkDegrade || (r.Kind == FaultLinkDown && d.kv.fab == nil) {
		ch = nil // no effect: LINK_DEGRADE is a reserved name, and a device without a link has nothing for LINK_DOWN to cut
	}
	return f.Fault, ch, nil
}

func max64u(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}

// FaultByID returns the current state of a fault.
func (d *Device) FaultByID(id uint64) (Fault, bool) {
	d.L.Lock()
	defer d.L.Unlock()
	for _, f := range d.faults {
		if f.ID == id {
			return f.Fault, true
		}
	}
	return Fault{}, false
}

// Faults lists the faults that are scheduled or active, and optionally those that have ended.
func (d *Device) Faults(includeEnded bool) []Fault {
	d.L.Lock()
	defer d.L.Unlock()
	var out []Fault
	for _, f := range d.faults {
		if f.Phase != PhaseEnded || includeEnded {
			out = append(out, f.Fault)
		}
	}
	return out
}

// ClearFault ends the fault id (0: every scheduled or active one). A DEVICE_ERROR is left alone: Reset clears it.
func (d *Device) ClearFault(id uint64) []Fault {
	d.L.Lock()
	defer d.L.Unlock()
	var out []Fault
	for _, f := range d.faults {
		if (id != 0 && f.ID != id) || f.Phase == PhaseEnded || f.Kind == FaultDeviceError {
			continue
		}
		d.endLocked(f, EndCleared)
		out = append(out, f.Fault)
	}
	return out
}

// ClearFaultsOf ends the fault id (0: every scheduled or active one) if it is of one of the kinds.
func (d *Device) ClearFaultsOf(id uint64, kinds ...FaultKind) []Fault {
	d.L.Lock()
	defer d.L.Unlock()
	var out []Fault
	for _, f := range d.faults {
		if (id != 0 && f.ID != id) || f.Phase == PhaseEnded {
			continue
		}
		match := false
		for _, k := range kinds {
			match = match || f.Kind == k
		}
		if match {
			d.endLocked(f, EndCleared)
			out = append(out, f.Fault)
		}
	}
	return out
}

// FaultsActive returns the number of faults in effect and the effective SLOW factor.
func (d *Device) FaultsActive() (n int, slow float64) {
	d.L.Lock()
	defer d.L.Unlock()
	for _, f := range d.faults {
		if f.Phase == PhaseActive {
			n++
		}
	}
	return n, d.slow
}

func (d *Device) applyLocked(f *fault, now int64) {
	f.Phase = PhaseActive
	f.AppliedNs = uint64(now)
	switch f.Kind {
	case FaultDeviceError:
		hadOp := d.cur != nil
		d.dropKVLocked("fault", dropFault) // the exports are released and the imports dropped, as the core does
		d.core.Fault()
		d.dropOpLocked(causeFault)
		if hadOp {
			d.noteOneLocked(f)
		}
		d.refreshLocked(false)
		d.opEndedLocked() // the calls that waited run now, against the faulted device, and fail
	case FaultHang:
		d.hangN++
		if o := d.cur; o != nil && o.kind == opStep && o.state.Load() == timing.Running {
			o.state.Store(timing.Hung)
			o.wake.Signal()
			d.noteOneLocked(f)
		}
	case FaultSlow:
		d.recomputeSlowLocked()
	case FaultLinkDown:
		if d.kv.fab != nil {
			d.kv.linkDown.Add(1)
			d.kickLink() // the fabric learns of it and cuts the transfers that use the link
		}
	}
}

func (d *Device) endLocked(f *fault, by FaultEnd) {
	if f.Phase == PhaseEnded {
		return
	}
	was := f.Phase
	f.Phase = PhaseEnded
	f.EndedNs = uint64(timing.Now())
	f.EndedBy = by
	if f.startT != nil {
		f.startT.Stop()
	}
	if f.endT != nil {
		f.endT.Stop()
	}
	if was != PhaseActive {
		return
	}
	switch f.Kind {
	case FaultHang:
		d.hangN--
		if d.hangN == 0 {
			if o := d.cur; o != nil && o.state.Load() == timing.Hung {
				o.state.Store(timing.Running)
				o.wake.Signal()
			}
		}
	case FaultSlow:
		d.recomputeSlowLocked()
	case FaultLinkDown:
		if d.kv.fab != nil {
			d.kv.linkDown.Add(-1)
			d.kickLink()
		}
	}
}

// endFaultsOnResetLocked is what a Reset does to the faults: HANG and DEVICE_ERROR end, SLOW and LINK stay.
func (d *Device) endFaultsOnResetLocked() {
	for _, f := range d.faults {
		if f.Phase == PhaseActive && (f.Kind == FaultHang || f.Kind == FaultDeviceError) {
			d.endLocked(f, EndReset)
		}
	}
}

func (d *Device) recomputeSlowLocked() {
	s := 1.0
	for _, f := range d.faults {
		if f.Phase == PhaseActive && f.Kind == FaultSlow && f.Factor > s {
			s = f.Factor
		}
	}
	d.slow = s
}

func (d *Device) noteOneLocked(f *fault) {
	f.Effects++
	if f.FirstEffectNs == 0 {
		f.FirstEffectNs = uint64(timing.Now())
		close(f.first)
	}
}

// noteEffectLocked records that a call was affected by the active faults of a kind.
func (d *Device) noteEffectLocked(k FaultKind) {
	for _, f := range d.faults {
		if f.Phase == PhaseActive && f.Kind == k {
			d.noteOneLocked(f)
		}
	}
}
