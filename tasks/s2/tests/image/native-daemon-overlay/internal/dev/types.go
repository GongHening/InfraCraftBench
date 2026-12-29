// Package dev is the device of the daemon: one core device (package sac) behind one lock, with the operation in
// flight, the first-in first-out queue of waiting calls, the timing of Steps and loads, faults, Reset, snapshots for
// the calls that never wait, the logs and the counters. It implements DESIGN.md section 8 and the "Ordering and
// waiting" rules of simaccel.proto. It has no gRPC in it: the server packages translate.
package dev

import (
	"log/slog"

	"infracraftbench/simaccel/daemon/internal/eventlog"
	"infracraftbench/simaccel/daemon/internal/sac"
	"infracraftbench/simaccel/daemon/internal/weights"
	"infracraftbench/simaccel/daemon/internal/xfer"
)

// Status is the outcome of a call: simaccel.v0.Status without the message type.
type Status struct {
	Code, Reason int32
	Index        int32 // -1: absent
	Message      string
}

// OK reports whether the call succeeded.
func (s Status) OK() bool { return s.Code == sac.OK }

func ok() Status { return Status{Index: -1} }

func mk(code, reason int32, msg string) Status {
	return Status{Code: code, Reason: reason, Index: -1, Message: msg}
}

func fromErr(e *sac.Err) Status {
	return Status{Code: e.Code, Reason: e.Reason, Index: e.Index, Message: e.Message}
}

var (
	queueFull = mk(sac.ErrLimitExceeded, sac.ReasonQueueFull, "too many calls are waiting for the device")
	resetted  = mk(sac.ErrAborted, sac.ReasonReset, "the device was reset")
	faultedSt = mk(sac.ErrDevice, sac.ReasonInjectedFault, "the device faulted while the call was in progress")
)

// Config configures a Device.
type Config struct {
	// ObserveReset records an evaluator-only event while the device lock is held.
	ObserveReset func(atNs int64, oldEpoch, newEpoch uint64)
	Core           sac.DevConfig
	Vocab          *sac.Vocab
	MaxQueuedCalls uint32 // limits.max_queued_calls
	MaxNonStepRate uint32 // calls other than Step per second; 0: unlimited
	NoWait         bool   // test mode: Step and LoadModel do not wait for their modelled time
	CPUAttribution bool   // measure thread CPU time of the daemon's code per call
	DedicatedTimer bool   // the waits of Steps run on one locked thread of the device (DESIGN.md section 8) instead of the handler's own
	VerifyWeights  bool   // check the SHA-256 of the files of the model store while loading (by the helper process)
	Store          *weights.Store
	Models         *ModelTable
	Log            *eventlog.Writer
	Logger         *slog.Logger
	// Interface 0.2: weights directories of the node's data volume. Data is the view of the volume (nil: the device has no
	// capability "weights_from_data"), Catalog the manifests of the releases that may be loaded from it, Verifier the
	// helper process that checks their SHA-256 (nil: a Verifier with the defaults, which runs the running binary).
	Data     *weights.DataView
	Catalog  *weights.Catalog
	Verifier *weights.Verifier
	// Interface 0.3: the connection to the fabric of the deployment (nil: the device has no link and no capability "kv_transfer";
	// then Core.MaxExports and Core.MaxImports must be 0), the name of the device on it and the key that makes and checks the export
	// handles.
	Fabric FabricLink
	UID    string
	Key    xfer.Key
}

// Snapshot is what GetDeviceInfo and GetStats are answered from; it is replaced after every core call.
type Snapshot struct {
	Info       sac.DevInfo
	Stats      sac.DevStats
	Loaded     []sac.ModelInfo
	Loras      []sac.LoraInfo // the loaded adapters, in load order
	KV         sac.KVStats    // interface 0.3: exports and imports
	StepAccept int64          // CLOCK_MONOTONIC when the Step in flight was accepted; 0 if none
	LoadAccept int64          // the same for a load
}

// Results of the calls. Each starts with the Status; the other fields are meaningful when it is OK (except where
// said).
type (
	AllocResult struct {
		Status     Status
		Blocks     []uint32
		BlocksFree uint32 // also on NO_FREE_BLOCKS
		Epoch      uint64
	}
	FreeResult struct {
		Status     Status
		BlocksFree uint32
	}
	OpenResult struct {
		Status Status
		Seqs   []uint64
		Epoch  uint64
	}
	CloseResult struct {
		Status          Status
		Closed, Unknown uint32
	}
	LoadResult struct {
		Status        Status
		Info          sac.ModelInfo
		AlreadyLoaded bool
		KVBlocksTotal uint32
	}
	UnloadResult struct {
		Status        Status
		KVBlocksTotal uint32
	}
	StepResult struct {
		Status  Status
		Token   []uint32
		StepID  uint64
		TStepNs uint64 // the charged time
		Epoch   uint64
	}
	ResetResult struct {
		Status        Status
		Epoch         uint64
		KVBlocksTotal uint32
		Loaded        []sac.ModelInfo
	}
	LoraLoadResult struct {
		Status        Status
		Info          sac.LoraInfo
		AlreadyLoaded bool
		SlotsFree     uint32
	}
	UnloadLoraResult struct {
		Status    Status
		SlotsFree uint32
	}
)
