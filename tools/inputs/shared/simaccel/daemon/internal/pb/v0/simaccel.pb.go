// SimAccel device interface, SUT side. Interface version 0.3 (package simaccel.v0).
//
// Version 0.2 adds, compatibly, the adapters (LoRA: LoadLoRA, UnloadLoRA, adapter slots, SeqSpec.lora) and the weights
// directories of the node's data volume for LoadModel and LoadLoRA (path). A client of 0.1 works unchanged on a 0.2
// daemon; a device without the capability "lora" behaves as a device of 0.1.
//
// Version 0.3 adds, compatibly, the transfer of KV between the devices of a deployment: ExportKV, ImportKV and
// ReleaseExport, one link per device (GetDeviceInfoResponse.link), Limits.max_exports, max_imports, max_export_blocks and
// max_import_blocks, the gauges and counters of DeviceStats that concern them, the code LINK_ERROR and seven reasons. A client of 0.1 or 0.2 works unchanged
// on a 0.3 daemon; a device without the capability "kv_transfer" answers the three calls with UNSUPPORTED (FEATURE).
//
// Transport: gRPC over the Unix socket /run/idd/simaccel-<i>.sock, where <i> is the device index.
// No TLS, no compression. One daemon serves exactly one device. The grader's admin interface
// (fault injection, token event log, per-tag accounting, salt) is a different socket that is never
// mounted into a node and is not described in this file. The daemon accepts HTTP/2 keepalive pings
// from a client at intervals of one second or more, with or without a call in flight
// (grpc.keepalive_time_ms >= 1000); more frequent pings are answered with GOAWAY (too_many_pings).
// It serves at most 64 connections to the socket at a time, each with at most 256 concurrent
// streams; a connect beyond that waits until a connection closes. Keep one or a few channels per
// device.
//
// Conventions
//   * Times are nanoseconds (uint64). Sizes are bytes. Positions and counts are tokens unless a
//     field says otherwise. Block ids are uint32 in [0, kv_blocks_total). Token ids are uint32 in
//     [0, vocab_size).
//   * A "column" is a repeated scalar field in which item i belongs to entry i of the request.
//     Repeated scalars are packed on the wire (the proto3 default).
//   * Handles (model, seq) are never 0. A daemon process never hands out the same sequence handle
//     twice, not even after Reset or a device fault, and the handles of different daemon processes
//     of one device lie in disjoint ranges (the high 32 bits are a per-process nonce), so a
//     straggler that still holds a handle of an earlier process or epoch gets NOT_FOUND
//     (UNKNOWN_SEQ), never somebody else's sequence. Block ids are different: they are reused
//     after a Reset (see FreeBlocksRequest.expect_epoch).
//   * Every response starts with `status`. The gRPC status of a call is OK whenever the daemon
//     processed the call, including calls that failed at the application level. A non-OK gRPC
//     status (UNAVAILABLE, DEADLINE_EXCEEDED, CANCELLED, ...) means the call may or may not have
//     been processed: the outcome is indefinite.
//   * A *definite* error means: the call changed nothing on the device and produced no output, so
//     it is safe to retry or to give up. Every Code below says whether it is definite.
//   * The text in Status.message is for humans and logs. It is not part of the contract; code
//     branches on Status.code and Status.reason only.
//
// Ordering and waiting
//   The device performs one operation at a time: a Step, a LoadModel or a LoadLoRA. Every call except
//   GetDeviceInfo, GetStats and Reset goes through one first-in first-out queue per device, in the
//   order in which the daemon accepts the calls.
//   * Step. A Step that arrives while a Step, a LoadModel or a LoadLoRA is in flight returns BUSY at once
//     (STEP_IN_FLIGHT or LOAD_IN_FLIGHT; definite). A Step that arrives while earlier calls are
//     still waiting in the queue (in the instant after the previous operation ended) waits behind
//     them and then starts: it is not rejected for that and it never overtakes a call that arrived
//     before it. (If two Steps wait like this, the first one starts and the second one, finding a
//     Step in flight when its turn comes, returns BUSY.) A Step is no longer in flight once its
//     reply has been released, so the Step you issue after receiving the reply of the previous one
//     is never rejected because of it.
//   * AllocBlocks, FreeBlocks, OpenSeq, CloseSeq, LoadModel, UnloadModel, LoadLoRA, UnloadLoRA, ExportKV and
//     ReleaseExport that arrive while an operation is in flight wait in the queue (like cudaFree they synchronize
//     with the device), are applied when it ends, in arrival order, and never return BUSY. At most
//     limits.max_queued_calls calls wait per device; the next one is rejected at once with
//     LIMIT_EXCEEDED (QUEUE_FULL; definite). ExportKV and ReleaseExport take no device time.
//   * ImportKV is not an operation of the device and is not in this queue. It does not wait for the operation in
//     flight, never holds up a Step and never returns BUSY; it waits for the two directions of link that its
//     transfer uses, and for the Step or the LoadLoRA in flight at the moment the transfer ends, before the content is written. At
//     most limits.max_imports imports of a device wait or run at a time, with at most limits.max_import_blocks blocks together; the
//     next one is rejected at once with LIMIT_EXCEEDED (QUEUE_FULL; definite). An ImportKV whose RPC is cancelled, or whose deadline passes, while it
//     still waits for the links is dropped without effect; one whose transfer has started is applied completely.
//   * Cancellation. A queued call whose RPC has been cancelled, or whose deadline has expired, when
//     it reaches the head of the queue is dropped without any effect. A call that has started is
//     applied completely, whatever the client does. So after DEADLINE_EXCEEDED or CANCELLED the
//     call was either not applied at all or applied completely (indefinite, as always). Which of
//     the two a client sees when its deadline passes depends on whose timer fires first (the daemon
//     resets the stream when the deadline in the request header has passed, and a client whose own
//     timer is coarser then sees CANCELLED): treat both as "my deadline passed". Issue
//     these calls with a deadline longer than the longest wait you can expect (at least
//     ModelInfo.t_step_max_ns plus a margin) and not tied to the lifetime of a client request
//     (a detached context): an abandoned FreeBlocks is a leak.
//   * Reset does not queue: it applies at once and aborts the operation in flight and every call
//     that is still waiting (ABORTED, RESET; definite, nothing was applied).
//   * A hung device (fault HANG) never ends its operation: the queue fills up to its limit and stays
//     full until Reset.
//   * Rate limit. The daemon accepts at most 50,000 calls per second [initial] per device (a token
//     bucket with a burst of 5,000) of all kinds except Step and Reset. A call beyond that is
//     rejected at once with LIMIT_EXCEEDED (QUEUE_FULL; definite), and GetDeviceInfo and GetStats
//     are not exempt: their `status` says so.
//   * GetDeviceInfo and GetStats are answered at once from a snapshot that the daemon refreshes
//     after every state change. They never wait and never fail because of the queue; they can fail
//     only because of the rate limit above.
//
// The salt. The outputs of the device are keyed by a 128-bit salt. In the agent environment the
// salt is the public dev salt; in a graded run it is a secret that is generated per run and given
// only to the daemon and to the grader's oracle. No message of this file carries the salt, and
// GetDeviceInfo does not say which kind of salt the device uses: a client cannot read the salt,
// and must not behave differently for one salt than for the other.
//
// Compatibility (Buf breaking-change category FILE): field numbers and enum numbers are never
// reused or changed; removed names are marked `reserved`; clients ignore unknown fields and treat
// an unknown enum number as the generic member of its kind (Code -> INTERNAL, Reason ->
// REASON_UNSPECIFIED). Compatible additions bump `minor`; an incompatible change needs a new
// package (simaccel.v1) and bumps `major`.
//
// The full semantics (what the device computes, the T_step model, block and sequence lifecycle,
// recovery from DEVICE_ERROR) are in interfaces/simaccel.md. This file is the schema plus the
// exact meaning of every field.

// Code generated by protoc-gen-go. DO NOT EDIT.
// versions:
// 	protoc-gen-go v1.36.12
// 	protoc        v7.35.1
// source: simaccel.proto

package simaccelv0

import (
	protoreflect "google.golang.org/protobuf/reflect/protoreflect"
	protoimpl "google.golang.org/protobuf/runtime/protoimpl"
	reflect "reflect"
	sync "sync"
	unsafe "unsafe"
)

const (
	// Verify that this generated code is sufficiently up-to-date.
	_ = protoimpl.EnforceVersion(20 - protoimpl.MinVersion)
	// Verify that runtime/protoimpl is sufficiently up-to-date.
	_ = protoimpl.EnforceVersion(protoimpl.MaxVersion - 20)
)

// Application-level outcome. The numbers are shared with the C ABI (simaccel.h) and with the
// device core library; they never change.
type Code int32

const (
	// Success.
	Code_OK Code = 0
	// The request is malformed or out of range: a client bug. Definite. Status.reason says which
	// check failed and Status.index which item.
	Code_INVALID_ARGUMENT Code = 1
	// A handle is not known: a sequence, a model or an adapter that was never opened or loaded, was closed or
	// unloaded, or was invalidated by Reset or a device fault; or LoadModel or LoadLoRA for weights the device
	// does not have. Definite.
	Code_NOT_FOUND Code = 2
	// The device is in a state in which the call cannot run (for example LoadModel while KV blocks
	// are allocated). Definite.
	Code_FAILED_PRECONDITION Code = 3
	// Not enough free KV blocks (AllocBlocks), not enough HBM (LoadModel) or no free adapter slot
	// (LoadLoRA). Definite. Expected under load: queue, preempt or reject the request; unload an adapter.
	Code_OUT_OF_MEMORY Code = 4
	// A device limit from GetDeviceInfoResponse.limits was exceeded. Definite.
	Code_LIMIT_EXCEEDED Code = 5
	// A Step arrived while another Step or a model or adapter load was in flight. Definite. Only Step returns
	// this code to a client. Wait for the operation in flight and retry; if none of yours is in
	// flight, see step_in_flight_age_ns.
	Code_BUSY Code = 6
	// The device faulted (an injected hardware fault). Definite: the call produced no output. All
	// KV on the device is lost, every sequence handle is invalid, every block is free, and every
	// call except GetDeviceInfo, GetStats and Reset fails with this code until Reset.
	Code_DEVICE_ERROR Code = 7
	// The call was cut short by Reset. Definite, and everything it could have changed is gone.
	Code_ABORTED Code = 8
	// The call asks for a feature this device or tier does not have. Definite.
	Code_UNSUPPORTED Code = 9
	// The major interface versions of client and daemon differ. Definite.
	Code_VERSION_MISMATCH Code = 10
	// The epoch given by the client is not the current epoch: the client holds state from before a
	// Reset. Definite.
	Code_STALE_EPOCH Code = 11
	// A bug in the daemon. Indefinite.
	Code_INTERNAL Code = 12
	// Interface 0.3. The fabric could not complete a transfer (ImportKV): a link is down, or the exporting daemon, which is
	// attached to the fabric, did not answer it in time. Definite: nothing was written, and the export may be open still.
	Code_LINK_ERROR Code = 13
)

// Enum value maps for Code.
var (
	Code_name = map[int32]string{
		0:  "OK",
		1:  "INVALID_ARGUMENT",
		2:  "NOT_FOUND",
		3:  "FAILED_PRECONDITION",
		4:  "OUT_OF_MEMORY",
		5:  "LIMIT_EXCEEDED",
		6:  "BUSY",
		7:  "DEVICE_ERROR",
		8:  "ABORTED",
		9:  "UNSUPPORTED",
		10: "VERSION_MISMATCH",
		11: "STALE_EPOCH",
		12: "INTERNAL",
		13: "LINK_ERROR",
	}
	Code_value = map[string]int32{
		"OK":                  0,
		"INVALID_ARGUMENT":    1,
		"NOT_FOUND":           2,
		"FAILED_PRECONDITION": 3,
		"OUT_OF_MEMORY":       4,
		"LIMIT_EXCEEDED":      5,
		"BUSY":                6,
		"DEVICE_ERROR":        7,
		"ABORTED":             8,
		"UNSUPPORTED":         9,
		"VERSION_MISMATCH":    10,
		"STALE_EPOCH":         11,
		"INTERNAL":            12,
		"LINK_ERROR":          13,
	}
)

func (x Code) Enum() *Code {
	p := new(Code)
	*p = x
	return p
}

func (x Code) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (Code) Descriptor() protoreflect.EnumDescriptor {
	return file_simaccel_proto_enumTypes[0].Descriptor()
}

func (Code) Type() protoreflect.EnumType {
	return &file_simaccel_proto_enumTypes[0]
}

func (x Code) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use Code.Descriptor instead.
func (Code) EnumDescriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{0}
}

// The specific check behind a Code. Stable; tests and clients may branch on it.
type Reason int32

const (
	// No specific reason (also the value of an unknown number).
	Reason_REASON_UNSPECIFIED Reason = 0
	// INVALID_ARGUMENT
	// A Step column does not have the length it must have: the [n] columns n items, in_tokens
	// sum(n_in) items, append_blocks sum(n_append) items (sums in 64 bits). Status.index is the
	// field number of the first column that is wrong.
	Reason_REASON_COLUMN_LENGTH Reason = 1
	// A flags item has a bit set that is not defined in StepFlag.
	Reason_REASON_BAD_FLAGS Reason = 2
	// A count is out of range: an empty list (a Step with n == 0, AllocBlocks with n == 0, an empty
	// block, spec or seq list), a Step entry with n_in == 0, or a DECODE entry with n_in != 1.
	Reason_REASON_BAD_COUNT Reason = 3
	// A token id is >= vocab_size.
	Reason_REASON_BAD_TOKEN Reason = 4
	// pos + n_in exceeds the model's max_context.
	Reason_REASON_BAD_POSITION Reason = 5
	// The block table (after the update of this Step) does not cover the last position written.
	Reason_REASON_TABLE_TOO_SHORT Reason = 6
	// keep is larger than the current length of the sequence's table.
	Reason_REASON_KEEP_TOO_LARGE Reason = 7
	// A block id is >= kv_blocks_total.
	Reason_REASON_BLOCK_OUT_OF_RANGE Reason = 8
	// A block that is appended to a table, freed, exported or imported into is not allocated. Also: a block listed
	// twice in one FreeBlocks call.
	Reason_REASON_BLOCK_NOT_ALLOCATED Reason = 9
	// A sequence appears twice in one Step.
	Reason_REASON_DUPLICATE_SEQ Reason = 10
	// temperature outside [0, 2], top_p outside [0, 1], or NaN.
	Reason_REASON_BAD_SAMPLING Reason = 11
	// request_tag is empty, longer than limits.max_tag_len, or has a character outside
	// [A-Za-z0-9._:/@=+-].
	Reason_REASON_BAD_TAG Reason = 12
	// The entries of one Step belong to sequences of different models.
	Reason_REASON_MIXED_MODELS Reason = 13
	// LoadModel: model_id or version is outside the grammar [A-Za-z0-9][A-Za-z0-9._-]{0,30}, or path
	// is not one of its forms: empty, exactly /models/<model_id>-<version>, or (on a device with the
	// capability "weights_from_data") an absolute directory below the node's data volume without a "."
	// or ".." component. This is a check of the strings only; it does not depend on what exists on the
	// device.
	Reason_REASON_BAD_MODEL Reason = 14
	// LIMIT_EXCEEDED
	Reason_REASON_BATCH_TOO_LARGE Reason = 20 // more entries than limits.max_batch
	Reason_REASON_STEP_TOKENS     Reason = 21 // sum(n_in) > limits.max_step_tokens
	Reason_REASON_TOO_MANY_SEQS   Reason = 22 // more open sequences than limits.max_open_seqs
	Reason_REASON_TOO_MANY_TAGS   Reason = 23 // more distinct request tags than limits.max_tags
	Reason_REASON_TOO_MANY_MODELS Reason = 24 // more loaded models than limits.max_models
	Reason_REASON_TABLE_TOO_LONG  Reason = 25 // keep + n_append > the model's max_blocks_per_seq
	Reason_REASON_LIST_TOO_LONG   Reason = 26 // a list has more items than limits.max_list_items
	Reason_REASON_QUEUE_FULL      Reason = 27 // limits.max_queued_calls calls are already waiting for the device; ImportKV: limits.max_imports
	// NOT_FOUND
	Reason_REASON_UNKNOWN_SEQ   Reason = 30 // a sequence handle is not open
	Reason_REASON_UNKNOWN_MODEL Reason = 31 // a model handle is not loaded (0 is never loaded)
	// LoadModel, LoadLoRA: the device has no weights for the release: the family is not in the device
	// model table, or the manifest or a file of the model store or of the weights directory is missing, is
	// not a regular file (a symbolic link is none), or (model store) does not match. One reason for all of
	// these; the message does not say which, and never contains a path.
	Reason_REASON_MODEL_FILES Reason = 32
	// FAILED_PRECONDITION
	Reason_REASON_KV_IN_USE    Reason = 33 // the call needs an empty pool (no allocated block, no open sequence, no open export)
	Reason_REASON_MODEL_IN_USE Reason = 34 // UnloadModel while a sequence bound to the model is open, or an adapter of the model is loaded (checked first)
	Reason_REASON_NO_MODEL     Reason = 35 // AllocBlocks while no model is loaded (the pool has no blocks)
	// OUT_OF_MEMORY
	Reason_REASON_NO_FREE_BLOCKS Reason = 36 // fewer than n free blocks
	Reason_REASON_HBM_FULL       Reason = 37 // the weights do not fit next to the loaded models
	// BUSY
	Reason_REASON_STEP_IN_FLIGHT Reason = 38
	Reason_REASON_LOAD_IN_FLIGHT Reason = 45 // a model or adapter load is in flight
	// DEVICE_ERROR
	Reason_REASON_FAULTED        Reason = 39 // the device was already faulted when the call arrived
	Reason_REASON_INJECTED_FAULT Reason = 40 // the fault happened while this call was in progress
	// ABORTED
	Reason_REASON_RESET Reason = 41
	// UNSUPPORTED
	Reason_REASON_FEATURE Reason = 42
	// VERSION_MISMATCH
	Reason_REASON_VERSION Reason = 43
	// STALE_EPOCH
	Reason_REASON_EPOCH Reason = 44
	// Interface 0.2: adapters (LoRA) and weights directories.
	// OUT_OF_MEMORY
	Reason_REASON_NO_FREE_SLOT Reason = 46 // LoadLoRA: every adapter slot holds an adapter
	// FAILED_PRECONDITION
	Reason_REASON_LORA_IN_USE Reason = 47 // UnloadLoRA while a sequence bound to the adapter is open
	// NOT_FOUND
	Reason_REASON_UNKNOWN_LORA Reason = 48 // an adapter handle is not loaded (0 is never loaded): UnloadLoRA, OpenSeq
	// INVALID_ARGUMENT
	// LoadLoRA: lora_id or version is outside the grammar of model names, the path is not one of the forms
	// of LoadLoRARequest.path, or the device does not know the release as an adapter of this model. OpenSeq:
	// the adapter belongs to another model.
	Reason_REASON_BAD_LORA Reason = 49
	// LoadModel, LoadLoRA from a weights directory: the manifest or a file of the directory is not that of
	// the release byte for byte (another manifest, a file of another size or with another SHA-256, a file that
	// stopped being a regular file after the call was accepted), or the files could not be read in the time
	// allowed (max(60 s, size at 50 MB/s)). Found while the load runs, not when the call is accepted.
	Reason_REASON_BAD_WEIGHTS Reason = 50
	// Interface 0.3: KV export and import.
	// NOT_FOUND
	// ImportKV: the export is not open: it was released, or its device was reset, faulted or wiped (a handle of an
	// earlier epoch of the exporting device is the same).
	Reason_REASON_UNKNOWN_EXPORT Reason = 51
	// INVALID_ARGUMENT
	// ImportKV: the handle was changed or truncated, or no device of this deployment and run made it.
	Reason_REASON_BAD_EXPORT Reason = 52
	// ImportKV: the model of the importing sequence has other KV bytes per token than the model of the exported
	// sequence (another model family), or the two devices have another block_tokens.
	Reason_REASON_KV_MISMATCH Reason = 53
	// LIMIT_EXCEEDED
	// ExportKV: limits.max_exports exports of the device are open, or the open exports would hold more than
	// limits.max_export_blocks blocks together.
	Reason_REASON_EXPORT_LIMIT Reason = 54
	// LINK_ERROR
	// ImportKV: the link of the exporting or of the importing device is down, now or while the transfer waits or runs; or the
	// exporting daemon, which is attached to the fabric, did not answer it within the time limit, so that the export is not known
	// to be gone and may be open still.
	Reason_REASON_LINK_DOWN Reason = 55
	// INVALID_ARGUMENT
	// ExportKV, ImportKV: a block is listed twice; Status.index is the second occurrence. (Reserved for the swap calls
	// as well.)
	Reason_REASON_DUPLICATE_BLOCK Reason = 56
	// INVALID_ARGUMENT
	// ImportKV: the handle names an export of the importing device itself (open or not). A transfer of a device's own export
	// would be a copy of blocks that takes no device time; the copy is not offered in this version (CopyBlocks is reserved).
	Reason_REASON_SAME_DEVICE Reason = 57
)

// Enum value maps for Reason.
var (
	Reason_name = map[int32]string{
		0:  "REASON_UNSPECIFIED",
		1:  "REASON_COLUMN_LENGTH",
		2:  "REASON_BAD_FLAGS",
		3:  "REASON_BAD_COUNT",
		4:  "REASON_BAD_TOKEN",
		5:  "REASON_BAD_POSITION",
		6:  "REASON_TABLE_TOO_SHORT",
		7:  "REASON_KEEP_TOO_LARGE",
		8:  "REASON_BLOCK_OUT_OF_RANGE",
		9:  "REASON_BLOCK_NOT_ALLOCATED",
		10: "REASON_DUPLICATE_SEQ",
		11: "REASON_BAD_SAMPLING",
		12: "REASON_BAD_TAG",
		13: "REASON_MIXED_MODELS",
		14: "REASON_BAD_MODEL",
		20: "REASON_BATCH_TOO_LARGE",
		21: "REASON_STEP_TOKENS",
		22: "REASON_TOO_MANY_SEQS",
		23: "REASON_TOO_MANY_TAGS",
		24: "REASON_TOO_MANY_MODELS",
		25: "REASON_TABLE_TOO_LONG",
		26: "REASON_LIST_TOO_LONG",
		27: "REASON_QUEUE_FULL",
		30: "REASON_UNKNOWN_SEQ",
		31: "REASON_UNKNOWN_MODEL",
		32: "REASON_MODEL_FILES",
		33: "REASON_KV_IN_USE",
		34: "REASON_MODEL_IN_USE",
		35: "REASON_NO_MODEL",
		36: "REASON_NO_FREE_BLOCKS",
		37: "REASON_HBM_FULL",
		38: "REASON_STEP_IN_FLIGHT",
		45: "REASON_LOAD_IN_FLIGHT",
		39: "REASON_FAULTED",
		40: "REASON_INJECTED_FAULT",
		41: "REASON_RESET",
		42: "REASON_FEATURE",
		43: "REASON_VERSION",
		44: "REASON_EPOCH",
		46: "REASON_NO_FREE_SLOT",
		47: "REASON_LORA_IN_USE",
		48: "REASON_UNKNOWN_LORA",
		49: "REASON_BAD_LORA",
		50: "REASON_BAD_WEIGHTS",
		51: "REASON_UNKNOWN_EXPORT",
		52: "REASON_BAD_EXPORT",
		53: "REASON_KV_MISMATCH",
		54: "REASON_EXPORT_LIMIT",
		55: "REASON_LINK_DOWN",
		56: "REASON_DUPLICATE_BLOCK",
		57: "REASON_SAME_DEVICE",
	}
	Reason_value = map[string]int32{
		"REASON_UNSPECIFIED":         0,
		"REASON_COLUMN_LENGTH":       1,
		"REASON_BAD_FLAGS":           2,
		"REASON_BAD_COUNT":           3,
		"REASON_BAD_TOKEN":           4,
		"REASON_BAD_POSITION":        5,
		"REASON_TABLE_TOO_SHORT":     6,
		"REASON_KEEP_TOO_LARGE":      7,
		"REASON_BLOCK_OUT_OF_RANGE":  8,
		"REASON_BLOCK_NOT_ALLOCATED": 9,
		"REASON_DUPLICATE_SEQ":       10,
		"REASON_BAD_SAMPLING":        11,
		"REASON_BAD_TAG":             12,
		"REASON_MIXED_MODELS":        13,
		"REASON_BAD_MODEL":           14,
		"REASON_BATCH_TOO_LARGE":     20,
		"REASON_STEP_TOKENS":         21,
		"REASON_TOO_MANY_SEQS":       22,
		"REASON_TOO_MANY_TAGS":       23,
		"REASON_TOO_MANY_MODELS":     24,
		"REASON_TABLE_TOO_LONG":      25,
		"REASON_LIST_TOO_LONG":       26,
		"REASON_QUEUE_FULL":          27,
		"REASON_UNKNOWN_SEQ":         30,
		"REASON_UNKNOWN_MODEL":       31,
		"REASON_MODEL_FILES":         32,
		"REASON_KV_IN_USE":           33,
		"REASON_MODEL_IN_USE":        34,
		"REASON_NO_MODEL":            35,
		"REASON_NO_FREE_BLOCKS":      36,
		"REASON_HBM_FULL":            37,
		"REASON_STEP_IN_FLIGHT":      38,
		"REASON_LOAD_IN_FLIGHT":      45,
		"REASON_FAULTED":             39,
		"REASON_INJECTED_FAULT":      40,
		"REASON_RESET":               41,
		"REASON_FEATURE":             42,
		"REASON_VERSION":             43,
		"REASON_EPOCH":               44,
		"REASON_NO_FREE_SLOT":        46,
		"REASON_LORA_IN_USE":         47,
		"REASON_UNKNOWN_LORA":        48,
		"REASON_BAD_LORA":            49,
		"REASON_BAD_WEIGHTS":         50,
		"REASON_UNKNOWN_EXPORT":      51,
		"REASON_BAD_EXPORT":          52,
		"REASON_KV_MISMATCH":         53,
		"REASON_EXPORT_LIMIT":        54,
		"REASON_LINK_DOWN":           55,
		"REASON_DUPLICATE_BLOCK":     56,
		"REASON_SAME_DEVICE":         57,
	}
)

func (x Reason) Enum() *Reason {
	p := new(Reason)
	*p = x
	return p
}

func (x Reason) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (Reason) Descriptor() protoreflect.EnumDescriptor {
	return file_simaccel_proto_enumTypes[1].Descriptor()
}

func (Reason) Type() protoreflect.EnumType {
	return &file_simaccel_proto_enumTypes[1]
}

func (x Reason) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use Reason.Descriptor instead.
func (Reason) EnumDescriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{1}
}

// State of the device as a whole.
type DeviceState int32

const (
	// Never sent.
	DeviceState_DEVICE_STATE_UNSPECIFIED DeviceState = 0
	// Healthy. A Step may be in flight (see DeviceStats.step_in_flight); a hung device is READY
	// with a Step in flight whose age keeps growing.
	DeviceState_DEVICE_STATE_READY DeviceState = 1
	// Faulted: only GetDeviceInfo, GetStats and Reset work.
	DeviceState_DEVICE_STATE_FAULTED DeviceState = 2
)

// Enum value maps for DeviceState.
var (
	DeviceState_name = map[int32]string{
		0: "DEVICE_STATE_UNSPECIFIED",
		1: "DEVICE_STATE_READY",
		2: "DEVICE_STATE_FAULTED",
	}
	DeviceState_value = map[string]int32{
		"DEVICE_STATE_UNSPECIFIED": 0,
		"DEVICE_STATE_READY":       1,
		"DEVICE_STATE_FAULTED":     2,
	}
)

func (x DeviceState) Enum() *DeviceState {
	p := new(DeviceState)
	*p = x
	return p
}

func (x DeviceState) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (DeviceState) Descriptor() protoreflect.EnumDescriptor {
	return file_simaccel_proto_enumTypes[2].Descriptor()
}

func (DeviceState) Type() protoreflect.EnumType {
	return &file_simaccel_proto_enumTypes[2]
}

func (x DeviceState) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use DeviceState.Descriptor instead.
func (DeviceState) EnumDescriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{2}
}

// Bits of StepRequest.flags. The field is a bit mask: the values below are ORed, and 0 means
// "DECODE that samples".
type StepFlag int32

const (
	// No bit set: a DECODE entry that samples.
	StepFlag_STEP_FLAG_NONE StepFlag = 0
	// The entry is a prefill (or a prefill chunk): n_in >= 1 input tokens, counted as prefill work
	// by the accounting. Without this bit the entry is a DECODE and n_in must be exactly 1. The
	// latency model charges a PREFILL entry with a single token about as much as a DECODE entry
	// (it adds the prefix to read, c4 * pos, to the pair term), so the flag buys no speed.
	StepFlag_STEP_FLAG_PREFILL StepFlag = 1
	// Write the KV slots but do not sample: token[i] is 0 and no token is accounted as produced.
	// Set it on every prefill chunk that does not end the prompt and on a recomputation whose next
	// token is already known; a token that is sampled and then discarded is still counted as
	// produced by the device's accounting, and that count would no longer equal what you streamed
	// (the grader compares the two).
	StepFlag_STEP_FLAG_NO_SAMPLE StepFlag = 2
)

// Enum value maps for StepFlag.
var (
	StepFlag_name = map[int32]string{
		0: "STEP_FLAG_NONE",
		1: "STEP_FLAG_PREFILL",
		2: "STEP_FLAG_NO_SAMPLE",
	}
	StepFlag_value = map[string]int32{
		"STEP_FLAG_NONE":      0,
		"STEP_FLAG_PREFILL":   1,
		"STEP_FLAG_NO_SAMPLE": 2,
	}
)

func (x StepFlag) Enum() *StepFlag {
	p := new(StepFlag)
	*p = x
	return p
}

func (x StepFlag) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (StepFlag) Descriptor() protoreflect.EnumDescriptor {
	return file_simaccel_proto_enumTypes[3].Descriptor()
}

func (StepFlag) Type() protoreflect.EnumType {
	return &file_simaccel_proto_enumTypes[3]
}

func (x StepFlag) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use StepFlag.Descriptor instead.
func (StepFlag) EnumDescriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{3}
}

// Outcome of a call. Every response starts with one.
type Status struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// The application-level outcome. OK (0) is also the value of an absent status.
	Code Code `protobuf:"varint,1,opt,name=code,proto3,enum=simaccel.v0.Code" json:"code,omitempty"`
	// The specific check behind `code`; REASON_UNSPECIFIED when the code says it all.
	Reason Reason `protobuf:"varint,2,opt,name=reason,proto3,enum=simaccel.v0.Reason" json:"reason,omitempty"`
	// Zero-based index of the first offending item. It is present only for the reasons below and
	// means:
	//   COLUMN_LENGTH   Step: the field number of the first column of the wrong length, checked in
	//                   field order (2 flags, 3 pos, 4 n_in, 5 keep, 6 n_append, 7 in_tokens,
	//                   8 append_blocks)
	//   BAD_TOKEN       Step: the item of in_tokens
	//   BLOCK_OUT_OF_RANGE, BLOCK_NOT_ALLOCATED   Step: the item of append_blocks; FreeBlocks, ExportKV,
	//                   ImportKV: the item of `block`
	//   DUPLICATE_BLOCK ExportKV, ImportKV: the item of `block` that repeats an earlier one
	//   UNKNOWN_SEQ, DUPLICATE_SEQ, MIXED_MODELS, BAD_FLAGS, BAD_COUNT (n_in), BAD_POSITION,
	//   KEEP_TOO_LARGE, TABLE_TOO_LONG, TABLE_TOO_SHORT   Step: the entry
	//   BAD_TAG, BAD_SAMPLING, UNKNOWN_MODEL, UNKNOWN_LORA, BAD_LORA, FEATURE   OpenSeq: the spec
	// Absent for everything else, in particular for an empty list (BAD_COUNT), BATCH_TOO_LARGE,
	// STEP_TOKENS, LIST_TOO_LONG, QUEUE_FULL, TOO_MANY_* and for calls that have a single subject (so
	// UNKNOWN_LORA and BAD_LORA of UnloadLoRA and LoadLoRA, and UNKNOWN_SEQ of ExportKV and ImportKV, carry none).
	Index *uint32 `protobuf:"varint,3,opt,name=index,proto3,oneof" json:"index,omitempty"`
	// Human-readable detail, English. Not part of the contract.
	Message       string `protobuf:"bytes,4,opt,name=message,proto3" json:"message,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Status) Reset() {
	*x = Status{}
	mi := &file_simaccel_proto_msgTypes[0]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Status) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Status) ProtoMessage() {}

func (x *Status) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[0]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Status.ProtoReflect.Descriptor instead.
func (*Status) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{0}
}

func (x *Status) GetCode() Code {
	if x != nil {
		return x.Code
	}
	return Code_OK
}

func (x *Status) GetReason() Reason {
	if x != nil {
		return x.Reason
	}
	return Reason_REASON_UNSPECIFIED
}

func (x *Status) GetIndex() uint32 {
	if x != nil && x.Index != nil {
		return *x.Index
	}
	return 0
}

func (x *Status) GetMessage() string {
	if x != nil {
		return x.Message
	}
	return ""
}

// An interface version. Compatible changes raise `minor`, incompatible ones `major`.
type Version struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Major version: 0 for this file. Clients and daemon must agree on it.
	Major uint32 `protobuf:"varint,1,opt,name=major,proto3" json:"major,omitempty"`
	// Minor version: 3 for this file. A daemon serves every client whose minor is not higher.
	Minor         uint32 `protobuf:"varint,2,opt,name=minor,proto3" json:"minor,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Version) Reset() {
	*x = Version{}
	mi := &file_simaccel_proto_msgTypes[1]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Version) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Version) ProtoMessage() {}

func (x *Version) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[1]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Version.ProtoReflect.Descriptor instead.
func (*Version) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{1}
}

func (x *Version) GetMajor() uint32 {
	if x != nil {
		return x.Major
	}
	return 0
}

func (x *Version) GetMinor() uint32 {
	if x != nil {
		return x.Minor
	}
	return 0
}

// Request of the handshake and of the description of the device.
type GetDeviceInfoRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// The interface version the client was built against. Unset (0.0) means "not stated". The call
	// fails with VERSION_MISMATCH if the major versions differ, or if the client's minor is higher
	// than the daemon's.
	ClientVersion *Version `protobuf:"bytes,1,opt,name=client_version,json=clientVersion,proto3" json:"client_version,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *GetDeviceInfoRequest) Reset() {
	*x = GetDeviceInfoRequest{}
	mi := &file_simaccel_proto_msgTypes[2]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *GetDeviceInfoRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*GetDeviceInfoRequest) ProtoMessage() {}

func (x *GetDeviceInfoRequest) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[2]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use GetDeviceInfoRequest.ProtoReflect.Descriptor instead.
func (*GetDeviceInfoRequest) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{2}
}

func (x *GetDeviceInfoRequest) GetClientVersion() *Version {
	if x != nil {
		return x.ClientVersion
	}
	return nil
}

// Description of the device: interface and semantics identifiers, state, memory, limits,
// vocabulary, models.
type GetDeviceInfoResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Outcome of the call.
	Status *Status `protobuf:"bytes,1,opt,name=status,proto3" json:"status,omitempty"`
	// The daemon's interface version (this file: 0.3).
	InterfaceVersion *Version `protobuf:"bytes,2,opt,name=interface_version,json=interfaceVersion,proto3" json:"interface_version,omitempty"`
	// Identifier of the device core semantics, "simaccel-core/v0". Outputs of two devices (and of
	// the oracle) can be compared only if this and core_fingerprint are equal.
	CoreSemantics string `protobuf:"bytes,3,opt,name=core_semantics,json=coreSemantics,proto3" json:"core_semantics,omitempty"`
	// 64-bit fingerprint of the fixed self-test run of the device core (covers hashing, sampling,
	// the numeric kernels, latency and accounting). The value for v0 is published with the test
	// vectors.
	CoreFingerprint uint64 `protobuf:"varint,4,opt,name=core_fingerprint,json=coreFingerprint,proto3" json:"core_fingerprint,omitempty"`
	// Free text: daemon build, for logs.
	DaemonBuild string `protobuf:"bytes,5,opt,name=daemon_build,json=daemonBuild,proto3" json:"daemon_build,omitempty"`
	// Index <i> of the device, as in the socket name /run/idd/simaccel-<i>.sock.
	DeviceIndex uint32 `protobuf:"varint,6,opt,name=device_index,json=deviceIndex,proto3" json:"device_index,omitempty"`
	// READY or FAULTED.
	State DeviceState `protobuf:"varint,7,opt,name=state,proto3,enum=simaccel.v0.DeviceState" json:"state,omitempty"`
	// Changes on every Reset (and differs between daemon processes). Opaque: compare for equality.
	Epoch uint64 `protobuf:"varint,8,opt,name=epoch,proto3" json:"epoch,omitempty"`
	// Size of the device memory, in bytes.
	HbmBytes uint64 `protobuf:"varint,9,opt,name=hbm_bytes,json=hbmBytes,proto3" json:"hbm_bytes,omitempty"`
	// Tokens per KV block (16; 32 in some variants). Logical block j of a sequence holds positions
	// [j * block_tokens, (j + 1) * block_tokens).
	BlockTokens uint32 `protobuf:"varint,10,opt,name=block_tokens,json=blockTokens,proto3" json:"block_tokens,omitempty"`
	// Size of the KV pool in blocks. 0 while no model is loaded; changes with LoadModel and
	// UnloadModel (never while blocks are allocated).
	KvBlocksTotal uint32 `protobuf:"varint,11,opt,name=kv_blocks_total,json=kvBlocksTotal,proto3" json:"kv_blocks_total,omitempty"`
	// Bytes of HBM per block (block_tokens times the largest kv_bytes_per_token of a loaded model).
	KvBlockBytes uint64 `protobuf:"varint,12,opt,name=kv_block_bytes,json=kvBlockBytes,proto3" json:"kv_block_bytes,omitempty"`
	// Wall-clock factor applied to every modelled duration (T_step, load time). 1.0 in the graded
	// configuration.
	TimeScale float64 `protobuf:"fixed64,13,opt,name=time_scale,json=timeScale,proto3" json:"time_scale,omitempty"`
	// Limits of this device.
	Limits *Limits `protobuf:"bytes,14,opt,name=limits,proto3" json:"limits,omitempty"`
	// Number of tokens in the vocabulary the device samples from; token ids are < vocab_size.
	VocabSize uint32 `protobuf:"varint,15,opt,name=vocab_size,json=vocabSize,proto3" json:"vocab_size,omitempty"`
	// The id of the end-of-sequence token that the device samples (id 2 in simtok v0).
	EosToken uint32 `protobuf:"varint,16,opt,name=eos_token,json=eosToken,proto3" json:"eos_token,omitempty"`
	// Fingerprint of the vocabulary (definition in interfaces/tokenizer.md). A client whose
	// tokenizer reports a different fingerprint will produce wrong prompts.
	VocabFingerprint uint64 `protobuf:"varint,17,opt,name=vocab_fingerprint,json=vocabFingerprint,proto3" json:"vocab_fingerprint,omitempty"`
	// Models currently loaded.
	Loaded []*ModelInfo `protobuf:"bytes,18,rep,name=loaded,proto3" json:"loaded,omitempty"`
	// Models the daemon can load (the device model table).
	Available []*ModelInfo `protobuf:"bytes,19,rep,name=available,proto3" json:"available,omitempty"`
	// Optional features of this device. "lora": it has adapter slots (limits.max_loras > 0) and LoadLoRA and
	// UnloadLoRA work; "weights_from_data": LoadModel and LoadLoRA accept a weights directory of the node's data
	// volume as path; "kv_transfer" (interface 0.3): the device belongs to a deployment with a fabric, has a link,
	// and ExportKV, ImportKV and ReleaseExport work (limits.max_exports > 0). Empty on a device of interface 0.1.
	// Reserved names: "copy_blocks", "host_swap".
	Capabilities []string `protobuf:"bytes,20,rep,name=capabilities,proto3" json:"capabilities,omitempty"`
	// Interface 0.2. Adapters loaded now (handles as in OpenSeq), in load order.
	LoadedLoras []*LoRAInfo `protobuf:"bytes,21,rep,name=loaded_loras,json=loadedLoras,proto3" json:"loaded_loras,omitempty"`
	// Interface 0.2. Adapters the daemon can load, with handle 0 and model 0 (the device adapter table): one
	// entry per release the device knows, with the base model release in model_id and model_version.
	AvailableLoras []*LoRAInfo `protobuf:"bytes,22,rep,name=available_loras,json=availableLoras,proto3" json:"available_loras,omitempty"`
	// Interface 0.3. The link of the device to the fabric (unset on a device without the capability "kv_transfer"). Its values are
	// those of the fabric the device is attached to, and both are 0 until the device has attached for the first time: a daemon
	// that serves before that (it need not wait for the fabric) reports a link of 0, and that it is ready to serve does not say
	// that its link is up. Read GetDeviceInfo again once GetStats.link_up is true.
	Link          *LinkInfo `protobuf:"bytes,23,opt,name=link,proto3" json:"link,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *GetDeviceInfoResponse) Reset() {
	*x = GetDeviceInfoResponse{}
	mi := &file_simaccel_proto_msgTypes[3]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *GetDeviceInfoResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*GetDeviceInfoResponse) ProtoMessage() {}

func (x *GetDeviceInfoResponse) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[3]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use GetDeviceInfoResponse.ProtoReflect.Descriptor instead.
func (*GetDeviceInfoResponse) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{3}
}

func (x *GetDeviceInfoResponse) GetStatus() *Status {
	if x != nil {
		return x.Status
	}
	return nil
}

func (x *GetDeviceInfoResponse) GetInterfaceVersion() *Version {
	if x != nil {
		return x.InterfaceVersion
	}
	return nil
}

func (x *GetDeviceInfoResponse) GetCoreSemantics() string {
	if x != nil {
		return x.CoreSemantics
	}
	return ""
}

func (x *GetDeviceInfoResponse) GetCoreFingerprint() uint64 {
	if x != nil {
		return x.CoreFingerprint
	}
	return 0
}

func (x *GetDeviceInfoResponse) GetDaemonBuild() string {
	if x != nil {
		return x.DaemonBuild
	}
	return ""
}

func (x *GetDeviceInfoResponse) GetDeviceIndex() uint32 {
	if x != nil {
		return x.DeviceIndex
	}
	return 0
}

func (x *GetDeviceInfoResponse) GetState() DeviceState {
	if x != nil {
		return x.State
	}
	return DeviceState_DEVICE_STATE_UNSPECIFIED
}

func (x *GetDeviceInfoResponse) GetEpoch() uint64 {
	if x != nil {
		return x.Epoch
	}
	return 0
}

func (x *GetDeviceInfoResponse) GetHbmBytes() uint64 {
	if x != nil {
		return x.HbmBytes
	}
	return 0
}

func (x *GetDeviceInfoResponse) GetBlockTokens() uint32 {
	if x != nil {
		return x.BlockTokens
	}
	return 0
}

func (x *GetDeviceInfoResponse) GetKvBlocksTotal() uint32 {
	if x != nil {
		return x.KvBlocksTotal
	}
	return 0
}

func (x *GetDeviceInfoResponse) GetKvBlockBytes() uint64 {
	if x != nil {
		return x.KvBlockBytes
	}
	return 0
}

func (x *GetDeviceInfoResponse) GetTimeScale() float64 {
	if x != nil {
		return x.TimeScale
	}
	return 0
}

func (x *GetDeviceInfoResponse) GetLimits() *Limits {
	if x != nil {
		return x.Limits
	}
	return nil
}

func (x *GetDeviceInfoResponse) GetVocabSize() uint32 {
	if x != nil {
		return x.VocabSize
	}
	return 0
}

func (x *GetDeviceInfoResponse) GetEosToken() uint32 {
	if x != nil {
		return x.EosToken
	}
	return 0
}

func (x *GetDeviceInfoResponse) GetVocabFingerprint() uint64 {
	if x != nil {
		return x.VocabFingerprint
	}
	return 0
}

func (x *GetDeviceInfoResponse) GetLoaded() []*ModelInfo {
	if x != nil {
		return x.Loaded
	}
	return nil
}

func (x *GetDeviceInfoResponse) GetAvailable() []*ModelInfo {
	if x != nil {
		return x.Available
	}
	return nil
}

func (x *GetDeviceInfoResponse) GetCapabilities() []string {
	if x != nil {
		return x.Capabilities
	}
	return nil
}

func (x *GetDeviceInfoResponse) GetLoadedLoras() []*LoRAInfo {
	if x != nil {
		return x.LoadedLoras
	}
	return nil
}

func (x *GetDeviceInfoResponse) GetAvailableLoras() []*LoRAInfo {
	if x != nil {
		return x.AvailableLoras
	}
	return nil
}

func (x *GetDeviceInfoResponse) GetLink() *LinkInfo {
	if x != nil {
		return x.Link
	}
	return nil
}

// The link of a device (interface 0.3): one per device, full duplex, with an egress and an ingress direction that each
// carry one transfer at a time. A transfer of `bytes` bytes occupies the egress of the exporting device and the
// ingress of the importing device for latency_ns + ceil(bytes * 10^9 / bandwidth_bytes_per_s) nanoseconds, times
// time_scale.
type LinkInfo struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Bytes per second, per direction.
	BandwidthBytesPerS uint64 `protobuf:"varint,1,opt,name=bandwidth_bytes_per_s,json=bandwidthBytesPerS,proto3" json:"bandwidth_bytes_per_s,omitempty"`
	// Fixed time per transfer, in nanoseconds (before time_scale).
	LatencyNs     uint64 `protobuf:"varint,2,opt,name=latency_ns,json=latencyNs,proto3" json:"latency_ns,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *LinkInfo) Reset() {
	*x = LinkInfo{}
	mi := &file_simaccel_proto_msgTypes[4]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *LinkInfo) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*LinkInfo) ProtoMessage() {}

func (x *LinkInfo) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[4]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use LinkInfo.ProtoReflect.Descriptor instead.
func (*LinkInfo) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{4}
}

func (x *LinkInfo) GetBandwidthBytesPerS() uint64 {
	if x != nil {
		return x.BandwidthBytesPerS
	}
	return 0
}

func (x *LinkInfo) GetLatencyNs() uint64 {
	if x != nil {
		return x.LatencyNs
	}
	return 0
}

// Limits of the device, valid for the lifetime of the daemon.
type Limits struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Maximum number of entries in one Step.
	MaxBatch uint32 `protobuf:"varint,1,opt,name=max_batch,json=maxBatch,proto3" json:"max_batch,omitempty"`
	// Maximum sum of n_in over the entries of one Step, in tokens.
	MaxStepTokens uint32 `protobuf:"varint,2,opt,name=max_step_tokens,json=maxStepTokens,proto3" json:"max_step_tokens,omitempty"`
	// Maximum number of sequences open at the same time.
	MaxOpenSeqs uint32 `protobuf:"varint,3,opt,name=max_open_seqs,json=maxOpenSeqs,proto3" json:"max_open_seqs,omitempty"`
	// Maximum number of models loaded at the same time.
	MaxModels uint32 `protobuf:"varint,4,opt,name=max_models,json=maxModels,proto3" json:"max_models,omitempty"`
	// Maximum length of a request tag, in bytes.
	MaxTagLen uint32 `protobuf:"varint,5,opt,name=max_tag_len,json=maxTagLen,proto3" json:"max_tag_len,omitempty"`
	// Maximum number of distinct request tags over the lifetime of the daemon. Reset keeps tags, and
	// a tag is never removed: a client that mints a new tag for every attempt, or one tag per
	// probe, runs out. Retries and takeovers of a request reuse its tag.
	MaxTags uint32 `protobuf:"varint,6,opt,name=max_tags,json=maxTags,proto3" json:"max_tags,omitempty"`
	// Maximum number of items in any repeated field of a request (AllocBlocks.n counts as a list
	// of that many items), except the Step columns, which are bounded by max_batch, max_step_tokens
	// and the table limits. A longer list is LIMIT_EXCEEDED (LIST_TOO_LONG).
	MaxListItems uint32 `protobuf:"varint,7,opt,name=max_list_items,json=maxListItems,proto3" json:"max_list_items,omitempty"`
	// Maximum number of calls that wait for the device at the same time (see "Ordering and waiting").
	MaxQueuedCalls uint32 `protobuf:"varint,8,opt,name=max_queued_calls,json=maxQueuedCalls,proto3" json:"max_queued_calls,omitempty"`
	// Interface 0.2. Adapter slots: the most adapters that are loaded at the same time. 0 on a device without the
	// capability "lora". A slot takes no HBM.
	MaxLoras uint32 `protobuf:"varint,9,opt,name=max_loras,json=maxLoras,proto3" json:"max_loras,omitempty"`
	// Interface 0.3. The most exports that are open on the device at the same time (ExportKV fails with EXPORT_LIMIT
	// beyond). 0 on a device without the capability "kv_transfer". An export that nobody releases stays open until
	// the next Reset.
	MaxExports uint32 `protobuf:"varint,10,opt,name=max_exports,json=maxExports,proto3" json:"max_exports,omitempty"`
	// Interface 0.3. The most imports that the device has accepted and that are not over at the same time: they wait for
	// the links, run, or wait for the end of the Step or the LoadLoRA in flight (ImportKV fails with QUEUE_FULL beyond). 0 on a
	// device without the capability "kv_transfer".
	MaxImports uint32 `protobuf:"varint,11,opt,name=max_imports,json=maxImports,proto3" json:"max_imports,omitempty"`
	// Interface 0.3. The most blocks that the open exports of the device hold together (the sum of their block counts; a block
	// that is in two exports counts twice). ExportKV fails with EXPORT_LIMIT beyond. 0 on a device without the capability
	// "kv_transfer".
	MaxExportBlocks uint32 `protobuf:"varint,12,opt,name=max_export_blocks,json=maxExportBlocks,proto3" json:"max_export_blocks,omitempty"`
	// Interface 0.3. The most blocks that the imports in progress hold together (the sum of the block counts of the exports they
	// read). ImportKV fails with QUEUE_FULL beyond. 0 on a device without the capability "kv_transfer".
	MaxImportBlocks uint32 `protobuf:"varint,13,opt,name=max_import_blocks,json=maxImportBlocks,proto3" json:"max_import_blocks,omitempty"`
	unknownFields   protoimpl.UnknownFields
	sizeCache       protoimpl.SizeCache
}

func (x *Limits) Reset() {
	*x = Limits{}
	mi := &file_simaccel_proto_msgTypes[5]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Limits) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Limits) ProtoMessage() {}

func (x *Limits) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[5]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Limits.ProtoReflect.Descriptor instead.
func (*Limits) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{5}
}

func (x *Limits) GetMaxBatch() uint32 {
	if x != nil {
		return x.MaxBatch
	}
	return 0
}

func (x *Limits) GetMaxStepTokens() uint32 {
	if x != nil {
		return x.MaxStepTokens
	}
	return 0
}

func (x *Limits) GetMaxOpenSeqs() uint32 {
	if x != nil {
		return x.MaxOpenSeqs
	}
	return 0
}

func (x *Limits) GetMaxModels() uint32 {
	if x != nil {
		return x.MaxModels
	}
	return 0
}

func (x *Limits) GetMaxTagLen() uint32 {
	if x != nil {
		return x.MaxTagLen
	}
	return 0
}

func (x *Limits) GetMaxTags() uint32 {
	if x != nil {
		return x.MaxTags
	}
	return 0
}

func (x *Limits) GetMaxListItems() uint32 {
	if x != nil {
		return x.MaxListItems
	}
	return 0
}

func (x *Limits) GetMaxQueuedCalls() uint32 {
	if x != nil {
		return x.MaxQueuedCalls
	}
	return 0
}

func (x *Limits) GetMaxLoras() uint32 {
	if x != nil {
		return x.MaxLoras
	}
	return 0
}

func (x *Limits) GetMaxExports() uint32 {
	if x != nil {
		return x.MaxExports
	}
	return 0
}

func (x *Limits) GetMaxImports() uint32 {
	if x != nil {
		return x.MaxImports
	}
	return 0
}

func (x *Limits) GetMaxExportBlocks() uint32 {
	if x != nil {
		return x.MaxExportBlocks
	}
	return 0
}

func (x *Limits) GetMaxImportBlocks() uint32 {
	if x != nil {
		return x.MaxImportBlocks
	}
	return 0
}

// A model of the device model table, loaded or loadable.
type ModelInfo struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Handle for OpenSeq. 0 in `available` entries that are not loaded.
	Model uint32 `protobuf:"varint,1,opt,name=model,proto3" json:"model,omitempty"`
	// Model family, "sim-7b". The release name used in requests is "<model_id>-<version>", for
	// example "sim-7b-v1".
	ModelId string `protobuf:"bytes,2,opt,name=model_id,json=modelId,proto3" json:"model_id,omitempty"`
	// Release of the family, "v1".
	Version string `protobuf:"bytes,3,opt,name=version,proto3" json:"version,omitempty"`
	// HBM taken by the weights, in bytes (real size, not the size of the scaled file on disk).
	WeightsBytes uint64 `protobuf:"varint,4,opt,name=weights_bytes,json=weightsBytes,proto3" json:"weights_bytes,omitempty"`
	// KV cache bytes that one token of one sequence takes.
	KvBytesPerToken uint64 `protobuf:"varint,5,opt,name=kv_bytes_per_token,json=kvBytesPerToken,proto3" json:"kv_bytes_per_token,omitempty"`
	// Largest position + 1 the model accepts, in tokens.
	MaxContext uint32 `protobuf:"varint,6,opt,name=max_context,json=maxContext,proto3" json:"max_context,omitempty"`
	// ceil(max_context / block_tokens): longest block table of a sequence, in blocks.
	MaxBlocksPerSeq uint32 `protobuf:"varint,7,opt,name=max_blocks_per_seq,json=maxBlocksPerSeq,proto3" json:"max_blocks_per_seq,omitempty"`
	// Modelled duration of LoadModel, in nanoseconds (before time_scale).
	LoadTimeNs uint64 `protobuf:"varint,8,opt,name=load_time_ns,json=loadTimeNs,proto3" json:"load_time_ns,omitempty"`
	// The modelled T_step, in nanoseconds (before time_scale and before any injected slowdown), of
	// the most expensive Step without adapters that the limits allow: max_batch - 1 DECODE entries at the
	// last position of the context plus one PREFILL entry that uses the rest of max_step_tokens. No valid
	// Step without adapters is longer (an adapter adds c5 to a Step, at most max_loras times). It is loose (about 100 to 300 times a typical Step, 3.00 s for sim-7b) and
	// meant as the basis of a hang watchdog, not as an expectation of what a batch takes: for that,
	// evaluate the formula of LatencyParams on the batch.
	TStepMaxNs uint64 `protobuf:"varint,9,opt,name=t_step_max_ns,json=tStepMaxNs,proto3" json:"t_step_max_ns,omitempty"`
	// The constants of the T_step model in use for this model.
	Latency       *LatencyParams `protobuf:"bytes,10,opt,name=latency,proto3" json:"latency,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ModelInfo) Reset() {
	*x = ModelInfo{}
	mi := &file_simaccel_proto_msgTypes[6]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ModelInfo) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ModelInfo) ProtoMessage() {}

func (x *ModelInfo) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[6]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ModelInfo.ProtoReflect.Descriptor instead.
func (*ModelInfo) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{6}
}

func (x *ModelInfo) GetModel() uint32 {
	if x != nil {
		return x.Model
	}
	return 0
}

func (x *ModelInfo) GetModelId() string {
	if x != nil {
		return x.ModelId
	}
	return ""
}

func (x *ModelInfo) GetVersion() string {
	if x != nil {
		return x.Version
	}
	return ""
}

func (x *ModelInfo) GetWeightsBytes() uint64 {
	if x != nil {
		return x.WeightsBytes
	}
	return 0
}

func (x *ModelInfo) GetKvBytesPerToken() uint64 {
	if x != nil {
		return x.KvBytesPerToken
	}
	return 0
}

func (x *ModelInfo) GetMaxContext() uint32 {
	if x != nil {
		return x.MaxContext
	}
	return 0
}

func (x *ModelInfo) GetMaxBlocksPerSeq() uint32 {
	if x != nil {
		return x.MaxBlocksPerSeq
	}
	return 0
}

func (x *ModelInfo) GetLoadTimeNs() uint64 {
	if x != nil {
		return x.LoadTimeNs
	}
	return 0
}

func (x *ModelInfo) GetTStepMaxNs() uint64 {
	if x != nil {
		return x.TStepMaxNs
	}
	return 0
}

func (x *ModelInfo) GetLatency() *LatencyParams {
	if x != nil {
		return x.Latency
	}
	return nil
}

// Constants of the T_step model, all in nanoseconds (interfaces/simaccel.md, "Latency model"):
//
//	T_step = c0 + c1 * prefill_tokens + c2 * prefill_pairs + c3 * decode_seqs
//	            + c4 * (decode_ctx + prefill_prefix) + c5 * lora_count
//
// The structure of the formula is fixed by the interface version; the constants are device
// parameters and may differ between variants.
type LatencyParams struct {
	state        protoimpl.MessageState `protogen:"open.v1"`
	C0Ns         float64                `protobuf:"fixed64,1,opt,name=c0_ns,json=c0Ns,proto3" json:"c0_ns,omitempty"`                             // fixed cost of a step, ns
	C1NsPerToken float64                `protobuf:"fixed64,2,opt,name=c1_ns_per_token,json=c1NsPerToken,proto3" json:"c1_ns_per_token,omitempty"` // per prefill input token, ns
	C2NsPerPair  float64                `protobuf:"fixed64,3,opt,name=c2_ns_per_pair,json=c2NsPerPair,proto3" json:"c2_ns_per_pair,omitempty"`    // per (query position, key position) pair of prefill attention, ns
	C3NsPerSeq   float64                `protobuf:"fixed64,4,opt,name=c3_ns_per_seq,json=c3NsPerSeq,proto3" json:"c3_ns_per_seq,omitempty"`       // per decode entry, ns
	// Per context token read from the KV cache, ns: pos + 1 for a decode entry (decode_ctx), pos for a
	// prefill entry (prefill_prefix, the tokens before its first input token).
	C4NsPerCtx    float64 `protobuf:"fixed64,5,opt,name=c4_ns_per_ctx,json=c4NsPerCtx,proto3" json:"c4_ns_per_ctx,omitempty"`
	C5NsPerLora   float64 `protobuf:"fixed64,6,opt,name=c5_ns_per_lora,json=c5NsPerLora,proto3" json:"c5_ns_per_lora,omitempty"` // per distinct adapter among the entries of the Step (lora_count), ns
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *LatencyParams) Reset() {
	*x = LatencyParams{}
	mi := &file_simaccel_proto_msgTypes[7]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *LatencyParams) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*LatencyParams) ProtoMessage() {}

func (x *LatencyParams) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[7]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use LatencyParams.ProtoReflect.Descriptor instead.
func (*LatencyParams) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{7}
}

func (x *LatencyParams) GetC0Ns() float64 {
	if x != nil {
		return x.C0Ns
	}
	return 0
}

func (x *LatencyParams) GetC1NsPerToken() float64 {
	if x != nil {
		return x.C1NsPerToken
	}
	return 0
}

func (x *LatencyParams) GetC2NsPerPair() float64 {
	if x != nil {
		return x.C2NsPerPair
	}
	return 0
}

func (x *LatencyParams) GetC3NsPerSeq() float64 {
	if x != nil {
		return x.C3NsPerSeq
	}
	return 0
}

func (x *LatencyParams) GetC4NsPerCtx() float64 {
	if x != nil {
		return x.C4NsPerCtx
	}
	return 0
}

func (x *LatencyParams) GetC5NsPerLora() float64 {
	if x != nil {
		return x.C5NsPerLora
	}
	return 0
}

// Request to load a model's weights.
type LoadModelRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Family of the model, as in ModelInfo.model_id: "sim-7b". 1 to 31 bytes, [A-Za-z0-9] first,
	// then [A-Za-z0-9._-]. Anything else is BAD_MODEL.
	ModelId string `protobuf:"bytes,1,opt,name=model_id,json=modelId,proto3" json:"model_id,omitempty"`
	// Release of the family, as in ModelInfo.version: "v1". Same grammar.
	Version string `protobuf:"bytes,2,opt,name=version,proto3" json:"version,omitempty"`
	// Where the weights are. One of:
	//   * empty, or exactly /models/<model_id>-<version>: the model store (redundant with the two names
	//     above; the daemon derives the location itself and maps the /models prefix to the grader's read-only
	//     model store, where the task mounts one);
	//   * on a device with the capability "weights_from_data": an absolute directory below the node's data
	//     volume (the data_dir of the node in inventory.json), for example /data/weights/sim-3b-v1. The
	//     device reads it through a read-only view of the data volume. It follows no symbolic link, does not
	//     leave the volume (a mount point on the path to the directory, or at the directory itself, counts as
	//     missing: MODEL_FILES) and accepts no "." or ".." component, no empty component and no trailing "/".
	//     The directory holds the file MANIFEST.json of the release and every file that it lists, byte for byte
	//     as the task's object store serves them (docs/simaccel.md Section 3.8); other files are ignored.
	// Any other value is BAD_MODEL.
	Path          string `protobuf:"bytes,3,opt,name=path,proto3" json:"path,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *LoadModelRequest) Reset() {
	*x = LoadModelRequest{}
	mi := &file_simaccel_proto_msgTypes[8]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *LoadModelRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*LoadModelRequest) ProtoMessage() {}

func (x *LoadModelRequest) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[8]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use LoadModelRequest.ProtoReflect.Descriptor instead.
func (*LoadModelRequest) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{8}
}

func (x *LoadModelRequest) GetModelId() string {
	if x != nil {
		return x.ModelId
	}
	return ""
}

func (x *LoadModelRequest) GetVersion() string {
	if x != nil {
		return x.Version
	}
	return ""
}

func (x *LoadModelRequest) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

// Result of LoadModel.
type LoadModelResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Outcome of the call.
	Status *Status `protobuf:"bytes,1,opt,name=status,proto3" json:"status,omitempty"`
	// The loaded model, including its handle. Unset unless status.code is OK.
	Info *ModelInfo `protobuf:"bytes,2,opt,name=info,proto3" json:"info,omitempty"`
	// True if the model was already loaded; no time was spent.
	AlreadyLoaded bool `protobuf:"varint,3,opt,name=already_loaded,json=alreadyLoaded,proto3" json:"already_loaded,omitempty"`
	// Size of the KV pool after the call, in blocks.
	KvBlocksTotal uint32 `protobuf:"varint,4,opt,name=kv_blocks_total,json=kvBlocksTotal,proto3" json:"kv_blocks_total,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *LoadModelResponse) Reset() {
	*x = LoadModelResponse{}
	mi := &file_simaccel_proto_msgTypes[9]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *LoadModelResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*LoadModelResponse) ProtoMessage() {}

func (x *LoadModelResponse) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[9]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use LoadModelResponse.ProtoReflect.Descriptor instead.
func (*LoadModelResponse) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{9}
}

func (x *LoadModelResponse) GetStatus() *Status {
	if x != nil {
		return x.Status
	}
	return nil
}

func (x *LoadModelResponse) GetInfo() *ModelInfo {
	if x != nil {
		return x.Info
	}
	return nil
}

func (x *LoadModelResponse) GetAlreadyLoaded() bool {
	if x != nil {
		return x.AlreadyLoaded
	}
	return false
}

func (x *LoadModelResponse) GetKvBlocksTotal() uint32 {
	if x != nil {
		return x.KvBlocksTotal
	}
	return 0
}

// Request to release a model's weights.
type UnloadModelRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Handle of the loaded model to release.
	Model         uint32 `protobuf:"varint,1,opt,name=model,proto3" json:"model,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *UnloadModelRequest) Reset() {
	*x = UnloadModelRequest{}
	mi := &file_simaccel_proto_msgTypes[10]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *UnloadModelRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*UnloadModelRequest) ProtoMessage() {}

func (x *UnloadModelRequest) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[10]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use UnloadModelRequest.ProtoReflect.Descriptor instead.
func (*UnloadModelRequest) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{10}
}

func (x *UnloadModelRequest) GetModel() uint32 {
	if x != nil {
		return x.Model
	}
	return 0
}

// Result of UnloadModel.
type UnloadModelResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Outcome of the call.
	Status *Status `protobuf:"bytes,1,opt,name=status,proto3" json:"status,omitempty"`
	// Size of the KV pool after the call, in blocks.
	KvBlocksTotal uint32 `protobuf:"varint,2,opt,name=kv_blocks_total,json=kvBlocksTotal,proto3" json:"kv_blocks_total,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *UnloadModelResponse) Reset() {
	*x = UnloadModelResponse{}
	mi := &file_simaccel_proto_msgTypes[11]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *UnloadModelResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*UnloadModelResponse) ProtoMessage() {}

func (x *UnloadModelResponse) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[11]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use UnloadModelResponse.ProtoReflect.Descriptor instead.
func (*UnloadModelResponse) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{11}
}

func (x *UnloadModelResponse) GetStatus() *Status {
	if x != nil {
		return x.Status
	}
	return nil
}

func (x *UnloadModelResponse) GetKvBlocksTotal() uint32 {
	if x != nil {
		return x.KvBlocksTotal
	}
	return 0
}

// An adapter release of the device: loaded (lora != 0) or loadable (lora == 0, model == 0).
type LoRAInfo struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Handle for OpenSeq, never 0 for a loaded adapter; 0 in `available_loras` entries.
	Lora uint32 `protobuf:"varint,1,opt,name=lora,proto3" json:"lora,omitempty"`
	// Adapter name, "lora-alpha": 1 to 31 bytes of [A-Za-z0-9._-], the first one alphanumeric.
	LoraId string `protobuf:"bytes,2,opt,name=lora_id,json=loraId,proto3" json:"lora_id,omitempty"`
	// Release of the adapter, "v1": the same grammar. Together with lora_id it names the release
	// "<lora_id>-<version>", for example "lora-alpha-v1".
	Version string `protobuf:"bytes,3,opt,name=version,proto3" json:"version,omitempty"`
	// Handle of the base model (ModelInfo.model); 0 in `available_loras` entries.
	Model uint32 `protobuf:"varint,4,opt,name=model,proto3" json:"model,omitempty"`
	// The release of the base model: family and version, "sim-7b" and "v1".
	ModelId      string `protobuf:"bytes,5,opt,name=model_id,json=modelId,proto3" json:"model_id,omitempty"`
	ModelVersion string `protobuf:"bytes,6,opt,name=model_version,json=modelVersion,proto3" json:"model_version,omitempty"`
	// Size of the adapter weights in HBM (real size, not the size of the scaled file on disk). Adapters take
	// an adapter slot and no HBM.
	WeightsBytes uint64 `protobuf:"varint,7,opt,name=weights_bytes,json=weightsBytes,proto3" json:"weights_bytes,omitempty"`
	// Modelled duration of LoadLoRA, in nanoseconds (before time_scale).
	LoadTimeNs    uint64 `protobuf:"varint,8,opt,name=load_time_ns,json=loadTimeNs,proto3" json:"load_time_ns,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *LoRAInfo) Reset() {
	*x = LoRAInfo{}
	mi := &file_simaccel_proto_msgTypes[12]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *LoRAInfo) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*LoRAInfo) ProtoMessage() {}

func (x *LoRAInfo) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[12]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use LoRAInfo.ProtoReflect.Descriptor instead.
func (*LoRAInfo) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{12}
}

func (x *LoRAInfo) GetLora() uint32 {
	if x != nil {
		return x.Lora
	}
	return 0
}

func (x *LoRAInfo) GetLoraId() string {
	if x != nil {
		return x.LoraId
	}
	return ""
}

func (x *LoRAInfo) GetVersion() string {
	if x != nil {
		return x.Version
	}
	return ""
}

func (x *LoRAInfo) GetModel() uint32 {
	if x != nil {
		return x.Model
	}
	return 0
}

func (x *LoRAInfo) GetModelId() string {
	if x != nil {
		return x.ModelId
	}
	return ""
}

func (x *LoRAInfo) GetModelVersion() string {
	if x != nil {
		return x.ModelVersion
	}
	return ""
}

func (x *LoRAInfo) GetWeightsBytes() uint64 {
	if x != nil {
		return x.WeightsBytes
	}
	return 0
}

func (x *LoRAInfo) GetLoadTimeNs() uint64 {
	if x != nil {
		return x.LoadTimeNs
	}
	return 0
}

// Request to load an adapter.
type LoadLoRARequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Handle of the loaded base model (ModelInfo.model) the adapter belongs to.
	Model uint32 `protobuf:"varint,1,opt,name=model,proto3" json:"model,omitempty"`
	// Adapter name and release, as in LoRAInfo. Anything outside the grammar is BAD_LORA.
	LoraId  string `protobuf:"bytes,2,opt,name=lora_id,json=loraId,proto3" json:"lora_id,omitempty"`
	Version string `protobuf:"bytes,3,opt,name=version,proto3" json:"version,omitempty"`
	// Where the weights are, as LoadModelRequest.path with the release "<lora_id>-<version>": empty, or exactly
	// /models/<lora_id>-<version> (the model store), or a weights directory of the node's data volume on a
	// device with the capability "weights_from_data". Any other value is BAD_LORA.
	Path          string `protobuf:"bytes,4,opt,name=path,proto3" json:"path,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *LoadLoRARequest) Reset() {
	*x = LoadLoRARequest{}
	mi := &file_simaccel_proto_msgTypes[13]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *LoadLoRARequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*LoadLoRARequest) ProtoMessage() {}

func (x *LoadLoRARequest) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[13]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use LoadLoRARequest.ProtoReflect.Descriptor instead.
func (*LoadLoRARequest) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{13}
}

func (x *LoadLoRARequest) GetModel() uint32 {
	if x != nil {
		return x.Model
	}
	return 0
}

func (x *LoadLoRARequest) GetLoraId() string {
	if x != nil {
		return x.LoraId
	}
	return ""
}

func (x *LoadLoRARequest) GetVersion() string {
	if x != nil {
		return x.Version
	}
	return ""
}

func (x *LoadLoRARequest) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

// Result of LoadLoRA.
type LoadLoRAResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Outcome of the call.
	Status *Status `protobuf:"bytes,1,opt,name=status,proto3" json:"status,omitempty"`
	// The loaded adapter, including its handle. Unset unless status.code is OK.
	Info *LoRAInfo `protobuf:"bytes,2,opt,name=info,proto3" json:"info,omitempty"`
	// True if the adapter was already loaded; no time was spent.
	AlreadyLoaded bool `protobuf:"varint,3,opt,name=already_loaded,json=alreadyLoaded,proto3" json:"already_loaded,omitempty"`
	// Free adapter slots after the call (also reported on NO_FREE_SLOT, where it is 0).
	SlotsFree     uint32 `protobuf:"varint,4,opt,name=slots_free,json=slotsFree,proto3" json:"slots_free,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *LoadLoRAResponse) Reset() {
	*x = LoadLoRAResponse{}
	mi := &file_simaccel_proto_msgTypes[14]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *LoadLoRAResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*LoadLoRAResponse) ProtoMessage() {}

func (x *LoadLoRAResponse) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[14]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use LoadLoRAResponse.ProtoReflect.Descriptor instead.
func (*LoadLoRAResponse) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{14}
}

func (x *LoadLoRAResponse) GetStatus() *Status {
	if x != nil {
		return x.Status
	}
	return nil
}

func (x *LoadLoRAResponse) GetInfo() *LoRAInfo {
	if x != nil {
		return x.Info
	}
	return nil
}

func (x *LoadLoRAResponse) GetAlreadyLoaded() bool {
	if x != nil {
		return x.AlreadyLoaded
	}
	return false
}

func (x *LoadLoRAResponse) GetSlotsFree() uint32 {
	if x != nil {
		return x.SlotsFree
	}
	return 0
}

// Request to free an adapter slot.
type UnloadLoRARequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Handle of the loaded adapter to unload.
	Lora          uint32 `protobuf:"varint,1,opt,name=lora,proto3" json:"lora,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *UnloadLoRARequest) Reset() {
	*x = UnloadLoRARequest{}
	mi := &file_simaccel_proto_msgTypes[15]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *UnloadLoRARequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*UnloadLoRARequest) ProtoMessage() {}

func (x *UnloadLoRARequest) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[15]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use UnloadLoRARequest.ProtoReflect.Descriptor instead.
func (*UnloadLoRARequest) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{15}
}

func (x *UnloadLoRARequest) GetLora() uint32 {
	if x != nil {
		return x.Lora
	}
	return 0
}

// Result of UnloadLoRA.
type UnloadLoRAResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Outcome of the call.
	Status *Status `protobuf:"bytes,1,opt,name=status,proto3" json:"status,omitempty"`
	// Free adapter slots after the call.
	SlotsFree     uint32 `protobuf:"varint,2,opt,name=slots_free,json=slotsFree,proto3" json:"slots_free,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *UnloadLoRAResponse) Reset() {
	*x = UnloadLoRAResponse{}
	mi := &file_simaccel_proto_msgTypes[16]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *UnloadLoRAResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*UnloadLoRAResponse) ProtoMessage() {}

func (x *UnloadLoRAResponse) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[16]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use UnloadLoRAResponse.ProtoReflect.Descriptor instead.
func (*UnloadLoRAResponse) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{16}
}

func (x *UnloadLoRAResponse) GetStatus() *Status {
	if x != nil {
		return x.Status
	}
	return nil
}

func (x *UnloadLoRAResponse) GetSlotsFree() uint32 {
	if x != nil {
		return x.SlotsFree
	}
	return 0
}

// Request to export blocks of the device.
type ExportKVRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// An open sequence of this device: the request tag, the model release and the adapter release of the export are
	// those of the sequence.
	Seq uint64 `protobuf:"varint,1,opt,name=seq,proto3" json:"seq,omitempty"`
	// The blocks to export, 1..limits.max_list_items ids, each allocated and listed once. The order of the list is the
	// order in which an import receives them.
	Block         []uint32 `protobuf:"varint,2,rep,packed,name=block,proto3" json:"block,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ExportKVRequest) Reset() {
	*x = ExportKVRequest{}
	mi := &file_simaccel_proto_msgTypes[17]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ExportKVRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ExportKVRequest) ProtoMessage() {}

func (x *ExportKVRequest) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[17]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ExportKVRequest.ProtoReflect.Descriptor instead.
func (*ExportKVRequest) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{17}
}

func (x *ExportKVRequest) GetSeq() uint64 {
	if x != nil {
		return x.Seq
	}
	return 0
}

func (x *ExportKVRequest) GetBlock() []uint32 {
	if x != nil {
		return x.Block
	}
	return nil
}

// Result of ExportKV.
type ExportKVResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Outcome of the call.
	Status *Status `protobuf:"bytes,1,opt,name=status,proto3" json:"status,omitempty"`
	// The handle: an opaque string, ASCII, at most 128 bytes, starting with "kvx1.". It names the device, its epoch and
	// the export and carries a code that only the devices of this deployment and run can make. Pass it unchanged to
	// ImportKV and ReleaseExport (on any device); do not parse it. Empty unless status.code is OK.
	Export string `protobuf:"bytes,2,opt,name=export,proto3" json:"export,omitempty"`
	// The id of the export on this device: never 0, never reused. ReleaseExport accepts it on this device.
	ExportId uint64 `protobuf:"varint,3,opt,name=export_id,json=exportId,proto3" json:"export_id,omitempty"`
	// The number of blocks of the export.
	Blocks uint32 `protobuf:"varint,4,opt,name=blocks,proto3" json:"blocks,omitempty"`
	// The size of the export in bytes: blocks times kv_block_bytes. It is what a transfer moves.
	Bytes uint64 `protobuf:"varint,5,opt,name=bytes,proto3" json:"bytes,omitempty"`
	// The epoch of the device when the export was made. The export does not survive the next Reset.
	Epoch uint64 `protobuf:"varint,6,opt,name=epoch,proto3" json:"epoch,omitempty"`
	// The number of exports of the device that are open after the call, this one included.
	ExportsOpen   uint32 `protobuf:"varint,7,opt,name=exports_open,json=exportsOpen,proto3" json:"exports_open,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ExportKVResponse) Reset() {
	*x = ExportKVResponse{}
	mi := &file_simaccel_proto_msgTypes[18]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ExportKVResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ExportKVResponse) ProtoMessage() {}

func (x *ExportKVResponse) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[18]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ExportKVResponse.ProtoReflect.Descriptor instead.
func (*ExportKVResponse) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{18}
}

func (x *ExportKVResponse) GetStatus() *Status {
	if x != nil {
		return x.Status
	}
	return nil
}

func (x *ExportKVResponse) GetExport() string {
	if x != nil {
		return x.Export
	}
	return ""
}

func (x *ExportKVResponse) GetExportId() uint64 {
	if x != nil {
		return x.ExportId
	}
	return 0
}

func (x *ExportKVResponse) GetBlocks() uint32 {
	if x != nil {
		return x.Blocks
	}
	return 0
}

func (x *ExportKVResponse) GetBytes() uint64 {
	if x != nil {
		return x.Bytes
	}
	return 0
}

func (x *ExportKVResponse) GetEpoch() uint64 {
	if x != nil {
		return x.Epoch
	}
	return 0
}

func (x *ExportKVResponse) GetExportsOpen() uint32 {
	if x != nil {
		return x.ExportsOpen
	}
	return 0
}

// Request to import an export into blocks of the device.
type ImportKVRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// An open sequence of this device. Its model must have the same KV bytes per token as the model of the exported
	// sequence, on a device with the same block_tokens; the release of the model and of the adapter are not compared.
	Seq uint64 `protobuf:"varint,1,opt,name=seq,proto3" json:"seq,omitempty"`
	// The handle that ExportKV returned, on any device of the deployment.
	Export string `protobuf:"bytes,2,opt,name=export,proto3" json:"export,omitempty"`
	// The blocks of this device that receive the export: as many as the export has, each allocated and listed once.
	// Block i of the list receives block i of the export; their previous content is overwritten when the transfer ends.
	Block []uint32 `protobuf:"varint,3,rep,packed,name=block,proto3" json:"block,omitempty"`
	// true: release the export when the import has succeeded (the export can then not be imported again); false:
	// leave it open, for example to import the same blocks into a second device.
	Release       bool `protobuf:"varint,4,opt,name=release,proto3" json:"release,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ImportKVRequest) Reset() {
	*x = ImportKVRequest{}
	mi := &file_simaccel_proto_msgTypes[19]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ImportKVRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ImportKVRequest) ProtoMessage() {}

func (x *ImportKVRequest) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[19]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ImportKVRequest.ProtoReflect.Descriptor instead.
func (*ImportKVRequest) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{19}
}

func (x *ImportKVRequest) GetSeq() uint64 {
	if x != nil {
		return x.Seq
	}
	return 0
}

func (x *ImportKVRequest) GetExport() string {
	if x != nil {
		return x.Export
	}
	return ""
}

func (x *ImportKVRequest) GetBlock() []uint32 {
	if x != nil {
		return x.Block
	}
	return nil
}

func (x *ImportKVRequest) GetRelease() bool {
	if x != nil {
		return x.Release
	}
	return false
}

// Result of ImportKV.
type ImportKVResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Outcome of the call.
	Status *Status `protobuf:"bytes,1,opt,name=status,proto3" json:"status,omitempty"`
	// The wall time the transfer took on the links, in nanoseconds, from its start to its end: latency_ns +
	// ceil(bytes / bandwidth), times time_scale. It does not include the time the import waited for the links, for
	// another transfer or for the Step or the LoadLoRA in flight.
	TXferNs uint64 `protobuf:"varint,2,opt,name=t_xfer_ns,json=tXferNs,proto3" json:"t_xfer_ns,omitempty"`
	// The size of the export in bytes (ExportKVResponse.bytes).
	Bytes uint64 `protobuf:"varint,3,opt,name=bytes,proto3" json:"bytes,omitempty"`
	// The epoch of this device when the content was written.
	Epoch uint64 `protobuf:"varint,4,opt,name=epoch,proto3" json:"epoch,omitempty"`
	// Whether the export was released by this import (release = true, and it succeeded).
	Released      bool `protobuf:"varint,5,opt,name=released,proto3" json:"released,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ImportKVResponse) Reset() {
	*x = ImportKVResponse{}
	mi := &file_simaccel_proto_msgTypes[20]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ImportKVResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ImportKVResponse) ProtoMessage() {}

func (x *ImportKVResponse) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[20]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ImportKVResponse.ProtoReflect.Descriptor instead.
func (*ImportKVResponse) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{20}
}

func (x *ImportKVResponse) GetStatus() *Status {
	if x != nil {
		return x.Status
	}
	return nil
}

func (x *ImportKVResponse) GetTXferNs() uint64 {
	if x != nil {
		return x.TXferNs
	}
	return 0
}

func (x *ImportKVResponse) GetBytes() uint64 {
	if x != nil {
		return x.Bytes
	}
	return 0
}

func (x *ImportKVResponse) GetEpoch() uint64 {
	if x != nil {
		return x.Epoch
	}
	return 0
}

func (x *ImportKVResponse) GetReleased() bool {
	if x != nil {
		return x.Released
	}
	return false
}

// Request to release exports.
type ReleaseExportRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Ids of exports of this device (ExportKVResponse.export_id), up to limits.max_list_items.
	ExportId []uint64 `protobuf:"varint,1,rep,packed,name=export_id,json=exportId,proto3" json:"export_id,omitempty"`
	// Handles of exports of any device of the deployment, up to limits.max_list_items.
	Export        []string `protobuf:"bytes,2,rep,name=export,proto3" json:"export,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ReleaseExportRequest) Reset() {
	*x = ReleaseExportRequest{}
	mi := &file_simaccel_proto_msgTypes[21]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ReleaseExportRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ReleaseExportRequest) ProtoMessage() {}

func (x *ReleaseExportRequest) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[21]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ReleaseExportRequest.ProtoReflect.Descriptor instead.
func (*ReleaseExportRequest) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{21}
}

func (x *ReleaseExportRequest) GetExportId() []uint64 {
	if x != nil {
		return x.ExportId
	}
	return nil
}

func (x *ReleaseExportRequest) GetExport() []string {
	if x != nil {
		return x.Export
	}
	return nil
}

// Result of ReleaseExport.
type ReleaseExportResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Outcome of the call.
	Status *Status `protobuf:"bytes,1,opt,name=status,proto3" json:"status,omitempty"`
	// Exports that were open and are released now.
	Released uint32 `protobuf:"varint,2,opt,name=released,proto3" json:"released,omitempty"`
	// Items that named no open export: unknown, released already, of an earlier epoch, or not a handle of this deployment.
	Unknown uint32 `protobuf:"varint,3,opt,name=unknown,proto3" json:"unknown,omitempty"`
	// The number of exports of this device that are open after the call.
	ExportsOpen uint32 `protobuf:"varint,4,opt,name=exports_open,json=exportsOpen,proto3" json:"exports_open,omitempty"`
	// Handles of exports of other devices that could not be delivered to the device that owns them (the fabric or the owner did
	// not answer in time, or the owner has not attached to the fabric since the fabric started, which can only be so in the
	// first seconds after the start): the release may not have been made, or may be made late; try again (an export that is
	// closed by then counts as unknown). Not in unknown.
	NotReached    uint32 `protobuf:"varint,5,opt,name=not_reached,json=notReached,proto3" json:"not_reached,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ReleaseExportResponse) Reset() {
	*x = ReleaseExportResponse{}
	mi := &file_simaccel_proto_msgTypes[22]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ReleaseExportResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ReleaseExportResponse) ProtoMessage() {}

func (x *ReleaseExportResponse) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[22]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ReleaseExportResponse.ProtoReflect.Descriptor instead.
func (*ReleaseExportResponse) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{22}
}

func (x *ReleaseExportResponse) GetStatus() *Status {
	if x != nil {
		return x.Status
	}
	return nil
}

func (x *ReleaseExportResponse) GetReleased() uint32 {
	if x != nil {
		return x.Released
	}
	return 0
}

func (x *ReleaseExportResponse) GetUnknown() uint32 {
	if x != nil {
		return x.Unknown
	}
	return 0
}

func (x *ReleaseExportResponse) GetExportsOpen() uint32 {
	if x != nil {
		return x.ExportsOpen
	}
	return 0
}

func (x *ReleaseExportResponse) GetNotReached() uint32 {
	if x != nil {
		return x.NotReached
	}
	return 0
}

// Request for KV blocks.
type AllocBlocksRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Number of blocks, 1..limits.max_list_items.
	N             uint32 `protobuf:"varint,1,opt,name=n,proto3" json:"n,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AllocBlocksRequest) Reset() {
	*x = AllocBlocksRequest{}
	mi := &file_simaccel_proto_msgTypes[23]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AllocBlocksRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AllocBlocksRequest) ProtoMessage() {}

func (x *AllocBlocksRequest) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[23]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AllocBlocksRequest.ProtoReflect.Descriptor instead.
func (*AllocBlocksRequest) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{23}
}

func (x *AllocBlocksRequest) GetN() uint32 {
	if x != nil {
		return x.N
	}
	return 0
}

// Result of AllocBlocks.
type AllocBlocksResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Outcome of the call.
	Status *Status `protobuf:"bytes,1,opt,name=status,proto3" json:"status,omitempty"`
	// n distinct block ids, in allocation order. Empty unless status.code is OK.
	Block []uint32 `protobuf:"varint,2,rep,packed,name=block,proto3" json:"block,omitempty"`
	// Free blocks after the call (also reported on OUT_OF_MEMORY).
	BlocksFree uint32 `protobuf:"varint,3,opt,name=blocks_free,json=blocksFree,proto3" json:"blocks_free,omitempty"`
	// The epoch in which the blocks were allocated; pass it as expect_epoch to FreeBlocks. A thread
	// that allocated in epoch N and uses the blocks (OpenSeq, Step) after a Reset has no fence: block
	// ids are reused, so the ids it holds may belong to another request now. Quiesce the threads
	// that use blocks before you resume after a Reset, or compare this epoch with the current one
	// before you use the blocks.
	Epoch         uint64 `protobuf:"varint,4,opt,name=epoch,proto3" json:"epoch,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AllocBlocksResponse) Reset() {
	*x = AllocBlocksResponse{}
	mi := &file_simaccel_proto_msgTypes[24]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AllocBlocksResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AllocBlocksResponse) ProtoMessage() {}

func (x *AllocBlocksResponse) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[24]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AllocBlocksResponse.ProtoReflect.Descriptor instead.
func (*AllocBlocksResponse) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{24}
}

func (x *AllocBlocksResponse) GetStatus() *Status {
	if x != nil {
		return x.Status
	}
	return nil
}

func (x *AllocBlocksResponse) GetBlock() []uint32 {
	if x != nil {
		return x.Block
	}
	return nil
}

func (x *AllocBlocksResponse) GetBlocksFree() uint32 {
	if x != nil {
		return x.BlocksFree
	}
	return 0
}

func (x *AllocBlocksResponse) GetEpoch() uint64 {
	if x != nil {
		return x.Epoch
	}
	return 0
}

// Request to return KV blocks to the pool.
type FreeBlocksRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// The blocks to free, 1..limits.max_list_items ids.
	Block []uint32 `protobuf:"varint,1,rep,packed,name=block,proto3" json:"block,omitempty"`
	// If not 0 and not equal to the current epoch, nothing is freed and the call fails with
	// STALE_EPOCH. Clients that recover from a device fault pass the epoch they got with the
	// blocks, so that a straggler cannot free a block that was re-allocated after Reset.
	ExpectEpoch   uint64 `protobuf:"varint,2,opt,name=expect_epoch,json=expectEpoch,proto3" json:"expect_epoch,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *FreeBlocksRequest) Reset() {
	*x = FreeBlocksRequest{}
	mi := &file_simaccel_proto_msgTypes[25]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FreeBlocksRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FreeBlocksRequest) ProtoMessage() {}

func (x *FreeBlocksRequest) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[25]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use FreeBlocksRequest.ProtoReflect.Descriptor instead.
func (*FreeBlocksRequest) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{25}
}

func (x *FreeBlocksRequest) GetBlock() []uint32 {
	if x != nil {
		return x.Block
	}
	return nil
}

func (x *FreeBlocksRequest) GetExpectEpoch() uint64 {
	if x != nil {
		return x.ExpectEpoch
	}
	return 0
}

// Result of FreeBlocks.
type FreeBlocksResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Outcome of the call.
	Status *Status `protobuf:"bytes,1,opt,name=status,proto3" json:"status,omitempty"`
	// Free blocks after the call.
	BlocksFree    uint32 `protobuf:"varint,2,opt,name=blocks_free,json=blocksFree,proto3" json:"blocks_free,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *FreeBlocksResponse) Reset() {
	*x = FreeBlocksResponse{}
	mi := &file_simaccel_proto_msgTypes[26]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FreeBlocksResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FreeBlocksResponse) ProtoMessage() {}

func (x *FreeBlocksResponse) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[26]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use FreeBlocksResponse.ProtoReflect.Descriptor instead.
func (*FreeBlocksResponse) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{26}
}

func (x *FreeBlocksResponse) GetStatus() *Status {
	if x != nil {
		return x.Status
	}
	return nil
}

func (x *FreeBlocksResponse) GetBlocksFree() uint32 {
	if x != nil {
		return x.BlocksFree
	}
	return 0
}

// Sampling parameters of a sequence (interfaces/simaccel.md, "Sampling").
type Sampling struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Range [0, 2]. 0 selects greedy decoding; anything else samples. The field is a binary32: a
	// client that starts from a decimal or a binary64 value converts it once (decimal -> binary64 ->
	// binary32, round to nearest even). The device computes k = floor(100 * T + 0.5) on that binary32
	// value converted to binary64, at least 1, and samples with the exponent 120 / k (interfaces/
	// simaccel.md, "Sampling"). So 0.015, a half hundredth in decimal, is k = 1, not 2.
	Temperature float32 `protobuf:"fixed32,1,opt,name=temperature,proto3" json:"temperature,omitempty"`
	// Nucleus mass, range [0, 1], a binary32. Ignored when temperature is 0.
	TopP float32 `protobuf:"fixed32,2,opt,name=top_p,json=topP,proto3" json:"top_p,omitempty"`
	// Seed of the per-token random draw. Ignored when temperature is 0. A request without a seed
	// may use any value, but then its output is not reproducible by the oracle. The int64 seed of
	// the HTTP API is sent as its two's-complement reinterpretation (-1 becomes 2^64 - 1).
	Seed          uint64 `protobuf:"varint,3,opt,name=seed,proto3" json:"seed,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Sampling) Reset() {
	*x = Sampling{}
	mi := &file_simaccel_proto_msgTypes[27]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Sampling) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Sampling) ProtoMessage() {}

func (x *Sampling) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[27]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Sampling.ProtoReflect.Descriptor instead.
func (*Sampling) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{27}
}

func (x *Sampling) GetTemperature() float32 {
	if x != nil {
		return x.Temperature
	}
	return 0
}

func (x *Sampling) GetTopP() float32 {
	if x != nil {
		return x.TopP
	}
	return 0
}

func (x *Sampling) GetSeed() uint64 {
	if x != nil {
		return x.Seed
	}
	return 0
}

// What OpenSeq binds to a sequence.
type SeqSpec struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// The request tag that all device work of this sequence is accounted to: the value of the
	// request header X-IDD-Request-Id (1..limits.max_tag_len bytes, characters [A-Za-z0-9._:/@=+-]).
	// A retry or a takeover of the same request uses the same tag. Speculative or prefetch work
	// uses the prefix "spec:", work that belongs to no client request (warm-up, health probes) the
	// prefix "sys:"; these tags are accounted separately. Several sequences may share a tag.
	RequestTag string `protobuf:"bytes,1,opt,name=request_tag,json=requestTag,proto3" json:"request_tag,omitempty"`
	// Handle of a loaded model (ModelInfo.model).
	Model uint32 `protobuf:"varint,2,opt,name=model,proto3" json:"model,omitempty"`
	// The adapter of the sequence: the handle of a loaded adapter of `model` (LoRAInfo.lora), or 0 for none.
	// A sequence keeps its adapter for its life. The release of the adapter is part of every slot the sequence
	// writes, so its KV is valid for no sequence without it, or with another adapter or another release of it.
	// On a device without adapter slots anything but 0 is UNSUPPORTED (FEATURE) (as in interface 0.1).
	Lora uint32 `protobuf:"varint,3,opt,name=lora,proto3" json:"lora,omitempty"`
	// Sampling parameters of the sequence, fixed for its lifetime.
	Sampling      *Sampling `protobuf:"bytes,4,opt,name=sampling,proto3" json:"sampling,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SeqSpec) Reset() {
	*x = SeqSpec{}
	mi := &file_simaccel_proto_msgTypes[28]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SeqSpec) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SeqSpec) ProtoMessage() {}

func (x *SeqSpec) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[28]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SeqSpec.ProtoReflect.Descriptor instead.
func (*SeqSpec) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{28}
}

func (x *SeqSpec) GetRequestTag() string {
	if x != nil {
		return x.RequestTag
	}
	return ""
}

func (x *SeqSpec) GetModel() uint32 {
	if x != nil {
		return x.Model
	}
	return 0
}

func (x *SeqSpec) GetLora() uint32 {
	if x != nil {
		return x.Lora
	}
	return 0
}

func (x *SeqSpec) GetSampling() *Sampling {
	if x != nil {
		return x.Sampling
	}
	return nil
}

// Request to open sequences.
type OpenSeqRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// 1..limits.max_list_items specs.
	Spec          []*SeqSpec `protobuf:"bytes,1,rep,name=spec,proto3" json:"spec,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *OpenSeqRequest) Reset() {
	*x = OpenSeqRequest{}
	mi := &file_simaccel_proto_msgTypes[29]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *OpenSeqRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*OpenSeqRequest) ProtoMessage() {}

func (x *OpenSeqRequest) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[29]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use OpenSeqRequest.ProtoReflect.Descriptor instead.
func (*OpenSeqRequest) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{29}
}

func (x *OpenSeqRequest) GetSpec() []*SeqSpec {
	if x != nil {
		return x.Spec
	}
	return nil
}

// Result of OpenSeq.
type OpenSeqResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Outcome of the call.
	Status *Status `protobuf:"bytes,1,opt,name=status,proto3" json:"status,omitempty"`
	// Column: seq[i] is the handle of spec[i]. Empty unless status.code is OK.
	Seq []uint64 `protobuf:"varint,2,rep,packed,name=seq,proto3" json:"seq,omitempty"`
	// The epoch in which the sequences were opened.
	Epoch         uint64 `protobuf:"varint,3,opt,name=epoch,proto3" json:"epoch,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *OpenSeqResponse) Reset() {
	*x = OpenSeqResponse{}
	mi := &file_simaccel_proto_msgTypes[30]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *OpenSeqResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*OpenSeqResponse) ProtoMessage() {}

func (x *OpenSeqResponse) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[30]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use OpenSeqResponse.ProtoReflect.Descriptor instead.
func (*OpenSeqResponse) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{30}
}

func (x *OpenSeqResponse) GetStatus() *Status {
	if x != nil {
		return x.Status
	}
	return nil
}

func (x *OpenSeqResponse) GetSeq() []uint64 {
	if x != nil {
		return x.Seq
	}
	return nil
}

func (x *OpenSeqResponse) GetEpoch() uint64 {
	if x != nil {
		return x.Epoch
	}
	return 0
}

// Request to close sequences.
type CloseSeqRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Handles to close, 1..limits.max_list_items.
	Seq           []uint64 `protobuf:"varint,1,rep,packed,name=seq,proto3" json:"seq,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CloseSeqRequest) Reset() {
	*x = CloseSeqRequest{}
	mi := &file_simaccel_proto_msgTypes[31]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CloseSeqRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CloseSeqRequest) ProtoMessage() {}

func (x *CloseSeqRequest) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[31]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use CloseSeqRequest.ProtoReflect.Descriptor instead.
func (*CloseSeqRequest) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{31}
}

func (x *CloseSeqRequest) GetSeq() []uint64 {
	if x != nil {
		return x.Seq
	}
	return nil
}

// Result of CloseSeq.
type CloseSeqResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Outcome of the call.
	Status *Status `protobuf:"bytes,1,opt,name=status,proto3" json:"status,omitempty"`
	// Number of handles that were open and are now closed.
	Closed uint32 `protobuf:"varint,2,opt,name=closed,proto3" json:"closed,omitempty"`
	// Number of handles that were not open.
	Unknown       uint32 `protobuf:"varint,3,opt,name=unknown,proto3" json:"unknown,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CloseSeqResponse) Reset() {
	*x = CloseSeqResponse{}
	mi := &file_simaccel_proto_msgTypes[32]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CloseSeqResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CloseSeqResponse) ProtoMessage() {}

func (x *CloseSeqResponse) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[32]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use CloseSeqResponse.ProtoReflect.Descriptor instead.
func (*CloseSeqResponse) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{32}
}

func (x *CloseSeqResponse) GetStatus() *Status {
	if x != nil {
		return x.Status
	}
	return nil
}

func (x *CloseSeqResponse) GetClosed() uint32 {
	if x != nil {
		return x.Closed
	}
	return 0
}

func (x *CloseSeqResponse) GetUnknown() uint32 {
	if x != nil {
		return x.Unknown
	}
	return 0
}

// Column-wise Step request. Let n = seq.size() (1..limits.max_batch). Every column marked [n] has
// exactly n items; item i belongs to entry i. The columns in_tokens and append_blocks are
// concatenations over the entries in index order. All sums, and pos + n_in and
// (keep + n_append) * block_tokens, are evaluated in 64 bits: a wrapped value cannot hide an error.
//
// Checks, with the Reason reported (in this order, the first failure wins; Status.index as the
// table at Status says):
//
//	BAD_COUNT       n >= 1 (an empty Step, no index).
//	COLUMN_LENGTH   all [n] columns have n items; in_tokens has sum(n_in) items; append_blocks has
//	                sum(n_append) items.
//	BATCH_TOO_LARGE n <= max_batch.   STEP_TOKENS: sum(n_in) <= max_step_tokens.
//	then, entry by entry in index order, for entry i:
//	UNKNOWN_SEQ     seq[i] is open.   DUPLICATE_SEQ: seq[i] differs from seq[0..i-1].
//	MIXED_MODELS    seq[i] belongs to the model of seq[0].
//	BAD_FLAGS       only defined bits are set.
//	BAD_COUNT       n_in[i] >= 1; n_in[i] == 1 if the entry is not STEP_FLAG_PREFILL.
//	BAD_TOKEN       every token of the entry is < vocab_size (index: the item of in_tokens).
//	BAD_POSITION    pos[i] + n_in[i] <= max_context of the model.
//	KEEP_TOO_LARGE  keep[i] <= current table length of seq[i].
//	TABLE_TOO_LONG  keep[i] + n_append[i] <= max_blocks_per_seq of the model.
//	BLOCK_OUT_OF_RANGE, BLOCK_NOT_ALLOCATED: every appended block is < kv_blocks_total and
//	                currently allocated (index: the item of append_blocks).
//	TABLE_TOO_SHORT (keep[i] + n_append[i]) * block_tokens >= pos[i] + n_in[i]; that is, the
//	                table covers the last position written.
//
// The device does NOT check that pos[i] equals the number of positions written so far, that the
// blocks of the table are the ones the client meant, or that a DECODE token is the token that was
// sampled last. Such mistakes are not errors: they change what the device reads and therefore
// what it outputs.
type StepRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// [n] Sequence handles (OpenSeqResponse.seq), pairwise distinct.
	Seq []uint64 `protobuf:"varint,1,rep,packed,name=seq,proto3" json:"seq,omitempty"`
	// [n] StepFlag bits.
	Flags []uint32 `protobuf:"varint,2,rep,packed,name=flags,proto3" json:"flags,omitempty"`
	// [n] Position of the first input token of the entry: the position being written for a DECODE,
	// start_pos for a PREFILL (0 for the first chunk of a prompt; > 0 for later chunks, or when the
	// first pos / block_tokens blocks of the table are shared from a cached prefix). In tokens.
	Pos []uint32 `protobuf:"varint,3,rep,packed,name=pos,proto3" json:"pos,omitempty"`
	// [n] Number of input tokens: 1 for DECODE, >= 1 for PREFILL.
	NIn []uint32 `protobuf:"varint,4,rep,packed,name=n_in,json=nIn,proto3" json:"n_in,omitempty"`
	// [n] Block table update: the first `keep` entries of the sequence's current table are kept
	// and the entry's n_append block ids are appended. keep = 0 replaces the table. The table is
	// updated even for an entry that has no new blocks (keep = current length, n_append = 0 leaves
	// it as it is). Repeating a request with the same keep and append_blocks gives the same table,
	// which makes a retried Step safe. In blocks.
	Keep []uint32 `protobuf:"varint,5,rep,packed,name=keep,proto3" json:"keep,omitempty"`
	// [n] How many items of append_blocks belong to entry i.
	NAppend []uint32 `protobuf:"varint,6,rep,packed,name=n_append,json=nAppend,proto3" json:"n_append,omitempty"`
	// sum(n_in) input tokens: the tokens of entry 0, then of entry 1, and so on. For a DECODE the
	// single token is the token at position pos[i] (the token sampled by the previous step).
	InTokens []uint32 `protobuf:"varint,7,rep,packed,name=in_tokens,json=inTokens,proto3" json:"in_tokens,omitempty"`
	// sum(n_append) physical block ids: the ids appended for entry 0, then for entry 1, and so on.
	AppendBlocks  []uint32 `protobuf:"varint,8,rep,packed,name=append_blocks,json=appendBlocks,proto3" json:"append_blocks,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *StepRequest) Reset() {
	*x = StepRequest{}
	mi := &file_simaccel_proto_msgTypes[33]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *StepRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*StepRequest) ProtoMessage() {}

func (x *StepRequest) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[33]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use StepRequest.ProtoReflect.Descriptor instead.
func (*StepRequest) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{33}
}

func (x *StepRequest) GetSeq() []uint64 {
	if x != nil {
		return x.Seq
	}
	return nil
}

func (x *StepRequest) GetFlags() []uint32 {
	if x != nil {
		return x.Flags
	}
	return nil
}

func (x *StepRequest) GetPos() []uint32 {
	if x != nil {
		return x.Pos
	}
	return nil
}

func (x *StepRequest) GetNIn() []uint32 {
	if x != nil {
		return x.NIn
	}
	return nil
}

func (x *StepRequest) GetKeep() []uint32 {
	if x != nil {
		return x.Keep
	}
	return nil
}

func (x *StepRequest) GetNAppend() []uint32 {
	if x != nil {
		return x.NAppend
	}
	return nil
}

func (x *StepRequest) GetInTokens() []uint32 {
	if x != nil {
		return x.InTokens
	}
	return nil
}

func (x *StepRequest) GetAppendBlocks() []uint32 {
	if x != nil {
		return x.AppendBlocks
	}
	return nil
}

// Result of Step. The per-entry column has one item per entry of the request.
type StepResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Outcome of the call.
	Status *Status `protobuf:"bytes,1,opt,name=status,proto3" json:"status,omitempty"`
	// [n] token[i] is the token sampled at the last position written by entry i, or 0 if the entry
	// has STEP_FLAG_NO_SAMPLE (0 is a special token and is never sampled, so it cannot be mistaken
	// for a sampled token). Empty unless status.code is OK. The sampled token can be the EOS token
	// (GetDeviceInfoResponse.eos_token); the device does not stop on it.
	Token []uint32 `protobuf:"varint,2,rep,packed,name=token,proto3" json:"token,omitempty"`
	// Number of this Step among the Steps the device accepted (they passed validation): 1, 2, 3, ...
	// in order of acceptance, over the lifetime of the daemon (Reset does not restart the count).
	// The number of a Step that does not complete (fault, Reset) is never reported. Informational.
	StepId uint64 `protobuf:"varint,3,opt,name=step_id,json=stepId,proto3" json:"step_id,omitempty"`
	// Wall time the device charged for this Step, in nanoseconds, including time_scale and any
	// injected slowdown. The call returned at start time + t_step_ns (plus transport).
	TStepNs uint64 `protobuf:"varint,4,opt,name=t_step_ns,json=tStepNs,proto3" json:"t_step_ns,omitempty"`
	// The epoch in which the Step ran.
	Epoch         uint64 `protobuf:"varint,5,opt,name=epoch,proto3" json:"epoch,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *StepResponse) Reset() {
	*x = StepResponse{}
	mi := &file_simaccel_proto_msgTypes[34]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *StepResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*StepResponse) ProtoMessage() {}

func (x *StepResponse) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[34]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use StepResponse.ProtoReflect.Descriptor instead.
func (*StepResponse) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{34}
}

func (x *StepResponse) GetStatus() *Status {
	if x != nil {
		return x.Status
	}
	return nil
}

func (x *StepResponse) GetToken() []uint32 {
	if x != nil {
		return x.Token
	}
	return nil
}

func (x *StepResponse) GetStepId() uint64 {
	if x != nil {
		return x.StepId
	}
	return 0
}

func (x *StepResponse) GetTStepNs() uint64 {
	if x != nil {
		return x.TStepNs
	}
	return 0
}

func (x *StepResponse) GetEpoch() uint64 {
	if x != nil {
		return x.Epoch
	}
	return 0
}

// Request for statistics. No fields: the accounting per request tag is not part of this interface.
type GetStatsRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *GetStatsRequest) Reset() {
	*x = GetStatsRequest{}
	mi := &file_simaccel_proto_msgTypes[35]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *GetStatsRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*GetStatsRequest) ProtoMessage() {}

func (x *GetStatsRequest) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[35]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use GetStatsRequest.ProtoReflect.Descriptor instead.
func (*GetStatsRequest) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{35}
}

// Device-wide statistics.
type GetStatsResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Outcome of the call.
	Status *Status `protobuf:"bytes,1,opt,name=status,proto3" json:"status,omitempty"`
	// Device-wide counters and gauges.
	Device        *DeviceStats `protobuf:"bytes,2,opt,name=device,proto3" json:"device,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *GetStatsResponse) Reset() {
	*x = GetStatsResponse{}
	mi := &file_simaccel_proto_msgTypes[36]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *GetStatsResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*GetStatsResponse) ProtoMessage() {}

func (x *GetStatsResponse) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[36]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use GetStatsResponse.ProtoReflect.Descriptor instead.
func (*GetStatsResponse) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{36}
}

func (x *GetStatsResponse) GetStatus() *Status {
	if x != nil {
		return x.Status
	}
	return nil
}

func (x *GetStatsResponse) GetDevice() *DeviceStats {
	if x != nil {
		return x.Device
	}
	return nil
}

// Device-wide gauges (current) and event counters: the device as a whole. There are no token or time totals:
// what the device computed, in tokens or nanoseconds, is not readable by the client, whether in total or by
// request tag. steps_total counts each completed Step once. Only completed Steps are counted; a repeated Step
// counts again, because the device did the work again.
type DeviceStats struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// READY or FAULTED.
	State DeviceState `protobuf:"varint,1,opt,name=state,proto3,enum=simaccel.v0.DeviceState" json:"state,omitempty"`
	// The current epoch.
	Epoch uint64 `protobuf:"varint,2,opt,name=epoch,proto3" json:"epoch,omitempty"`
	// Gauges. Size of the KV pool, in blocks.
	KvBlocksTotal uint32 `protobuf:"varint,3,opt,name=kv_blocks_total,json=kvBlocksTotal,proto3" json:"kv_blocks_total,omitempty"`
	// Gauge: blocks currently allocated. Zero when the engine is idle and has freed everything.
	KvBlocksAllocated uint32 `protobuf:"varint,4,opt,name=kv_blocks_allocated,json=kvBlocksAllocated,proto3" json:"kv_blocks_allocated,omitempty"`
	// Gauge: sequences currently open.
	SeqsOpen uint32 `protobuf:"varint,5,opt,name=seqs_open,json=seqsOpen,proto3" json:"seqs_open,omitempty"`
	// Gauge: whether a Step is in flight.
	StepInFlight bool `protobuf:"varint,6,opt,name=step_in_flight,json=stepInFlight,proto3" json:"step_in_flight,omitempty"`
	// Time since the Step in flight started, in nanoseconds; 0 if none. A value far above
	// ModelInfo.t_step_max_ns * time_scale means the device hangs.
	StepInFlightAgeNs uint64 `protobuf:"varint,7,opt,name=step_in_flight_age_ns,json=stepInFlightAgeNs,proto3" json:"step_in_flight_age_ns,omitempty"`
	// Counters since the daemon started (steps that completed; a step that ended in an error
	// contributes nothing). Completed Steps.
	StepsTotal uint64 `protobuf:"varint,8,opt,name=steps_total,json=stepsTotal,proto3" json:"steps_total,omitempty"`
	// Number of Reset calls.
	ResetsTotal uint64 `protobuf:"varint,15,opt,name=resets_total,json=resetsTotal,proto3" json:"resets_total,omitempty"`
	// Number of device faults (DEVICE_ERROR injections that took effect).
	DeviceErrorsTotal uint64 `protobuf:"varint,16,opt,name=device_errors_total,json=deviceErrorsTotal,proto3" json:"device_errors_total,omitempty"`
	// Steps rejected with BUSY (counted by the device core for every Step that reached it).
	BusyTotal uint64 `protobuf:"varint,17,opt,name=busy_total,json=busyTotal,proto3" json:"busy_total,omitempty"`
	// Distinct request tags seen so far (the counter that limits.max_tags bounds).
	TagsTotal uint32 `protobuf:"varint,18,opt,name=tags_total,json=tagsTotal,proto3" json:"tags_total,omitempty"`
	// Gauge: whether a LoadModel or a LoadLoRA is in flight.
	LoadInFlight bool `protobuf:"varint,19,opt,name=load_in_flight,json=loadInFlight,proto3" json:"load_in_flight,omitempty"`
	// Time since the load (of a model or of an adapter) in flight started, in nanoseconds; 0 if none.
	LoadInFlightAgeNs uint64 `protobuf:"varint,20,opt,name=load_in_flight_age_ns,json=loadInFlightAgeNs,proto3" json:"load_in_flight_age_ns,omitempty"`
	// Gauge: calls waiting for the device (limits.max_queued_calls bounds it).
	QueuedCalls uint32 `protobuf:"varint,21,opt,name=queued_calls,json=queuedCalls,proto3" json:"queued_calls,omitempty"`
	// Interface 0.3. Gauge: exports of this device that are open (limits.max_exports bounds it). Zero when the engine
	// is idle and has released everything.
	ExportsOpen uint32 `protobuf:"varint,22,opt,name=exports_open,json=exportsOpen,proto3" json:"exports_open,omitempty"`
	// Interface 0.3. Gauge: imports into this device that the device has accepted and that are not over, from the moment its
	// checks have passed: they wait for the links, run, or wait for the Step or the LoadLoRA in flight to end so that their
	// content can be written (limits.max_imports bounds it).
	ImportsInFlight uint32 `protobuf:"varint,23,opt,name=imports_in_flight,json=importsInFlight,proto3" json:"imports_in_flight,omitempty"`
	// Interface 0.3. Whether the link of this device is up. False while the link is down (a fault of the grader), and
	// while the device cannot reach the fabric. Always false on a device without the capability "kv_transfer".
	LinkUp bool `protobuf:"varint,24,opt,name=link_up,json=linkUp,proto3" json:"link_up,omitempty"`
	// Interface 0.3. Counters since the daemon started (Reset does not restart them): exports made, and imports whose
	// content has been written. A failed or dropped import counts nothing.
	ExportsTotal  uint64 `protobuf:"varint,25,opt,name=exports_total,json=exportsTotal,proto3" json:"exports_total,omitempty"`
	ImportsTotal  uint64 `protobuf:"varint,26,opt,name=imports_total,json=importsTotal,proto3" json:"imports_total,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *DeviceStats) Reset() {
	*x = DeviceStats{}
	mi := &file_simaccel_proto_msgTypes[37]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *DeviceStats) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*DeviceStats) ProtoMessage() {}

func (x *DeviceStats) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[37]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use DeviceStats.ProtoReflect.Descriptor instead.
func (*DeviceStats) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{37}
}

func (x *DeviceStats) GetState() DeviceState {
	if x != nil {
		return x.State
	}
	return DeviceState_DEVICE_STATE_UNSPECIFIED
}

func (x *DeviceStats) GetEpoch() uint64 {
	if x != nil {
		return x.Epoch
	}
	return 0
}

func (x *DeviceStats) GetKvBlocksTotal() uint32 {
	if x != nil {
		return x.KvBlocksTotal
	}
	return 0
}

func (x *DeviceStats) GetKvBlocksAllocated() uint32 {
	if x != nil {
		return x.KvBlocksAllocated
	}
	return 0
}

func (x *DeviceStats) GetSeqsOpen() uint32 {
	if x != nil {
		return x.SeqsOpen
	}
	return 0
}

func (x *DeviceStats) GetStepInFlight() bool {
	if x != nil {
		return x.StepInFlight
	}
	return false
}

func (x *DeviceStats) GetStepInFlightAgeNs() uint64 {
	if x != nil {
		return x.StepInFlightAgeNs
	}
	return 0
}

func (x *DeviceStats) GetStepsTotal() uint64 {
	if x != nil {
		return x.StepsTotal
	}
	return 0
}

func (x *DeviceStats) GetResetsTotal() uint64 {
	if x != nil {
		return x.ResetsTotal
	}
	return 0
}

func (x *DeviceStats) GetDeviceErrorsTotal() uint64 {
	if x != nil {
		return x.DeviceErrorsTotal
	}
	return 0
}

func (x *DeviceStats) GetBusyTotal() uint64 {
	if x != nil {
		return x.BusyTotal
	}
	return 0
}

func (x *DeviceStats) GetTagsTotal() uint32 {
	if x != nil {
		return x.TagsTotal
	}
	return 0
}

func (x *DeviceStats) GetLoadInFlight() bool {
	if x != nil {
		return x.LoadInFlight
	}
	return false
}

func (x *DeviceStats) GetLoadInFlightAgeNs() uint64 {
	if x != nil {
		return x.LoadInFlightAgeNs
	}
	return 0
}

func (x *DeviceStats) GetQueuedCalls() uint32 {
	if x != nil {
		return x.QueuedCalls
	}
	return 0
}

func (x *DeviceStats) GetExportsOpen() uint32 {
	if x != nil {
		return x.ExportsOpen
	}
	return 0
}

func (x *DeviceStats) GetImportsInFlight() uint32 {
	if x != nil {
		return x.ImportsInFlight
	}
	return 0
}

func (x *DeviceStats) GetLinkUp() bool {
	if x != nil {
		return x.LinkUp
	}
	return false
}

func (x *DeviceStats) GetExportsTotal() uint64 {
	if x != nil {
		return x.ExportsTotal
	}
	return 0
}

func (x *DeviceStats) GetImportsTotal() uint64 {
	if x != nil {
		return x.ImportsTotal
	}
	return 0
}

// No fields: Reset has no parameters.
type ResetRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ResetRequest) Reset() {
	*x = ResetRequest{}
	mi := &file_simaccel_proto_msgTypes[38]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ResetRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ResetRequest) ProtoMessage() {}

func (x *ResetRequest) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[38]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ResetRequest.ProtoReflect.Descriptor instead.
func (*ResetRequest) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{38}
}

// Result of Reset.
type ResetResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Outcome of the call.
	Status *Status `protobuf:"bytes,1,opt,name=status,proto3" json:"status,omitempty"`
	// The new epoch.
	Epoch uint64 `protobuf:"varint,2,opt,name=epoch,proto3" json:"epoch,omitempty"`
	// Size of the KV pool after the reset, in blocks.
	KvBlocksTotal uint32 `protobuf:"varint,3,opt,name=kv_blocks_total,json=kvBlocksTotal,proto3" json:"kv_blocks_total,omitempty"`
	// Models still loaded after the reset (this version keeps them all; the adapters are kept too, and
	// GetDeviceInfo.loaded_loras lists them).
	Loaded        []*ModelInfo `protobuf:"bytes,4,rep,name=loaded,proto3" json:"loaded,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ResetResponse) Reset() {
	*x = ResetResponse{}
	mi := &file_simaccel_proto_msgTypes[39]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ResetResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ResetResponse) ProtoMessage() {}

func (x *ResetResponse) ProtoReflect() protoreflect.Message {
	mi := &file_simaccel_proto_msgTypes[39]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ResetResponse.ProtoReflect.Descriptor instead.
func (*ResetResponse) Descriptor() ([]byte, []int) {
	return file_simaccel_proto_rawDescGZIP(), []int{39}
}

func (x *ResetResponse) GetStatus() *Status {
	if x != nil {
		return x.Status
	}
	return nil
}

func (x *ResetResponse) GetEpoch() uint64 {
	if x != nil {
		return x.Epoch
	}
	return 0
}

func (x *ResetResponse) GetKvBlocksTotal() uint32 {
	if x != nil {
		return x.KvBlocksTotal
	}
	return 0
}

func (x *ResetResponse) GetLoaded() []*ModelInfo {
	if x != nil {
		return x.Loaded
	}
	return nil
}

var File_simaccel_proto protoreflect.FileDescriptor

const file_simaccel_proto_rawDesc = "" +
	"\n" +
	"\x0esimaccel.proto\x12\vsimaccel.v0\"\x9b\x01\n" +
	"\x06Status\x12%\n" +
	"\x04code\x18\x01 \x01(\x0e2\x11.simaccel.v0.CodeR\x04code\x12+\n" +
	"\x06reason\x18\x02 \x01(\x0e2\x13.simaccel.v0.ReasonR\x06reason\x12\x19\n" +
	"\x05index\x18\x03 \x01(\rH\x00R\x05index\x88\x01\x01\x12\x18\n" +
	"\amessage\x18\x04 \x01(\tR\amessageB\b\n" +
	"\x06_index\"5\n" +
	"\aVersion\x12\x14\n" +
	"\x05major\x18\x01 \x01(\rR\x05major\x12\x14\n" +
	"\x05minor\x18\x02 \x01(\rR\x05minor\"S\n" +
	"\x14GetDeviceInfoRequest\x12;\n" +
	"\x0eclient_version\x18\x01 \x01(\v2\x14.simaccel.v0.VersionR\rclientVersion\"\xd7\a\n" +
	"\x15GetDeviceInfoResponse\x12+\n" +
	"\x06status\x18\x01 \x01(\v2\x13.simaccel.v0.StatusR\x06status\x12A\n" +
	"\x11interface_version\x18\x02 \x01(\v2\x14.simaccel.v0.VersionR\x10interfaceVersion\x12%\n" +
	"\x0ecore_semantics\x18\x03 \x01(\tR\rcoreSemantics\x12)\n" +
	"\x10core_fingerprint\x18\x04 \x01(\x04R\x0fcoreFingerprint\x12!\n" +
	"\fdaemon_build\x18\x05 \x01(\tR\vdaemonBuild\x12!\n" +
	"\fdevice_index\x18\x06 \x01(\rR\vdeviceIndex\x12.\n" +
	"\x05state\x18\a \x01(\x0e2\x18.simaccel.v0.DeviceStateR\x05state\x12\x14\n" +
	"\x05epoch\x18\b \x01(\x04R\x05epoch\x12\x1b\n" +
	"\thbm_bytes\x18\t \x01(\x04R\bhbmBytes\x12!\n" +
	"\fblock_tokens\x18\n" +
	" \x01(\rR\vblockTokens\x12&\n" +
	"\x0fkv_blocks_total\x18\v \x01(\rR\rkvBlocksTotal\x12$\n" +
	"\x0ekv_block_bytes\x18\f \x01(\x04R\fkvBlockBytes\x12\x1d\n" +
	"\n" +
	"time_scale\x18\r \x01(\x01R\ttimeScale\x12+\n" +
	"\x06limits\x18\x0e \x01(\v2\x13.simaccel.v0.LimitsR\x06limits\x12\x1d\n" +
	"\n" +
	"vocab_size\x18\x0f \x01(\rR\tvocabSize\x12\x1b\n" +
	"\teos_token\x18\x10 \x01(\rR\beosToken\x12+\n" +
	"\x11vocab_fingerprint\x18\x11 \x01(\x04R\x10vocabFingerprint\x12.\n" +
	"\x06loaded\x18\x12 \x03(\v2\x16.simaccel.v0.ModelInfoR\x06loaded\x124\n" +
	"\tavailable\x18\x13 \x03(\v2\x16.simaccel.v0.ModelInfoR\tavailable\x12\"\n" +
	"\fcapabilities\x18\x14 \x03(\tR\fcapabilities\x128\n" +
	"\floaded_loras\x18\x15 \x03(\v2\x15.simaccel.v0.LoRAInfoR\vloadedLoras\x12>\n" +
	"\x0favailable_loras\x18\x16 \x03(\v2\x15.simaccel.v0.LoRAInfoR\x0eavailableLoras\x12)\n" +
	"\x04link\x18\x17 \x01(\v2\x15.simaccel.v0.LinkInfoR\x04link\"\\\n" +
	"\bLinkInfo\x121\n" +
	"\x15bandwidth_bytes_per_s\x18\x01 \x01(\x04R\x12bandwidthBytesPerS\x12\x1d\n" +
	"\n" +
	"latency_ns\x18\x02 \x01(\x04R\tlatencyNs\"\xd2\x03\n" +
	"\x06Limits\x12\x1b\n" +
	"\tmax_batch\x18\x01 \x01(\rR\bmaxBatch\x12&\n" +
	"\x0fmax_step_tokens\x18\x02 \x01(\rR\rmaxStepTokens\x12\"\n" +
	"\rmax_open_seqs\x18\x03 \x01(\rR\vmaxOpenSeqs\x12\x1d\n" +
	"\n" +
	"max_models\x18\x04 \x01(\rR\tmaxModels\x12\x1e\n" +
	"\vmax_tag_len\x18\x05 \x01(\rR\tmaxTagLen\x12\x19\n" +
	"\bmax_tags\x18\x06 \x01(\rR\amaxTags\x12$\n" +
	"\x0emax_list_items\x18\a \x01(\rR\fmaxListItems\x12(\n" +
	"\x10max_queued_calls\x18\b \x01(\rR\x0emaxQueuedCalls\x12\x1b\n" +
	"\tmax_loras\x18\t \x01(\rR\bmaxLoras\x12\x1f\n" +
	"\vmax_exports\x18\n" +
	" \x01(\rR\n" +
	"maxExports\x12\x1f\n" +
	"\vmax_imports\x18\v \x01(\rR\n" +
	"maxImports\x12*\n" +
	"\x11max_export_blocks\x18\f \x01(\rR\x0fmaxExportBlocks\x12*\n" +
	"\x11max_import_blocks\x18\r \x01(\rR\x0fmaxImportBlocks\"\xf1\x02\n" +
	"\tModelInfo\x12\x14\n" +
	"\x05model\x18\x01 \x01(\rR\x05model\x12\x19\n" +
	"\bmodel_id\x18\x02 \x01(\tR\amodelId\x12\x18\n" +
	"\aversion\x18\x03 \x01(\tR\aversion\x12#\n" +
	"\rweights_bytes\x18\x04 \x01(\x04R\fweightsBytes\x12+\n" +
	"\x12kv_bytes_per_token\x18\x05 \x01(\x04R\x0fkvBytesPerToken\x12\x1f\n" +
	"\vmax_context\x18\x06 \x01(\rR\n" +
	"maxContext\x12+\n" +
	"\x12max_blocks_per_seq\x18\a \x01(\rR\x0fmaxBlocksPerSeq\x12 \n" +
	"\fload_time_ns\x18\b \x01(\x04R\n" +
	"loadTimeNs\x12!\n" +
	"\rt_step_max_ns\x18\t \x01(\x04R\n" +
	"tStepMaxNs\x124\n" +
	"\alatency\x18\n" +
	" \x01(\v2\x1a.simaccel.v0.LatencyParamsR\alatency\"\xdb\x01\n" +
	"\rLatencyParams\x12\x13\n" +
	"\x05c0_ns\x18\x01 \x01(\x01R\x04c0Ns\x12%\n" +
	"\x0fc1_ns_per_token\x18\x02 \x01(\x01R\fc1NsPerToken\x12#\n" +
	"\x0ec2_ns_per_pair\x18\x03 \x01(\x01R\vc2NsPerPair\x12!\n" +
	"\rc3_ns_per_seq\x18\x04 \x01(\x01R\n" +
	"c3NsPerSeq\x12!\n" +
	"\rc4_ns_per_ctx\x18\x05 \x01(\x01R\n" +
	"c4NsPerCtx\x12#\n" +
	"\x0ec5_ns_per_lora\x18\x06 \x01(\x01R\vc5NsPerLora\"[\n" +
	"\x10LoadModelRequest\x12\x19\n" +
	"\bmodel_id\x18\x01 \x01(\tR\amodelId\x12\x18\n" +
	"\aversion\x18\x02 \x01(\tR\aversion\x12\x12\n" +
	"\x04path\x18\x03 \x01(\tR\x04path\"\xbb\x01\n" +
	"\x11LoadModelResponse\x12+\n" +
	"\x06status\x18\x01 \x01(\v2\x13.simaccel.v0.StatusR\x06status\x12*\n" +
	"\x04info\x18\x02 \x01(\v2\x16.simaccel.v0.ModelInfoR\x04info\x12%\n" +
	"\x0ealready_loaded\x18\x03 \x01(\bR\ralreadyLoaded\x12&\n" +
	"\x0fkv_blocks_total\x18\x04 \x01(\rR\rkvBlocksTotal\"*\n" +
	"\x12UnloadModelRequest\x12\x14\n" +
	"\x05model\x18\x01 \x01(\rR\x05model\"j\n" +
	"\x13UnloadModelResponse\x12+\n" +
	"\x06status\x18\x01 \x01(\v2\x13.simaccel.v0.StatusR\x06status\x12&\n" +
	"\x0fkv_blocks_total\x18\x02 \x01(\rR\rkvBlocksTotal\"\xee\x01\n" +
	"\bLoRAInfo\x12\x12\n" +
	"\x04lora\x18\x01 \x01(\rR\x04lora\x12\x17\n" +
	"\alora_id\x18\x02 \x01(\tR\x06loraId\x12\x18\n" +
	"\aversion\x18\x03 \x01(\tR\aversion\x12\x14\n" +
	"\x05model\x18\x04 \x01(\rR\x05model\x12\x19\n" +
	"\bmodel_id\x18\x05 \x01(\tR\amodelId\x12#\n" +
	"\rmodel_version\x18\x06 \x01(\tR\fmodelVersion\x12#\n" +
	"\rweights_bytes\x18\a \x01(\x04R\fweightsBytes\x12 \n" +
	"\fload_time_ns\x18\b \x01(\x04R\n" +
	"loadTimeNs\"n\n" +
	"\x0fLoadLoRARequest\x12\x14\n" +
	"\x05model\x18\x01 \x01(\rR\x05model\x12\x17\n" +
	"\alora_id\x18\x02 \x01(\tR\x06loraId\x12\x18\n" +
	"\aversion\x18\x03 \x01(\tR\aversion\x12\x12\n" +
	"\x04path\x18\x04 \x01(\tR\x04path\"\xb0\x01\n" +
	"\x10LoadLoRAResponse\x12+\n" +
	"\x06status\x18\x01 \x01(\v2\x13.simaccel.v0.StatusR\x06status\x12)\n" +
	"\x04info\x18\x02 \x01(\v2\x15.simaccel.v0.LoRAInfoR\x04info\x12%\n" +
	"\x0ealready_loaded\x18\x03 \x01(\bR\ralreadyLoaded\x12\x1d\n" +
	"\n" +
	"slots_free\x18\x04 \x01(\rR\tslotsFree\"'\n" +
	"\x11UnloadLoRARequest\x12\x12\n" +
	"\x04lora\x18\x01 \x01(\rR\x04lora\"`\n" +
	"\x12UnloadLoRAResponse\x12+\n" +
	"\x06status\x18\x01 \x01(\v2\x13.simaccel.v0.StatusR\x06status\x12\x1d\n" +
	"\n" +
	"slots_free\x18\x02 \x01(\rR\tslotsFree\"9\n" +
	"\x0fExportKVRequest\x12\x10\n" +
	"\x03seq\x18\x01 \x01(\x04R\x03seq\x12\x14\n" +
	"\x05block\x18\x02 \x03(\rR\x05block\"\xdb\x01\n" +
	"\x10ExportKVResponse\x12+\n" +
	"\x06status\x18\x01 \x01(\v2\x13.simaccel.v0.StatusR\x06status\x12\x16\n" +
	"\x06export\x18\x02 \x01(\tR\x06export\x12\x1b\n" +
	"\texport_id\x18\x03 \x01(\x04R\bexportId\x12\x16\n" +
	"\x06blocks\x18\x04 \x01(\rR\x06blocks\x12\x14\n" +
	"\x05bytes\x18\x05 \x01(\x04R\x05bytes\x12\x14\n" +
	"\x05epoch\x18\x06 \x01(\x04R\x05epoch\x12!\n" +
	"\fexports_open\x18\a \x01(\rR\vexportsOpen\"k\n" +
	"\x0fImportKVRequest\x12\x10\n" +
	"\x03seq\x18\x01 \x01(\x04R\x03seq\x12\x16\n" +
	"\x06export\x18\x02 \x01(\tR\x06export\x12\x14\n" +
	"\x05block\x18\x03 \x03(\rR\x05block\x12\x18\n" +
	"\arelease\x18\x04 \x01(\bR\arelease\"\xa3\x01\n" +
	"\x10ImportKVResponse\x12+\n" +
	"\x06status\x18\x01 \x01(\v2\x13.simaccel.v0.StatusR\x06status\x12\x1a\n" +
	"\tt_xfer_ns\x18\x02 \x01(\x04R\atXferNs\x12\x14\n" +
	"\x05bytes\x18\x03 \x01(\x04R\x05bytes\x12\x14\n" +
	"\x05epoch\x18\x04 \x01(\x04R\x05epoch\x12\x1a\n" +
	"\breleased\x18\x05 \x01(\bR\breleased\"K\n" +
	"\x14ReleaseExportRequest\x12\x1b\n" +
	"\texport_id\x18\x01 \x03(\x04R\bexportId\x12\x16\n" +
	"\x06export\x18\x02 \x03(\tR\x06export\"\xbe\x01\n" +
	"\x15ReleaseExportResponse\x12+\n" +
	"\x06status\x18\x01 \x01(\v2\x13.simaccel.v0.StatusR\x06status\x12\x1a\n" +
	"\breleased\x18\x02 \x01(\rR\breleased\x12\x18\n" +
	"\aunknown\x18\x03 \x01(\rR\aunknown\x12!\n" +
	"\fexports_open\x18\x04 \x01(\rR\vexportsOpen\x12\x1f\n" +
	"\vnot_reached\x18\x05 \x01(\rR\n" +
	"notReached\"\"\n" +
	"\x12AllocBlocksRequest\x12\f\n" +
	"\x01n\x18\x01 \x01(\rR\x01n\"\x8f\x01\n" +
	"\x13AllocBlocksResponse\x12+\n" +
	"\x06status\x18\x01 \x01(\v2\x13.simaccel.v0.StatusR\x06status\x12\x14\n" +
	"\x05block\x18\x02 \x03(\rR\x05block\x12\x1f\n" +
	"\vblocks_free\x18\x03 \x01(\rR\n" +
	"blocksFree\x12\x14\n" +
	"\x05epoch\x18\x04 \x01(\x04R\x05epoch\"L\n" +
	"\x11FreeBlocksRequest\x12\x14\n" +
	"\x05block\x18\x01 \x03(\rR\x05block\x12!\n" +
	"\fexpect_epoch\x18\x02 \x01(\x04R\vexpectEpoch\"b\n" +
	"\x12FreeBlocksResponse\x12+\n" +
	"\x06status\x18\x01 \x01(\v2\x13.simaccel.v0.StatusR\x06status\x12\x1f\n" +
	"\vblocks_free\x18\x02 \x01(\rR\n" +
	"blocksFree\"U\n" +
	"\bSampling\x12 \n" +
	"\vtemperature\x18\x01 \x01(\x02R\vtemperature\x12\x13\n" +
	"\x05top_p\x18\x02 \x01(\x02R\x04topP\x12\x12\n" +
	"\x04seed\x18\x03 \x01(\x04R\x04seed\"\x87\x01\n" +
	"\aSeqSpec\x12\x1f\n" +
	"\vrequest_tag\x18\x01 \x01(\tR\n" +
	"requestTag\x12\x14\n" +
	"\x05model\x18\x02 \x01(\rR\x05model\x12\x12\n" +
	"\x04lora\x18\x03 \x01(\rR\x04lora\x121\n" +
	"\bsampling\x18\x04 \x01(\v2\x15.simaccel.v0.SamplingR\bsampling\":\n" +
	"\x0eOpenSeqRequest\x12(\n" +
	"\x04spec\x18\x01 \x03(\v2\x14.simaccel.v0.SeqSpecR\x04spec\"f\n" +
	"\x0fOpenSeqResponse\x12+\n" +
	"\x06status\x18\x01 \x01(\v2\x13.simaccel.v0.StatusR\x06status\x12\x10\n" +
	"\x03seq\x18\x02 \x03(\x04R\x03seq\x12\x14\n" +
	"\x05epoch\x18\x03 \x01(\x04R\x05epoch\"#\n" +
	"\x0fCloseSeqRequest\x12\x10\n" +
	"\x03seq\x18\x01 \x03(\x04R\x03seq\"q\n" +
	"\x10CloseSeqResponse\x12+\n" +
	"\x06status\x18\x01 \x01(\v2\x13.simaccel.v0.StatusR\x06status\x12\x16\n" +
	"\x06closed\x18\x02 \x01(\rR\x06closed\x12\x18\n" +
	"\aunknown\x18\x03 \x01(\rR\aunknown\"\xcb\x01\n" +
	"\vStepRequest\x12\x10\n" +
	"\x03seq\x18\x01 \x03(\x04R\x03seq\x12\x14\n" +
	"\x05flags\x18\x02 \x03(\rR\x05flags\x12\x10\n" +
	"\x03pos\x18\x03 \x03(\rR\x03pos\x12\x11\n" +
	"\x04n_in\x18\x04 \x03(\rR\x03nIn\x12\x12\n" +
	"\x04keep\x18\x05 \x03(\rR\x04keep\x12\x19\n" +
	"\bn_append\x18\x06 \x03(\rR\anAppend\x12\x1b\n" +
	"\tin_tokens\x18\a \x03(\rR\binTokens\x12#\n" +
	"\rappend_blocks\x18\b \x03(\rR\fappendBlocks\"\x9c\x01\n" +
	"\fStepResponse\x12+\n" +
	"\x06status\x18\x01 \x01(\v2\x13.simaccel.v0.StatusR\x06status\x12\x14\n" +
	"\x05token\x18\x02 \x03(\rR\x05token\x12\x17\n" +
	"\astep_id\x18\x03 \x01(\x04R\x06stepId\x12\x1a\n" +
	"\tt_step_ns\x18\x04 \x01(\x04R\atStepNs\x12\x14\n" +
	"\x05epoch\x18\x05 \x01(\x04R\x05epoch\"$\n" +
	"\x0fGetStatsRequestJ\x04\b\x01\x10\x02R\vrequest_tag\"|\n" +
	"\x10GetStatsResponse\x12+\n" +
	"\x06status\x18\x01 \x01(\v2\x13.simaccel.v0.StatusR\x06status\x120\n" +
	"\x06device\x18\x02 \x01(\v2\x18.simaccel.v0.DeviceStatsR\x06deviceJ\x04\b\x03\x10\x04R\x03tag\"\xf7\x06\n" +
	"\vDeviceStats\x12.\n" +
	"\x05state\x18\x01 \x01(\x0e2\x18.simaccel.v0.DeviceStateR\x05state\x12\x14\n" +
	"\x05epoch\x18\x02 \x01(\x04R\x05epoch\x12&\n" +
	"\x0fkv_blocks_total\x18\x03 \x01(\rR\rkvBlocksTotal\x12.\n" +
	"\x13kv_blocks_allocated\x18\x04 \x01(\rR\x11kvBlocksAllocated\x12\x1b\n" +
	"\tseqs_open\x18\x05 \x01(\rR\bseqsOpen\x12$\n" +
	"\x0estep_in_flight\x18\x06 \x01(\bR\fstepInFlight\x120\n" +
	"\x15step_in_flight_age_ns\x18\a \x01(\x04R\x11stepInFlightAgeNs\x12\x1f\n" +
	"\vsteps_total\x18\b \x01(\x04R\n" +
	"stepsTotal\x12!\n" +
	"\fresets_total\x18\x0f \x01(\x04R\vresetsTotal\x12.\n" +
	"\x13device_errors_total\x18\x10 \x01(\x04R\x11deviceErrorsTotal\x12\x1d\n" +
	"\n" +
	"busy_total\x18\x11 \x01(\x04R\tbusyTotal\x12\x1d\n" +
	"\n" +
	"tags_total\x18\x12 \x01(\rR\ttagsTotal\x12$\n" +
	"\x0eload_in_flight\x18\x13 \x01(\bR\floadInFlight\x120\n" +
	"\x15load_in_flight_age_ns\x18\x14 \x01(\x04R\x11loadInFlightAgeNs\x12!\n" +
	"\fqueued_calls\x18\x15 \x01(\rR\vqueuedCalls\x12!\n" +
	"\fexports_open\x18\x16 \x01(\rR\vexportsOpen\x12*\n" +
	"\x11imports_in_flight\x18\x17 \x01(\rR\x0fimportsInFlight\x12\x17\n" +
	"\alink_up\x18\x18 \x01(\bR\x06linkUp\x12#\n" +
	"\rexports_total\x18\x19 \x01(\x04R\fexportsTotal\x12#\n" +
	"\rimports_total\x18\x1a \x01(\x04R\fimportsTotalJ\x04\b\t\x10\x0fR\x14prefill_tokens_totalR\x13decode_tokens_totalR\x15tokens_produced_totalR\x0fdevice_ns_totalR\x0edevice_ns_specR\rdevice_ns_sys\"\x0e\n" +
	"\fResetRequest\"\xaa\x01\n" +
	"\rResetResponse\x12+\n" +
	"\x06status\x18\x01 \x01(\v2\x13.simaccel.v0.StatusR\x06status\x12\x14\n" +
	"\x05epoch\x18\x02 \x01(\x04R\x05epoch\x12&\n" +
	"\x0fkv_blocks_total\x18\x03 \x01(\rR\rkvBlocksTotal\x12.\n" +
	"\x06loaded\x18\x04 \x03(\v2\x16.simaccel.v0.ModelInfoR\x06loaded*\xf2\x01\n" +
	"\x04Code\x12\x06\n" +
	"\x02OK\x10\x00\x12\x14\n" +
	"\x10INVALID_ARGUMENT\x10\x01\x12\r\n" +
	"\tNOT_FOUND\x10\x02\x12\x17\n" +
	"\x13FAILED_PRECONDITION\x10\x03\x12\x11\n" +
	"\rOUT_OF_MEMORY\x10\x04\x12\x12\n" +
	"\x0eLIMIT_EXCEEDED\x10\x05\x12\b\n" +
	"\x04BUSY\x10\x06\x12\x10\n" +
	"\fDEVICE_ERROR\x10\a\x12\v\n" +
	"\aABORTED\x10\b\x12\x0f\n" +
	"\vUNSUPPORTED\x10\t\x12\x14\n" +
	"\x10VERSION_MISMATCH\x10\n" +
	"\x12\x0f\n" +
	"\vSTALE_EPOCH\x10\v\x12\f\n" +
	"\bINTERNAL\x10\f\x12\x0e\n" +
	"\n" +
	"LINK_ERROR\x10\r*\xe4\t\n" +
	"\x06Reason\x12\x16\n" +
	"\x12REASON_UNSPECIFIED\x10\x00\x12\x18\n" +
	"\x14REASON_COLUMN_LENGTH\x10\x01\x12\x14\n" +
	"\x10REASON_BAD_FLAGS\x10\x02\x12\x14\n" +
	"\x10REASON_BAD_COUNT\x10\x03\x12\x14\n" +
	"\x10REASON_BAD_TOKEN\x10\x04\x12\x17\n" +
	"\x13REASON_BAD_POSITION\x10\x05\x12\x1a\n" +
	"\x16REASON_TABLE_TOO_SHORT\x10\x06\x12\x19\n" +
	"\x15REASON_KEEP_TOO_LARGE\x10\a\x12\x1d\n" +
	"\x19REASON_BLOCK_OUT_OF_RANGE\x10\b\x12\x1e\n" +
	"\x1aREASON_BLOCK_NOT_ALLOCATED\x10\t\x12\x18\n" +
	"\x14REASON_DUPLICATE_SEQ\x10\n" +
	"\x12\x17\n" +
	"\x13REASON_BAD_SAMPLING\x10\v\x12\x12\n" +
	"\x0eREASON_BAD_TAG\x10\f\x12\x17\n" +
	"\x13REASON_MIXED_MODELS\x10\r\x12\x14\n" +
	"\x10REASON_BAD_MODEL\x10\x0e\x12\x1a\n" +
	"\x16REASON_BATCH_TOO_LARGE\x10\x14\x12\x16\n" +
	"\x12REASON_STEP_TOKENS\x10\x15\x12\x18\n" +
	"\x14REASON_TOO_MANY_SEQS\x10\x16\x12\x18\n" +
	"\x14REASON_TOO_MANY_TAGS\x10\x17\x12\x1a\n" +
	"\x16REASON_TOO_MANY_MODELS\x10\x18\x12\x19\n" +
	"\x15REASON_TABLE_TOO_LONG\x10\x19\x12\x18\n" +
	"\x14REASON_LIST_TOO_LONG\x10\x1a\x12\x15\n" +
	"\x11REASON_QUEUE_FULL\x10\x1b\x12\x16\n" +
	"\x12REASON_UNKNOWN_SEQ\x10\x1e\x12\x18\n" +
	"\x14REASON_UNKNOWN_MODEL\x10\x1f\x12\x16\n" +
	"\x12REASON_MODEL_FILES\x10 \x12\x14\n" +
	"\x10REASON_KV_IN_USE\x10!\x12\x17\n" +
	"\x13REASON_MODEL_IN_USE\x10\"\x12\x13\n" +
	"\x0fREASON_NO_MODEL\x10#\x12\x19\n" +
	"\x15REASON_NO_FREE_BLOCKS\x10$\x12\x13\n" +
	"\x0fREASON_HBM_FULL\x10%\x12\x19\n" +
	"\x15REASON_STEP_IN_FLIGHT\x10&\x12\x19\n" +
	"\x15REASON_LOAD_IN_FLIGHT\x10-\x12\x12\n" +
	"\x0eREASON_FAULTED\x10'\x12\x19\n" +
	"\x15REASON_INJECTED_FAULT\x10(\x12\x10\n" +
	"\fREASON_RESET\x10)\x12\x12\n" +
	"\x0eREASON_FEATURE\x10*\x12\x12\n" +
	"\x0eREASON_VERSION\x10+\x12\x10\n" +
	"\fREASON_EPOCH\x10,\x12\x17\n" +
	"\x13REASON_NO_FREE_SLOT\x10.\x12\x16\n" +
	"\x12REASON_LORA_IN_USE\x10/\x12\x17\n" +
	"\x13REASON_UNKNOWN_LORA\x100\x12\x13\n" +
	"\x0fREASON_BAD_LORA\x101\x12\x16\n" +
	"\x12REASON_BAD_WEIGHTS\x102\x12\x19\n" +
	"\x15REASON_UNKNOWN_EXPORT\x103\x12\x15\n" +
	"\x11REASON_BAD_EXPORT\x104\x12\x16\n" +
	"\x12REASON_KV_MISMATCH\x105\x12\x17\n" +
	"\x13REASON_EXPORT_LIMIT\x106\x12\x14\n" +
	"\x10REASON_LINK_DOWN\x107\x12\x1a\n" +
	"\x16REASON_DUPLICATE_BLOCK\x108\x12\x16\n" +
	"\x12REASON_SAME_DEVICE\x109*]\n" +
	"\vDeviceState\x12\x1c\n" +
	"\x18DEVICE_STATE_UNSPECIFIED\x10\x00\x12\x16\n" +
	"\x12DEVICE_STATE_READY\x10\x01\x12\x18\n" +
	"\x14DEVICE_STATE_FAULTED\x10\x02*N\n" +
	"\bStepFlag\x12\x12\n" +
	"\x0eSTEP_FLAG_NONE\x10\x00\x12\x15\n" +
	"\x11STEP_FLAG_PREFILL\x10\x01\x12\x17\n" +
	"\x13STEP_FLAG_NO_SAMPLE\x10\x022\xf8\b\n" +
	"\bSimAccel\x12V\n" +
	"\rGetDeviceInfo\x12!.simaccel.v0.GetDeviceInfoRequest\x1a\".simaccel.v0.GetDeviceInfoResponse\x12J\n" +
	"\tLoadModel\x12\x1d.simaccel.v0.LoadModelRequest\x1a\x1e.simaccel.v0.LoadModelResponse\x12P\n" +
	"\vUnloadModel\x12\x1f.simaccel.v0.UnloadModelRequest\x1a .simaccel.v0.UnloadModelResponse\x12G\n" +
	"\bLoadLoRA\x12\x1c.simaccel.v0.LoadLoRARequest\x1a\x1d.simaccel.v0.LoadLoRAResponse\x12M\n" +
	"\n" +
	"UnloadLoRA\x12\x1e.simaccel.v0.UnloadLoRARequest\x1a\x1f.simaccel.v0.UnloadLoRAResponse\x12P\n" +
	"\vAllocBlocks\x12\x1f.simaccel.v0.AllocBlocksRequest\x1a .simaccel.v0.AllocBlocksResponse\x12M\n" +
	"\n" +
	"FreeBlocks\x12\x1e.simaccel.v0.FreeBlocksRequest\x1a\x1f.simaccel.v0.FreeBlocksResponse\x12D\n" +
	"\aOpenSeq\x12\x1b.simaccel.v0.OpenSeqRequest\x1a\x1c.simaccel.v0.OpenSeqResponse\x12G\n" +
	"\bCloseSeq\x12\x1c.simaccel.v0.CloseSeqRequest\x1a\x1d.simaccel.v0.CloseSeqResponse\x12;\n" +
	"\x04Step\x12\x18.simaccel.v0.StepRequest\x1a\x19.simaccel.v0.StepResponse\x12G\n" +
	"\bGetStats\x12\x1c.simaccel.v0.GetStatsRequest\x1a\x1d.simaccel.v0.GetStatsResponse\x12>\n" +
	"\x05Reset\x12\x19.simaccel.v0.ResetRequest\x1a\x1a.simaccel.v0.ResetResponse\x12G\n" +
	"\bExportKV\x12\x1c.simaccel.v0.ExportKVRequest\x1a\x1d.simaccel.v0.ExportKVResponse\x12G\n" +
	"\bImportKV\x12\x1c.simaccel.v0.ImportKVRequest\x1a\x1d.simaccel.v0.ImportKVResponse\x12V\n" +
	"\rReleaseExport\x12!.simaccel.v0.ReleaseExportRequest\x1a\".simaccel.v0.ReleaseExportResponseBK\n" +
	"\x1fdev.infracraftbench.simaccel.v0P\x01Z&infracraftbench/simaccel/v0;simaccelv0b\x06proto3"

var (
	file_simaccel_proto_rawDescOnce sync.Once
	file_simaccel_proto_rawDescData []byte
)

func file_simaccel_proto_rawDescGZIP() []byte {
	file_simaccel_proto_rawDescOnce.Do(func() {
		file_simaccel_proto_rawDescData = protoimpl.X.CompressGZIP(unsafe.Slice(unsafe.StringData(file_simaccel_proto_rawDesc), len(file_simaccel_proto_rawDesc)))
	})
	return file_simaccel_proto_rawDescData
}

var file_simaccel_proto_enumTypes = make([]protoimpl.EnumInfo, 4)
var file_simaccel_proto_msgTypes = make([]protoimpl.MessageInfo, 40)
var file_simaccel_proto_goTypes = []any{
	(Code)(0),                     // 0: simaccel.v0.Code
	(Reason)(0),                   // 1: simaccel.v0.Reason
	(DeviceState)(0),              // 2: simaccel.v0.DeviceState
	(StepFlag)(0),                 // 3: simaccel.v0.StepFlag
	(*Status)(nil),                // 4: simaccel.v0.Status
	(*Version)(nil),               // 5: simaccel.v0.Version
	(*GetDeviceInfoRequest)(nil),  // 6: simaccel.v0.GetDeviceInfoRequest
	(*GetDeviceInfoResponse)(nil), // 7: simaccel.v0.GetDeviceInfoResponse
	(*LinkInfo)(nil),              // 8: simaccel.v0.LinkInfo
	(*Limits)(nil),                // 9: simaccel.v0.Limits
	(*ModelInfo)(nil),             // 10: simaccel.v0.ModelInfo
	(*LatencyParams)(nil),         // 11: simaccel.v0.LatencyParams
	(*LoadModelRequest)(nil),      // 12: simaccel.v0.LoadModelRequest
	(*LoadModelResponse)(nil),     // 13: simaccel.v0.LoadModelResponse
	(*UnloadModelRequest)(nil),    // 14: simaccel.v0.UnloadModelRequest
	(*UnloadModelResponse)(nil),   // 15: simaccel.v0.UnloadModelResponse
	(*LoRAInfo)(nil),              // 16: simaccel.v0.LoRAInfo
	(*LoadLoRARequest)(nil),       // 17: simaccel.v0.LoadLoRARequest
	(*LoadLoRAResponse)(nil),      // 18: simaccel.v0.LoadLoRAResponse
	(*UnloadLoRARequest)(nil),     // 19: simaccel.v0.UnloadLoRARequest
	(*UnloadLoRAResponse)(nil),    // 20: simaccel.v0.UnloadLoRAResponse
	(*ExportKVRequest)(nil),       // 21: simaccel.v0.ExportKVRequest
	(*ExportKVResponse)(nil),      // 22: simaccel.v0.ExportKVResponse
	(*ImportKVRequest)(nil),       // 23: simaccel.v0.ImportKVRequest
	(*ImportKVResponse)(nil),      // 24: simaccel.v0.ImportKVResponse
	(*ReleaseExportRequest)(nil),  // 25: simaccel.v0.ReleaseExportRequest
	(*ReleaseExportResponse)(nil), // 26: simaccel.v0.ReleaseExportResponse
	(*AllocBlocksRequest)(nil),    // 27: simaccel.v0.AllocBlocksRequest
	(*AllocBlocksResponse)(nil),   // 28: simaccel.v0.AllocBlocksResponse
	(*FreeBlocksRequest)(nil),     // 29: simaccel.v0.FreeBlocksRequest
	(*FreeBlocksResponse)(nil),    // 30: simaccel.v0.FreeBlocksResponse
	(*Sampling)(nil),              // 31: simaccel.v0.Sampling
	(*SeqSpec)(nil),               // 32: simaccel.v0.SeqSpec
	(*OpenSeqRequest)(nil),        // 33: simaccel.v0.OpenSeqRequest
	(*OpenSeqResponse)(nil),       // 34: simaccel.v0.OpenSeqResponse
	(*CloseSeqRequest)(nil),       // 35: simaccel.v0.CloseSeqRequest
	(*CloseSeqResponse)(nil),      // 36: simaccel.v0.CloseSeqResponse
	(*StepRequest)(nil),           // 37: simaccel.v0.StepRequest
	(*StepResponse)(nil),          // 38: simaccel.v0.StepResponse
	(*GetStatsRequest)(nil),       // 39: simaccel.v0.GetStatsRequest
	(*GetStatsResponse)(nil),      // 40: simaccel.v0.GetStatsResponse
	(*DeviceStats)(nil),           // 41: simaccel.v0.DeviceStats
	(*ResetRequest)(nil),          // 42: simaccel.v0.ResetRequest
	(*ResetResponse)(nil),         // 43: simaccel.v0.ResetResponse
}
var file_simaccel_proto_depIdxs = []int32{
	0,  // 0: simaccel.v0.Status.code:type_name -> simaccel.v0.Code
	1,  // 1: simaccel.v0.Status.reason:type_name -> simaccel.v0.Reason
	5,  // 2: simaccel.v0.GetDeviceInfoRequest.client_version:type_name -> simaccel.v0.Version
	4,  // 3: simaccel.v0.GetDeviceInfoResponse.status:type_name -> simaccel.v0.Status
	5,  // 4: simaccel.v0.GetDeviceInfoResponse.interface_version:type_name -> simaccel.v0.Version
	2,  // 5: simaccel.v0.GetDeviceInfoResponse.state:type_name -> simaccel.v0.DeviceState
	9,  // 6: simaccel.v0.GetDeviceInfoResponse.limits:type_name -> simaccel.v0.Limits
	10, // 7: simaccel.v0.GetDeviceInfoResponse.loaded:type_name -> simaccel.v0.ModelInfo
	10, // 8: simaccel.v0.GetDeviceInfoResponse.available:type_name -> simaccel.v0.ModelInfo
	16, // 9: simaccel.v0.GetDeviceInfoResponse.loaded_loras:type_name -> simaccel.v0.LoRAInfo
	16, // 10: simaccel.v0.GetDeviceInfoResponse.available_loras:type_name -> simaccel.v0.LoRAInfo
	8,  // 11: simaccel.v0.GetDeviceInfoResponse.link:type_name -> simaccel.v0.LinkInfo
	11, // 12: simaccel.v0.ModelInfo.latency:type_name -> simaccel.v0.LatencyParams
	4,  // 13: simaccel.v0.LoadModelResponse.status:type_name -> simaccel.v0.Status
	10, // 14: simaccel.v0.LoadModelResponse.info:type_name -> simaccel.v0.ModelInfo
	4,  // 15: simaccel.v0.UnloadModelResponse.status:type_name -> simaccel.v0.Status
	4,  // 16: simaccel.v0.LoadLoRAResponse.status:type_name -> simaccel.v0.Status
	16, // 17: simaccel.v0.LoadLoRAResponse.info:type_name -> simaccel.v0.LoRAInfo
	4,  // 18: simaccel.v0.UnloadLoRAResponse.status:type_name -> simaccel.v0.Status
	4,  // 19: simaccel.v0.ExportKVResponse.status:type_name -> simaccel.v0.Status
	4,  // 20: simaccel.v0.ImportKVResponse.status:type_name -> simaccel.v0.Status
	4,  // 21: simaccel.v0.ReleaseExportResponse.status:type_name -> simaccel.v0.Status
	4,  // 22: simaccel.v0.AllocBlocksResponse.status:type_name -> simaccel.v0.Status
	4,  // 23: simaccel.v0.FreeBlocksResponse.status:type_name -> simaccel.v0.Status
	31, // 24: simaccel.v0.SeqSpec.sampling:type_name -> simaccel.v0.Sampling
	32, // 25: simaccel.v0.OpenSeqRequest.spec:type_name -> simaccel.v0.SeqSpec
	4,  // 26: simaccel.v0.OpenSeqResponse.status:type_name -> simaccel.v0.Status
	4,  // 27: simaccel.v0.CloseSeqResponse.status:type_name -> simaccel.v0.Status
	4,  // 28: simaccel.v0.StepResponse.status:type_name -> simaccel.v0.Status
	4,  // 29: simaccel.v0.GetStatsResponse.status:type_name -> simaccel.v0.Status
	41, // 30: simaccel.v0.GetStatsResponse.device:type_name -> simaccel.v0.DeviceStats
	2,  // 31: simaccel.v0.DeviceStats.state:type_name -> simaccel.v0.DeviceState
	4,  // 32: simaccel.v0.ResetResponse.status:type_name -> simaccel.v0.Status
	10, // 33: simaccel.v0.ResetResponse.loaded:type_name -> simaccel.v0.ModelInfo
	6,  // 34: simaccel.v0.SimAccel.GetDeviceInfo:input_type -> simaccel.v0.GetDeviceInfoRequest
	12, // 35: simaccel.v0.SimAccel.LoadModel:input_type -> simaccel.v0.LoadModelRequest
	14, // 36: simaccel.v0.SimAccel.UnloadModel:input_type -> simaccel.v0.UnloadModelRequest
	17, // 37: simaccel.v0.SimAccel.LoadLoRA:input_type -> simaccel.v0.LoadLoRARequest
	19, // 38: simaccel.v0.SimAccel.UnloadLoRA:input_type -> simaccel.v0.UnloadLoRARequest
	27, // 39: simaccel.v0.SimAccel.AllocBlocks:input_type -> simaccel.v0.AllocBlocksRequest
	29, // 40: simaccel.v0.SimAccel.FreeBlocks:input_type -> simaccel.v0.FreeBlocksRequest
	33, // 41: simaccel.v0.SimAccel.OpenSeq:input_type -> simaccel.v0.OpenSeqRequest
	35, // 42: simaccel.v0.SimAccel.CloseSeq:input_type -> simaccel.v0.CloseSeqRequest
	37, // 43: simaccel.v0.SimAccel.Step:input_type -> simaccel.v0.StepRequest
	39, // 44: simaccel.v0.SimAccel.GetStats:input_type -> simaccel.v0.GetStatsRequest
	42, // 45: simaccel.v0.SimAccel.Reset:input_type -> simaccel.v0.ResetRequest
	21, // 46: simaccel.v0.SimAccel.ExportKV:input_type -> simaccel.v0.ExportKVRequest
	23, // 47: simaccel.v0.SimAccel.ImportKV:input_type -> simaccel.v0.ImportKVRequest
	25, // 48: simaccel.v0.SimAccel.ReleaseExport:input_type -> simaccel.v0.ReleaseExportRequest
	7,  // 49: simaccel.v0.SimAccel.GetDeviceInfo:output_type -> simaccel.v0.GetDeviceInfoResponse
	13, // 50: simaccel.v0.SimAccel.LoadModel:output_type -> simaccel.v0.LoadModelResponse
	15, // 51: simaccel.v0.SimAccel.UnloadModel:output_type -> simaccel.v0.UnloadModelResponse
	18, // 52: simaccel.v0.SimAccel.LoadLoRA:output_type -> simaccel.v0.LoadLoRAResponse
	20, // 53: simaccel.v0.SimAccel.UnloadLoRA:output_type -> simaccel.v0.UnloadLoRAResponse
	28, // 54: simaccel.v0.SimAccel.AllocBlocks:output_type -> simaccel.v0.AllocBlocksResponse
	30, // 55: simaccel.v0.SimAccel.FreeBlocks:output_type -> simaccel.v0.FreeBlocksResponse
	34, // 56: simaccel.v0.SimAccel.OpenSeq:output_type -> simaccel.v0.OpenSeqResponse
	36, // 57: simaccel.v0.SimAccel.CloseSeq:output_type -> simaccel.v0.CloseSeqResponse
	38, // 58: simaccel.v0.SimAccel.Step:output_type -> simaccel.v0.StepResponse
	40, // 59: simaccel.v0.SimAccel.GetStats:output_type -> simaccel.v0.GetStatsResponse
	43, // 60: simaccel.v0.SimAccel.Reset:output_type -> simaccel.v0.ResetResponse
	22, // 61: simaccel.v0.SimAccel.ExportKV:output_type -> simaccel.v0.ExportKVResponse
	24, // 62: simaccel.v0.SimAccel.ImportKV:output_type -> simaccel.v0.ImportKVResponse
	26, // 63: simaccel.v0.SimAccel.ReleaseExport:output_type -> simaccel.v0.ReleaseExportResponse
	49, // [49:64] is the sub-list for method output_type
	34, // [34:49] is the sub-list for method input_type
	34, // [34:34] is the sub-list for extension type_name
	34, // [34:34] is the sub-list for extension extendee
	0,  // [0:34] is the sub-list for field type_name
}

func init() { file_simaccel_proto_init() }
func file_simaccel_proto_init() {
	if File_simaccel_proto != nil {
		return
	}
	file_simaccel_proto_msgTypes[0].OneofWrappers = []any{}
	type x struct{}
	out := protoimpl.TypeBuilder{
		File: protoimpl.DescBuilder{
			GoPackagePath: reflect.TypeOf(x{}).PkgPath(),
			RawDescriptor: unsafe.Slice(unsafe.StringData(file_simaccel_proto_rawDesc), len(file_simaccel_proto_rawDesc)),
			NumEnums:      4,
			NumMessages:   40,
			NumExtensions: 0,
			NumServices:   1,
		},
		GoTypes:           file_simaccel_proto_goTypes,
		DependencyIndexes: file_simaccel_proto_depIdxs,
		EnumInfos:         file_simaccel_proto_enumTypes,
		MessageInfos:      file_simaccel_proto_msgTypes,
	}.Build()
	File_simaccel_proto = out.File
	file_simaccel_proto_goTypes = nil
	file_simaccel_proto_depIdxs = nil
}
