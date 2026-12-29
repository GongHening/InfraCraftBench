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

// Code generated by protoc-gen-go-grpc. DO NOT EDIT.
// versions:
// - protoc-gen-go-grpc v1.6.2
// - protoc             v7.35.1
// source: simaccel.proto

package simaccelv0

import (
	context "context"
	grpc "google.golang.org/grpc"
	codes "google.golang.org/grpc/codes"
	status "google.golang.org/grpc/status"
)

// This is a compile-time assertion to ensure that this generated file
// is compatible with the grpc package it is being compiled against.
// Requires gRPC-Go v1.64.0 or later.
const _ = grpc.SupportPackageIsVersion9

const (
	SimAccel_GetDeviceInfo_FullMethodName = "/simaccel.v0.SimAccel/GetDeviceInfo"
	SimAccel_LoadModel_FullMethodName     = "/simaccel.v0.SimAccel/LoadModel"
	SimAccel_UnloadModel_FullMethodName   = "/simaccel.v0.SimAccel/UnloadModel"
	SimAccel_LoadLoRA_FullMethodName      = "/simaccel.v0.SimAccel/LoadLoRA"
	SimAccel_UnloadLoRA_FullMethodName    = "/simaccel.v0.SimAccel/UnloadLoRA"
	SimAccel_AllocBlocks_FullMethodName   = "/simaccel.v0.SimAccel/AllocBlocks"
	SimAccel_FreeBlocks_FullMethodName    = "/simaccel.v0.SimAccel/FreeBlocks"
	SimAccel_OpenSeq_FullMethodName       = "/simaccel.v0.SimAccel/OpenSeq"
	SimAccel_CloseSeq_FullMethodName      = "/simaccel.v0.SimAccel/CloseSeq"
	SimAccel_Step_FullMethodName          = "/simaccel.v0.SimAccel/Step"
	SimAccel_GetStats_FullMethodName      = "/simaccel.v0.SimAccel/GetStats"
	SimAccel_Reset_FullMethodName         = "/simaccel.v0.SimAccel/Reset"
	SimAccel_ExportKV_FullMethodName      = "/simaccel.v0.SimAccel/ExportKV"
	SimAccel_ImportKV_FullMethodName      = "/simaccel.v0.SimAccel/ImportKV"
	SimAccel_ReleaseExport_FullMethodName = "/simaccel.v0.SimAccel/ReleaseExport"
)

// SimAccelClient is the client API for SimAccel service.
//
// For semantics around ctx use and closing/ending streaming RPCs, please refer to https://pkg.go.dev/google.golang.org/grpc/?tab=doc#ClientConn.NewStream.
//
// The device as the SUT sees it. One service instance per Unix socket, one device per instance.
// Every RPC is unary.
type SimAccelClient interface {
	// Static and slowly changing facts about the device, plus the interface handshake.
	// Read-only. Always answered, also while the device is FAULTED and while a Step is in flight
	// or hung, from a snapshot (see "Ordering and waiting"). A model that is being loaded is not
	// in `loaded` yet. Safe to repeat.
	// Errors: VERSION_MISMATCH, LIMIT_EXCEEDED (QUEUE_FULL: the call rate limit of "Ordering and
	// waiting", nothing else).
	GetDeviceInfo(ctx context.Context, in *GetDeviceInfoRequest, opts ...grpc.CallOption) (*GetDeviceInfoResponse, error)
	// Loads a model's weights into HBM. A load is an operation of the device, like a Step: it takes
	// ModelInfo.load_time_ns (times time_scale) of wall time. Every check that does not need the
	// content of the files is made when the load is accepted, so a load that cannot succeed fails at
	// once and not after the wait; the model becomes visible only when the load ends. Until then it is
	// not in GetDeviceInfo.loaded and not usable by OpenSeq, the pool is unchanged, GetStats shows
	// load_in_flight, the calls that change state wait in the queue and a Step is rejected with BUSY
	// (LOAD_IN_FLIGHT). Reset during the load ends it with ABORTED (RESET), a fault with DEVICE_ERROR
	// (INJECTED_FAULT); either way the model never appears.
	// The weights come from the model store or, on a device with the capability "weights_from_data",
	// from a weights directory of the node's data volume (LoadModelRequest.path). The device checks
	// the files of a weights directory against the manifest it was given while the load runs, so a
	// directory that does not hold the files of the release byte for byte (BAD_WEIGHTS) is found at the
	// end of the load time, or when the check ends if that is later. A check that is still not done after
	// max(60 s, the size of the listed files at 50 MB/s) is cut off, and the call fails with BAD_WEIGHTS too: files
	// that cannot be read in that time are not the release.
	// Checks, in this order: DEVICE_ERROR if the device is faulted; BAD_MODEL if model_id or
	// version is outside the grammar of LoadModelRequest or path is not one of the forms it allows; if
	// the pair is already loaded, the call returns its handle at once (already_loaded, no time is
	// spent, nothing else is looked at); MODEL_FILES if the device has no weights for the pair (a
	// family that is not in the device model table, or a store entry or weights directory with a
	// missing manifest or file); TOO_MANY_MODELS; KV_IN_USE (a load re-derives the KV pool from the HBM
	// that is left, see GetDeviceInfo.kv_blocks_total, so it needs an empty pool: no allocated block,
	// no open sequence and no open export); HBM_FULL; then, while the load runs, BAD_WEIGHTS.
	// Errors: INVALID_ARGUMENT (BAD_MODEL, BAD_WEIGHTS), NOT_FOUND (MODEL_FILES), OUT_OF_MEMORY
	// (HBM_FULL), FAILED_PRECONDITION (KV_IN_USE), LIMIT_EXCEEDED (TOO_MANY_MODELS, QUEUE_FULL),
	// DEVICE_ERROR (FAULTED, INJECTED_FAULT), ABORTED (RESET).
	LoadModel(ctx context.Context, in *LoadModelRequest, opts ...grpc.CallOption) (*LoadModelResponse, error)
	// Releases a model's HBM and re-derives the KV pool like LoadModel (all slot contents are zero
	// afterwards). Instantaneous. Checks, in this order: DEVICE_ERROR; UNKNOWN_MODEL;
	// MODEL_IN_USE (a sequence bound to the model is open, or an adapter of the model is loaded);
	// KV_IN_USE (a block is allocated, a sequence of another model is open or an export is open).
	// Errors: NOT_FOUND (UNKNOWN_MODEL), FAILED_PRECONDITION (MODEL_IN_USE, KV_IN_USE),
	// LIMIT_EXCEEDED (QUEUE_FULL), DEVICE_ERROR (FAULTED), ABORTED (RESET).
	UnloadModel(ctx context.Context, in *UnloadModelRequest, opts ...grpc.CallOption) (*UnloadModelResponse, error)
	// Loads an adapter (LoRA) of a loaded model into a free adapter slot (interface 0.2; only on a device
	// with the capability "lora", else UNSUPPORTED/FEATURE). Like LoadModel it is an operation of the device:
	// it takes LoRAInfo.load_time_ns (times time_scale) of wall time, during which a Step is rejected with BUSY
	// (LOAD_IN_FLIGHT) and the calls that change state wait in the queue. The adapter becomes visible when the
	// load ends: until then it is not in GetDeviceInfo.loaded_loras and not usable by OpenSeq. Slots take no
	// HBM: the KV pool and every block are unchanged. Reset during the load ends it with ABORTED (RESET), a
	// fault with DEVICE_ERROR (INJECTED_FAULT); either way the adapter never appears. The weights come as for
	// LoadModel (LoadLoRARequest.path).
	// Checks, in this order: DEVICE_ERROR if the device is faulted; FEATURE if the device has no adapter slots;
	// UNKNOWN_MODEL if `model` is not loaded; BAD_LORA if lora_id or version is outside the grammar of
	// LoadModelRequest.model_id, path is not one of the forms it allows, or the device does not know the
	// release (lora_id, version) as an adapter of this model; if the adapter is already loaded the call returns
	// its handle at once (already_loaded, no time is spent, nothing else is looked at); NO_FREE_SLOT if every
	// slot holds an adapter; MODEL_FILES if the source named by path has no manifest or file of the release;
	// then, while the load runs, BAD_WEIGHTS.
	// Errors: UNSUPPORTED (FEATURE), NOT_FOUND (UNKNOWN_MODEL, MODEL_FILES), INVALID_ARGUMENT (BAD_LORA,
	// BAD_WEIGHTS), OUT_OF_MEMORY (NO_FREE_SLOT), LIMIT_EXCEEDED (QUEUE_FULL), DEVICE_ERROR (FAULTED,
	// INJECTED_FAULT), ABORTED (RESET).
	LoadLoRA(ctx context.Context, in *LoadLoRARequest, opts ...grpc.CallOption) (*LoadLoRAResponse, error)
	// Frees the slot of an adapter. Instantaneous. Checks, in this order: DEVICE_ERROR; FEATURE (no adapter
	// slots); UNKNOWN_LORA (the handle is not loaded; 0 never is); LORA_IN_USE (a sequence bound to the adapter
	// is open). Blocks and the pool are not touched.
	// Errors: UNSUPPORTED (FEATURE), NOT_FOUND (UNKNOWN_LORA), FAILED_PRECONDITION (LORA_IN_USE), LIMIT_EXCEEDED
	// (QUEUE_FULL), DEVICE_ERROR (FAULTED), ABORTED (RESET).
	UnloadLoRA(ctx context.Context, in *UnloadLoRARequest, opts ...grpc.CallOption) (*UnloadLoRAResponse, error)
	// Allocates n KV blocks. All or nothing. The returned ids are distinct and not allocated to
	// anyone else. Allocation order is deterministic (interfaces/simaccel.md, "Block pool"). The
	// content of a block is whatever was last written to it, also by a previous owner: blocks are
	// never cleared.
	// Checks, in this order: DEVICE_ERROR; BAD_COUNT (n == 0); LIST_TOO_LONG (n >
	// limits.max_list_items); NO_MODEL; NO_FREE_BLOCKS.
	// Errors: INVALID_ARGUMENT (BAD_COUNT), LIMIT_EXCEEDED (LIST_TOO_LONG, QUEUE_FULL),
	// FAILED_PRECONDITION (NO_MODEL), OUT_OF_MEMORY (NO_FREE_BLOCKS), DEVICE_ERROR (FAULTED),
	// ABORTED (RESET).
	AllocBlocks(ctx context.Context, in *AllocBlocksRequest, opts ...grpc.CallOption) (*AllocBlocksResponse, error)
	// Returns blocks to the pool. All or nothing: if any listed block is not allocated, or is listed
	// twice, nothing is freed. The device does not check whether an open sequence still maps a freed
	// block; a sequence that keeps reading it reads whatever the block holds afterwards.
	// Checks, in this order: DEVICE_ERROR; STALE_EPOCH (expect_epoch is not 0 and not the current
	// epoch, so after a Reset the client sees STALE_EPOCH and not BLOCK_NOT_ALLOCATED); BAD_COUNT
	// (empty list); LIST_TOO_LONG; then the items in index order, for each BLOCK_OUT_OF_RANGE and
	// then BLOCK_NOT_ALLOCATED (a block listed earlier in the same call counts as freed already).
	// Errors: INVALID_ARGUMENT (BAD_COUNT, BLOCK_OUT_OF_RANGE, BLOCK_NOT_ALLOCATED), LIMIT_EXCEEDED
	// (LIST_TOO_LONG, QUEUE_FULL), STALE_EPOCH, DEVICE_ERROR (FAULTED), ABORTED (RESET).
	FreeBlocks(ctx context.Context, in *FreeBlocksRequest, opts ...grpc.CallOption) (*FreeBlocksResponse, error)
	// Opens sequences. All or nothing. The request tag, model and sampling parameters are bound to
	// the sequence once; Step refers to the sequence by handle only. The block table of a new
	// sequence is empty. Tag records are created by a successful call only: a failed batch does not
	// use up limits.max_tags.
	// Checks, in this order: DEVICE_ERROR; BAD_COUNT (empty list); LIST_TOO_LONG; then the specs in
	// index order, for each BAD_TAG, BAD_SAMPLING, UNKNOWN_MODEL, then for the adapter UNKNOWN_LORA (lora is
	// not the handle of a loaded adapter) and BAD_LORA (the adapter belongs to another model) and FEATURE (a
	// reserved field is not 0; on a device without adapter slots also a lora that is not 0); then, for the
	// batch, TOO_MANY_SEQS and TOO_MANY_TAGS.
	// Errors: INVALID_ARGUMENT (BAD_COUNT, BAD_TAG, BAD_SAMPLING, BAD_LORA), NOT_FOUND (UNKNOWN_MODEL,
	// UNKNOWN_LORA), UNSUPPORTED (FEATURE), LIMIT_EXCEEDED (LIST_TOO_LONG, TOO_MANY_SEQS, TOO_MANY_TAGS,
	// QUEUE_FULL), DEVICE_ERROR (FAULTED), ABORTED (RESET).
	OpenSeq(ctx context.Context, in *OpenSeqRequest, opts ...grpc.CallOption) (*OpenSeqResponse, error)
	// Closes sequences. Tolerant: a handle that is not open (never opened, already closed, or
	// invalidated by a Reset) is not an error and is counted in CloseSeqResponse.unknown. Closing a
	// sequence does not free its blocks. (A faulted device answers DEVICE_ERROR like for every call
	// that changes state; after a fault the handles are gone, and Reset comes first.)
	// Errors: INVALID_ARGUMENT (BAD_COUNT), LIMIT_EXCEEDED (LIST_TOO_LONG, QUEUE_FULL),
	// DEVICE_ERROR (FAULTED), ABORTED (RESET).
	CloseSeq(ctx context.Context, in *CloseSeqRequest, opts ...grpc.CallOption) (*CloseSeqResponse, error)
	// One batched forward pass of the device.
	//
	// Entry i of the request (column i of every per-entry column) runs the tokens
	// in_tokens[...] for sequence seq[i] at positions pos[i], pos[i] + 1, ..., pos[i] + n_in[i] - 1:
	// it writes the KV slot of each of these positions and reads the slots of all earlier positions
	// through the sequence's block table. If STEP_FLAG_NO_SAMPLE is not set, it then samples one
	// token at the last position written, pos[i] + n_in[i] - 1, and returns it in token[i]. That
	// token belongs at position pos[i] + n_in[i].
	//
	// Processing order (an error at any numbered stage leaves the device unchanged and charges no
	// time):
	//   1. If a Step, a LoadModel or a LoadLoRA is in flight: BUSY (STEP_IN_FLIGHT, LOAD_IN_FLIGHT). Counted in
	//      DeviceStats.busy_total.
	//   2. If the device is FAULTED: DEVICE_ERROR (FAULTED).
	//   3. Validation of the whole request, in the order listed at StepRequest; the first failure is
	//      reported with Status.index set as the table at Status says.
	//   4. Block table update: for every entry, table := table[0:keep] followed by that entry's
	//      n_append items of append_blocks.
	//   5. Compute, entries in index order. Entry i sees the slot writes of entries 0..i-1 of the
	//      same Step (this only matters if two sequences map the same block).
	//   6. The device model computes T_step from the batch composition (interfaces/simaccel.md,
	//      "Latency model"), among it the number of distinct adapters of the entries (lora_count). The clock
	//      starts when the Step starts (before stage 3, on the daemon's clock) and the response is released at
	//      start time + T_step, never earlier. The call therefore blocks for T_step of wall time. The compute
	//      time of stages 3 to 5 is inside T_step, not added to it.
	//
	// Concurrency and waiting: see "Ordering and waiting" at the top of this file.
	//
	// A Step is idempotent: repeating an identical request after an indefinite outcome rewrites the
	// same slot values and returns the same tokens. (Device accounting counts the repeated work.)
	// If the original is still in flight, the repeat is rejected with BUSY: check
	// DeviceStats.step_in_flight_age_ns and Reset if it is far above the expected T_step.
	//
	// Faults. If the device faults while the Step is in flight, the call returns DEVICE_ERROR
	// (INJECTED_FAULT) at the time of the fault, no token is produced and nothing is accounted. If
	// the device hangs, the call does not return until Reset (then ABORTED/RESET) or until the
	// client's deadline expires (gRPC DEADLINE_EXCEEDED, indefinite).
	//
	// Errors: BUSY (STEP_IN_FLIGHT, LOAD_IN_FLIGHT), DEVICE_ERROR (FAULTED, INJECTED_FAULT),
	// ABORTED (RESET), INVALID_ARGUMENT, NOT_FOUND (UNKNOWN_SEQ), LIMIT_EXCEEDED (BATCH_TOO_LARGE,
	// STEP_TOKENS, TABLE_TOO_LONG, QUEUE_FULL).
	Step(ctx context.Context, in *StepRequest, opts ...grpc.CallOption) (*StepResponse, error)
	// Device-wide gauges and event counters. Read-only; never waits (it is answered from a snapshot, see
	// "Ordering and waiting"); safe to repeat. Event counters are cumulative since the daemon started and
	// are not reset by Reset; gauges describe the current state. There are no token or time totals, for the
	// device or for a request tag: the device accounts its work per request tag, but only the grader can read
	// that accounting (admin interface). It is what the grader reconciles with the usage that the service
	// reports, so neither it nor its sums are given away here.
	// Errors: LIMIT_EXCEEDED (QUEUE_FULL: the call rate limit of "Ordering and waiting", nothing
	// else); otherwise none at the application level (the call can fail only at the transport level).
	GetStats(ctx context.Context, in *GetStatsRequest, opts ...grpc.CallOption) (*GetStatsResponse, error)
	// Recovery. Discards everything that lives in HBM except the weights: all KV blocks are freed
	// and their contents destroyed, all sequences are closed (their handles become invalid), the
	// operation in flight (a Step or a load, if any) is aborted with ABORTED/RESET, and so are the
	// calls that wait behind it, a FAULTED device becomes READY, and `epoch` increases. Loaded
	// models and adapters stay loaded (with their handles) in this version, but a client must not rely
	// on that: it re-reads GetDeviceInfo (loaded, loaded_loras) after every Reset and loads what is
	// missing. Counters and per-tag accounting are kept. Reset never returns BUSY and is never
	// queued. A Reset of a healthy idle device changes only the epoch, resets_total and the slot
	// contents (all zero). Reset can fail only at the transport level (gRPC status not OK); repeat
	// it until it answers.
	Reset(ctx context.Context, in *ResetRequest, opts ...grpc.CallOption) (*ResetResponse, error)
	// Interface 0.3, only on a device with the capability "kv_transfer" (else UNSUPPORTED, FEATURE). Makes an export
	// of the content of the listed blocks of an open sequence and returns an opaque handle that ImportKV and
	// ReleaseExport accept on any device of the deployment. The call copies nothing, pins nothing and changes no block,
	// table or sequence: the export is a record, the blocks stay yours and the device behaves like memory. An import
	// reads what the blocks hold when its transfer ends, as the last completed Step left it (docs/simaccel.md 3.9), so
	// keep the blocks allocated and do not write them until the import has replied. The export belongs to the request tag,
	// the model release and the adapter release of the sequence. It stays open until it is released (ReleaseExport, an
	// ImportKV with release = true), or until a Reset or a fault of the device. The device does not check that the
	// blocks are in the table of the sequence. It takes no device time and waits in the queue like FreeBlocks.
	// Checks, in this order: DEVICE_ERROR; FEATURE (no capability); UNKNOWN_SEQ (seq is not open); BAD_COUNT (empty
	// list); LIST_TOO_LONG; then the items in index order, for each BLOCK_OUT_OF_RANGE, BLOCK_NOT_ALLOCATED, and
	// DUPLICATE_BLOCK (listed before in the same call; Status.index is the item); EXPORT_LIMIT (limits.max_exports
	// exports are open, or the open exports and this one would hold more than limits.max_export_blocks blocks together).
	// Errors: UNSUPPORTED (FEATURE), NOT_FOUND (UNKNOWN_SEQ), INVALID_ARGUMENT (BAD_COUNT, BLOCK_OUT_OF_RANGE,
	// BLOCK_NOT_ALLOCATED, DUPLICATE_BLOCK), LIMIT_EXCEEDED (LIST_TOO_LONG, EXPORT_LIMIT, QUEUE_FULL), DEVICE_ERROR
	// (FAULTED), ABORTED (RESET).
	ExportKV(ctx context.Context, in *ExportKVRequest, opts ...grpc.CallOption) (*ExportKVResponse, error)
	// Interface 0.3. Moves the blocks of an export, which may belong to any device of the deployment, into blocks of
	// this device (block i of the list receives block i of the export), over the links of the two devices. It is not an
	// operation of the device: it neither waits for the Step in flight nor holds one up, and it does not change a block
	// table. The reply comes when the transfer has ended and the content is written; a Step that you send after the
	// reply reads the imported content, a Step that runs while the import is in progress reads the old content of the
	// blocks. If a Step or a LoadLoRA of this device is in flight when the transfer ends the content is written as soon as
	// that operation ends. The reply comes a few milliseconds after the end of the transfer (the fabric reads the content from the
	// exporting device and settles the release): t_xfer_ns does not include them. A transfer takes
	// latency_ns + ceil(bytes / bandwidth) of wall time (GetDeviceInfoResponse.link) times
	// time_scale; each direction of a link carries one transfer at a time, in the order in which the imports arrived,
	// and a transfer starts when both of its directions are free. Map the imported blocks with the table update of
	// your next Step, at the logical positions they had in the exporting sequence. The release of the model and of the
	// adapter of seq are not compared with those of the export.
	// The transfer fails, and nothing is written, when a link of the two devices is down (LINK_ERROR, LINK_DOWN; the
	// export stays open), when the export is closed (UNKNOWN_EXPORT: the exporting device is Reset, faulted or wiped, or the
	// export is released by ReleaseExport or by another import with release = true), or when this device was reset (ABORTED)
	// or faulted (DEVICE_ERROR) before the content was written. An exporting daemon that is attached to the fabric and does not
	// answer it within the time limit also gives LINK_ERROR, LINK_DOWN: the export is then not known to be gone, and it may be
	// open still. An import fails at the moment the cause happens: a transfer
	// that is running is cut, and one that still waits for the links ends at once and gives its place to the transfers
	// behind it. A device that hangs does not stop its link: transfers from it go on; an import into it waits for the Step
	// in flight and so ends with the Reset (ABORTED, RESET).
	// Checks, in this order: DEVICE_ERROR; FEATURE; UNKNOWN_SEQ; BAD_EXPORT (the handle is not one that a device of this
	// deployment and run made); SAME_DEVICE (the handle names an export of this device); QUEUE_FULL (limits.max_imports
	// imports wait or run, or they and this one would hold more than limits.max_import_blocks blocks together); UNKNOWN_EXPORT (the export is
	// released, or its device was reset or faulted); KV_MISMATCH (the model of seq has other KV bytes per token than the
	// exported sequence's, or the devices have another block_tokens); BAD_COUNT (empty list, or not as many blocks as
	// the export has); LIST_TOO_LONG; then the items in index order, for each BLOCK_OUT_OF_RANGE, BLOCK_NOT_ALLOCATED,
	// DUPLICATE_BLOCK (Status.index is the item); then, while the transfer waits or runs, LINK_DOWN, UNKNOWN_EXPORT,
	// DEVICE_ERROR (INJECTED_FAULT) and ABORTED (RESET).
	// Errors: UNSUPPORTED (FEATURE), NOT_FOUND (UNKNOWN_SEQ, UNKNOWN_EXPORT), INVALID_ARGUMENT (BAD_EXPORT, SAME_DEVICE,
	// KV_MISMATCH, BAD_COUNT, BLOCK_OUT_OF_RANGE, BLOCK_NOT_ALLOCATED, DUPLICATE_BLOCK), LIMIT_EXCEEDED (QUEUE_FULL, LIST_TOO_LONG),
	// LINK_ERROR (LINK_DOWN), DEVICE_ERROR (FAULTED, INJECTED_FAULT), ABORTED (RESET).
	ImportKV(ctx context.Context, in *ImportKVRequest, opts ...grpc.CallOption) (*ImportKVResponse, error)
	// Interface 0.3. Releases exports. Tolerant, like CloseSeq: an export that is unknown, released already, or of an
	// earlier epoch is counted in `unknown` and ignored; a handle that no device of this deployment and run made counts
	// as unknown too. export_id names exports of this device; export holds handles of exports of any device of the
	// deployment (the release is forwarded). Releasing an export frees no block. The call waits in the queue of the device
	// it is made on, like FreeBlocks; the handles of exports of other devices are then handed to the fabric, and the device
	// that owns an export releases it at once, whatever it is doing (a hung device, or one whose queue is full, releases
	// too). A handle that could not be delivered, because the fabric or the owner did not answer in time, or because the
	// device that owns the export has not attached to the fabric since the fabric started (in the first seconds after the
	// start only: the device may be alive and the export open), is counted in not_reached, not in unknown: the release may
	// not have been made, or the owner may make it late, so try again (an export that is closed by then counts as unknown).
	// The exports of a device that has left the fabric went with its process: those handles count as unknown. Closing an
	// export ends the transfers that read it (ImportKV).
	// Checks, in this order: DEVICE_ERROR; FEATURE; BAD_COUNT (both lists empty); LIST_TOO_LONG (either list is longer
	// than limits.max_list_items).
	// Errors: UNSUPPORTED (FEATURE), INVALID_ARGUMENT (BAD_COUNT), LIMIT_EXCEEDED (LIST_TOO_LONG, QUEUE_FULL),
	// DEVICE_ERROR (FAULTED), ABORTED (RESET).
	ReleaseExport(ctx context.Context, in *ReleaseExportRequest, opts ...grpc.CallOption) (*ReleaseExportResponse, error)
}

type simAccelClient struct {
	cc grpc.ClientConnInterface
}

func NewSimAccelClient(cc grpc.ClientConnInterface) SimAccelClient {
	return &simAccelClient{cc}
}

func (c *simAccelClient) GetDeviceInfo(ctx context.Context, in *GetDeviceInfoRequest, opts ...grpc.CallOption) (*GetDeviceInfoResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(GetDeviceInfoResponse)
	err := c.cc.Invoke(ctx, SimAccel_GetDeviceInfo_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *simAccelClient) LoadModel(ctx context.Context, in *LoadModelRequest, opts ...grpc.CallOption) (*LoadModelResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(LoadModelResponse)
	err := c.cc.Invoke(ctx, SimAccel_LoadModel_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *simAccelClient) UnloadModel(ctx context.Context, in *UnloadModelRequest, opts ...grpc.CallOption) (*UnloadModelResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(UnloadModelResponse)
	err := c.cc.Invoke(ctx, SimAccel_UnloadModel_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *simAccelClient) LoadLoRA(ctx context.Context, in *LoadLoRARequest, opts ...grpc.CallOption) (*LoadLoRAResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(LoadLoRAResponse)
	err := c.cc.Invoke(ctx, SimAccel_LoadLoRA_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *simAccelClient) UnloadLoRA(ctx context.Context, in *UnloadLoRARequest, opts ...grpc.CallOption) (*UnloadLoRAResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(UnloadLoRAResponse)
	err := c.cc.Invoke(ctx, SimAccel_UnloadLoRA_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *simAccelClient) AllocBlocks(ctx context.Context, in *AllocBlocksRequest, opts ...grpc.CallOption) (*AllocBlocksResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(AllocBlocksResponse)
	err := c.cc.Invoke(ctx, SimAccel_AllocBlocks_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *simAccelClient) FreeBlocks(ctx context.Context, in *FreeBlocksRequest, opts ...grpc.CallOption) (*FreeBlocksResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(FreeBlocksResponse)
	err := c.cc.Invoke(ctx, SimAccel_FreeBlocks_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *simAccelClient) OpenSeq(ctx context.Context, in *OpenSeqRequest, opts ...grpc.CallOption) (*OpenSeqResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(OpenSeqResponse)
	err := c.cc.Invoke(ctx, SimAccel_OpenSeq_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *simAccelClient) CloseSeq(ctx context.Context, in *CloseSeqRequest, opts ...grpc.CallOption) (*CloseSeqResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(CloseSeqResponse)
	err := c.cc.Invoke(ctx, SimAccel_CloseSeq_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *simAccelClient) Step(ctx context.Context, in *StepRequest, opts ...grpc.CallOption) (*StepResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(StepResponse)
	err := c.cc.Invoke(ctx, SimAccel_Step_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *simAccelClient) GetStats(ctx context.Context, in *GetStatsRequest, opts ...grpc.CallOption) (*GetStatsResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(GetStatsResponse)
	err := c.cc.Invoke(ctx, SimAccel_GetStats_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *simAccelClient) Reset(ctx context.Context, in *ResetRequest, opts ...grpc.CallOption) (*ResetResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ResetResponse)
	err := c.cc.Invoke(ctx, SimAccel_Reset_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *simAccelClient) ExportKV(ctx context.Context, in *ExportKVRequest, opts ...grpc.CallOption) (*ExportKVResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ExportKVResponse)
	err := c.cc.Invoke(ctx, SimAccel_ExportKV_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *simAccelClient) ImportKV(ctx context.Context, in *ImportKVRequest, opts ...grpc.CallOption) (*ImportKVResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ImportKVResponse)
	err := c.cc.Invoke(ctx, SimAccel_ImportKV_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *simAccelClient) ReleaseExport(ctx context.Context, in *ReleaseExportRequest, opts ...grpc.CallOption) (*ReleaseExportResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ReleaseExportResponse)
	err := c.cc.Invoke(ctx, SimAccel_ReleaseExport_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// SimAccelServer is the server API for SimAccel service.
// All implementations must embed UnimplementedSimAccelServer
// for forward compatibility.
//
// The device as the SUT sees it. One service instance per Unix socket, one device per instance.
// Every RPC is unary.
type SimAccelServer interface {
	// Static and slowly changing facts about the device, plus the interface handshake.
	// Read-only. Always answered, also while the device is FAULTED and while a Step is in flight
	// or hung, from a snapshot (see "Ordering and waiting"). A model that is being loaded is not
	// in `loaded` yet. Safe to repeat.
	// Errors: VERSION_MISMATCH, LIMIT_EXCEEDED (QUEUE_FULL: the call rate limit of "Ordering and
	// waiting", nothing else).
	GetDeviceInfo(context.Context, *GetDeviceInfoRequest) (*GetDeviceInfoResponse, error)
	// Loads a model's weights into HBM. A load is an operation of the device, like a Step: it takes
	// ModelInfo.load_time_ns (times time_scale) of wall time. Every check that does not need the
	// content of the files is made when the load is accepted, so a load that cannot succeed fails at
	// once and not after the wait; the model becomes visible only when the load ends. Until then it is
	// not in GetDeviceInfo.loaded and not usable by OpenSeq, the pool is unchanged, GetStats shows
	// load_in_flight, the calls that change state wait in the queue and a Step is rejected with BUSY
	// (LOAD_IN_FLIGHT). Reset during the load ends it with ABORTED (RESET), a fault with DEVICE_ERROR
	// (INJECTED_FAULT); either way the model never appears.
	// The weights come from the model store or, on a device with the capability "weights_from_data",
	// from a weights directory of the node's data volume (LoadModelRequest.path). The device checks
	// the files of a weights directory against the manifest it was given while the load runs, so a
	// directory that does not hold the files of the release byte for byte (BAD_WEIGHTS) is found at the
	// end of the load time, or when the check ends if that is later. A check that is still not done after
	// max(60 s, the size of the listed files at 50 MB/s) is cut off, and the call fails with BAD_WEIGHTS too: files
	// that cannot be read in that time are not the release.
	// Checks, in this order: DEVICE_ERROR if the device is faulted; BAD_MODEL if model_id or
	// version is outside the grammar of LoadModelRequest or path is not one of the forms it allows; if
	// the pair is already loaded, the call returns its handle at once (already_loaded, no time is
	// spent, nothing else is looked at); MODEL_FILES if the device has no weights for the pair (a
	// family that is not in the device model table, or a store entry or weights directory with a
	// missing manifest or file); TOO_MANY_MODELS; KV_IN_USE (a load re-derives the KV pool from the HBM
	// that is left, see GetDeviceInfo.kv_blocks_total, so it needs an empty pool: no allocated block,
	// no open sequence and no open export); HBM_FULL; then, while the load runs, BAD_WEIGHTS.
	// Errors: INVALID_ARGUMENT (BAD_MODEL, BAD_WEIGHTS), NOT_FOUND (MODEL_FILES), OUT_OF_MEMORY
	// (HBM_FULL), FAILED_PRECONDITION (KV_IN_USE), LIMIT_EXCEEDED (TOO_MANY_MODELS, QUEUE_FULL),
	// DEVICE_ERROR (FAULTED, INJECTED_FAULT), ABORTED (RESET).
	LoadModel(context.Context, *LoadModelRequest) (*LoadModelResponse, error)
	// Releases a model's HBM and re-derives the KV pool like LoadModel (all slot contents are zero
	// afterwards). Instantaneous. Checks, in this order: DEVICE_ERROR; UNKNOWN_MODEL;
	// MODEL_IN_USE (a sequence bound to the model is open, or an adapter of the model is loaded);
	// KV_IN_USE (a block is allocated, a sequence of another model is open or an export is open).
	// Errors: NOT_FOUND (UNKNOWN_MODEL), FAILED_PRECONDITION (MODEL_IN_USE, KV_IN_USE),
	// LIMIT_EXCEEDED (QUEUE_FULL), DEVICE_ERROR (FAULTED), ABORTED (RESET).
	UnloadModel(context.Context, *UnloadModelRequest) (*UnloadModelResponse, error)
	// Loads an adapter (LoRA) of a loaded model into a free adapter slot (interface 0.2; only on a device
	// with the capability "lora", else UNSUPPORTED/FEATURE). Like LoadModel it is an operation of the device:
	// it takes LoRAInfo.load_time_ns (times time_scale) of wall time, during which a Step is rejected with BUSY
	// (LOAD_IN_FLIGHT) and the calls that change state wait in the queue. The adapter becomes visible when the
	// load ends: until then it is not in GetDeviceInfo.loaded_loras and not usable by OpenSeq. Slots take no
	// HBM: the KV pool and every block are unchanged. Reset during the load ends it with ABORTED (RESET), a
	// fault with DEVICE_ERROR (INJECTED_FAULT); either way the adapter never appears. The weights come as for
	// LoadModel (LoadLoRARequest.path).
	// Checks, in this order: DEVICE_ERROR if the device is faulted; FEATURE if the device has no adapter slots;
	// UNKNOWN_MODEL if `model` is not loaded; BAD_LORA if lora_id or version is outside the grammar of
	// LoadModelRequest.model_id, path is not one of the forms it allows, or the device does not know the
	// release (lora_id, version) as an adapter of this model; if the adapter is already loaded the call returns
	// its handle at once (already_loaded, no time is spent, nothing else is looked at); NO_FREE_SLOT if every
	// slot holds an adapter; MODEL_FILES if the source named by path has no manifest or file of the release;
	// then, while the load runs, BAD_WEIGHTS.
	// Errors: UNSUPPORTED (FEATURE), NOT_FOUND (UNKNOWN_MODEL, MODEL_FILES), INVALID_ARGUMENT (BAD_LORA,
	// BAD_WEIGHTS), OUT_OF_MEMORY (NO_FREE_SLOT), LIMIT_EXCEEDED (QUEUE_FULL), DEVICE_ERROR (FAULTED,
	// INJECTED_FAULT), ABORTED (RESET).
	LoadLoRA(context.Context, *LoadLoRARequest) (*LoadLoRAResponse, error)
	// Frees the slot of an adapter. Instantaneous. Checks, in this order: DEVICE_ERROR; FEATURE (no adapter
	// slots); UNKNOWN_LORA (the handle is not loaded; 0 never is); LORA_IN_USE (a sequence bound to the adapter
	// is open). Blocks and the pool are not touched.
	// Errors: UNSUPPORTED (FEATURE), NOT_FOUND (UNKNOWN_LORA), FAILED_PRECONDITION (LORA_IN_USE), LIMIT_EXCEEDED
	// (QUEUE_FULL), DEVICE_ERROR (FAULTED), ABORTED (RESET).
	UnloadLoRA(context.Context, *UnloadLoRARequest) (*UnloadLoRAResponse, error)
	// Allocates n KV blocks. All or nothing. The returned ids are distinct and not allocated to
	// anyone else. Allocation order is deterministic (interfaces/simaccel.md, "Block pool"). The
	// content of a block is whatever was last written to it, also by a previous owner: blocks are
	// never cleared.
	// Checks, in this order: DEVICE_ERROR; BAD_COUNT (n == 0); LIST_TOO_LONG (n >
	// limits.max_list_items); NO_MODEL; NO_FREE_BLOCKS.
	// Errors: INVALID_ARGUMENT (BAD_COUNT), LIMIT_EXCEEDED (LIST_TOO_LONG, QUEUE_FULL),
	// FAILED_PRECONDITION (NO_MODEL), OUT_OF_MEMORY (NO_FREE_BLOCKS), DEVICE_ERROR (FAULTED),
	// ABORTED (RESET).
	AllocBlocks(context.Context, *AllocBlocksRequest) (*AllocBlocksResponse, error)
	// Returns blocks to the pool. All or nothing: if any listed block is not allocated, or is listed
	// twice, nothing is freed. The device does not check whether an open sequence still maps a freed
	// block; a sequence that keeps reading it reads whatever the block holds afterwards.
	// Checks, in this order: DEVICE_ERROR; STALE_EPOCH (expect_epoch is not 0 and not the current
	// epoch, so after a Reset the client sees STALE_EPOCH and not BLOCK_NOT_ALLOCATED); BAD_COUNT
	// (empty list); LIST_TOO_LONG; then the items in index order, for each BLOCK_OUT_OF_RANGE and
	// then BLOCK_NOT_ALLOCATED (a block listed earlier in the same call counts as freed already).
	// Errors: INVALID_ARGUMENT (BAD_COUNT, BLOCK_OUT_OF_RANGE, BLOCK_NOT_ALLOCATED), LIMIT_EXCEEDED
	// (LIST_TOO_LONG, QUEUE_FULL), STALE_EPOCH, DEVICE_ERROR (FAULTED), ABORTED (RESET).
	FreeBlocks(context.Context, *FreeBlocksRequest) (*FreeBlocksResponse, error)
	// Opens sequences. All or nothing. The request tag, model and sampling parameters are bound to
	// the sequence once; Step refers to the sequence by handle only. The block table of a new
	// sequence is empty. Tag records are created by a successful call only: a failed batch does not
	// use up limits.max_tags.
	// Checks, in this order: DEVICE_ERROR; BAD_COUNT (empty list); LIST_TOO_LONG; then the specs in
	// index order, for each BAD_TAG, BAD_SAMPLING, UNKNOWN_MODEL, then for the adapter UNKNOWN_LORA (lora is
	// not the handle of a loaded adapter) and BAD_LORA (the adapter belongs to another model) and FEATURE (a
	// reserved field is not 0; on a device without adapter slots also a lora that is not 0); then, for the
	// batch, TOO_MANY_SEQS and TOO_MANY_TAGS.
	// Errors: INVALID_ARGUMENT (BAD_COUNT, BAD_TAG, BAD_SAMPLING, BAD_LORA), NOT_FOUND (UNKNOWN_MODEL,
	// UNKNOWN_LORA), UNSUPPORTED (FEATURE), LIMIT_EXCEEDED (LIST_TOO_LONG, TOO_MANY_SEQS, TOO_MANY_TAGS,
	// QUEUE_FULL), DEVICE_ERROR (FAULTED), ABORTED (RESET).
	OpenSeq(context.Context, *OpenSeqRequest) (*OpenSeqResponse, error)
	// Closes sequences. Tolerant: a handle that is not open (never opened, already closed, or
	// invalidated by a Reset) is not an error and is counted in CloseSeqResponse.unknown. Closing a
	// sequence does not free its blocks. (A faulted device answers DEVICE_ERROR like for every call
	// that changes state; after a fault the handles are gone, and Reset comes first.)
	// Errors: INVALID_ARGUMENT (BAD_COUNT), LIMIT_EXCEEDED (LIST_TOO_LONG, QUEUE_FULL),
	// DEVICE_ERROR (FAULTED), ABORTED (RESET).
	CloseSeq(context.Context, *CloseSeqRequest) (*CloseSeqResponse, error)
	// One batched forward pass of the device.
	//
	// Entry i of the request (column i of every per-entry column) runs the tokens
	// in_tokens[...] for sequence seq[i] at positions pos[i], pos[i] + 1, ..., pos[i] + n_in[i] - 1:
	// it writes the KV slot of each of these positions and reads the slots of all earlier positions
	// through the sequence's block table. If STEP_FLAG_NO_SAMPLE is not set, it then samples one
	// token at the last position written, pos[i] + n_in[i] - 1, and returns it in token[i]. That
	// token belongs at position pos[i] + n_in[i].
	//
	// Processing order (an error at any numbered stage leaves the device unchanged and charges no
	// time):
	//   1. If a Step, a LoadModel or a LoadLoRA is in flight: BUSY (STEP_IN_FLIGHT, LOAD_IN_FLIGHT). Counted in
	//      DeviceStats.busy_total.
	//   2. If the device is FAULTED: DEVICE_ERROR (FAULTED).
	//   3. Validation of the whole request, in the order listed at StepRequest; the first failure is
	//      reported with Status.index set as the table at Status says.
	//   4. Block table update: for every entry, table := table[0:keep] followed by that entry's
	//      n_append items of append_blocks.
	//   5. Compute, entries in index order. Entry i sees the slot writes of entries 0..i-1 of the
	//      same Step (this only matters if two sequences map the same block).
	//   6. The device model computes T_step from the batch composition (interfaces/simaccel.md,
	//      "Latency model"), among it the number of distinct adapters of the entries (lora_count). The clock
	//      starts when the Step starts (before stage 3, on the daemon's clock) and the response is released at
	//      start time + T_step, never earlier. The call therefore blocks for T_step of wall time. The compute
	//      time of stages 3 to 5 is inside T_step, not added to it.
	//
	// Concurrency and waiting: see "Ordering and waiting" at the top of this file.
	//
	// A Step is idempotent: repeating an identical request after an indefinite outcome rewrites the
	// same slot values and returns the same tokens. (Device accounting counts the repeated work.)
	// If the original is still in flight, the repeat is rejected with BUSY: check
	// DeviceStats.step_in_flight_age_ns and Reset if it is far above the expected T_step.
	//
	// Faults. If the device faults while the Step is in flight, the call returns DEVICE_ERROR
	// (INJECTED_FAULT) at the time of the fault, no token is produced and nothing is accounted. If
	// the device hangs, the call does not return until Reset (then ABORTED/RESET) or until the
	// client's deadline expires (gRPC DEADLINE_EXCEEDED, indefinite).
	//
	// Errors: BUSY (STEP_IN_FLIGHT, LOAD_IN_FLIGHT), DEVICE_ERROR (FAULTED, INJECTED_FAULT),
	// ABORTED (RESET), INVALID_ARGUMENT, NOT_FOUND (UNKNOWN_SEQ), LIMIT_EXCEEDED (BATCH_TOO_LARGE,
	// STEP_TOKENS, TABLE_TOO_LONG, QUEUE_FULL).
	Step(context.Context, *StepRequest) (*StepResponse, error)
	// Device-wide gauges and event counters. Read-only; never waits (it is answered from a snapshot, see
	// "Ordering and waiting"); safe to repeat. Event counters are cumulative since the daemon started and
	// are not reset by Reset; gauges describe the current state. There are no token or time totals, for the
	// device or for a request tag: the device accounts its work per request tag, but only the grader can read
	// that accounting (admin interface). It is what the grader reconciles with the usage that the service
	// reports, so neither it nor its sums are given away here.
	// Errors: LIMIT_EXCEEDED (QUEUE_FULL: the call rate limit of "Ordering and waiting", nothing
	// else); otherwise none at the application level (the call can fail only at the transport level).
	GetStats(context.Context, *GetStatsRequest) (*GetStatsResponse, error)
	// Recovery. Discards everything that lives in HBM except the weights: all KV blocks are freed
	// and their contents destroyed, all sequences are closed (their handles become invalid), the
	// operation in flight (a Step or a load, if any) is aborted with ABORTED/RESET, and so are the
	// calls that wait behind it, a FAULTED device becomes READY, and `epoch` increases. Loaded
	// models and adapters stay loaded (with their handles) in this version, but a client must not rely
	// on that: it re-reads GetDeviceInfo (loaded, loaded_loras) after every Reset and loads what is
	// missing. Counters and per-tag accounting are kept. Reset never returns BUSY and is never
	// queued. A Reset of a healthy idle device changes only the epoch, resets_total and the slot
	// contents (all zero). Reset can fail only at the transport level (gRPC status not OK); repeat
	// it until it answers.
	Reset(context.Context, *ResetRequest) (*ResetResponse, error)
	// Interface 0.3, only on a device with the capability "kv_transfer" (else UNSUPPORTED, FEATURE). Makes an export
	// of the content of the listed blocks of an open sequence and returns an opaque handle that ImportKV and
	// ReleaseExport accept on any device of the deployment. The call copies nothing, pins nothing and changes no block,
	// table or sequence: the export is a record, the blocks stay yours and the device behaves like memory. An import
	// reads what the blocks hold when its transfer ends, as the last completed Step left it (docs/simaccel.md 3.9), so
	// keep the blocks allocated and do not write them until the import has replied. The export belongs to the request tag,
	// the model release and the adapter release of the sequence. It stays open until it is released (ReleaseExport, an
	// ImportKV with release = true), or until a Reset or a fault of the device. The device does not check that the
	// blocks are in the table of the sequence. It takes no device time and waits in the queue like FreeBlocks.
	// Checks, in this order: DEVICE_ERROR; FEATURE (no capability); UNKNOWN_SEQ (seq is not open); BAD_COUNT (empty
	// list); LIST_TOO_LONG; then the items in index order, for each BLOCK_OUT_OF_RANGE, BLOCK_NOT_ALLOCATED, and
	// DUPLICATE_BLOCK (listed before in the same call; Status.index is the item); EXPORT_LIMIT (limits.max_exports
	// exports are open, or the open exports and this one would hold more than limits.max_export_blocks blocks together).
	// Errors: UNSUPPORTED (FEATURE), NOT_FOUND (UNKNOWN_SEQ), INVALID_ARGUMENT (BAD_COUNT, BLOCK_OUT_OF_RANGE,
	// BLOCK_NOT_ALLOCATED, DUPLICATE_BLOCK), LIMIT_EXCEEDED (LIST_TOO_LONG, EXPORT_LIMIT, QUEUE_FULL), DEVICE_ERROR
	// (FAULTED), ABORTED (RESET).
	ExportKV(context.Context, *ExportKVRequest) (*ExportKVResponse, error)
	// Interface 0.3. Moves the blocks of an export, which may belong to any device of the deployment, into blocks of
	// this device (block i of the list receives block i of the export), over the links of the two devices. It is not an
	// operation of the device: it neither waits for the Step in flight nor holds one up, and it does not change a block
	// table. The reply comes when the transfer has ended and the content is written; a Step that you send after the
	// reply reads the imported content, a Step that runs while the import is in progress reads the old content of the
	// blocks. If a Step or a LoadLoRA of this device is in flight when the transfer ends the content is written as soon as
	// that operation ends. The reply comes a few milliseconds after the end of the transfer (the fabric reads the content from the
	// exporting device and settles the release): t_xfer_ns does not include them. A transfer takes
	// latency_ns + ceil(bytes / bandwidth) of wall time (GetDeviceInfoResponse.link) times
	// time_scale; each direction of a link carries one transfer at a time, in the order in which the imports arrived,
	// and a transfer starts when both of its directions are free. Map the imported blocks with the table update of
	// your next Step, at the logical positions they had in the exporting sequence. The release of the model and of the
	// adapter of seq are not compared with those of the export.
	// The transfer fails, and nothing is written, when a link of the two devices is down (LINK_ERROR, LINK_DOWN; the
	// export stays open), when the export is closed (UNKNOWN_EXPORT: the exporting device is Reset, faulted or wiped, or the
	// export is released by ReleaseExport or by another import with release = true), or when this device was reset (ABORTED)
	// or faulted (DEVICE_ERROR) before the content was written. An exporting daemon that is attached to the fabric and does not
	// answer it within the time limit also gives LINK_ERROR, LINK_DOWN: the export is then not known to be gone, and it may be
	// open still. An import fails at the moment the cause happens: a transfer
	// that is running is cut, and one that still waits for the links ends at once and gives its place to the transfers
	// behind it. A device that hangs does not stop its link: transfers from it go on; an import into it waits for the Step
	// in flight and so ends with the Reset (ABORTED, RESET).
	// Checks, in this order: DEVICE_ERROR; FEATURE; UNKNOWN_SEQ; BAD_EXPORT (the handle is not one that a device of this
	// deployment and run made); SAME_DEVICE (the handle names an export of this device); QUEUE_FULL (limits.max_imports
	// imports wait or run, or they and this one would hold more than limits.max_import_blocks blocks together); UNKNOWN_EXPORT (the export is
	// released, or its device was reset or faulted); KV_MISMATCH (the model of seq has other KV bytes per token than the
	// exported sequence's, or the devices have another block_tokens); BAD_COUNT (empty list, or not as many blocks as
	// the export has); LIST_TOO_LONG; then the items in index order, for each BLOCK_OUT_OF_RANGE, BLOCK_NOT_ALLOCATED,
	// DUPLICATE_BLOCK (Status.index is the item); then, while the transfer waits or runs, LINK_DOWN, UNKNOWN_EXPORT,
	// DEVICE_ERROR (INJECTED_FAULT) and ABORTED (RESET).
	// Errors: UNSUPPORTED (FEATURE), NOT_FOUND (UNKNOWN_SEQ, UNKNOWN_EXPORT), INVALID_ARGUMENT (BAD_EXPORT, SAME_DEVICE,
	// KV_MISMATCH, BAD_COUNT, BLOCK_OUT_OF_RANGE, BLOCK_NOT_ALLOCATED, DUPLICATE_BLOCK), LIMIT_EXCEEDED (QUEUE_FULL, LIST_TOO_LONG),
	// LINK_ERROR (LINK_DOWN), DEVICE_ERROR (FAULTED, INJECTED_FAULT), ABORTED (RESET).
	ImportKV(context.Context, *ImportKVRequest) (*ImportKVResponse, error)
	// Interface 0.3. Releases exports. Tolerant, like CloseSeq: an export that is unknown, released already, or of an
	// earlier epoch is counted in `unknown` and ignored; a handle that no device of this deployment and run made counts
	// as unknown too. export_id names exports of this device; export holds handles of exports of any device of the
	// deployment (the release is forwarded). Releasing an export frees no block. The call waits in the queue of the device
	// it is made on, like FreeBlocks; the handles of exports of other devices are then handed to the fabric, and the device
	// that owns an export releases it at once, whatever it is doing (a hung device, or one whose queue is full, releases
	// too). A handle that could not be delivered, because the fabric or the owner did not answer in time, or because the
	// device that owns the export has not attached to the fabric since the fabric started (in the first seconds after the
	// start only: the device may be alive and the export open), is counted in not_reached, not in unknown: the release may
	// not have been made, or the owner may make it late, so try again (an export that is closed by then counts as unknown).
	// The exports of a device that has left the fabric went with its process: those handles count as unknown. Closing an
	// export ends the transfers that read it (ImportKV).
	// Checks, in this order: DEVICE_ERROR; FEATURE; BAD_COUNT (both lists empty); LIST_TOO_LONG (either list is longer
	// than limits.max_list_items).
	// Errors: UNSUPPORTED (FEATURE), INVALID_ARGUMENT (BAD_COUNT), LIMIT_EXCEEDED (LIST_TOO_LONG, QUEUE_FULL),
	// DEVICE_ERROR (FAULTED), ABORTED (RESET).
	ReleaseExport(context.Context, *ReleaseExportRequest) (*ReleaseExportResponse, error)
	mustEmbedUnimplementedSimAccelServer()
}

// UnimplementedSimAccelServer must be embedded to have
// forward compatible implementations.
//
// NOTE: this should be embedded by value instead of pointer to avoid a nil
// pointer dereference when methods are called.
type UnimplementedSimAccelServer struct{}

func (UnimplementedSimAccelServer) GetDeviceInfo(context.Context, *GetDeviceInfoRequest) (*GetDeviceInfoResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method GetDeviceInfo not implemented")
}
func (UnimplementedSimAccelServer) LoadModel(context.Context, *LoadModelRequest) (*LoadModelResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method LoadModel not implemented")
}
func (UnimplementedSimAccelServer) UnloadModel(context.Context, *UnloadModelRequest) (*UnloadModelResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method UnloadModel not implemented")
}
func (UnimplementedSimAccelServer) LoadLoRA(context.Context, *LoadLoRARequest) (*LoadLoRAResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method LoadLoRA not implemented")
}
func (UnimplementedSimAccelServer) UnloadLoRA(context.Context, *UnloadLoRARequest) (*UnloadLoRAResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method UnloadLoRA not implemented")
}
func (UnimplementedSimAccelServer) AllocBlocks(context.Context, *AllocBlocksRequest) (*AllocBlocksResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method AllocBlocks not implemented")
}
func (UnimplementedSimAccelServer) FreeBlocks(context.Context, *FreeBlocksRequest) (*FreeBlocksResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method FreeBlocks not implemented")
}
func (UnimplementedSimAccelServer) OpenSeq(context.Context, *OpenSeqRequest) (*OpenSeqResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method OpenSeq not implemented")
}
func (UnimplementedSimAccelServer) CloseSeq(context.Context, *CloseSeqRequest) (*CloseSeqResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method CloseSeq not implemented")
}
func (UnimplementedSimAccelServer) Step(context.Context, *StepRequest) (*StepResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method Step not implemented")
}
func (UnimplementedSimAccelServer) GetStats(context.Context, *GetStatsRequest) (*GetStatsResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method GetStats not implemented")
}
func (UnimplementedSimAccelServer) Reset(context.Context, *ResetRequest) (*ResetResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method Reset not implemented")
}
func (UnimplementedSimAccelServer) ExportKV(context.Context, *ExportKVRequest) (*ExportKVResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method ExportKV not implemented")
}
func (UnimplementedSimAccelServer) ImportKV(context.Context, *ImportKVRequest) (*ImportKVResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method ImportKV not implemented")
}
func (UnimplementedSimAccelServer) ReleaseExport(context.Context, *ReleaseExportRequest) (*ReleaseExportResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method ReleaseExport not implemented")
}
func (UnimplementedSimAccelServer) mustEmbedUnimplementedSimAccelServer() {}
func (UnimplementedSimAccelServer) testEmbeddedByValue()                  {}

// UnsafeSimAccelServer may be embedded to opt out of forward compatibility for this service.
// Use of this interface is not recommended, as added methods to SimAccelServer will
// result in compilation errors.
type UnsafeSimAccelServer interface {
	mustEmbedUnimplementedSimAccelServer()
}

func RegisterSimAccelServer(s grpc.ServiceRegistrar, srv SimAccelServer) {
	// If the following call panics, it indicates UnimplementedSimAccelServer was
	// embedded by pointer and is nil.  This will cause panics if an
	// unimplemented method is ever invoked, so we test this at initialization
	// time to prevent it from happening at runtime later due to I/O.
	if t, ok := srv.(interface{ testEmbeddedByValue() }); ok {
		t.testEmbeddedByValue()
	}
	s.RegisterService(&SimAccel_ServiceDesc, srv)
}

func _SimAccel_GetDeviceInfo_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(GetDeviceInfoRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(SimAccelServer).GetDeviceInfo(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: SimAccel_GetDeviceInfo_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(SimAccelServer).GetDeviceInfo(ctx, req.(*GetDeviceInfoRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _SimAccel_LoadModel_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(LoadModelRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(SimAccelServer).LoadModel(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: SimAccel_LoadModel_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(SimAccelServer).LoadModel(ctx, req.(*LoadModelRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _SimAccel_UnloadModel_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(UnloadModelRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(SimAccelServer).UnloadModel(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: SimAccel_UnloadModel_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(SimAccelServer).UnloadModel(ctx, req.(*UnloadModelRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _SimAccel_LoadLoRA_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(LoadLoRARequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(SimAccelServer).LoadLoRA(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: SimAccel_LoadLoRA_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(SimAccelServer).LoadLoRA(ctx, req.(*LoadLoRARequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _SimAccel_UnloadLoRA_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(UnloadLoRARequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(SimAccelServer).UnloadLoRA(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: SimAccel_UnloadLoRA_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(SimAccelServer).UnloadLoRA(ctx, req.(*UnloadLoRARequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _SimAccel_AllocBlocks_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(AllocBlocksRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(SimAccelServer).AllocBlocks(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: SimAccel_AllocBlocks_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(SimAccelServer).AllocBlocks(ctx, req.(*AllocBlocksRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _SimAccel_FreeBlocks_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(FreeBlocksRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(SimAccelServer).FreeBlocks(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: SimAccel_FreeBlocks_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(SimAccelServer).FreeBlocks(ctx, req.(*FreeBlocksRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _SimAccel_OpenSeq_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(OpenSeqRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(SimAccelServer).OpenSeq(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: SimAccel_OpenSeq_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(SimAccelServer).OpenSeq(ctx, req.(*OpenSeqRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _SimAccel_CloseSeq_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(CloseSeqRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(SimAccelServer).CloseSeq(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: SimAccel_CloseSeq_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(SimAccelServer).CloseSeq(ctx, req.(*CloseSeqRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _SimAccel_Step_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(StepRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(SimAccelServer).Step(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: SimAccel_Step_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(SimAccelServer).Step(ctx, req.(*StepRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _SimAccel_GetStats_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(GetStatsRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(SimAccelServer).GetStats(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: SimAccel_GetStats_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(SimAccelServer).GetStats(ctx, req.(*GetStatsRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _SimAccel_Reset_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ResetRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(SimAccelServer).Reset(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: SimAccel_Reset_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(SimAccelServer).Reset(ctx, req.(*ResetRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _SimAccel_ExportKV_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ExportKVRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(SimAccelServer).ExportKV(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: SimAccel_ExportKV_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(SimAccelServer).ExportKV(ctx, req.(*ExportKVRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _SimAccel_ImportKV_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ImportKVRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(SimAccelServer).ImportKV(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: SimAccel_ImportKV_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(SimAccelServer).ImportKV(ctx, req.(*ImportKVRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _SimAccel_ReleaseExport_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ReleaseExportRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(SimAccelServer).ReleaseExport(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: SimAccel_ReleaseExport_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(SimAccelServer).ReleaseExport(ctx, req.(*ReleaseExportRequest))
	}
	return interceptor(ctx, in, info, handler)
}

// SimAccel_ServiceDesc is the grpc.ServiceDesc for SimAccel service.
// It's only intended for direct use with grpc.RegisterService,
// and not to be introspected or modified (even as a copy)
var SimAccel_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "simaccel.v0.SimAccel",
	HandlerType: (*SimAccelServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "GetDeviceInfo",
			Handler:    _SimAccel_GetDeviceInfo_Handler,
		},
		{
			MethodName: "LoadModel",
			Handler:    _SimAccel_LoadModel_Handler,
		},
		{
			MethodName: "UnloadModel",
			Handler:    _SimAccel_UnloadModel_Handler,
		},
		{
			MethodName: "LoadLoRA",
			Handler:    _SimAccel_LoadLoRA_Handler,
		},
		{
			MethodName: "UnloadLoRA",
			Handler:    _SimAccel_UnloadLoRA_Handler,
		},
		{
			MethodName: "AllocBlocks",
			Handler:    _SimAccel_AllocBlocks_Handler,
		},
		{
			MethodName: "FreeBlocks",
			Handler:    _SimAccel_FreeBlocks_Handler,
		},
		{
			MethodName: "OpenSeq",
			Handler:    _SimAccel_OpenSeq_Handler,
		},
		{
			MethodName: "CloseSeq",
			Handler:    _SimAccel_CloseSeq_Handler,
		},
		{
			MethodName: "Step",
			Handler:    _SimAccel_Step_Handler,
		},
		{
			MethodName: "GetStats",
			Handler:    _SimAccel_GetStats_Handler,
		},
		{
			MethodName: "Reset",
			Handler:    _SimAccel_Reset_Handler,
		},
		{
			MethodName: "ExportKV",
			Handler:    _SimAccel_ExportKV_Handler,
		},
		{
			MethodName: "ImportKV",
			Handler:    _SimAccel_ImportKV_Handler,
		},
		{
			MethodName: "ReleaseExport",
			Handler:    _SimAccel_ReleaseExport_Handler,
		},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "simaccel.proto",
}
