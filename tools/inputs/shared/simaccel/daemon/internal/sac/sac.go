// Package sac is the cgo binding of the SimAccel device core (core/include/simaccel_core.h). It is a thin
// layer: it converts between Go and C types, owns the C scratch memory of a device, and does nothing else. The
// semantics are the core's; the validation orders, the accounting and the error codes are not repeated here.
//
// A Device is not safe for concurrent use, like the C sac_device it wraps: the caller serializes all calls that
// take the same Device (the device lock of package dev). Values returned as slices that alias scratch memory
// (StepOut.Token, StepOut.EntryNs, StepOut.EntryTag, the shares of StepEnd) are valid until the next call of
// StepBegin or StepEnd on the same Device.
package sac

/*
#cgo CFLAGS: -std=c11 -O2 -I${SRCDIR}/../../../core/include
#cgo LDFLAGS: -L${SRCDIR}/../../build/core -l:libsimaccel_core.a -pthread
#include <stdlib.h>
#include <string.h>
#include "simaccel_core.h"

// Small helpers so that Go does not have to build C structs field by field.
static void sac_seq_spec_set(sac_seq_spec *a, size_t i, const char *tag, uint32_t model, uint32_t lora,
                             float temperature, float top_p, uint64_t seed) {
    sac_seq_spec *s = &a[i];
    s->request_tag = tag;
    s->model = model;
    s->lora = lora;
    s->temperature = temperature;
    s->top_p = top_p;
    s->seed = seed;
    s->reserved[0] = 0;
    s->reserved[1] = 0;
}
static int sac_model_info_at(const sac_model_info *a, uint32_t i, sac_model_info *out) {
    *out = a[i];
    return 0;
}
static void sac_lora_spec_fill(sac_lora_spec *s, uint32_t model, const char *id, const char *version, uint64_t weights,
                               uint64_t load_ns) {
    memset(s, 0, sizeof *s);
    s->struct_size = (uint32_t)sizeof *s;
    s->model = model;
    strncpy(s->lora_id, id, SAC_NAME_MAX - 1);
    strncpy(s->version, version, SAC_NAME_MAX - 1);
    s->weights_bytes = weights;
    s->load_time_ns = load_ns;
}
*/
import "C"

import (
	"fmt"
	"runtime"
	"unsafe"
)

// Status codes and reasons: the numbers of simaccel.v0.Code and simaccel.v0.Reason.
const (
	OK                 = int32(C.SAC_OK)
	ErrInvalidArgument = int32(C.SAC_ERR_INVALID_ARGUMENT)
	ErrNotFound        = int32(C.SAC_ERR_NOT_FOUND)
	ErrFailedPrecond   = int32(C.SAC_ERR_FAILED_PRECONDITION)
	ErrOutOfMemory     = int32(C.SAC_ERR_OUT_OF_MEMORY)
	ErrLimitExceeded   = int32(C.SAC_ERR_LIMIT_EXCEEDED)
	ErrBusy            = int32(C.SAC_ERR_BUSY)
	ErrDevice          = int32(C.SAC_ERR_DEVICE_ERROR)
	ErrAborted         = int32(C.SAC_ERR_ABORTED)
	ErrUnsupported     = int32(C.SAC_ERR_UNSUPPORTED)
	ErrVersion         = int32(C.SAC_ERR_VERSION_MISMATCH)
	ErrStaleEpoch      = int32(C.SAC_ERR_STALE_EPOCH)
	ErrInternal        = int32(C.SAC_ERR_INTERNAL)
	ErrLinkError       = int32(C.SAC_ERR_LINK_ERROR) // API 0.3
)

const (
	ReasonUnspecified     = int32(C.SAC_REASON_UNSPECIFIED)
	ReasonColumnLength    = int32(C.SAC_REASON_COLUMN_LENGTH)
	ReasonBadCount        = int32(C.SAC_REASON_BAD_COUNT)
	ReasonBadModel        = int32(C.SAC_REASON_BAD_MODEL)
	ReasonBadTag          = int32(C.SAC_REASON_BAD_TAG)
	ReasonTooManyTags     = int32(C.SAC_REASON_TOO_MANY_TAGS)
	ReasonTooManySeqs     = int32(C.SAC_REASON_TOO_MANY_SEQS)
	ReasonListTooLong     = int32(C.SAC_REASON_LIST_TOO_LONG)
	ReasonQueueFull       = int32(C.SAC_REASON_QUEUE_FULL)
	ReasonModelFiles      = int32(C.SAC_REASON_MODEL_FILES)
	ReasonStepInFlight    = int32(C.SAC_REASON_STEP_IN_FLIGHT)
	ReasonLoadInFlight    = int32(C.SAC_REASON_LOAD_IN_FLIGHT)
	ReasonFaulted         = int32(C.SAC_REASON_FAULTED)
	ReasonInjectedFault   = int32(C.SAC_REASON_INJECTED_FAULT)
	ReasonReset           = int32(C.SAC_REASON_RESET)
	ReasonVersion         = int32(C.SAC_REASON_VERSION)
	ReasonEpoch           = int32(C.SAC_REASON_EPOCH)
	ReasonUnknownModel    = int32(C.SAC_REASON_UNKNOWN_MODEL)
	ReasonUnknownSeq      = int32(C.SAC_REASON_UNKNOWN_SEQ)
	ReasonNoModel         = int32(C.SAC_REASON_NO_MODEL)
	ReasonNoFreeBlocks    = int32(C.SAC_REASON_NO_FREE_BLOCKS)
	ReasonKVInUse         = int32(C.SAC_REASON_KV_IN_USE)
	ReasonModelInUse      = int32(C.SAC_REASON_MODEL_IN_USE)
	ReasonHBMFull         = int32(C.SAC_REASON_HBM_FULL)
	ReasonTooManyModels   = int32(C.SAC_REASON_TOO_MANY_MODELS)
	ReasonBatchTooLarge   = int32(C.SAC_REASON_BATCH_TOO_LARGE)
	ReasonStepTokens      = int32(C.SAC_REASON_STEP_TOKENS)
	ReasonFeature         = int32(C.SAC_REASON_FEATURE)
	ReasonBadSampling     = int32(C.SAC_REASON_BAD_SAMPLING)
	ReasonBlockNotAlloc   = int32(C.SAC_REASON_BLOCK_NOT_ALLOCATED)
	ReasonBlockOutOfRange = int32(C.SAC_REASON_BLOCK_OUT_OF_RANGE)
	ReasonNoFreeSlot      = int32(C.SAC_REASON_NO_FREE_SLOT)
	ReasonLoraInUse       = int32(C.SAC_REASON_LORA_IN_USE)
	ReasonUnknownLora     = int32(C.SAC_REASON_UNKNOWN_LORA)
	ReasonBadLora         = int32(C.SAC_REASON_BAD_LORA)
	ReasonBadWeights      = int32(C.SAC_REASON_BAD_WEIGHTS)
	ReasonUnknownExport   = int32(C.SAC_REASON_UNKNOWN_EXPORT) // API 0.3
	ReasonBadExport       = int32(C.SAC_REASON_BAD_EXPORT)
	ReasonKVMismatch      = int32(C.SAC_REASON_KV_MISMATCH)
	ReasonExportLimit     = int32(C.SAC_REASON_EXPORT_LIMIT)
	ReasonLinkDown        = int32(C.SAC_REASON_LINK_DOWN)
	ReasonDuplicateBlock  = int32(C.SAC_REASON_DUPLICATE_BLOCK)
	ReasonSameDevice      = int32(C.SAC_REASON_SAME_DEVICE) // the daemon's: the core never returns it
)

// Device states and step flags.
const (
	StateReady   = int32(C.SAC_STATE_READY)
	StateFaulted = int32(C.SAC_STATE_FAULTED)

	StepPrefill  = uint32(C.SAC_STEP_PREFILL)
	StepNoSample = uint32(C.SAC_STEP_NO_SAMPLE)

	TagRequest = int32(C.SAC_TAG_REQUEST)
	TagSpec    = int32(C.SAC_TAG_SPEC)
	TagSys     = int32(C.SAC_TAG_SYS)

	TagMax  = int(C.SAC_TAG_MAX)
	NameMax = int(C.SAC_NAME_MAX)

	DevFlagPublicSalt = uint32(C.SAC_DEV_FLAG_PUBLIC_SALT)

	// SlotImageBytes is the size of one KV slot in an export image (API 0.3).
	SlotImageBytes = int(C.SAC_SLOT_IMAGE_BYTES)

	// the verdicts of an ExportDesc
	ExportOK        = int32(C.SAC_EXPORT_OK)
	ExportMalformed = int32(C.SAC_EXPORT_MALFORMED)
	ExportUnknown   = int32(C.SAC_EXPORT_UNKNOWN)

	DefaultMaxExports      = uint32(C.SAC_DEFAULT_MAX_EXPORTS)
	DefaultMaxImports      = uint32(C.SAC_DEFAULT_MAX_IMPORTS)
	DefaultMaxExportBlocks = uint32(C.SAC_DEFAULT_MAX_EXPORT_BLOCKS)
	DefaultMaxImportBlocks = uint32(C.SAC_DEFAULT_MAX_IMPORT_BLOCKS)
)

// Err is the failure of a core call. Code is a Code number; Index is -1 if the reason has no index.
type Err struct {
	Code    int32
	Reason  int32
	Index   int32
	Message string
}

func (e *Err) Error() string {
	return fmt.Sprintf("core: code %d reason %d index %d: %s", e.Code, e.Reason, e.Index, e.Message)
}

func errOf(rc C.int32_t, e *C.sac_err) *Err {
	if rc == C.SAC_OK {
		return nil
	}
	if e.code == 0 { // the core returned a failure without detail (does not happen in v0)
		return &Err{Code: int32(rc), Index: -1}
	}
	return &Err{Code: int32(e.code), Reason: int32(e.reason), Index: int32(e.index), Message: C.GoString(&e.message[0])}
}

// ---------------------------------------------------------------------------------------------------------------
// Library identity

func APIVersion() uint32      { return uint32(C.sac_api_version()) }
func Semantics() string       { return C.GoString(C.sac_semantics()) }
func CoreFingerprint() uint64 { return uint64(C.sac_core_fingerprint()) }
func PowGridHash() uint64     { return uint64(C.sac_pow_grid_hash()) }

// Selftest runs the known-answer tests of the core; it returns "" on success.
func Selftest() string {
	var buf [256]C.char
	if rc := C.sac_selftest(&buf[0], C.size_t(len(buf))); rc != C.SAC_OK {
		return C.GoString(&buf[0])
	}
	return ""
}

// DevSalt returns the public dev salt.
func DevSalt() (s [16]byte) {
	C.sac_dev_salt((*C.uint8_t)(unsafe.Pointer(&s[0])))
	return
}

// PowNeg is sac_pow_neg (exported for tests).
func PowNeg(x uint32, s float64) float64 { return float64(C.sac_pow_neg(C.uint32_t(x), C.double(s))) }

// VersionID is sac_version_id.
func VersionID(kind, name, version string) uint64 {
	k, n, v := C.CString(kind), C.CString(name), C.CString(version)
	defer C.free(unsafe.Pointer(k))
	defer C.free(unsafe.Pointer(n))
	defer C.free(unsafe.Pointer(v))
	return uint64(C.sac_version_id(k, n, v))
}

// ---------------------------------------------------------------------------------------------------------------
// Vocabulary

// Vocab wraps a sac_vocab; it is logically immutable and may be shared by any number of devices and goroutines.
type Vocab struct{ p *C.sac_vocab }

// NewVocab builds a vocabulary: tokens [nSpecial, nTokens) have the bytes data[offsets[i]:offsets[i+1]].
func NewVocab(nTokens, nSpecial, eos uint32, offsets []uint32, data []byte) (*Vocab, *Err) {
	var pin runtime.Pinner
	defer pin.Unpin()
	var desc C.sac_vocab_desc
	desc.struct_size = C.uint32_t(unsafe.Sizeof(desc))
	desc.n_tokens = C.uint32_t(nTokens)
	desc.n_special = C.uint32_t(nSpecial)
	desc.eos_token = C.uint32_t(eos)
	if len(offsets) > 0 {
		pin.Pin(&offsets[0])
		desc.offsets = (*C.uint32_t)(unsafe.Pointer(&offsets[0]))
	}
	if len(data) > 0 {
		pin.Pin(&data[0])
		desc.bytes = (*C.uint8_t)(unsafe.Pointer(&data[0]))
	}
	var out *C.sac_vocab
	var e C.sac_err
	// desc holds Go pointers to pinned memory; the struct itself is on the Go stack, which cgo allows
	// when every pointer in it is pinned.
	rc := C.sac_vocab_create(&desc, &out, &e)
	if err := errOf(rc, &e); err != nil {
		return nil, err
	}
	return &Vocab{p: out}, nil
}

// Close frees the vocabulary; no device created with it may be in use.
func (v *Vocab) Close() {
	if v != nil && v.p != nil {
		C.sac_vocab_destroy(v.p)
		v.p = nil
	}
}
func (v *Vocab) Size() uint32        { return uint32(C.sac_vocab_size(v.p)) }
func (v *Vocab) EOS() uint32         { return uint32(C.sac_vocab_eos(v.p)) }
func (v *Vocab) Fingerprint() uint64 { return uint64(C.sac_vocab_fingerprint(v.p)) }
func (v *Vocab) Prewarm() error {
	if rc := C.sac_vocab_prewarm(v.p); rc != C.SAC_OK {
		return fmt.Errorf("sac_vocab_prewarm: code %d", int(rc))
	}
	return nil
}

// ---------------------------------------------------------------------------------------------------------------
// Models

// Latency holds the six constants of the T_step model, nanoseconds.
type Latency struct{ C0, C1, C2, C3, C4, C5 float64 }

// ModelSpec is sac_model_spec.
type ModelSpec struct {
	ModelID, Version string
	WeightsBytes     uint64
	KVBytesPerToken  uint64
	MaxContext       uint32
	LoadTimeNs       uint64
	Latency          Latency
}

// ModelInfo is sac_model_info: a loaded model.
type ModelInfo struct {
	Handle          uint32
	VersionID       uint64
	MaxBlocksPerSeq uint32
	TStepMaxNs      uint64
	Spec            ModelSpec
}

func cName(dst *[C.SAC_NAME_MAX]C.char, s string) {
	for i := range dst {
		dst[i] = 0
	}
	n := len(s)
	if n > C.SAC_NAME_MAX-1 {
		n = C.SAC_NAME_MAX - 1 // too long names never reach the core: the daemon checks the grammar first
	}
	for i := 0; i < n; i++ {
		dst[i] = C.char(s[i])
	}
}

func (s *ModelSpec) toC() (c C.sac_model_spec) {
	c.struct_size = C.uint32_t(unsafe.Sizeof(c))
	cName(&c.model_id, s.ModelID)
	cName(&c.version, s.Version)
	c.weights_bytes = C.uint64_t(s.WeightsBytes)
	c.kv_bytes_per_token = C.uint64_t(s.KVBytesPerToken)
	c.max_context = C.uint32_t(s.MaxContext)
	c.load_time_ns = C.uint64_t(s.LoadTimeNs)
	c.latency = C.sac_latency_params{
		c0_ns: C.double(s.Latency.C0), c1_ns_per_token: C.double(s.Latency.C1), c2_ns_per_pair: C.double(s.Latency.C2),
		c3_ns_per_seq: C.double(s.Latency.C3), c4_ns_per_ctx: C.double(s.Latency.C4), c5_ns_per_lora: C.double(s.Latency.C5),
	}
	return
}

func specFromC(c *C.sac_model_spec) ModelSpec {
	return ModelSpec{
		ModelID: C.GoString(&c.model_id[0]), Version: C.GoString(&c.version[0]),
		WeightsBytes: uint64(c.weights_bytes), KVBytesPerToken: uint64(c.kv_bytes_per_token),
		MaxContext: uint32(c.max_context), LoadTimeNs: uint64(c.load_time_ns),
		Latency: Latency{C0: float64(c.latency.c0_ns), C1: float64(c.latency.c1_ns_per_token),
			C2: float64(c.latency.c2_ns_per_pair), C3: float64(c.latency.c3_ns_per_seq),
			C4: float64(c.latency.c4_ns_per_ctx), C5: float64(c.latency.c5_ns_per_lora)},
	}
}

// BuiltinModel is sac_builtin_model. rc is OK, ErrInvalidArgument (name outside the grammar) or ErrNotFound
// (family not in the table).
func BuiltinModel(modelID, version string) (spec ModelSpec, rc int32) {
	m, v := C.CString(modelID), C.CString(version)
	defer C.free(unsafe.Pointer(m))
	defer C.free(unsafe.Pointer(v))
	var c C.sac_model_spec
	r := C.sac_builtin_model(m, v, &c)
	if r != C.SAC_OK {
		return ModelSpec{}, int32(r)
	}
	return specFromC(&c), OK
}

// NameOK reports whether s obeys the grammar of model_id and version: 1 to 31 bytes, [A-Za-z0-9][A-Za-z0-9._-]*.
func NameOK(s string) bool {
	if len(s) < 1 || len(s) > NameMax-1 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		alnum := (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')
		if !alnum && !(i > 0 && (c == '.' || c == '_' || c == '-')) {
			return false
		}
	}
	return true
}

// ---------------------------------------------------------------------------------------------------------------
// Device

// DevConfig is sac_dev_config without the pointers.
type DevConfig struct {
	DeviceIndex                                                            uint32
	HBMBytes                                                               uint64
	BlockTokens                                                            uint32
	MaxBatch, MaxStepTokens, MaxOpenSeqs, MaxModels, MaxTags, MaxListItems uint32
	MaxLoras                                                               uint32 // adapter slots; 0: none (interface 0.1)
	MaxExports, MaxImports                                                 uint32 // KV transfer (interface 0.3); 0 exports: none
	MaxExportBlocks, MaxImportBlocks                                       uint32 // the blocks of all exports, of all imports in progress; 0: the default
	PublicSalt                                                             bool
	Salt                                                                   [16]byte
	TimeScale                                                              float64
	Epoch0, Seq0                                                           uint64
}

// DefaultConfig returns the defaults of sac_dev_config_init (without a salt).
func DefaultConfig() DevConfig {
	var c C.sac_dev_config
	C.sac_dev_config_init(&c)
	return DevConfig{
		DeviceIndex: uint32(c.device_index), HBMBytes: uint64(c.hbm_bytes), BlockTokens: uint32(c.block_tokens),
		MaxBatch: uint32(c.max_batch), MaxStepTokens: uint32(c.max_step_tokens), MaxOpenSeqs: uint32(c.max_open_seqs),
		MaxModels: uint32(c.max_models), MaxTags: uint32(c.max_tags), MaxListItems: uint32(c.max_list_items),
		MaxLoras: uint32(c.max_loras), MaxExports: uint32(c.max_exports), MaxImports: uint32(c.max_imports),
		MaxExportBlocks: uint32(c.max_export_blocks), MaxImportBlocks: uint32(c.max_import_blocks),
		TimeScale: float64(c.time_scale), Epoch0: uint64(c.epoch0), Seq0: uint64(c.seq0),
	}
}

// Device wraps a sac_device and the C scratch memory of the Step path.
type Device struct {
	d   *C.sac_device
	cfg DevConfig

	in   *C.sac_step_in
	out  *C.sac_step_out
	pin  runtime.Pinner
	tok  *C.uint32_t // [max_batch]
	ens  *C.uint64_t // [max_batch]
	etag *C.uint32_t // [max_batch]
	chg  *C.uint64_t // [max_batch]
	blk  *C.uint32_t // [max_list_items]

	specs    *C.sac_seq_spec
	specsCap int
	tags     *C.char
	tagsCap  int
	seqOut   *C.sac_seq_t
	seqCap   int
}

func cAlloc(n int, size uintptr) unsafe.Pointer {
	if n < 1 {
		n = 1
	}
	p := C.calloc(C.size_t(n), C.size_t(size))
	if p == nil {
		panic("sac: out of memory")
	}
	return p
}

// NewDevice creates a device. The salt in cfg is copied by the core; the caller should wipe its copy.
func NewDevice(cfg DevConfig, vocab *Vocab) (*Device, *Err) {
	var c C.sac_dev_config
	C.sac_dev_config_init(&c)
	c.device_index = C.uint32_t(cfg.DeviceIndex)
	c.hbm_bytes = C.uint64_t(cfg.HBMBytes)
	c.block_tokens = C.uint32_t(cfg.BlockTokens)
	c.max_batch = C.uint32_t(cfg.MaxBatch)
	c.max_step_tokens = C.uint32_t(cfg.MaxStepTokens)
	c.max_open_seqs = C.uint32_t(cfg.MaxOpenSeqs)
	c.max_models = C.uint32_t(cfg.MaxModels)
	c.max_tags = C.uint32_t(cfg.MaxTags)
	c.max_list_items = C.uint32_t(cfg.MaxListItems)
	c.max_loras = C.uint32_t(cfg.MaxLoras)
	c.max_exports = C.uint32_t(cfg.MaxExports)
	c.max_imports = C.uint32_t(cfg.MaxImports)
	c.max_export_blocks = C.uint32_t(cfg.MaxExportBlocks)
	c.max_import_blocks = C.uint32_t(cfg.MaxImportBlocks)
	c.time_scale = C.double(cfg.TimeScale)
	c.epoch0 = C.uint64_t(cfg.Epoch0)
	c.seq0 = C.uint64_t(cfg.Seq0)
	c.vocab = vocab.p
	if cfg.PublicSalt {
		c.flags |= C.SAC_DEV_FLAG_PUBLIC_SALT
	} else {
		for i := 0; i < 16; i++ {
			c.salt[i] = C.uint8_t(cfg.Salt[i])
		}
	}
	var e C.sac_err
	var dev *C.sac_device
	rc := C.sac_dev_create(&c, &dev, &e)
	// wipe the copy of the salt on this stack frame
	for i := 0; i < 16; i++ {
		c.salt[i] = 0
	}
	if err := errOf(rc, &e); err != nil {
		return nil, err
	}
	d := &Device{d: dev, cfg: cfg}
	cfg.Salt = [16]byte{}
	d.cfg.Salt = [16]byte{}
	d.in = (*C.sac_step_in)(cAlloc(1, unsafe.Sizeof(C.sac_step_in{})))
	d.out = (*C.sac_step_out)(cAlloc(1, unsafe.Sizeof(C.sac_step_out{})))
	nb := int(cfg.MaxBatch)
	d.tok = (*C.uint32_t)(cAlloc(nb, 4))
	d.ens = (*C.uint64_t)(cAlloc(nb, 8))
	d.etag = (*C.uint32_t)(cAlloc(nb, 4))
	d.chg = (*C.uint64_t)(cAlloc(nb, 8))
	d.blk = (*C.uint32_t)(cAlloc(int(cfg.MaxListItems), 4))
	d.in.struct_size = C.uint32_t(unsafe.Sizeof(C.sac_step_in{}))
	d.out.struct_size = C.uint32_t(unsafe.Sizeof(C.sac_step_out{}))
	d.out.token = d.tok
	d.out.entry_ns = d.ens
	d.out.entry_tag = d.etag
	return d, nil
}

// Close destroys the device (and wipes the core's copy of the salt).
func (d *Device) Close() {
	if d == nil || d.d == nil {
		return
	}
	C.sac_dev_destroy(d.d)
	d.d = nil
	for _, p := range []unsafe.Pointer{unsafe.Pointer(d.in), unsafe.Pointer(d.out), unsafe.Pointer(d.tok),
		unsafe.Pointer(d.ens), unsafe.Pointer(d.etag), unsafe.Pointer(d.chg), unsafe.Pointer(d.blk),
		unsafe.Pointer(d.specs), unsafe.Pointer(d.tags), unsafe.Pointer(d.seqOut)} {
		if p != nil {
			C.free(p)
		}
	}
	d.in, d.out, d.tok, d.ens, d.etag, d.chg, d.blk, d.specs, d.tags, d.seqOut = nil, nil, nil, nil, nil, nil, nil, nil, nil, nil
}

// DevInfo is sac_dev_info.
type DevInfo struct {
	DeviceIndex                                                            uint32
	State                                                                  int32
	StepInFlight, LoadInFlight                                             bool
	Epoch, HBMBytes, KVBlockBytes                                          uint64
	BlockTokens, KVBlocksTotal, KVBlocksFree, SeqsOpen, NModels            uint32
	VocabSize, EOSToken                                                    uint32
	MaxBatch, MaxStepTokens, MaxOpenSeqs, MaxModels, MaxTags, MaxListItems uint32
	VocabFingerprint                                                       uint64
	TimeScale                                                              float64
}

func (d *Device) Info() (i DevInfo) {
	var c C.sac_dev_info
	C.sac_dev_get_info(d.d, &c)
	return DevInfo{
		DeviceIndex: uint32(c.device_index), State: int32(c.state), StepInFlight: c.step_in_flight != 0,
		LoadInFlight: c.load_in_flight != 0, Epoch: uint64(c.epoch), HBMBytes: uint64(c.hbm_bytes),
		KVBlockBytes: uint64(c.kv_block_bytes), BlockTokens: uint32(c.block_tokens),
		KVBlocksTotal: uint32(c.kv_blocks_total), KVBlocksFree: uint32(c.kv_blocks_free), SeqsOpen: uint32(c.seqs_open),
		NModels: uint32(c.n_models), VocabSize: uint32(c.vocab_size), EOSToken: uint32(c.eos_token),
		MaxBatch: uint32(c.max_batch), MaxStepTokens: uint32(c.max_step_tokens), MaxOpenSeqs: uint32(c.max_open_seqs),
		MaxModels: uint32(c.max_models), MaxTags: uint32(c.max_tags), MaxListItems: uint32(c.max_list_items),
		VocabFingerprint: uint64(c.vocab_fingerprint), TimeScale: float64(c.time_scale),
	}
}

// DevStats is sac_dev_stats.
type DevStats struct {
	State                                                         int32
	StepInFlight, LoadInFlight                                    bool
	KVBlocksTotal, KVBlocksAllocated, SeqsOpen, TagsTotal         uint32
	Epoch, StepsTotal, PrefillTokensTotal, DecodeTokensTotal      uint64
	TokensProducedTotal, DeviceNsTotal, DeviceNsSpec, DeviceNsSys uint64
	ResetsTotal, DeviceErrorsTotal, BusyTotal                     uint64
}

func (d *Device) Stats() DevStats {
	var c C.sac_dev_stats
	C.sac_dev_get_stats(d.d, &c)
	return DevStats{
		State: int32(c.state), StepInFlight: c.step_in_flight != 0, LoadInFlight: c.load_in_flight != 0,
		KVBlocksTotal: uint32(c.kv_blocks_total), KVBlocksAllocated: uint32(c.kv_blocks_allocated),
		SeqsOpen: uint32(c.seqs_open), TagsTotal: uint32(c.tags_total), Epoch: uint64(c.epoch),
		StepsTotal: uint64(c.steps_total), PrefillTokensTotal: uint64(c.prefill_tokens_total),
		DecodeTokensTotal: uint64(c.decode_tokens_total), TokensProducedTotal: uint64(c.tokens_produced_total),
		DeviceNsTotal: uint64(c.device_ns_total), DeviceNsSpec: uint64(c.device_ns_spec), DeviceNsSys: uint64(c.device_ns_sys),
		ResetsTotal: uint64(c.resets_total), DeviceErrorsTotal: uint64(c.device_errors_total), BusyTotal: uint64(c.busy_total),
	}
}

// Models lists the loaded models in load order.
func (d *Device) Models() []ModelInfo {
	var n C.uint32_t
	C.sac_dev_list_models(d.d, nil, 0, &n)
	if n == 0 {
		return nil
	}
	buf := make([]C.sac_model_info, int(n))
	var m C.uint32_t
	C.sac_dev_list_models(d.d, &buf[0], n, &m)
	out := make([]ModelInfo, 0, int(n))
	for i := 0; i < int(n) && i < int(m); i++ {
		b := &buf[i]
		out = append(out, ModelInfo{Handle: uint32(b.model), VersionID: uint64(b.version_id),
			MaxBlocksPerSeq: uint32(b.max_blocks_per_seq), TStepMaxNs: uint64(b.t_step_max_ns), Spec: specFromC(&b.spec)})
	}
	return out
}

// LoadOut is sac_load_out.
type LoadOut struct {
	AlreadyLoaded bool
	Model         uint32
	LoadID        uint64
	LoadTimeNs    uint64
}

func (d *Device) LoadBegin(spec ModelSpec) (LoadOut, *Err) {
	cs := spec.toC()
	var out C.sac_load_out
	var e C.sac_err
	rc := C.sac_dev_load_begin(d.d, &cs, &out, &e)
	if err := errOf(rc, &e); err != nil {
		return LoadOut{}, err
	}
	return LoadOut{AlreadyLoaded: out.already_loaded != 0, Model: uint32(out.model), LoadID: uint64(out.load_id),
		LoadTimeNs: uint64(out.load_time_ns)}, nil
}

func (d *Device) LoadEnd(loadID uint64, completed bool) (model, kvBlocks uint32, err *Err) {
	var m C.sac_model_t
	var kv C.uint32_t
	var e C.sac_err
	comp := C.int32_t(0)
	if completed {
		comp = 1
	}
	rc := C.sac_dev_load_end(d.d, C.uint64_t(loadID), comp, &m, &kv, &e)
	if er := errOf(rc, &e); er != nil {
		return 0, 0, er
	}
	return uint32(m), uint32(kv), nil
}

// LoadModel is the one-shot load (begin and end) for tests and the oracle path.
func (d *Device) LoadModel(spec ModelSpec) (model uint32, already bool, err *Err) {
	cs := spec.toC()
	var m C.sac_model_t
	var al C.int32_t
	var e C.sac_err
	rc := C.sac_dev_load_model(d.d, &cs, &m, &al, &e)
	if er := errOf(rc, &e); er != nil {
		return 0, false, er
	}
	return uint32(m), al != 0, nil
}

func (d *Device) Unload(model uint32) *Err {
	var e C.sac_err
	return errOf(C.sac_dev_unload_model(d.d, C.sac_model_t(model), &e), &e)
}

// Alloc allocates n blocks. The returned slice is a copy.
func (d *Device) Alloc(n uint32) ([]uint32, *Err) {
	var e C.sac_err
	rc := C.sac_dev_alloc_blocks(d.d, C.uint32_t(n), d.blk, &e)
	if err := errOf(rc, &e); err != nil {
		return nil, err
	}
	out := make([]uint32, n)
	copy(out, unsafe.Slice((*uint32)(unsafe.Pointer(d.blk)), int(n)))
	return out, nil
}

func (d *Device) Free(blocks []uint32, expectEpoch uint64) *Err {
	var e C.sac_err
	var p *C.uint32_t
	var pin runtime.Pinner
	if len(blocks) > 0 {
		pin.Pin(&blocks[0])
		defer pin.Unpin()
		p = (*C.uint32_t)(unsafe.Pointer(&blocks[0]))
	}
	return errOf(C.sac_dev_free_blocks(d.d, p, C.uint32_t(len(blocks)), C.uint64_t(expectEpoch), &e), &e)
}

// SeqSpec is sac_seq_spec.
type SeqSpec struct {
	Tag         string
	Model, Lora uint32
	Temperature float32
	TopP        float32
	Seed        uint64
}

func (d *Device) ensureSpecs(n int, tagBytes int) {
	if n > d.specsCap {
		if d.specs != nil {
			C.free(unsafe.Pointer(d.specs))
		}
		if d.seqOut != nil {
			C.free(unsafe.Pointer(d.seqOut))
		}
		c := n
		if c < 64 {
			c = 64
		}
		d.specs = (*C.sac_seq_spec)(cAlloc(c, unsafe.Sizeof(C.sac_seq_spec{})))
		d.seqOut = (*C.sac_seq_t)(cAlloc(c, 8))
		d.specsCap, d.seqCap = c, c
	}
	if tagBytes > d.tagsCap {
		if d.tags != nil {
			C.free(unsafe.Pointer(d.tags))
		}
		c := tagBytes
		if c < 4096 {
			c = 4096
		}
		d.tags = (*C.char)(cAlloc(c, 1))
		d.tagsCap = c
	}
}

// OpenSeqs opens sequences, all or nothing. A byte of 0 inside a tag is replaced by 1 (a character no tag may
// contain), so that the core reports BAD_TAG for it in the place of the validation order where it belongs, instead
// of reading a shortened tag as a valid one.
func (d *Device) OpenSeqs(specs []SeqSpec) ([]uint64, *Err) {
	n := len(specs)
	var e C.sac_err
	if n == 0 || uint32(n) > d.cfg.MaxListItems { // the core fails on the count before it reads the specs
		d.ensureSpecs(1, 1)
		rc := C.sac_dev_open_seqs(d.d, d.specs, C.uint32_t(n), d.seqOut, &e)
		return nil, errOf(rc, &e)
	}
	total := 0
	for i := range specs {
		total += len(specs[i].Tag) + 1
	}
	d.ensureSpecs(n, total)
	tagbuf := unsafe.Slice((*byte)(unsafe.Pointer(d.tags)), d.tagsCap)
	off := 0
	for i := range specs {
		s := &specs[i]
		start := off
		for j := 0; j < len(s.Tag); j++ {
			b := s.Tag[j]
			if b == 0 {
				b = 1
			}
			tagbuf[off] = b
			off++
		}
		tagbuf[off] = 0
		off++
		C.sac_seq_spec_set(d.specs, C.size_t(i), (*C.char)(unsafe.Pointer(&tagbuf[start])), C.uint32_t(s.Model),
			C.uint32_t(s.Lora), C.float(s.Temperature), C.float(s.TopP), C.uint64_t(s.Seed))
	}
	rc := C.sac_dev_open_seqs(d.d, d.specs, C.uint32_t(n), d.seqOut, &e)
	if err := errOf(rc, &e); err != nil {
		return nil, err
	}
	out := make([]uint64, n)
	copy(out, unsafe.Slice((*uint64)(unsafe.Pointer(d.seqOut)), n))
	return out, nil
}

func (d *Device) CloseSeqs(seqs []uint64) (closed, unknown uint32, err *Err) {
	var e C.sac_err
	var p *C.sac_seq_t
	var pin runtime.Pinner
	if len(seqs) > 0 {
		pin.Pin(&seqs[0])
		defer pin.Unpin()
		p = (*C.sac_seq_t)(unsafe.Pointer(&seqs[0]))
	}
	var cl, un C.uint32_t
	rc := C.sac_dev_close_seqs(d.d, p, C.uint32_t(len(seqs)), &cl, &un, &e)
	if er := errOf(rc, &e); er != nil {
		return 0, 0, er
	}
	return uint32(cl), uint32(un), nil
}

// StepIn is the column-wise input of a Step. The slices are borrowed for the duration of the call.
type StepIn struct {
	Seq                                                    []uint64
	Flags, Pos, NIn, Keep, NAppend, InTokens, AppendBlocks []uint32
}

// StepOut is the result of StepBegin. Token, EntryNs and EntryTag alias scratch memory.
type StepOut struct {
	Token    []uint32
	EntryNs  []uint64
	EntryTag []uint32
	StepID   uint64
	TStepNs  uint64
	// not normative
	DigestBlocksHit, DigestBlocksComputed, DigestSlotsHashed, TablesBuilt uint64
}

func pinU32(p *runtime.Pinner, s []uint32) *C.uint32_t {
	if len(s) == 0 {
		return nil
	}
	p.Pin(&s[0])
	return (*C.uint32_t)(unsafe.Pointer(&s[0]))
}

// StepBegin starts a Step. The [n] columns must all have len(Seq) items (the daemon checks that); InTokens and
// AppendBlocks may have any length (the core checks it against the sums).
func (d *Device) StepBegin(in *StepIn) (StepOut, *Err) {
	defer d.pin.Unpin()
	ci := d.in
	ci.n = C.uint32_t(len(in.Seq))
	ci.seq = nil
	if len(in.Seq) > 0 {
		d.pin.Pin(&in.Seq[0])
		ci.seq = (*C.sac_seq_t)(unsafe.Pointer(&in.Seq[0]))
	}
	ci.flags = pinU32(&d.pin, in.Flags)
	ci.pos = pinU32(&d.pin, in.Pos)
	ci.n_in = pinU32(&d.pin, in.NIn)
	ci.keep = pinU32(&d.pin, in.Keep)
	ci.n_append = pinU32(&d.pin, in.NAppend)
	ci.in_tokens = pinU32(&d.pin, in.InTokens)
	ci.append_blocks = pinU32(&d.pin, in.AppendBlocks)
	ci.n_in_tokens = C.uint32_t(len(in.InTokens))
	ci.n_append_blocks = C.uint32_t(len(in.AppendBlocks))
	var e C.sac_err
	rc := C.sac_dev_step_begin(d.d, ci, d.out, &e)
	// do not leave pointers to released memory in the C struct
	ci.seq, ci.flags, ci.pos, ci.n_in, ci.keep, ci.n_append, ci.in_tokens, ci.append_blocks = nil, nil, nil, nil, nil, nil, nil, nil
	if err := errOf(rc, &e); err != nil {
		return StepOut{}, err
	}
	n := len(in.Seq)
	return StepOut{
		Token:    unsafe.Slice((*uint32)(unsafe.Pointer(d.tok)), n),
		EntryNs:  unsafe.Slice((*uint64)(unsafe.Pointer(d.ens)), n),
		EntryTag: unsafe.Slice((*uint32)(unsafe.Pointer(d.etag)), n),
		StepID:   uint64(d.out.step_id), TStepNs: uint64(d.out.t_step_ns),
		DigestBlocksHit: uint64(d.out.digest_blocks_hit), DigestBlocksComputed: uint64(d.out.digest_blocks_computed),
		DigestSlotsHashed: uint64(d.out.digest_slots_hashed), TablesBuilt: uint64(d.out.tables_built),
	}, nil
}

// StepReject calls sac_dev_step_begin with no entries. On a device with an operation in flight or a faulted
// device that returns the BUSY / DEVICE_ERROR answer a real Step gets (and counts the BUSY); on a healthy idle
// device it is the answer for an empty Step, BAD_COUNT.
func (d *Device) StepReject() *Err {
	ci := d.in
	ci.n, ci.seq, ci.flags, ci.pos, ci.n_in, ci.keep, ci.n_append, ci.in_tokens, ci.append_blocks = 0, nil, nil, nil, nil, nil, nil, nil, nil
	ci.n_in_tokens, ci.n_append_blocks = 0, 0
	var e C.sac_err
	rc := C.sac_dev_step_begin(d.d, ci, d.out, &e)
	if err := errOf(rc, &e); err != nil {
		return err
	}
	return &Err{Code: ErrInternal, Index: -1, Message: "empty step accepted"}
}

// StepEnd ends the Step in flight. With completed, the returned shares (the device time charged to each entry,
// alias scratch memory) sum to charged.
func (d *Device) StepEnd(stepID uint64, completed bool, charged uint64, n int) (shares []uint64, err *Err) {
	var e C.sac_err
	comp := C.int32_t(0)
	if completed {
		comp = 1
	}
	rc := C.sac_dev_step_end(d.d, C.uint64_t(stepID), comp, C.uint64_t(charged), d.chg, &e)
	if er := errOf(rc, &e); er != nil {
		return nil, er
	}
	if !completed {
		return nil, nil
	}
	return unsafe.Slice((*uint64)(unsafe.Pointer(d.chg)), n), nil
}

// Step is the one-shot step (begin and end with the modelled time) for tests and the oracle path.
func (d *Device) Step(in *StepIn) (StepOut, *Err) {
	out, err := d.StepBegin(in)
	if err != nil {
		return out, err
	}
	if _, err := d.StepEnd(out.StepID, true, out.TStepNs, len(in.Seq)); err != nil {
		return out, err
	}
	return out, nil
}

func (d *Device) Fault() { C.sac_dev_fault(d.d) }

func (d *Device) Reset() *Err {
	var e C.sac_err
	return errOf(C.sac_dev_reset(d.d, &e), &e)
}

// TagStats is sac_tag_stats.
type TagStats struct {
	Known                                                        bool
	TagID                                                        uint32
	Class                                                        int32
	PrefillTokens, DecodeTokens, TokensProduced, DeviceNs, Steps uint64
	SeqsOpen, TableBlocks                                        uint32
}

func tagStatsOf(c *C.sac_tag_stats) TagStats {
	return TagStats{Known: c.known != 0, TagID: uint32(c.tag_id), Class: int32(c.tag_class),
		PrefillTokens: uint64(c.prefill_tokens), DecodeTokens: uint64(c.decode_tokens),
		TokensProduced: uint64(c.tokens_produced), DeviceNs: uint64(c.device_ns), Steps: uint64(c.steps),
		SeqsOpen: uint32(c.seqs_open), TableBlocks: uint32(c.table_blocks)}
}

func (d *Device) TagCount() uint32 { return uint32(C.sac_dev_tag_count(d.d)) }

// TagAt returns the name and the accounting of a tag id; ok is false for an id that does not exist.
func (d *Device) TagAt(id uint32) (name string, ts TagStats, ok bool) {
	var buf [C.SAC_TAG_MAX + 1]C.char
	var c C.sac_tag_stats
	if C.sac_dev_tag_at(d.d, C.uint32_t(id), &buf[0], C.size_t(len(buf)), &c) != C.SAC_OK {
		return "", TagStats{}, false
	}
	return C.GoString(&buf[0]), tagStatsOf(&c), true
}

// TagStatsByName returns the accounting of a tag by name; Known is false if it was never used.
func (d *Device) TagStatsByName(tag string) TagStats {
	var c C.sac_tag_stats
	for i := 0; i < len(tag); i++ {
		if tag[i] == 0 { // not a valid tag: never used
			return TagStats{}
		}
	}
	t := C.CString(tag)
	defer C.free(unsafe.Pointer(t))
	C.sac_dev_get_tag_stats(d.d, t, &c)
	return tagStatsOf(&c)
}

// ---------------------------------------------------------------------------------------------------------------
// Adapters (simaccel_core.h 5.1, API 0.2)

// LoraSpec is sac_lora_spec: an adapter release of a loaded base model.
type LoraSpec struct {
	Model           uint32
	LoraID, Version string
	WeightsBytes    uint64
	LoadTimeNs      uint64
}

// LoraInfo is sac_lora_info: a loaded adapter.
type LoraInfo struct {
	Handle    uint32
	Model     uint32
	SeqsOpen  uint32
	VersionID uint64
	Spec      LoraSpec
}

// MaxLoras is the number of adapter slots of the device.
func (d *Device) MaxLoras() uint32 { return uint32(C.sac_dev_max_loras(d.d)) }

// Loras lists the loaded adapters in load order.
func (d *Device) Loras() []LoraInfo {
	var n C.uint32_t
	C.sac_dev_list_loras(d.d, nil, 0, &n)
	if n == 0 {
		return nil
	}
	buf := make([]C.sac_lora_info, int(n))
	var m C.uint32_t
	C.sac_dev_list_loras(d.d, &buf[0], n, &m)
	out := make([]LoraInfo, 0, int(n))
	for i := 0; i < int(n) && i < int(m); i++ {
		b := &buf[i]
		out = append(out, LoraInfo{Handle: uint32(b.lora), Model: uint32(b.model), SeqsOpen: uint32(b.seqs_open),
			VersionID: uint64(b.version_id), Spec: LoraSpec{Model: uint32(b.spec.model), LoraID: C.GoString(&b.spec.lora_id[0]),
				Version: C.GoString(&b.spec.version[0]), WeightsBytes: uint64(b.spec.weights_bytes), LoadTimeNs: uint64(b.spec.load_time_ns)}})
	}
	return out
}

func (s *LoraSpec) toC() (c C.sac_lora_spec) {
	id, v := C.CString(s.LoraID), C.CString(s.Version)
	defer C.free(unsafe.Pointer(id))
	defer C.free(unsafe.Pointer(v))
	C.sac_lora_spec_fill(&c, C.uint32_t(s.Model), id, v, C.uint64_t(s.WeightsBytes), C.uint64_t(s.LoadTimeNs))
	return
}

// LoraLoadOut is sac_lora_load_out.
type LoraLoadOut struct {
	AlreadyLoaded bool
	Lora          uint32
	LoadID        uint64
	LoadTimeNs    uint64
}

// LoraLoadBegin starts loading an adapter (the device is "in flight" with a load until LoraLoadEnd).
func (d *Device) LoraLoadBegin(spec LoraSpec) (LoraLoadOut, *Err) {
	cs := spec.toC()
	var out C.sac_lora_load_out
	var e C.sac_err
	rc := C.sac_dev_lora_load_begin(d.d, &cs, &out, &e)
	if err := errOf(rc, &e); err != nil {
		return LoraLoadOut{}, err
	}
	return LoraLoadOut{AlreadyLoaded: out.already_loaded != 0, Lora: uint32(out.lora), LoadID: uint64(out.load_id),
		LoadTimeNs: uint64(out.load_time_ns)}, nil
}

// LoraLoadEnd ends the adapter load in flight; with completed the adapter appears and its handle is returned.
func (d *Device) LoraLoadEnd(loadID uint64, completed bool) (uint32, *Err) {
	var l C.sac_lora_t
	var e C.sac_err
	comp := C.int32_t(0)
	if completed {
		comp = 1
	}
	rc := C.sac_dev_lora_load_end(d.d, C.uint64_t(loadID), comp, &l, &e)
	if er := errOf(rc, &e); er != nil {
		return 0, er
	}
	return uint32(l), nil
}

// LoadLora is the one-shot load (begin and end) for tests and the oracle path.
func (d *Device) LoadLora(spec LoraSpec) (lora uint32, already bool, err *Err) {
	cs := spec.toC()
	var l C.sac_lora_t
	var al C.int32_t
	var e C.sac_err
	rc := C.sac_dev_load_lora(d.d, &cs, &l, &al, &e)
	if er := errOf(rc, &e); er != nil {
		return 0, false, er
	}
	return uint32(l), al != 0, nil
}

// UnloadLora frees the slot of an adapter.
func (d *Device) UnloadLora(lora uint32) *Err {
	var e C.sac_err
	return errOf(C.sac_dev_unload_lora(d.d, C.sac_lora_t(lora), &e), &e)
}

// EntryInfo is sac_entry_info: what the logs of the grader need of an entry of the Step in flight.
type EntryInfo struct {
	Seq, Seed                     uint64
	ModelVersionID, LoraVersionID uint64
	TagID, Model, Lora            uint32
	Temperature, TopP             float32
}

// StepEntries returns the entries of the Step in flight (n of them, in the order of the request).
func (d *Device) StepEntries(stepID uint64, n int) ([]EntryInfo, *Err) {
	if n <= 0 {
		return nil, nil
	}
	buf := make([]C.sac_entry_info, n)
	var got C.uint32_t
	var e C.sac_err
	rc := C.sac_dev_step_entries(d.d, C.uint64_t(stepID), &buf[0], C.uint32_t(n), &got, &e)
	if er := errOf(rc, &e); er != nil {
		return nil, er
	}
	out := make([]EntryInfo, 0, int(got))
	for i := 0; i < int(got) && i < n; i++ {
		b := &buf[i]
		out = append(out, EntryInfo{Seq: uint64(b.seq), Seed: uint64(b.seed), ModelVersionID: uint64(b.model_version_id),
			LoraVersionID: uint64(b.lora_version_id), TagID: uint32(b.tag_id), Model: uint32(b.model), Lora: uint32(b.lora),
			Temperature: float32(b.temperature), TopP: float32(b.top_p)})
	}
	return out, nil
}

// ---------------------------------------------------------------------------------------------------------------
// KV export and import (simaccel_core.h 7.1, API 0.3)

// ExportOut is sac_export_out: an export of the device.
type ExportOut struct {
	NBlocks                       uint32
	ExportID, Epoch, Bytes        uint64
	KVBytesPerToken               uint64
	ModelVersionID, LoraVersionID uint64
	Seq                           uint64
	TagID, BlockTokens            uint32
	ExportsOpen                   uint32
}

func exportOutOf(c *C.sac_export_out) ExportOut {
	return ExportOut{NBlocks: uint32(c.n_blocks), ExportID: uint64(c.export_id), Epoch: uint64(c.epoch), Bytes: uint64(c.bytes),
		KVBytesPerToken: uint64(c.kv_bytes_per_token), ModelVersionID: uint64(c.model_version_id), LoraVersionID: uint64(c.lora_version_id),
		Seq: uint64(c.seq), TagID: uint32(c.tag_id), BlockTokens: uint32(c.block_tokens), ExportsOpen: uint32(c.exports_open)}
}

// ExportKV makes an export of the listed blocks for an open sequence.
func (d *Device) ExportKV(seq uint64, blocks []uint32) (ExportOut, *Err) {
	var out C.sac_export_out
	var e C.sac_err
	var pin runtime.Pinner
	var p *C.uint32_t
	if len(blocks) > 0 {
		pin.Pin(&blocks[0])
		defer pin.Unpin()
		p = (*C.uint32_t)(unsafe.Pointer(&blocks[0]))
	}
	rc := C.sac_dev_export_kv(d.d, C.sac_seq_t(seq), p, C.uint32_t(len(blocks)), &out, &e)
	if err := errOf(rc, &e); err != nil {
		return ExportOut{}, err
	}
	return exportOutOf(&out), nil
}

// ReleaseExports releases exports of this device by id; nListedIDs and nListedHandles are the lengths of the two lists of the
// request (the checks of the call use them).
func (d *Device) ReleaseExports(ids []uint64, nListedIDs, nListedHandles uint32) (released, unknown uint32, err *Err) {
	var e C.sac_err
	var pin runtime.Pinner
	var p *C.uint64_t
	if len(ids) > 0 {
		pin.Pin(&ids[0])
		defer pin.Unpin()
		p = (*C.uint64_t)(unsafe.Pointer(&ids[0]))
	}
	var rel, unk C.uint32_t
	rc := C.sac_dev_release_exports(d.d, p, C.uint32_t(len(ids)), C.uint32_t(nListedIDs), C.uint32_t(nListedHandles), &rel, &unk, &e)
	if er := errOf(rc, &e); er != nil {
		return 0, 0, er
	}
	return uint32(rel), uint32(unk), nil
}

// ExportClose closes one export without any check; it reports whether the export was open.
func (d *Device) ExportClose(id uint64) bool { return C.sac_dev_export_close(d.d, C.uint64_t(id)) == 1 }

// GetExport returns the record of an open export.
func (d *Device) GetExport(id uint64) (ExportOut, *Err) {
	var out C.sac_export_out
	var e C.sac_err
	if err := errOf(C.sac_dev_get_export(d.d, C.uint64_t(id), &out, &e), &e); err != nil {
		return ExportOut{}, err
	}
	return exportOutOf(&out), nil
}

// ListExports lists the open exports in the order they were made.
func (d *Device) ListExports() []ExportOut {
	var n C.uint32_t
	C.sac_dev_list_exports(d.d, nil, 0, &n)
	if n == 0 {
		return nil
	}
	buf := make([]C.sac_export_out, int(n))
	var m C.uint32_t
	C.sac_dev_list_exports(d.d, &buf[0], n, &m)
	out := make([]ExportOut, 0, int(n))
	for i := 0; i < int(n) && i < int(m); i++ {
		out = append(out, exportOutOf(&buf[i]))
	}
	return out
}

// ExportBlocks returns the blocks of an open export in list order.
func (d *Device) ExportBlocks(id uint64) ([]uint32, *Err) {
	var e C.sac_err
	var n C.uint32_t
	if err := errOf(C.sac_dev_export_blocks(d.d, C.uint64_t(id), nil, 0, &n, &e), &e); err != nil {
		return nil, err
	}
	out := make([]uint32, int(n))
	if n == 0 {
		return out, nil
	}
	var pin runtime.Pinner
	pin.Pin(&out[0])
	defer pin.Unpin()
	var m C.uint32_t
	if err := errOf(C.sac_dev_export_blocks(d.d, C.uint64_t(id), (*C.uint32_t)(unsafe.Pointer(&out[0])), n, &m, &e), &e); err != nil {
		return nil, err
	}
	return out, nil
}

// ExportRead returns the committed content of an open export as an image (SlotImageBytes per slot).
func (d *Device) ExportRead(id uint64, blockTokens uint32, nBlocks uint32) ([]byte, *Err) {
	size := int(nBlocks) * int(blockTokens) * SlotImageBytes
	img := make([]byte, size)
	var e C.sac_err
	var n C.size_t
	var p *C.uint8_t
	var pin runtime.Pinner
	if size > 0 {
		pin.Pin(&img[0])
		defer pin.Unpin()
		p = (*C.uint8_t)(unsafe.Pointer(&img[0]))
	}
	if err := errOf(C.sac_dev_export_read(d.d, C.uint64_t(id), p, C.size_t(size), &n, &e), &e); err != nil {
		return nil, err
	}
	return img[:int(n)], nil
}

// ExportDesc is sac_export_desc: what the importing device is told about an export.
type ExportDesc struct {
	Verdict         int32
	NBlocks         uint32
	BlockTokens     uint32
	KVBytesPerToken uint64
	Bytes           uint64
}

// ImportOut is sac_import_out.
type ImportOut struct {
	TagID           uint32
	ImportID, Epoch uint64
	Bytes           uint64
	ImageBytes      uint64
	ImportsInFlight uint32
}

// ImportBegin starts an import into the listed blocks for an open sequence.
func (d *Device) ImportBegin(seq uint64, desc ExportDesc, blocks []uint32) (ImportOut, *Err) {
	var cd C.sac_export_desc
	cd.struct_size = C.uint32_t(unsafe.Sizeof(cd))
	cd.verdict = C.int32_t(desc.Verdict)
	cd.n_blocks = C.uint32_t(desc.NBlocks)
	cd.block_tokens = C.uint32_t(desc.BlockTokens)
	cd.kv_bytes_per_token = C.uint64_t(desc.KVBytesPerToken)
	cd.bytes = C.uint64_t(desc.Bytes)
	var out C.sac_import_out
	var e C.sac_err
	var pin runtime.Pinner
	var p *C.uint32_t
	if len(blocks) > 0 {
		pin.Pin(&blocks[0])
		defer pin.Unpin()
		p = (*C.uint32_t)(unsafe.Pointer(&blocks[0]))
	}
	rc := C.sac_dev_import_begin(d.d, C.sac_seq_t(seq), &cd, p, C.uint32_t(len(blocks)), &out, &e)
	if err := errOf(rc, &e); err != nil {
		return ImportOut{}, err
	}
	return ImportOut{TagID: uint32(out.tag_id), ImportID: uint64(out.import_id), Epoch: uint64(out.epoch), Bytes: uint64(out.bytes),
		ImageBytes: uint64(out.image_bytes), ImportsInFlight: uint32(out.imports_in_flight)}, nil
}

// ImportEnd ends the import in flight with this id: completed writes the image (a BUSY error means an operation is in flight and
// the import stays), else the import is dropped.
func (d *Device) ImportEnd(id uint64, completed bool, image []byte, tXferNs uint64) *Err {
	var e C.sac_err
	comp := C.int32_t(0)
	if completed {
		comp = 1
	}
	var p *C.uint8_t
	var pin runtime.Pinner
	if len(image) > 0 {
		pin.Pin(&image[0])
		defer pin.Unpin()
		p = (*C.uint8_t)(unsafe.Pointer(&image[0]))
	}
	return errOf(C.sac_dev_import_end(d.d, C.uint64_t(id), comp, p, C.size_t(len(image)), C.uint64_t(tXferNs), &e), &e)
}

// KVStats is sac_kv_stats.
type KVStats struct {
	ExportsOpen, ImportsInFlight, MaxExports, MaxImports uint32
	MaxExportBlocks, MaxImportBlocks                     uint32
	ExportsTotal, ImportsTotal                           uint64
	ExportBlocksOpen, ImportBlocksInFlight               uint64 // the sums that the two block limits bound
}

func (d *Device) KVStats() KVStats {
	var c C.sac_kv_stats
	C.sac_dev_get_kv_stats(d.d, &c)
	return KVStats{ExportsOpen: uint32(c.exports_open), ImportsInFlight: uint32(c.imports_in_flight), MaxExports: uint32(c.max_exports),
		MaxImports: uint32(c.max_imports), MaxExportBlocks: uint32(c.max_export_blocks), MaxImportBlocks: uint32(c.max_import_blocks),
		ExportsTotal: uint64(c.exports_total), ImportsTotal: uint64(c.imports_total), ExportBlocksOpen: uint64(c.export_blocks_open),
		ImportBlocksInFlight: uint64(c.import_blocks_in_flight)}
}

// TagKVStats is sac_tag_kv_stats: the KV that moved for the sequences of a tag.
type TagKVStats struct {
	TagID                                           uint32
	ExportBlocks, ImportBlocks, ImportBytes, XferNs uint64
}

// TagKVStatsByID returns the transfer counters of a tag id; ok is false for an id that does not exist.
func (d *Device) TagKVStatsByID(id uint32) (TagKVStats, bool) {
	var c C.sac_tag_kv_stats
	if C.sac_dev_tag_kv_stats(d.d, C.uint32_t(id), &c) != C.SAC_OK {
		return TagKVStats{}, false
	}
	return TagKVStats{TagID: uint32(c.tag_id), ExportBlocks: uint64(c.kv_export_blocks), ImportBlocks: uint64(c.kv_import_blocks),
		ImportBytes: uint64(c.kv_import_bytes), XferNs: uint64(c.kv_xfer_ns)}, true
}
