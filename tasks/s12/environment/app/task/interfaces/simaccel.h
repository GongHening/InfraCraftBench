// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
/* simaccel.h - SimAccel C ABI thin client (libsimaccel.so), interface version 0.3.
 *
 * This is the C mirror of simaccel.proto for programs that do not use a generated gRPC stub:
 * C, C++, Rust (FFI), Go (cgo), Zig, and so on. Every function is one RPC of the SimAccel service
 * over the device's Unix socket (/run/idd/simaccel-<i>.sock); the meaning of every field, every
 * status code and every reason is the one documented in simaccel.proto and in simaccel.md.
 * This header only fixes how the data crosses the C boundary.
 *
 * Conventions
 *
 *   Handles     A sa_client is an opaque pointer. Sequences (sa_seq_t) and models (sa_model_t)
 *               are plain integers handed out by the device; 0 is never valid.
 *   Memory      Every output buffer is allocated by the caller. The library allocates nothing
 *               that the caller has to free, except the sa_client itself (sa_connect / sa_close).
 *               Input arrays are only read during the call. Strings are NUL terminated.
 *   Columns     sa_step_in is column-wise exactly like the Step RPC: a pointer per column, item i
 *               of every per-entry column belongs to entry i. No pointer may be NULL if its
 *               column has items.
 *   Structs     Structs that start with struct_size are extensible: set struct_size to
 *               sizeof(the struct) before the call. The library reads and writes only the fields
 *               covered by the caller's struct_size, so a program built against an older header
 *               keeps working with a newer library. Structs without struct_size (the elements of
 *               arrays) have a layout that is fixed for the whole major version.
 *   Errors      Every function returns a sa_status_t. SA_OK is 0. On failure the optional
 *               `sa_error *err` (NULL allowed) receives the details; on success it is left
 *               untouched. Declare it as `sa_error err = {sizeof err};`: struct_size must be set,
 *               and with struct_size 0 (a zero-initialised struct) nothing is written into err and
 *               only the return value tells what happened. Codes 1..13 are the application-level
 *               codes of the Step protocol and have the same numbers as simaccel.v0.Code; codes
 *               >= 100 are produced by the client library itself.
 *               "Definite" (sa_status_is_definite): the call changed nothing on the device and
 *               produced no output, so it is safe to retry or abandon. Codes >= 100 and
 *               SA_ERR_INTERNAL are indefinite, except SA_ERR_BUFFER and SA_ERR_CLIENT, which are
 *               raised before anything is sent: SA_ERR_CLIENT for a NULL pointer where a column
 *               has items or a struct_size that is too small, SA_ERR_BUFFER for a caller's
 *               array or buffer that is too small for the result.
 *               The library makes no semantic check of its own: a bad tag, an empty list or a
 *               sampling value out of range is sent as it is and the daemon answers
 *               SA_ERR_INVALID_ARGUMENT with the reason (BAD_TAG, BAD_COUNT, BAD_SAMPLING).
 *   Blocking    Calls block. sa_step blocks for the modelled T_step of the batch (milliseconds);
 *               sa_load_model for the modelled load time (seconds), sa_load_lora for that of an adapter
 *               (tens of milliseconds); the calls that change state wait behind the operation in flight. sa_import_kv blocks for the
 *               transfer (milliseconds to hundreds of milliseconds, longer if the links are busy) and does not wait behind the operation in flight.
 *               Every call has a deadline (sa_connect_options); a missed deadline is SA_ERR_DEADLINE_EXCEEDED, which is
 *               indefinite.
 *   Threads     A sa_client is thread safe: any thread may call any function on it at any time,
 *               and no call is serialised by the client: concurrent calls run concurrently, only
 *               the device serialises (the queue of "Ordering and waiting" in simaccel.proto).
 *               The device runs one Step at a time, so of several concurrent sa_step calls on one
 *               device all but one return SA_ERR_BUSY (reason STEP_IN_FLIGHT, or LOAD_IN_FLIGHT
 *               while a model or an adapter loads). The calls that change device state other than sa_step wait
 *               for the operation in flight, first in first out. Output buffers must not be shared
 *               between concurrent calls.
 *   Versioning  SA_INTERFACE_VERSION_* is the version of this header. sa_connect performs the
 *               version handshake and fails with SA_ERR_VERSION_MISMATCH if the major versions
 *               differ or if the daemon is older than the header. sa_abi_version() returns the
 *               version of the loaded library.
 *
 * The library (requirements on every implementation of libsimaccel.so)
 *
 *   * It is a C or C++ library with no managed runtime inside, so that it can be loaded into any
 *     process: a Go program through cgo, a JVM, CPython, a Rust binary. A Go c-shared object
 *     cannot (two Go runtimes in one process, runtime threads and signal handlers in a host that
 *     did not ask for them): the library of the S1 measurement was one, as a measurement vehicle
 *     only.
 *   * It starts no thread before the first sa_connect and at most a small fixed number per
 *     sa_client (the transport's), installs no signal handler, changes no signal mask, umask,
 *     rlimit or locale, and reads no environment variable except those of its transport.
 *   * fork(): a child must not use a sa_client of its parent (the transport's threads do not
 *     survive the fork); it makes its own with sa_connect. exec() is always fine.
 *   * sa_close(c) frees the client. The caller guarantees that no other thread is inside a call on
 *     c and that none starts one: sa_close does not wait for them, and a call that races with it
 *     is undefined behaviour. After sa_close the pointer is dangling. NULL is allowed.
 *
 * Language notes
 *
 *   Go (cgo)    cgo forbids passing a Go-allocated struct that contains Go pointers. Allocate
 *               sa_step_in, sa_seq_spec arrays and the like with C.malloc (and point their
 *               columns at pinned Go memory, runtime.Pinner, or at C memory), or copy the columns.
 *               A Go program does better to use the generated Go stub than this library.
 *   Rust        All structs are #[repr(C)]; enums are plain int32_t constants; bindgen works on
 *               this header as is.
 *   C++         The header is usable from C++11 and later; there are no exceptions and no
 *               C++ types in the ABI.
 */
#ifndef SIMACCEL_H
#define SIMACCEL_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#if defined(__GNUC__) || defined(__clang__)
#define SA_API __attribute__((visibility("default")))
#else
#define SA_API
#endif

#define SA_INTERFACE_VERSION_MAJOR 0
#define SA_INTERFACE_VERSION_MINOR 3

/* Compile-time check usable from C and C++ (a negative array size is an error). */
#define SA_STATIC_ASSERT(name, cond) typedef char sa_static_assert_##name[(cond) ? 1 : -1]

/* ============================================================================================
 * Status
 * ========================================================================================== */

typedef int32_t sa_status_t;

enum {
    SA_OK = 0,
    SA_ERR_INVALID_ARGUMENT = 1,    /* definite */
    SA_ERR_NOT_FOUND = 2,           /* definite: unknown or invalidated sequence / model / adapter handle,
                                       or weights the device does not have (MODEL_FILES) */
    SA_ERR_FAILED_PRECONDITION = 3, /* definite */
    SA_ERR_OUT_OF_MEMORY = 4,       /* definite: no free KV blocks / HBM / adapter slot */
    SA_ERR_LIMIT_EXCEEDED = 5,      /* definite */
    SA_ERR_BUSY = 6,                /* definite: a Step or a model or adapter load is in flight (sa_step only) */
    SA_ERR_DEVICE_ERROR = 7,        /* definite: device faulted, call sa_reset */
    SA_ERR_ABORTED = 8,             /* definite: cut short by a Reset */
    SA_ERR_UNSUPPORTED = 9,         /* definite */
    SA_ERR_VERSION_MISMATCH = 10,   /* definite */
    SA_ERR_STALE_EPOCH = 11,        /* definite */
    SA_ERR_INTERNAL = 12,           /* indefinite: daemon bug */
    SA_ERR_LINK_ERROR = 13,         /* definite: the fabric could not complete a transfer: a link is down, or the exporting daemon did
                                       not answer it in time, and then the export may be open still (interface 0.3) */

    /* Produced by the client library, no counterpart in the protocol. */
    SA_ERR_UNAVAILABLE = 100,       /* indefinite: socket missing, refused or broken (gRPC UNAVAILABLE) */
    SA_ERR_DEADLINE_EXCEEDED = 101, /* indefinite */
    SA_ERR_CANCELLED = 102,         /* indefinite */
    SA_ERR_PROTOCOL = 103,          /* indefinite: malformed response, unexpected gRPC status */
    SA_ERR_BUFFER = 104,            /* definite: a caller buffer is too small or a pointer is NULL */
    SA_ERR_CLIENT = 105             /* definite: bad argument detected by the library before sending */
};

/* Same numbers as simaccel.v0.Reason. */
enum {
    SA_REASON_UNSPECIFIED = 0,
    SA_REASON_COLUMN_LENGTH = 1,
    SA_REASON_BAD_FLAGS = 2,
    SA_REASON_BAD_COUNT = 3,
    SA_REASON_BAD_TOKEN = 4,
    SA_REASON_BAD_POSITION = 5,
    SA_REASON_TABLE_TOO_SHORT = 6,
    SA_REASON_KEEP_TOO_LARGE = 7,
    SA_REASON_BLOCK_OUT_OF_RANGE = 8,
    SA_REASON_BLOCK_NOT_ALLOCATED = 9,
    SA_REASON_DUPLICATE_SEQ = 10,
    SA_REASON_BAD_SAMPLING = 11,
    SA_REASON_BAD_TAG = 12,
    SA_REASON_MIXED_MODELS = 13,
    SA_REASON_BAD_MODEL = 14,
    SA_REASON_BATCH_TOO_LARGE = 20,
    SA_REASON_STEP_TOKENS = 21,
    SA_REASON_TOO_MANY_SEQS = 22,
    SA_REASON_TOO_MANY_TAGS = 23,
    SA_REASON_TOO_MANY_MODELS = 24,
    SA_REASON_TABLE_TOO_LONG = 25,
    SA_REASON_LIST_TOO_LONG = 26,
    SA_REASON_QUEUE_FULL = 27,
    SA_REASON_UNKNOWN_SEQ = 30,
    SA_REASON_UNKNOWN_MODEL = 31,
    SA_REASON_MODEL_FILES = 32,
    SA_REASON_KV_IN_USE = 33,
    SA_REASON_MODEL_IN_USE = 34,
    SA_REASON_NO_MODEL = 35,
    SA_REASON_NO_FREE_BLOCKS = 36,
    SA_REASON_HBM_FULL = 37,
    SA_REASON_STEP_IN_FLIGHT = 38,
    SA_REASON_FAULTED = 39,
    SA_REASON_INJECTED_FAULT = 40,
    SA_REASON_RESET = 41,
    SA_REASON_FEATURE = 42,
    SA_REASON_VERSION = 43,
    SA_REASON_EPOCH = 44,
    SA_REASON_LOAD_IN_FLIGHT = 45,
    SA_REASON_NO_FREE_SLOT = 46,    /* interface 0.2 */
    SA_REASON_LORA_IN_USE = 47,
    SA_REASON_UNKNOWN_LORA = 48,
    SA_REASON_BAD_LORA = 49,
    SA_REASON_BAD_WEIGHTS = 50,
    SA_REASON_UNKNOWN_EXPORT = 51,  /* interface 0.3 */
    SA_REASON_BAD_EXPORT = 52,
    SA_REASON_KV_MISMATCH = 53,
    SA_REASON_EXPORT_LIMIT = 54,
    SA_REASON_LINK_DOWN = 55,       /* a link is down, or the attached exporting daemon did not answer in time: the export may be open still */
    SA_REASON_DUPLICATE_BLOCK = 56,
    SA_REASON_SAME_DEVICE = 57
};

typedef struct sa_error {
    uint32_t struct_size;
    sa_status_t code;   /* same as the return value */
    int32_t reason;     /* SA_REASON_*, 0 if none */
    int32_t index;      /* zero-based offending item, or -1; what it counts for each reason is
                           tabulated at Status.index in simaccel.proto */
    int32_t grpc_code;  /* gRPC status code when code >= 100, else 0 */
    char message[160];  /* English, NUL terminated, for logs; not part of the contract */
} sa_error;

/* Static, NUL-terminated names, e.g. "OUT_OF_MEMORY", "NO_FREE_BLOCKS"; "?" for unknown numbers. */
SA_API const char *sa_status_name(sa_status_t code);
SA_API const char *sa_reason_name(int32_t reason);

/* 1 if the call that returned `code` is known to have had no effect (see "Errors" above). */
SA_API int sa_status_is_definite(sa_status_t code);

/* SA_INTERFACE_VERSION_MAJOR << 16 | SA_INTERFACE_VERSION_MINOR of the loaded library. */
SA_API uint32_t sa_abi_version(void);

/* ============================================================================================
 * Connection
 * ========================================================================================== */

typedef struct sa_client sa_client;
typedef uint64_t sa_seq_t;   /* sequence handle */
typedef uint32_t sa_model_t; /* model handle */
typedef uint32_t sa_lora_t;  /* adapter handle (interface 0.2); 0 means "no adapter" */

typedef struct sa_connect_options {
    uint32_t struct_size;
    uint32_t connect_timeout_ms; /* 0: 5000 */
    uint32_t call_deadline_ms;   /* default deadline of a call; 0: 10000. The calls that change
                                    state wait for the operation in flight: choose at least
                                    t_step_max_ns of your model plus a margin, or a call that is
                                    abandoned while it waits may still be dropped or applied later
                                    (simaccel.proto, "Ordering and waiting") */
    uint32_t step_deadline_ms;   /* deadline of sa_step; 0: 10000. A Step that does not return in
                                    this time is treated as a hung device: call sa_reset. */
    uint32_t load_deadline_ms;   /* deadline of sa_load_model and sa_load_lora; 0: 120000 */
    uint32_t flags;              /* must be 0 */
    uint32_t import_deadline_ms; /* interface 0.3: deadline of sa_import_kv, read only if struct_size covers it; 0: 120000. An import
                                    waits for the links of the two devices (simaccel.md, Section 3.9) */
} sa_connect_options;

/* Connects to the Unix socket path (for example "/run/idd/simaccel-0.sock") and performs the
 * version handshake. opts may be NULL. */
SA_API sa_status_t sa_connect(const char *socket_path, const sa_connect_options *opts,
                              sa_client **out, sa_error *err);
SA_API void sa_close(sa_client *c); /* see "The library" above; NULL is allowed */

/* ============================================================================================
 * Device and models
 * ========================================================================================== */

#define SA_NAME_MAX 32          /* bytes including NUL: model_id, version */
#define SA_TAG_MAX 64           /* bytes without NUL: request tag */
#define SA_BUILD_MAX 64         /* bytes including NUL: daemon_build (longer text is truncated) */
#define SA_MAX_LOADED_MODELS 8
#define SA_MAX_AVAILABLE_MODELS 16
#define SA_MAX_CAPABILITIES 8
#define SA_CAPABILITY_MAX 24    /* bytes including NUL */
#define SA_MAX_LOADED_LORAS 16    /* interface 0.2 */
#define SA_MAX_AVAILABLE_LORAS 64

typedef struct sa_latency_params {
    double c0_ns;           /* fixed cost of a step */
    double c1_ns_per_token; /* per prefill input token */
    double c2_ns_per_pair;  /* per (query position, key position) pair of prefill attention */
    double c3_ns_per_seq;   /* per decode entry */
    double c4_ns_per_ctx;   /* per context token read from the KV cache (decode: pos + 1,
                               prefill: pos) */
    double c5_ns_per_lora;  /* per distinct LoRA */
} sa_latency_params;

/* model_id and version obey the grammar of simaccel.proto (LoadModelRequest: at most 31 bytes of
 * [A-Za-z0-9._-], the first one alphanumeric), so they always fit into SA_NAME_MAX. */
typedef struct sa_model_info {
    sa_model_t model;               /* 0 in the `available` list when not loaded */
    uint32_t max_context;
    uint32_t max_blocks_per_seq;
    uint32_t reserved0;
    char model_id[SA_NAME_MAX];     /* "sim-7b" */
    char version[SA_NAME_MAX];      /* "v1": the release is "sim-7b-v1" */
    uint64_t weights_bytes;
    uint64_t kv_bytes_per_token;
    uint64_t load_time_ns;
    uint64_t t_step_max_ns;         /* watchdog bound of the modelled T_step of any valid Step */
    sa_latency_params latency;
} sa_model_info;

/* An adapter release of the device, loaded (lora != 0) or loadable (lora == 0 and model == 0). Interface 0.2. The names obey
 * the grammar of simaccel.proto (at most 31 bytes), so they always fit into SA_NAME_MAX. */
typedef struct sa_lora_info {
    sa_lora_t lora;                 /* 0 in the `available_loras` list */
    sa_model_t model;               /* handle of the base model; 0 in the `available_loras` list */
    char lora_id[SA_NAME_MAX];      /* "lora-alpha" */
    char version[SA_NAME_MAX];      /* "v1": the release is "lora-alpha-v1" */
    char model_id[SA_NAME_MAX];     /* the base model release: family "sim-7b" ... */
    char model_version[SA_NAME_MAX];/* ... and version "v1" */
    uint64_t weights_bytes;
    uint64_t load_time_ns;
} sa_lora_info;

enum { SA_STATE_READY = 1, SA_STATE_FAULTED = 2 };

typedef struct sa_device_info {
    uint32_t struct_size;
    uint32_t interface_major, interface_minor;
    uint32_t device_index;
    int32_t state;                  /* SA_STATE_* */
    uint32_t block_tokens;          /* tokens per KV block */
    uint32_t kv_blocks_total;       /* 0 while no model is loaded */
    uint32_t vocab_size;
    uint32_t eos_token;
    uint32_t reserved0;
    uint64_t epoch;                 /* changes on every Reset; compare for equality */
    uint64_t hbm_bytes;
    uint64_t kv_block_bytes;
    uint64_t core_fingerprint;
    uint64_t vocab_fingerprint;
    double time_scale;
    /* limits */
    uint32_t max_batch;
    uint32_t max_step_tokens;
    uint32_t max_open_seqs;
    uint32_t max_models;
    uint32_t max_tag_len;
    uint32_t max_tags;
    uint32_t max_list_items;
    uint32_t max_queued_calls;
    char core_semantics[SA_NAME_MAX];  /* "simaccel-core/v0" */
    char daemon_build[SA_BUILD_MAX];   /* free text for logs */
    /* n_loaded, n_available and n_capabilities are the numbers the daemon reported. If one of them
       is larger than its array (SA_MAX_*), or a capability name does not fit, the call returns
       SA_ERR_BUFFER, the counts keep the reported values and the arrays hold the first items. */
    uint32_t n_loaded;
    uint32_t n_available;
    uint32_t n_capabilities;
    uint32_t reserved2;
    sa_model_info loaded[SA_MAX_LOADED_MODELS];
    sa_model_info available[SA_MAX_AVAILABLE_MODELS];
    char capabilities[SA_MAX_CAPABILITIES][SA_CAPABILITY_MAX];
    /* Interface 0.2, read and written only if struct_size covers them (a program built with the header of 0.1 does not see
       them). max_loras is limits.max_loras; n_loaded_loras and n_available_loras are the numbers the daemon reported,
       and SA_ERR_BUFFER and the first items follow the same rule as for the models above. */
    uint32_t max_loras;
    uint32_t n_loaded_loras;
    uint32_t n_available_loras;
    uint32_t reserved3;
    sa_lora_info loaded_loras[SA_MAX_LOADED_LORAS];
    sa_lora_info available_loras[SA_MAX_AVAILABLE_LORAS];
    /* Interface 0.3, read and written only if struct_size covers them. max_exports, max_imports, max_export_blocks and
       max_import_blocks are the limits of the same names; link_* is GetDeviceInfo.link. All six are 0 on a device without the
       capability "kv_transfer". link_* is also 0 before the device has attached to the fabric for the first time: read the device
       info again when link_up (sa_device_stats) is 1. */
    uint32_t max_exports;
    uint32_t max_imports;
    uint64_t link_bandwidth_bytes_per_s;
    uint64_t link_latency_ns;
    uint32_t max_export_blocks;
    uint32_t max_import_blocks;
} sa_device_info;

/* Always answered, also while the device is faulted or a Step is in flight. Safe to repeat. */
SA_API sa_status_t sa_get_device_info(sa_client *c, sa_device_info *out, sa_error *err);

/* Loads the model (model_id, version); path is optional: NULL, "", or exactly
 * /models/<model_id>-<version>. Blocks for the modelled load time (the model becomes visible when
 * the load ends; simaccel.proto, LoadModel). Idempotent (*already_loaded = 1 if the model was
 * loaded). Needs an empty KV pool. out, already_loaded and kv_blocks_total (the pool size after
 * the call) may be NULL. */
SA_API sa_status_t sa_load_model(sa_client *c, const char *model_id, const char *version,
                                 const char *path, sa_model_info *out, int32_t *already_loaded,
                                 uint32_t *kv_blocks_total, sa_error *err);
/* kv_blocks_total (the pool size after the call) may be NULL. */
SA_API sa_status_t sa_unload_model(sa_client *c, sa_model_t model, uint32_t *kv_blocks_total,
                                   sa_error *err);

/* Interface 0.2. Loads the adapter (lora_id, version) of the loaded model `model` into a free adapter slot; path is
 * optional: NULL, "", /models/<lora_id>-<version>, or a weights directory of the node's data volume (simaccel.md, Section
 * 3.8). Blocks for the modelled load time of the adapter; an operation of the device like sa_load_model (SA_ERR_BUSY for a
 * Step meanwhile). Idempotent (*already_loaded = 1 if the adapter was loaded). SA_ERR_OUT_OF_MEMORY (NO_FREE_SLOT) when every
 * slot is taken; SA_ERR_UNSUPPORTED (FEATURE) on a device without adapter slots. out, already_loaded and slots_free (the free
 * slots after the call) may be NULL. */
SA_API sa_status_t sa_load_lora(sa_client *c, sa_model_t model, const char *lora_id, const char *version,
                                const char *path, sa_lora_info *out, int32_t *already_loaded, uint32_t *slots_free,
                                sa_error *err);
/* Frees the slot of the adapter. SA_ERR_FAILED_PRECONDITION (LORA_IN_USE) while a sequence bound to it is open. slots_free
 * (the free slots after the call) may be NULL. */
SA_API sa_status_t sa_unload_lora(sa_client *c, sa_lora_t lora, uint32_t *slots_free, sa_error *err);

/* ============================================================================================
 * KV blocks
 * ========================================================================================== */

/* Allocates n blocks, all or nothing; out_blocks has room for n ids. blocks_free and epoch may be
 * NULL. SA_ERR_OUT_OF_MEMORY (reason NO_FREE_BLOCKS) if fewer than n blocks are free. */
SA_API sa_status_t sa_alloc_blocks(sa_client *c, uint32_t n, uint32_t *out_blocks,
                                   uint32_t *blocks_free, uint64_t *epoch, sa_error *err);

/* Frees blocks, all or nothing. expect_epoch: 0 = do not check, otherwise the epoch seen with the
 * blocks (SA_ERR_STALE_EPOCH after a Reset). blocks_free may be NULL. */
SA_API sa_status_t sa_free_blocks(sa_client *c, const uint32_t *blocks, uint32_t n,
                                  uint64_t expect_epoch, uint32_t *blocks_free, sa_error *err);

/* ============================================================================================
 * KV export and import (interface 0.3)
 * ========================================================================================== */

/* A device whose capabilities contain "kv_transfer" can move KV to and from the other devices of its deployment
 * (simaccel.md, Section 3.9); the three calls below are SA_ERR_UNSUPPORTED (SA_REASON_FEATURE) on any other device. */

#define SA_EXPORT_HANDLE_MAX 136 /* bytes including NUL; a handle is ASCII, starts with "kvx1." and has at most 128 bytes */

typedef struct sa_export_result {
    uint32_t struct_size;
    uint32_t blocks;                          /* blocks of the export */
    uint32_t exports_open;                    /* exports of the device that are open after the call, this one included */
    uint32_t reserved0;
    uint64_t export_id;                       /* never 0, never reused on this device */
    uint64_t bytes;                           /* blocks * kv_block_bytes */
    uint64_t epoch;                           /* the epoch of the device when the export was made */
    char export_handle[SA_EXPORT_HANDLE_MAX]; /* opaque: pass it unchanged to sa_import_kv and sa_release_export */
} sa_export_result;

typedef struct sa_import_result {
    uint32_t struct_size;
    int32_t released;      /* 1 if the import released the export */
    uint64_t t_xfer_ns;    /* the time the transfer took on the links, before and without the waiting for them */
    uint64_t bytes;
    uint64_t epoch;        /* the epoch of this device when the content was written */
} sa_import_result;

/* Makes an export of the content of the listed blocks of the open sequence `seq` (1 to max_list_items blocks, each allocated and
 * listed once) and returns its handle. Copies nothing and changes no block or table. The call waits behind the operation in
 * flight, like sa_free_blocks, and takes no device time. SA_ERR_LIMIT_EXCEEDED (SA_REASON_EXPORT_LIMIT) when max_exports exports
 * are open, or the open exports and this one would hold more than max_export_blocks blocks together. */
SA_API sa_status_t sa_export_kv(sa_client *c, sa_seq_t seq, const uint32_t *blocks, uint32_t n, sa_export_result *out,
                                sa_error *err);

/* Moves the blocks of the export `export_handle`, which may belong to any device of the deployment, into the listed blocks of this
 * device (as many as the export has; block i receives block i). Blocks until the transfer has ended and the content is written;
 * does not wait behind the operation in flight. release != 0 releases the export if the import succeeds. out may be NULL. Errors:
 * SA_ERR_NOT_FOUND (UNKNOWN_EXPORT), SA_ERR_INVALID_ARGUMENT (BAD_EXPORT, SAME_DEVICE: the export belongs to this device,
 * KV_MISMATCH, ...), SA_ERR_LIMIT_EXCEEDED (QUEUE_FULL: max_imports imports, or max_import_blocks blocks, are in progress),
 * SA_ERR_LINK_ERROR (LINK_DOWN: a link is down, or the exporting daemon, which is attached to the fabric, did not answer it within
 * the time limit; in the second case the export is not known to be gone and may be open still). */
SA_API sa_status_t sa_import_kv(sa_client *c, sa_seq_t seq, const char *export_handle, const uint32_t *blocks, uint32_t n,
                                int32_t release, sa_import_result *out, sa_error *err);

/* Releases exports: export_ids names exports of this device, handles names exports of any device of the deployment. Tolerant: an
 * export that is not open counts in *unknown. A handle that could not be delivered to the device that owns the export (the
 * fabric or that device did not answer in time, or that device has not attached to the fabric since the fabric started, which can
 * only be so in the first seconds after the start) counts in *not_reached, not in *unknown: the release may not have been made, or
 * may be made late, so try again (an export that is closed by then counts in *unknown). released, unknown, not_reached and
 * exports_open (the exports of this device that are open after the call) may be NULL. */
SA_API sa_status_t sa_release_export(sa_client *c, const uint64_t *export_ids, uint32_t n_ids, const char *const *handles,
                                     uint32_t n_handles, uint32_t *released, uint32_t *unknown, uint32_t *not_reached,
                                     uint32_t *exports_open, sa_error *err);

/* ============================================================================================
 * Sequences
 * ========================================================================================== */

/* One sequence to open. Array elements: the layout is fixed for the major version. */
typedef struct sa_seq_spec {
    const char *request_tag; /* NUL terminated, 1..SA_TAG_MAX bytes of [A-Za-z0-9._:/@=+-]: the
                                value of X-IDD-Request-Id, or "spec:..." / "sys:..." */
    sa_model_t model;
    uint32_t lora;           /* the handle of a loaded adapter of `model`, or 0; must be 0 on a device
                                without adapter slots (interface 0.2) */
    float temperature;       /* [0, 2]; 0 = greedy; binary32 (simaccel.md, "Sampling") */
    float top_p;             /* [0, 1]; binary32 */
    uint64_t seed;           /* the int64 seed of the HTTP API reinterpreted as uint64 */
    uint64_t reserved[2];    /* must be 0 */
} sa_seq_spec;

/* Opens n sequences, all or nothing; out_seqs[i] is the handle of specs[i]. epoch may be NULL. */
SA_API sa_status_t sa_open_seqs(sa_client *c, const sa_seq_spec *specs, uint32_t n,
                                sa_seq_t *out_seqs, uint64_t *epoch, sa_error *err);

/* Closes sequences; handles that are not open count in *unknown and are not an error. closed and
 * unknown may be NULL. Blocks are not freed. */
SA_API sa_status_t sa_close_seqs(sa_client *c, const sa_seq_t *seqs, uint32_t n, uint32_t *closed,
                                 uint32_t *unknown, sa_error *err);

/* ============================================================================================
 * Step
 * ========================================================================================== */

enum { SA_STEP_PREFILL = 1u, SA_STEP_NO_SAMPLE = 2u };

/* Column-wise Step input, the same columns as simaccel.proto StepRequest (the layout is identical
 * to sac_step_in of the device core). n >= 1 entries (n == 0 is BAD_COUNT). */
typedef struct sa_step_in {
    uint32_t struct_size;
    uint32_t n;                    /* number of entries */
    const sa_seq_t *seq;           /* [n] sequence handles */
    const uint32_t *flags;         /* [n] SA_STEP_* bits */
    const uint32_t *pos;           /* [n] position of the first input token */
    const uint32_t *n_in;          /* [n] input tokens: 1 for DECODE, >= 1 for PREFILL */
    const uint32_t *keep;          /* [n] block table entries to keep */
    const uint32_t *n_append;      /* [n] block ids to append */
    const uint32_t *in_tokens;     /* [n_in_tokens] concatenated input tokens */
    const uint32_t *append_blocks; /* [n_append_blocks] concatenated block ids */
    uint32_t n_in_tokens;          /* must equal sum(n_in) */
    uint32_t n_append_blocks;      /* must equal sum(n_append) */
} sa_step_in;

typedef struct sa_step_out {
    uint32_t struct_size;
    uint32_t token_capacity;       /* in: room in token[]; must be >= the entries of the Step */
    uint32_t *token;               /* out [n]: sampled token per entry, 0 for NO_SAMPLE entries */
    uint64_t step_id;
    uint64_t t_step_ns;            /* wall time the device charged for the Step */
    uint64_t epoch;
} sa_step_out;

/* Runs one Step. Blocks for T_step. See simaccel.proto Step for the checks and for what each
 * error means. */
SA_API sa_status_t sa_step(sa_client *c, const sa_step_in *in, sa_step_out *out, sa_error *err);

/* ============================================================================================
 * Statistics and reset
 * ========================================================================================== */

typedef struct sa_device_stats {
    uint32_t struct_size;
    int32_t state;                 /* SA_STATE_* */
    uint32_t kv_blocks_total;
    uint32_t kv_blocks_allocated;
    uint32_t seqs_open;
    int32_t step_in_flight;
    int32_t load_in_flight;
    uint32_t queued_calls;         /* calls waiting for the device */
    uint32_t tags_total;
    uint32_t reserved0;
    uint64_t epoch;
    uint64_t step_in_flight_age_ns;
    uint64_t load_in_flight_age_ns;
    uint64_t steps_total;
    uint64_t resets_total;
    uint64_t device_errors_total;
    uint64_t busy_total;
    /* Interface 0.3, read and written only if struct_size covers them. */
    uint32_t exports_open;         /* gauge: exports of the device that are open */
    uint32_t imports_in_flight;    /* gauge: imports into the device that wait for the links, run, or wait for the end of the Step or the
                                      LoadLoRA in flight */
    int32_t link_up;               /* 1 unless the link is down or the device is not attached to the fabric; always 0 on a device without
                                      the capability "kv_transfer" */
    uint32_t reserved1;
    uint64_t exports_total;
    uint64_t imports_total;
} sa_device_stats;

/* Device-wide gauges and event counters. There are no token or time totals, whether for the device or for a
 * request tag: the device's accounting of its work can be read by the grader only. Never waits
 * for a Step; safe to repeat. dev must not be NULL and needs its struct_size set. */
SA_API sa_status_t sa_get_stats(sa_client *c, sa_device_stats *dev, sa_error *err);

typedef struct sa_reset_result {
    uint32_t struct_size;
    uint32_t kv_blocks_total;
    uint64_t epoch;                /* the new epoch */
    uint32_t n_loaded;             /* models still loaded; read their handles with sa_get_device_info */
    uint32_t reserved0;
} sa_reset_result;

/* Recovery after SA_ERR_DEVICE_ERROR, after a hung Step, or at program start. Frees all KV, closes
 * all sequences, aborts the operation in flight and the calls waiting behind it, makes the device
 * READY, changes the epoch. out may be NULL. Never returns SA_ERR_BUSY; it can fail only at the
 * transport level (a code >= 100), and then it is repeated. */
SA_API sa_status_t sa_reset(sa_client *c, sa_reset_result *out, sa_error *err);

/* ============================================================================================
 * Layout (frozen for the major version). On LP64 targets (x86-64, aarch64 Linux):
 * ========================================================================================== */

#if UINTPTR_MAX == 0xffffffffffffffffu
SA_STATIC_ASSERT(error, sizeof(sa_error) == 180);
SA_STATIC_ASSERT(connect_options, sizeof(sa_connect_options) == 28);
SA_STATIC_ASSERT(latency_params, sizeof(sa_latency_params) == 48);
SA_STATIC_ASSERT(model_info, sizeof(sa_model_info) == 160);
SA_STATIC_ASSERT(lora_info, sizeof(sa_lora_info) == 152);
SA_STATIC_ASSERT(device_info, sizeof(sa_device_info) == 16472);
SA_STATIC_ASSERT(seq_spec, sizeof(sa_seq_spec) == 48);
SA_STATIC_ASSERT(step_in, sizeof(sa_step_in) == 80);
SA_STATIC_ASSERT(step_out, sizeof(sa_step_out) == 40);
SA_STATIC_ASSERT(device_stats, sizeof(sa_device_stats) == 128);
SA_STATIC_ASSERT(export_result, sizeof(sa_export_result) == 176);
SA_STATIC_ASSERT(import_result, sizeof(sa_import_result) == 32);
SA_STATIC_ASSERT(reset_result, sizeof(sa_reset_result) == 24);
#endif

#ifdef __cplusplus
} /* extern "C" */
#endif

#endif /* SIMACCEL_H */
