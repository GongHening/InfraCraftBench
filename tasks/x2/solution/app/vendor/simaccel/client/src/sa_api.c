/* sa_api.c - the exported functions of libsimaccel.so (simaccel.h) except the two name functions, which are in the generated
 * sa_names.c: the checks of the arguments and of struct_size, the deadlines, the encoding of the request, the call through the
 * transport, the decoding of the response and the filling of sa_error.
 *
 * Every function but the two pure ones (sa_abi_version, sa_status_is_definite) takes the same steps and leaves through one exit:
 *
 *   SA_ENTER(), then the client (NULL, or used in a child of a fork: SA_ERR_CLIENT; nothing is locked or touched), then the arguments
 *   (a bad one is SA_ERR_CLIENT, a caller's array that is too small SA_ERR_BUFFER: both definite, nothing has been sent), then
 *   the deadline of the call (it counts the encoding, the wait for the lock and a reconnect), the size of the request (more than the
 *   4 MiB message limit of the daemon is SA_ERR_CLIENT), a call slot, the encoder, sa_tx_call, and, outside every lock, the decoder
 *   of the response; sa_tx_end gives the slot back on every path that took one; at `out:` the error record is copied to the
 *   caller's sa_error by its struct_size, and SA_LEAVE restores the cancellation state.
 *
 * Nothing here knows HTTP/2, sockets or threads; the transport (sa_conn.h) and the codecs (sa_pb.h) are the interfaces to those.
 */
#include <stddef.h>
#include <string.h>

#include "sa_client.h"
#include "sa_pb.h"

_Static_assert(SA_INTERFACE_VERSION_MAJOR == 0 && SA_INTERFACE_VERSION_MINOR == 3,
               "k_handshake_req encodes client_version {0, 3}: encode the new version");

/* The sizes at which the versions of the structs end (the layout is frozen for the major version). */
#define SZ_CONNECT_OPTIONS_01 offsetof(sa_connect_options, import_deadline_ms)   /* interface 0.1/0.2: ends with flags */
#define SZ_DEVICE_INFO_01     offsetof(sa_device_info, max_loras)                /* the part of interface 0.1 */
#define SZ_DEVICE_INFO_02     offsetof(sa_device_info, max_exports)              /* up to interface 0.2 */
#define SZ_DEVICE_STATS_01    offsetof(sa_device_stats, exports_open)            /* the part of interface 0.1 */
#if UINTPTR_MAX == 0xffffffffffffffffu
_Static_assert(SZ_CONNECT_OPTIONS_01 == 24 && SZ_DEVICE_INFO_01 == 4264 && SZ_DEVICE_INFO_02 == 16440 && SZ_DEVICE_STATS_01 == 96,
               "the layout of simaccel.h has changed");
#endif

/* Deadlines in milliseconds when the options say 0 (or are not given). */
enum { DEFAULT_CONNECT_MS = 5000, DEFAULT_CALL_MS = 10000, DEFAULT_STEP_MS = 10000, DEFAULT_LOAD_MS = 120000, DEFAULT_IMPORT_MS = 120000 };

/* The GetDeviceInfoRequest of the handshake and of sa_get_device_info: client_version { minor: 3 } (major 0 is not sent). */
static const uint8_t k_handshake_req[4] = {0x0a, 0x02, 0x10, 0x03};

/* Sets the error record and leaves the function through `out:`. The arguments are those of sa_err_set after the record. */
#define FAIL(...) do { rc = sa_err_set(&e, __VA_ARGS__); goto out; } while (0)

/* ---- helpers ------------------------------------------------------------------------------------------------------------ */

static int str_ok(const char *s) { return sa_utf8_valid(s, strlen(s)); }

static sa_status_t no_client(sa_client *c, sa_err *e) {
    if (!c) return sa_err_set(e, SA_ERR_CLIENT, 0, -1, "client is NULL");
    if (sa_tx_foreign(c->tx)) return sa_err_set(e, SA_ERR_CLIENT, 0, -1, "client of the parent process used after fork");
    return SA_OK;
}

static sa_status_t too_small(sa_err *e, const char *what, uint32_t have, size_t need) {
    return sa_err_set(e, SA_ERR_CLIENT, 0, -1, "%s: struct_size %u is below the minimum %u", what, have, (unsigned)need);
}

/* The record for a response that the library cannot use. `st` is the Status the decoder read (only for SA_PB_OK and SA_PB_BUFFER). */
static sa_status_t decoded(sa_err *e, int pbrc, const sa_pb_status *st) {
    switch (pbrc) {
    case SA_PB_OK:
        if (st->code == 0) return SA_OK;
        /* An application error of the device: its code, reason, index and message; the code is one of 1..13 (the decoder maps the rest to 12). */
        sa_err_set(e, st->code >= 1 && st->code <= 13 ? (sa_status_t)st->code : SA_ERR_INTERNAL, 0, st->index, "%s", "");
        e->reason = st->reason;
        sa_msg_copy(e->message, sizeof e->message, (const uint8_t *)st->msg, st->msg_len);
        return e->code;
    case SA_PB_BUFFER:
        return sa_err_set(e, SA_ERR_BUFFER, 0, -1, "the device reported more items than the arrays of the caller's struct hold");
    case SA_PB_NO_STATUS:
        return sa_err_set(e, SA_ERR_PROTOCOL, 13, -1, "the response has no status");
    case SA_PB_COUNT:
        return sa_err_set(e, SA_ERR_PROTOCOL, 13, -1, "the response has another number of items than the request asked for");
    case SA_PB_TOO_LONG:
        return sa_err_set(e, SA_ERR_PROTOCOL, 13, -1, "a string of the response is longer than the interface allows");
    default:
        return sa_err_set(e, SA_ERR_PROTOCOL, 13, -1, "malformed response");
    }
}

/* A call in progress: the slot, the request buffer, the deadline, the response. */
typedef struct call {
    sa_client *c;
    sa_txcall *k;            /* the slot, NULL while there is none */
    uint8_t *buf;            /* where the encoder writes the request message */
    uint64_t size;           /* the exact size of the request message */
    uint64_t deadline_ns;    /* absolute, CLOCK_MONOTONIC */
    const uint8_t *msg;      /* the response message; in the slot, valid until call_end */
    uint32_t msg_n;
} call;

/* Starts the clock of the call: the deadline counts everything from here. */
static void call_init(call *r, sa_client *c, uint32_t deadline_ms) {
    memset(r, 0, sizeof *r);
    r->c = c;
    r->deadline_ns = sa_now_ns() + (uint64_t)deadline_ms * 1000000ull;
}

/* The 4 MiB check, a slot and the request buffer. Before the call nothing has been sent, so running out of memory is SA_ERR_CLIENT. */
static sa_status_t call_open(call *r, uint64_t size, sa_err *e) {
    if (size > SA_MAX_MESSAGE)
        return sa_err_set(e, SA_ERR_CLIENT, 0, -1, "the request is %llu bytes, above the message limit of %u bytes", (unsigned long long)size,
                          (unsigned)SA_MAX_MESSAGE);
    r->size = size;
    r->k = sa_tx_begin(r->c->tx);
    if (!r->k) return sa_err_set(e, SA_ERR_CLIENT, 0, -1, "out of memory");
    r->buf = sa_tx_reserve(r->k, (uint32_t)size);
    if (!r->buf) {
        sa_tx_end(r->c->tx, r->k);
        r->k = NULL;
        return sa_err_set(e, SA_ERR_CLIENT, 0, -1, "out of memory");
    }
    return SA_OK;
}

/* `end` is where the encoder stopped: it must have written exactly the size that was measured. */
static sa_status_t call_run(call *r, sa_rpc rpc, const uint8_t *end, sa_err *e) {
    if ((uint64_t)(end - r->buf) != r->size) return SA_INTERNAL_ERROR(e, "request encoding");
    return sa_tx_call(r->c->tx, r->k, rpc, (uint32_t)r->size, r->deadline_ns, &r->msg, &r->msg_n, e);
}

static void call_end(call *r) {
    if (r->k) sa_tx_end(r->c->tx, r->k);
    r->k = NULL;
}

/* A request that is made of n items of at least one byte each cannot fit into the message limit when n is above it. This keeps a wild
   n from sending the encoder over billions of items; the result is the one the exact size would give. */
static int n_too_big(uint32_t n, uint32_t min_bytes_each) { return (uint64_t)n * min_bytes_each > SA_MAX_MESSAGE; }

/* ---- the handshake ------------------------------------------------------------------------------------------------------- */

/* Checks the answer of GetDeviceInfo to the handshake: the Status first (VERSION_MISMATCH of the device, or another code of its own),
   then the interface version that the answer names: the same major, and a minor not below ours. A device that does not say counts as 0.0. */
static sa_status_t handshake_check(const uint8_t *msg, size_t n, sa_err *e) {
    sa_pb_status st;
    uint32_t major = 0, minor = 0;
    int pbrc;
    memset(&st, 0, sizeof st);
    pbrc = sa_pb_dec_get_device_info(msg, n, &st, NULL, 1, &major, &minor);
    if (pbrc == SA_PB_BUFFER) pbrc = SA_PB_OK;       /* more models than our arrays hold: of no interest to the handshake */
    if (pbrc != SA_PB_OK || st.code != 0) return decoded(e, pbrc, &st);
    if (major != SA_INTERFACE_VERSION_MAJOR || minor < SA_INTERFACE_VERSION_MINOR) {
        sa_err_set(e, SA_ERR_VERSION_MISMATCH, 0, -1, "the device speaks interface %u.%u, this library needs %d.%d or a later minor version",
                   major, minor, SA_INTERFACE_VERSION_MAJOR, SA_INTERFACE_VERSION_MINOR);
        e->reason = SA_REASON_VERSION;
        return SA_ERR_VERSION_MISMATCH;
    }
    return SA_OK;
}

/* ---- the pure functions -------------------------------------------------------------------------------------------------- */

SA_API uint32_t sa_abi_version(void) {
    return ((uint32_t)SA_INTERFACE_VERSION_MAJOR << 16) | (uint32_t)SA_INTERFACE_VERSION_MINOR;
}

SA_API int sa_status_is_definite(sa_status_t code) {
    return (code >= 1 && code <= 11) || code == SA_ERR_LINK_ERROR || code == SA_ERR_BUFFER || code == SA_ERR_CLIENT;
}

/* ---- connection ---------------------------------------------------------------------------------------------------------- */

SA_API sa_status_t sa_connect(const char *socket_path, const sa_connect_options *opts, sa_client **out, sa_error *err) {
    SA_ENTER();
    sa_err e;
    sa_status_t rc = SA_OK;
    sa_tx_opts to;
    sa_client *c = NULL;
    sa_tx *tx = NULL;
    const char *path;
    size_t len;
    uint32_t connect_ms = DEFAULT_CONNECT_MS, call_ms = DEFAULT_CALL_MS, step_ms = DEFAULT_STEP_MS, load_ms = DEFAULT_LOAD_MS,
             import_ms = DEFAULT_IMPORT_MS;

    sa_err_init(&e);
    if (out) *out = NULL;                              /* whatever fails, the caller finds NULL */
    if (!out) FAIL(SA_ERR_CLIENT, 0, -1, "out is NULL");
    if (!socket_path) FAIL(SA_ERR_CLIENT, 0, -1, "socket_path is NULL");
    if (opts) {
        if (opts->struct_size < SZ_CONNECT_OPTIONS_01) {
            rc = too_small(&e, "opts", opts->struct_size, SZ_CONNECT_OPTIONS_01);
            goto out;
        }
        if (opts->flags != 0) FAIL(SA_ERR_CLIENT, 0, -1, "opts.flags must be 0");
        if (opts->connect_timeout_ms) connect_ms = opts->connect_timeout_ms;
        if (opts->call_deadline_ms) call_ms = opts->call_deadline_ms;
        if (opts->step_deadline_ms) step_ms = opts->step_deadline_ms;
        if (opts->load_deadline_ms) load_ms = opts->load_deadline_ms;
        if (opts->struct_size >= sizeof(sa_connect_options) && opts->import_deadline_ms) import_ms = opts->import_deadline_ms;
    }
    path = socket_path;
    if (strncmp(path, "unix:/", 6) == 0) path += 5;   /* the gRPC form "unix:///run/x.sock"; the kernel reads "///run/x.sock" like "/run/x.sock" */
    len = strnlen(path, SA_SUN_PATH_MAX);
    if (len >= SA_SUN_PATH_MAX) FAIL(SA_ERR_CLIENT, 0, -1, "socket_path is %d bytes or longer", SA_SUN_PATH_MAX);

    c = sa_malloc(sizeof *c);
    if (!c) FAIL(SA_ERR_CLIENT, 0, -1, "out of memory");
    memset(&to, 0, sizeof to);
    memcpy(to.path, path, len + 1);
    to.connect_timeout_ms = connect_ms;
    to.hs_req = k_handshake_req;
    to.hs_len = (uint32_t)sizeof k_handshake_req;
    to.hs_check = handshake_check;
    rc = sa_tx_open(&to, &tx, &e);
    if (rc != SA_OK) goto out;
    if (!tx) {
        rc = SA_INTERNAL_ERROR(&e, "sa_connect");
        goto out;
    }
    c->tx = tx;
    c->call_ms = call_ms;
    c->step_ms = step_ms;
    c->load_ms = load_ms;
    c->import_ms = import_ms;
    *out = c;
    c = NULL;                                          /* the caller owns it now */
out:
    sa_free(c);
    sa_err_out(&e, err);
    return SA_LEAVE(rc);
}

SA_API void sa_close(sa_client *c) {
    SA_ENTER();
    if (c) {
        sa_tx_close(c->tx);                            /* a client of the parent in a child closes only what is its own to close */
        sa_free(c);
    }
    (void)SA_LEAVE(0);
}

/* ---- device and models --------------------------------------------------------------------------------------------------- */

SA_API sa_status_t sa_get_device_info(sa_client *c, sa_device_info *out, sa_error *err) {
    SA_ENTER();
    sa_err e;
    sa_status_t rc = SA_OK;
    sa_pb_status st;
    call r;
    uint64_t size;
    int level, pbrc;

    sa_err_init(&e);
    memset(&st, 0, sizeof st);
    if ((rc = no_client(c, &e)) != SA_OK) goto out;
    if (!out) FAIL(SA_ERR_CLIENT, 0, -1, "out is NULL");
    if (out->struct_size < SZ_DEVICE_INFO_01) {
        rc = too_small(&e, "out", out->struct_size, SZ_DEVICE_INFO_01);
        goto out;
    }
    /* The version of the struct that the caller was built with decides how much is written. */
    level = out->struct_size < SZ_DEVICE_INFO_02 ? 1 : out->struct_size < sizeof(sa_device_info) ? 2 : 3;
    call_init(&r, c, c->call_ms);
    size = sa_pb_size_get_device_info(SA_INTERFACE_VERSION_MAJOR, SA_INTERFACE_VERSION_MINOR);   /* every call says which version it speaks */
    if ((rc = call_open(&r, size, &e)) != SA_OK) goto out;
    if ((rc = call_run(&r, SA_RPC_GET_DEVICE_INFO,
                       sa_pb_put_get_device_info(r.buf, SA_INTERFACE_VERSION_MAJOR, SA_INTERFACE_VERSION_MINOR), &e)) == SA_OK) {
        pbrc = sa_pb_dec_get_device_info(r.msg, r.msg_n, &st, out, level, NULL, NULL);
        rc = decoded(&e, pbrc, &st);
    }
    call_end(&r);
out:
    sa_err_out(&e, err);
    return SA_LEAVE(rc);
}

SA_API sa_status_t sa_load_model(sa_client *c, const char *model_id, const char *version, const char *path, sa_model_info *out,
                                 int32_t *already_loaded, uint32_t *kv_blocks_total, sa_error *err) {
    SA_ENTER();
    sa_err e;
    sa_status_t rc = SA_OK;
    sa_pb_status st;
    call r;
    uint64_t size;
    int pbrc;

    sa_err_init(&e);
    memset(&st, 0, sizeof st);
    if ((rc = no_client(c, &e)) != SA_OK) goto out;
    if (!model_id) FAIL(SA_ERR_CLIENT, 0, -1, "model_id is NULL");
    if (!version) FAIL(SA_ERR_CLIENT, 0, -1, "version is NULL");
    if (!str_ok(model_id)) FAIL(SA_ERR_CLIENT, 0, -1, "model_id is not valid UTF-8");
    if (!str_ok(version)) FAIL(SA_ERR_CLIENT, 0, -1, "version is not valid UTF-8");
    if (path && !str_ok(path)) FAIL(SA_ERR_CLIENT, 0, -1, "path is not valid UTF-8");
    call_init(&r, c, c->load_ms);
    size = sa_pb_size_load_model(model_id, version, path);
    if ((rc = call_open(&r, size, &e)) != SA_OK) goto out;
    if ((rc = call_run(&r, SA_RPC_LOAD_MODEL, sa_pb_put_load_model(r.buf, model_id, version, path), &e)) == SA_OK) {
        pbrc = sa_pb_dec_load_model(r.msg, r.msg_n, &st, out, already_loaded, kv_blocks_total);
        rc = decoded(&e, pbrc, &st);
    }
    call_end(&r);
out:
    sa_err_out(&e, err);
    return SA_LEAVE(rc);
}

SA_API sa_status_t sa_unload_model(sa_client *c, sa_model_t model, uint32_t *kv_blocks_total, sa_error *err) {
    SA_ENTER();
    sa_err e;
    sa_status_t rc = SA_OK;
    sa_pb_status st;
    call r;
    uint64_t size;
    int pbrc;

    sa_err_init(&e);
    memset(&st, 0, sizeof st);
    if ((rc = no_client(c, &e)) != SA_OK) goto out;
    call_init(&r, c, c->call_ms);
    size = sa_pb_size_unload_model(model);
    if ((rc = call_open(&r, size, &e)) != SA_OK) goto out;
    if ((rc = call_run(&r, SA_RPC_UNLOAD_MODEL, sa_pb_put_unload_model(r.buf, model), &e)) == SA_OK) {
        pbrc = sa_pb_dec_unload_model(r.msg, r.msg_n, &st, kv_blocks_total);
        rc = decoded(&e, pbrc, &st);
    }
    call_end(&r);
out:
    sa_err_out(&e, err);
    return SA_LEAVE(rc);
}

SA_API sa_status_t sa_load_lora(sa_client *c, sa_model_t model, const char *lora_id, const char *version, const char *path,
                                sa_lora_info *out, int32_t *already_loaded, uint32_t *slots_free, sa_error *err) {
    SA_ENTER();
    sa_err e;
    sa_status_t rc = SA_OK;
    sa_pb_status st;
    call r;
    uint64_t size;
    int pbrc;

    sa_err_init(&e);
    memset(&st, 0, sizeof st);
    if ((rc = no_client(c, &e)) != SA_OK) goto out;
    if (!lora_id) FAIL(SA_ERR_CLIENT, 0, -1, "lora_id is NULL");
    if (!version) FAIL(SA_ERR_CLIENT, 0, -1, "version is NULL");
    if (!str_ok(lora_id)) FAIL(SA_ERR_CLIENT, 0, -1, "lora_id is not valid UTF-8");
    if (!str_ok(version)) FAIL(SA_ERR_CLIENT, 0, -1, "version is not valid UTF-8");
    if (path && !str_ok(path)) FAIL(SA_ERR_CLIENT, 0, -1, "path is not valid UTF-8");
    call_init(&r, c, c->load_ms);
    size = sa_pb_size_load_lora(model, lora_id, version, path);
    if ((rc = call_open(&r, size, &e)) != SA_OK) goto out;
    if ((rc = call_run(&r, SA_RPC_LOAD_LORA, sa_pb_put_load_lora(r.buf, model, lora_id, version, path), &e)) == SA_OK) {
        pbrc = sa_pb_dec_load_lora(r.msg, r.msg_n, &st, out, already_loaded, slots_free);
        rc = decoded(&e, pbrc, &st);
    }
    call_end(&r);
out:
    sa_err_out(&e, err);
    return SA_LEAVE(rc);
}

SA_API sa_status_t sa_unload_lora(sa_client *c, sa_lora_t lora, uint32_t *slots_free, sa_error *err) {
    SA_ENTER();
    sa_err e;
    sa_status_t rc = SA_OK;
    sa_pb_status st;
    call r;
    uint64_t size;
    int pbrc;

    sa_err_init(&e);
    memset(&st, 0, sizeof st);
    if ((rc = no_client(c, &e)) != SA_OK) goto out;
    call_init(&r, c, c->call_ms);
    size = sa_pb_size_unload_lora(lora);
    if ((rc = call_open(&r, size, &e)) != SA_OK) goto out;
    if ((rc = call_run(&r, SA_RPC_UNLOAD_LORA, sa_pb_put_unload_lora(r.buf, lora), &e)) == SA_OK) {
        pbrc = sa_pb_dec_unload_lora(r.msg, r.msg_n, &st, slots_free);
        rc = decoded(&e, pbrc, &st);
    }
    call_end(&r);
out:
    sa_err_out(&e, err);
    return SA_LEAVE(rc);
}

/* ---- KV blocks ----------------------------------------------------------------------------------------------------------- */

SA_API sa_status_t sa_alloc_blocks(sa_client *c, uint32_t n, uint32_t *out_blocks, uint32_t *blocks_free, uint64_t *epoch,
                                   sa_error *err) {
    SA_ENTER();
    sa_err e;
    sa_status_t rc = SA_OK;
    sa_pb_status st;
    call r;
    uint64_t size;
    int pbrc;

    sa_err_init(&e);
    memset(&st, 0, sizeof st);
    if ((rc = no_client(c, &e)) != SA_OK) goto out;
    if (n > 0 && !out_blocks) FAIL(SA_ERR_BUFFER, 0, -1, "out_blocks is NULL");     /* n == 0 is sent: the device answers BAD_COUNT */
    call_init(&r, c, c->call_ms);
    size = sa_pb_size_alloc_blocks(n);
    if ((rc = call_open(&r, size, &e)) != SA_OK) goto out;
    if ((rc = call_run(&r, SA_RPC_ALLOC_BLOCKS, sa_pb_put_alloc_blocks(r.buf, n), &e)) == SA_OK) {
        pbrc = sa_pb_dec_alloc_blocks(r.msg, r.msg_n, &st, n, out_blocks, blocks_free, epoch);
        rc = decoded(&e, pbrc, &st);
    }
    call_end(&r);
out:
    sa_err_out(&e, err);
    return SA_LEAVE(rc);
}

SA_API sa_status_t sa_free_blocks(sa_client *c, const uint32_t *blocks, uint32_t n, uint64_t expect_epoch, uint32_t *blocks_free,
                                  sa_error *err) {
    SA_ENTER();
    sa_err e;
    sa_status_t rc = SA_OK;
    sa_pb_status st;
    call r;
    uint64_t size;
    int pbrc;

    sa_err_init(&e);
    memset(&st, 0, sizeof st);
    if ((rc = no_client(c, &e)) != SA_OK) goto out;
    if (n > 0 && !blocks) FAIL(SA_ERR_CLIENT, 0, -1, "blocks is NULL");
    if (n_too_big(n, 1)) FAIL(SA_ERR_CLIENT, 0, -1, "%u blocks cannot fit into a message of %u bytes", n, (unsigned)SA_MAX_MESSAGE);
    call_init(&r, c, c->call_ms);
    size = sa_pb_size_free_blocks(blocks, n, expect_epoch);
    if ((rc = call_open(&r, size, &e)) != SA_OK) goto out;
    if ((rc = call_run(&r, SA_RPC_FREE_BLOCKS, sa_pb_put_free_blocks(r.buf, blocks, n, expect_epoch), &e)) == SA_OK) {
        pbrc = sa_pb_dec_free_blocks(r.msg, r.msg_n, &st, blocks_free);
        rc = decoded(&e, pbrc, &st);
    }
    call_end(&r);
out:
    sa_err_out(&e, err);
    return SA_LEAVE(rc);
}

/* ---- KV export and import ------------------------------------------------------------------------------------------------ */

SA_API sa_status_t sa_export_kv(sa_client *c, sa_seq_t seq, const uint32_t *blocks, uint32_t n, sa_export_result *out,
                                sa_error *err) {
    SA_ENTER();
    sa_err e;
    sa_status_t rc = SA_OK;
    sa_pb_status st;
    call r;
    uint64_t size;
    int pbrc;

    sa_err_init(&e);
    memset(&st, 0, sizeof st);
    if ((rc = no_client(c, &e)) != SA_OK) goto out;
    if (!out) FAIL(SA_ERR_CLIENT, 0, -1, "out is NULL");                              /* without it the handle would be lost */
    if (out->struct_size < sizeof(sa_export_result)) {
        rc = too_small(&e, "out", out->struct_size, sizeof(sa_export_result));
        goto out;
    }
    if (n > 0 && !blocks) FAIL(SA_ERR_CLIENT, 0, -1, "blocks is NULL");
    if (n_too_big(n, 1)) FAIL(SA_ERR_CLIENT, 0, -1, "%u blocks cannot fit into a message of %u bytes", n, (unsigned)SA_MAX_MESSAGE);
    call_init(&r, c, c->call_ms);
    size = sa_pb_size_export_kv(seq, blocks, n);
    if ((rc = call_open(&r, size, &e)) != SA_OK) goto out;
    if ((rc = call_run(&r, SA_RPC_EXPORT_KV, sa_pb_put_export_kv(r.buf, seq, blocks, n), &e)) == SA_OK) {
        pbrc = sa_pb_dec_export_kv(r.msg, r.msg_n, &st, out);
        rc = decoded(&e, pbrc, &st);
    }
    call_end(&r);
out:
    sa_err_out(&e, err);
    return SA_LEAVE(rc);
}

SA_API sa_status_t sa_import_kv(sa_client *c, sa_seq_t seq, const char *export_handle, const uint32_t *blocks, uint32_t n,
                                int32_t release, sa_import_result *out, sa_error *err) {
    SA_ENTER();
    sa_err e;
    sa_status_t rc = SA_OK;
    sa_pb_status st;
    call r;
    uint64_t size;
    int pbrc;

    sa_err_init(&e);
    memset(&st, 0, sizeof st);
    if ((rc = no_client(c, &e)) != SA_OK) goto out;
    if (!export_handle) FAIL(SA_ERR_CLIENT, 0, -1, "export_handle is NULL");
    if (!str_ok(export_handle)) FAIL(SA_ERR_CLIENT, 0, -1, "export_handle is not valid UTF-8");
    if (out && out->struct_size < sizeof(sa_import_result)) {
        rc = too_small(&e, "out", out->struct_size, sizeof(sa_import_result));
        goto out;
    }
    if (n > 0 && !blocks) FAIL(SA_ERR_CLIENT, 0, -1, "blocks is NULL");
    if (n_too_big(n, 1)) FAIL(SA_ERR_CLIENT, 0, -1, "%u blocks cannot fit into a message of %u bytes", n, (unsigned)SA_MAX_MESSAGE);
    call_init(&r, c, c->import_ms);
    size = sa_pb_size_import_kv(seq, export_handle, blocks, n, release);
    if ((rc = call_open(&r, size, &e)) != SA_OK) goto out;
    if ((rc = call_run(&r, SA_RPC_IMPORT_KV, sa_pb_put_import_kv(r.buf, seq, export_handle, blocks, n, release), &e)) == SA_OK) {
        pbrc = sa_pb_dec_import_kv(r.msg, r.msg_n, &st, out);
        rc = decoded(&e, pbrc, &st);
    }
    call_end(&r);
out:
    sa_err_out(&e, err);
    return SA_LEAVE(rc);
}

SA_API sa_status_t sa_release_export(sa_client *c, const uint64_t *export_ids, uint32_t n_ids, const char *const *handles,
                                     uint32_t n_handles, uint32_t *released, uint32_t *unknown, uint32_t *not_reached,
                                     uint32_t *exports_open, sa_error *err) {
    SA_ENTER();
    sa_err e;
    sa_status_t rc = SA_OK;
    sa_pb_status st;
    call r;
    uint64_t size;
    uint32_t i;
    int pbrc;

    sa_err_init(&e);
    memset(&st, 0, sizeof st);
    if ((rc = no_client(c, &e)) != SA_OK) goto out;
    if (n_ids > 0 && !export_ids) FAIL(SA_ERR_CLIENT, 0, -1, "export_ids is NULL");
    if (n_handles > 0 && !handles) FAIL(SA_ERR_CLIENT, 0, -1, "handles is NULL");
    if (n_too_big(n_ids, 1) || n_too_big(n_handles, 2))
        FAIL(SA_ERR_CLIENT, 0, -1, "%u exports and %u handles cannot fit into a message of %u bytes", n_ids, n_handles, (unsigned)SA_MAX_MESSAGE);
    for (i = 0; i < n_handles; i++) {
        if (!handles[i]) FAIL(SA_ERR_CLIENT, 0, (int32_t)i, "handles[%u] is NULL", i);
        if (!str_ok(handles[i])) FAIL(SA_ERR_CLIENT, 0, (int32_t)i, "handles[%u] is not valid UTF-8", i);
    }
    call_init(&r, c, c->call_ms);
    size = sa_pb_size_release_export(export_ids, n_ids, handles, n_handles);
    if ((rc = call_open(&r, size, &e)) != SA_OK) goto out;
    if ((rc = call_run(&r, SA_RPC_RELEASE_EXPORT, sa_pb_put_release_export(r.buf, export_ids, n_ids, handles, n_handles), &e)) == SA_OK) {
        pbrc = sa_pb_dec_release_export(r.msg, r.msg_n, &st, released, unknown, not_reached, exports_open);
        rc = decoded(&e, pbrc, &st);
    }
    call_end(&r);
out:
    sa_err_out(&e, err);
    return SA_LEAVE(rc);
}

/* ---- sequences ----------------------------------------------------------------------------------------------------------- */

SA_API sa_status_t sa_open_seqs(sa_client *c, const sa_seq_spec *specs, uint32_t n, sa_seq_t *out_seqs, uint64_t *epoch,
                                sa_error *err) {
    SA_ENTER();
    sa_err e;
    sa_status_t rc = SA_OK;
    sa_pb_status st;
    call r;
    uint64_t size;
    uint32_t i;
    int pbrc;

    sa_err_init(&e);
    memset(&st, 0, sizeof st);
    if ((rc = no_client(c, &e)) != SA_OK) goto out;
    if (n > 0 && !specs) FAIL(SA_ERR_CLIENT, 0, -1, "specs is NULL");
    if (n_too_big(n, 2)) FAIL(SA_ERR_CLIENT, 0, -1, "%u sequences cannot fit into a message of %u bytes", n, (unsigned)SA_MAX_MESSAGE);
    for (i = 0; i < n; i++) {
        if (!specs[i].request_tag) FAIL(SA_ERR_CLIENT, 0, (int32_t)i, "specs[%u].request_tag is NULL", i);
        if (!str_ok(specs[i].request_tag)) FAIL(SA_ERR_CLIENT, 0, (int32_t)i, "specs[%u].request_tag is not valid UTF-8", i);
        if (specs[i].reserved[0] != 0 || specs[i].reserved[1] != 0) FAIL(SA_ERR_CLIENT, 0, (int32_t)i, "specs[%u].reserved must be 0", i);
    }
    if (n > 0 && !out_seqs) FAIL(SA_ERR_BUFFER, 0, -1, "out_seqs is NULL");
    call_init(&r, c, c->call_ms);
    size = sa_pb_size_open_seq(specs, n);
    if ((rc = call_open(&r, size, &e)) != SA_OK) goto out;
    if ((rc = call_run(&r, SA_RPC_OPEN_SEQ, sa_pb_put_open_seq(r.buf, specs, n), &e)) == SA_OK) {
        pbrc = sa_pb_dec_open_seq(r.msg, r.msg_n, &st, n, out_seqs, epoch);
        rc = decoded(&e, pbrc, &st);
    }
    call_end(&r);
out:
    sa_err_out(&e, err);
    return SA_LEAVE(rc);
}

SA_API sa_status_t sa_close_seqs(sa_client *c, const sa_seq_t *seqs, uint32_t n, uint32_t *closed, uint32_t *unknown,
                                 sa_error *err) {
    SA_ENTER();
    sa_err e;
    sa_status_t rc = SA_OK;
    sa_pb_status st;
    call r;
    uint64_t size;
    int pbrc;

    sa_err_init(&e);
    memset(&st, 0, sizeof st);
    if ((rc = no_client(c, &e)) != SA_OK) goto out;
    if (n > 0 && !seqs) FAIL(SA_ERR_CLIENT, 0, -1, "seqs is NULL");
    if (n_too_big(n, 1)) FAIL(SA_ERR_CLIENT, 0, -1, "%u sequences cannot fit into a message of %u bytes", n, (unsigned)SA_MAX_MESSAGE);
    call_init(&r, c, c->call_ms);
    size = sa_pb_size_close_seq(seqs, n);
    if ((rc = call_open(&r, size, &e)) != SA_OK) goto out;
    if ((rc = call_run(&r, SA_RPC_CLOSE_SEQ, sa_pb_put_close_seq(r.buf, seqs, n), &e)) == SA_OK) {
        pbrc = sa_pb_dec_close_seq(r.msg, r.msg_n, &st, closed, unknown);
        rc = decoded(&e, pbrc, &st);
    }
    call_end(&r);
out:
    sa_err_out(&e, err);
    return SA_LEAVE(rc);
}

/* ---- Step ---------------------------------------------------------------------------------------------------------------- */

SA_API sa_status_t sa_step(sa_client *c, const sa_step_in *in, sa_step_out *out, sa_error *err) {
    static const char *const k_column[8] = {"seq", "flags", "pos", "n_in", "keep", "n_append", "in_tokens", "append_blocks"};
    SA_ENTER();
    sa_err e;
    sa_status_t rc = SA_OK;
    sa_pb_status st;
    call r;
    uint64_t size;
    const void *col[6];
    int i, pbrc;

    sa_err_init(&e);
    memset(&st, 0, sizeof st);
    if ((rc = no_client(c, &e)) != SA_OK) goto out;
    if (!in) FAIL(SA_ERR_CLIENT, 0, -1, "in is NULL");
    if (!out) FAIL(SA_ERR_CLIENT, 0, -1, "out is NULL");
    if (in->struct_size < sizeof(sa_step_in)) {
        rc = too_small(&e, "in", in->struct_size, sizeof(sa_step_in));
        goto out;
    }
    if (out->struct_size < sizeof(sa_step_out)) {
        rc = too_small(&e, "out", out->struct_size, sizeof(sa_step_out));
        goto out;
    }
    /* A column that has items must not be NULL; the index of the error is the field number of the column in StepRequest. n == 0 is sent
       as it is (the device answers BAD_COUNT), so are counts that do not add up (COLUMN_LENGTH). */
    col[0] = in->seq; col[1] = in->flags; col[2] = in->pos; col[3] = in->n_in; col[4] = in->keep; col[5] = in->n_append;
    if (in->n > 0)
        for (i = 0; i < 6; i++)
            if (!col[i]) FAIL(SA_ERR_CLIENT, 0, i + 1, "in.%s is NULL but in.n is %u", k_column[i], in->n);
    if (in->n_in_tokens > 0 && !in->in_tokens) FAIL(SA_ERR_CLIENT, 0, 7, "in.in_tokens is NULL but in.n_in_tokens is %u", in->n_in_tokens);
    if (in->n_append_blocks > 0 && !in->append_blocks)
        FAIL(SA_ERR_CLIENT, 0, 8, "in.append_blocks is NULL but in.n_append_blocks is %u", in->n_append_blocks);
    if (in->n > 0 && !out->token) FAIL(SA_ERR_BUFFER, 0, -1, "out.token is NULL");
    if (in->n > 0 && out->token_capacity < in->n) FAIL(SA_ERR_BUFFER, 0, -1, "out.token_capacity %u is below in.n %u", out->token_capacity, in->n);
    /* The O(1) lower bound first (a wild n or count must not send the encoder over billions of items), then the exact size. */
    if (sa_pb_step_lower_bound(in) > SA_MAX_MESSAGE) FAIL(SA_ERR_CLIENT, 0, -1, "the request is above the message limit of %u bytes", (unsigned)SA_MAX_MESSAGE);
    call_init(&r, c, c->step_ms);
    size = sa_pb_size_step(in);
    if ((rc = call_open(&r, size, &e)) != SA_OK) goto out;
    if ((rc = call_run(&r, SA_RPC_STEP, sa_pb_put_step(r.buf, in), &e)) == SA_OK) {
        pbrc = sa_pb_dec_step(r.msg, r.msg_n, &st, in->n, out);
        rc = decoded(&e, pbrc, &st);
    }
    call_end(&r);
out:
    sa_err_out(&e, err);
    return SA_LEAVE(rc);
}

/* ---- statistics and reset ------------------------------------------------------------------------------------------------ */

SA_API sa_status_t sa_get_stats(sa_client *c, sa_device_stats *dev, sa_error *err) {
    SA_ENTER();
    sa_err e;
    sa_status_t rc = SA_OK;
    sa_pb_status st;
    call r;
    int level, pbrc;

    sa_err_init(&e);
    memset(&st, 0, sizeof st);
    if ((rc = no_client(c, &e)) != SA_OK) goto out;
    if (!dev) FAIL(SA_ERR_CLIENT, 0, -1, "dev is NULL");
    if (dev->struct_size < SZ_DEVICE_STATS_01) {
        rc = too_small(&e, "dev", dev->struct_size, SZ_DEVICE_STATS_01);
        goto out;
    }
    level = dev->struct_size < sizeof(sa_device_stats) ? 1 : 3;      /* interface 0.1 has the first 96 bytes, 0.3 the rest */
    call_init(&r, c, c->call_ms);
    if ((rc = call_open(&r, 0, &e)) != SA_OK) goto out;              /* the request is the empty message */
    if ((rc = call_run(&r, SA_RPC_GET_STATS, r.buf, &e)) == SA_OK) {
        pbrc = sa_pb_dec_get_stats(r.msg, r.msg_n, &st, dev, level);
        rc = decoded(&e, pbrc, &st);
    }
    call_end(&r);
out:
    sa_err_out(&e, err);
    return SA_LEAVE(rc);
}

SA_API sa_status_t sa_reset(sa_client *c, sa_reset_result *out, sa_error *err) {
    SA_ENTER();
    sa_err e;
    sa_status_t rc = SA_OK;
    sa_pb_status st;
    call r;
    int pbrc;

    sa_err_init(&e);
    memset(&st, 0, sizeof st);
    if ((rc = no_client(c, &e)) != SA_OK) goto out;
    if (out && out->struct_size < sizeof(sa_reset_result)) {
        rc = too_small(&e, "out", out->struct_size, sizeof(sa_reset_result));
        goto out;
    }
    call_init(&r, c, c->call_ms);
    if ((rc = call_open(&r, 0, &e)) != SA_OK) goto out;              /* the request is the empty message */
    if ((rc = call_run(&r, SA_RPC_RESET, r.buf, &e)) == SA_OK) {
        pbrc = sa_pb_dec_reset(r.msg, r.msg_n, &st, out);
        rc = decoded(&e, pbrc, &st);
    }
    call_end(&r);
out:
    sa_err_out(&e, err);
    return SA_LEAVE(rc);
}
