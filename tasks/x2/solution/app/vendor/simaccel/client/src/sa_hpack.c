/* sa_hpack.c - HPACK of libsimaccel.so (see sa_hpack.h), and the method names of the RPCs (sa_rpc_method).
 *
 * Requests: a header block of stateless literals, no Huffman, no dynamic table; only :path and grpc-timeout change from call to call.
 * Responses: the client announces SETTINGS_HEADER_TABLE_SIZE = 0, so the decoder needs the static table and the Huffman code only. Fields
 * "with incremental indexing" are accepted and not stored (RFC 7541 section 4.4: an entry that does not fit the table empties it, which
 * is no error and, with a table of size 0, no state either); a reference above index 61 is a decoding error.
 *
 * Pure functions: no system call, no global state. The Huffman code and the static table are the constants of sa_hpack_tables.c. */
#include "sa_hpack.h"

#include <string.h>

#include "sa_hpack_tables.h"

const char *const sa_rpc_method[SA_RPC_COUNT] = {
    [SA_RPC_GET_DEVICE_INFO] = "GetDeviceInfo",
    [SA_RPC_LOAD_MODEL] = "LoadModel",
    [SA_RPC_UNLOAD_MODEL] = "UnloadModel",
    [SA_RPC_LOAD_LORA] = "LoadLoRA",
    [SA_RPC_UNLOAD_LORA] = "UnloadLoRA",
    [SA_RPC_ALLOC_BLOCKS] = "AllocBlocks",
    [SA_RPC_FREE_BLOCKS] = "FreeBlocks",
    [SA_RPC_OPEN_SEQ] = "OpenSeq",
    [SA_RPC_CLOSE_SEQ] = "CloseSeq",
    [SA_RPC_STEP] = "Step",
    [SA_RPC_GET_STATS] = "GetStats",
    [SA_RPC_RESET] = "Reset",
    [SA_RPC_EXPORT_KV] = "ExportKV",
    [SA_RPC_IMPORT_KV] = "ImportKV",
    [SA_RPC_RELEASE_EXPORT] = "ReleaseExport",
};

/* ---- grpc-timeout -------------------------------------------------------------------------------------------------------- */

size_t sa_grpc_timeout(char dst[12], uint64_t remaining_ns) {
    /* at most 8 digits (PROTOCOL-HTTP2): milliseconds rounded up while they fit, else whole seconds rounded up (and clamped) */
    uint64_t v = remaining_ns / 1000000u + (remaining_ns % 1000000u != 0 ? 1u : 0u);
    char unit = 'm';
    char digits[12];
    size_t n = 0, i;
    if (v > 99999999u) {
        v = remaining_ns / 1000000000u + (remaining_ns % 1000000000u != 0 ? 1u : 0u);
        if (v > 99999999u) v = 99999999u;
        unit = 'S';
    }
    do {
        digits[n++] = (char)('0' + (int)(v % 10u));
        v /= 10u;
    } while (v != 0);
    for (i = 0; i < n; i++) dst[i] = digits[n - 1 - i];
    dst[n] = unit;
    return n + 1;
}

/* ---- the request header block (the bytes a daemon was shown to accept) ----------------------------------------------------------- */

#define PATH_PREFIX "/simaccel.v0.SimAccel/"
#define PATH_PREFIX_LEN (sizeof(PATH_PREFIX) - 1)

/* After :method POST (0x83), :scheme http (0x86) and :path (name index 4) come, as literals without indexing: :authority localhost
   (name index 1), content-type application/grpc (name index 31, "0f 10"), te trailers, and the name of grpc-timeout, whose value is
   appended. Adjacent string literals: the escapes end at the quote so that they do not swallow a hex digit of the text after them. */
static const char k_request_fixed[] =
    "\x01\x09" "localhost"
    "\x0f\x10\x10" "application/grpc"
    "\x00\x02" "te" "\x08" "trailers"
    "\x00\x0c" "grpc-timeout";

size_t sa_hpack_request(uint8_t *dst, sa_rpc rpc, uint64_t remaining_ns) {
    uint8_t *p = dst;
    size_t mlen;
    char tmo[12];
    size_t tlen;
    if ((unsigned)rpc >= (unsigned)SA_RPC_COUNT) return 0;
    mlen = strlen(sa_rpc_method[rpc]);
    *p++ = 0x83;                                       /* :method POST */
    *p++ = 0x86;                                       /* :scheme http */
    *p++ = 0x04;                                       /* :path, name index 4, not indexed */
    *p++ = (uint8_t)(PATH_PREFIX_LEN + mlen);          /* at most 35: one byte of length */
    memcpy(p, PATH_PREFIX, PATH_PREFIX_LEN);
    p += PATH_PREFIX_LEN;
    memcpy(p, sa_rpc_method[rpc], mlen);
    p += mlen;
    memcpy(p, k_request_fixed, sizeof k_request_fixed - 1);
    p += sizeof k_request_fixed - 1;
    tlen = sa_grpc_timeout(tmo, remaining_ns);
    *p++ = (uint8_t)tlen;                              /* at most 9 */
    memcpy(p, tmo, tlen);
    p += tlen;
    return (size_t)(p - dst);
}

/* ---- Huffman ----------------------------------------------------------------------------------------------------------------------- */

int sa_huff_decode(const uint8_t *src, size_t n, uint8_t *dst, size_t cap, size_t *len, int *truncated) {
    unsigned state = 0;
    size_t o = 0, i;
    int trunc = 0;
    for (i = 0; i < n; i++) {
        unsigned half;
        for (half = 0; half < 2; half++) {
            unsigned nib = half == 0 ? (unsigned)(src[i] >> 4) : (unsigned)(src[i] & 0x0Fu);
            const struct sa_huff_trans *t = &sa_huff_fsm[state][nib];
            if (t->flags & SA_HUFF_FAIL) return -1;                 /* EOS inside the string */
            if (t->flags & SA_HUFF_SYM) {
                if (o < cap) dst[o] = t->sym;
                else trunc = 1;                                     /* validated to the end, only the first cap bytes are kept */
                o++;
            }
            state = t->next;
        }
    }
    if (!sa_huff_accept[state]) return -1;                          /* padding of 8 bits or more, or not the start of EOS */
    *len = o < cap ? o : cap;
    *truncated = trunc;
    return 0;
}

/* ---- integers and strings (RFC 7541 section 5) ----------------------------------------------------------------------------------- */

/* An integer with a prefix of `prefix` bits at *pp. At most 5 continuation bytes and a value below 2^31 (anything above is useless and
   an error here: an index above 61, a length beyond the block, a table size other than 0). */
static int hp_int(const uint8_t **pp, const uint8_t *end, unsigned prefix, uint32_t *out) {
    const uint8_t *p = *pp;
    unsigned mask = (1u << prefix) - 1u;
    uint64_t v;
    if (p >= end) return -1;
    v = (unsigned)(*p++) & mask;
    if (v == mask) {
        unsigned shift = 0;
        for (;;) {
            unsigned b;
            if (p >= end || shift > 28) return -1;
            b = *p++;
            v += (uint64_t)(b & 0x7Fu) << shift;
            shift += 7;
            if ((b & 0x80u) == 0) break;
        }
    }
    if (v > 0x7FFFFFFFu) return -1;
    *pp = p;
    *out = (uint32_t)v;
    return 0;
}

/* A string literal at *pp. *out points at its bytes: into the block for a literal that is not Huffman-coded, into `slot`
   (SA_HPACK_STR_MAX bytes) for one that is. A string longer than SA_HPACK_STR_MAX is checked to its end but only its first
   SA_HPACK_STR_MAX bytes are delivered, and *trunc is set. */
static int hp_str(const uint8_t **pp, const uint8_t *end, uint8_t *slot, const uint8_t **out, size_t *olen, int *trunc) {
    const uint8_t *p = *pp;
    uint32_t len;
    int huff;
    if (p >= end) return -1;
    huff = (*p & 0x80u) != 0;
    if (hp_int(&p, end, 7, &len) != 0) return -1;
    if ((size_t)(end - p) < len) return -1;
    if (huff) {
        size_t n = 0;
        int t = 0;
        if (sa_huff_decode(p, len, slot, SA_HPACK_STR_MAX, &n, &t) != 0) return -1;
        *out = slot;
        *olen = n;
        if (t) *trunc = 1;
    } else {
        if (len > SA_HPACK_STR_MAX) {
            *olen = SA_HPACK_STR_MAX;
            *trunc = 1;
        } else {
            *olen = len;
        }
        *out = p;
    }
    *pp = p + len;
    return 0;
}

/* ---- the header block --------------------------------------------------------------------------------------------------------------- */

int sa_hpack_decode(const uint8_t *blk, size_t n, uint8_t *scratch, sa_hpack_cb cb, void *ctx) {
    const uint8_t *p = blk, *end;
    int leading = 1;          /* a dynamic table size update is allowed only before the first field of the block (RFC 7541 section 4.2) */
    if (n == 0) return 0;     /* no field; blk may be a null pointer then, and a null pointer plus 0 is not defined in C */
    end = blk + n;
    while (p < end) {
        unsigned b = *p;
        const uint8_t *name, *val;
        size_t nlen, vlen;
        int trunc = 0, rc;
        uint32_t idx;
        if (b & 0x80u) {                                    /* indexed header field */
            const struct sa_hpack_entry *e;
            if (hp_int(&p, end, 7, &idx) != 0 || idx == 0 || idx > 61) return -1;      /* above 61: the (empty) dynamic table */
            e = &sa_hpack_static[idx];
            leading = 0;
            rc = cb(ctx, (const uint8_t *)e->name, e->nlen, (const uint8_t *)e->value, e->vlen, 0);
            if (rc != 0) return rc;
            continue;
        }
        if ((b & 0xE0u) == 0x20u) {                         /* dynamic table size update: the table is of size 0 */
            if (!leading) return -1;
            if (hp_int(&p, end, 5, &idx) != 0 || idx != 0) return -1;
            continue;
        }
        /* a literal: 01xxxxxx with incremental indexing (not stored), 0000xxxx without indexing, 0001xxxx never indexed */
        if (hp_int(&p, end, (b & 0x40u) ? 6u : 4u, &idx) != 0) return -1;
        if (idx == 0) {
            if (hp_str(&p, end, scratch, &name, &nlen, &trunc) != 0) return -1;
        } else if (idx <= 61) {
            name = (const uint8_t *)sa_hpack_static[idx].name;
            nlen = sa_hpack_static[idx].nlen;
        } else {
            return -1;
        }
        if (hp_str(&p, end, scratch + SA_HPACK_STR_MAX, &val, &vlen, &trunc) != 0) return -1;
        leading = 0;
        rc = cb(ctx, name, nlen, val, vlen, trunc);
        if (rc != 0) return rc;
    }
    return 0;
}
