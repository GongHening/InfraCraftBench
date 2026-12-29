/* sa_pb.c - the protobuf subset of libsimaccel.so (see sa_pb.h): varints, the 13 request encoders and the 15 response decoders.
 *
 * Pure functions: no system call, no allocation, no state, no global data that is written. Only memcpy, memmove, memset, memcmp and
 * strlen of libc are used (tools/check_modules.py keeps it so).
 *
 * Encoders. Two functions per request: sa_pb_size_* measures the exact length, sa_pb_put_* writes that many bytes and returns the
 * end. Both follow proto3: a scalar that is 0 is not sent (a float only when its bit pattern is all zero: -0.0 and NaN are sent, as
 * protobuf-go does), a repeated scalar is packed, an empty list is not sent and a list with items is sent even if all of them are 0,
 * fields come in field-number order. Arrays are read through unsigned char pointers (memcpy-style), so they need no alignment.
 *
 * Decoders. Every response is parsed twice. The first pass checks the whole message without writing anything: the wire format
 * (varints of at most 10 bytes, lengths inside the message, no groups), the UTF-8 of every string, Status, the number of items of the
 * repeated fields, and whether every string fits the C array that is meant for it. Only if the response is well formed and says OK
 * does the second pass fill the caller's outputs, so a failed call never leaves a half-written result. The rules of proto3 parsing
 * hold: unknown fields are skipped; a known field with the wrong wire type is skipped like an unknown one; a scalar that occurs
 * twice has its last value; a repeated scalar is taken packed or not, in several segments or in pieces; a submessage that occurs
 * twice is merged; a uint32 gets the low 32 bits of a longer varint; a bool is true if the varint is not 0.
 *
 * The decoders are driven by tables: a table lists the fields of one message type with the kind of each, where it goes in the output
 * and, for a string or an array, how much room there is. The same walk does both passes, so both read the message the same way.
 */
#include <stddef.h>
#include <stdint.h>
#include <string.h>

#include "sa_pb.h"

/* ---- varints and wire fields ------------------------------------------------------------------------------------------------ */

/* The number of bytes of the varint of v (1 to 10): ceil((64 - the leading zero bits of v) / 7), from a table of the 64 possible counts
 * (a division by 7 for every item was the slowest part of measuring a column). v | 1 defines the count for 0. A value below 2^32 has at
 * least 32 leading zero bits as a 64-bit number, so the 32-bit form reads the table from entry 32. */
static const uint8_t VLEN[64] = {
    10, 9, 9, 9, 9, 9, 9, 9, 8, 8, 8, 8, 8, 8, 8, 7, 7, 7, 7, 7, 7, 7, 6, 6, 6, 6, 6, 6, 6, 5, 5, 5,
    5,  5, 5, 5, 4, 4, 4, 4, 4, 4, 4, 3, 3, 3, 3, 3, 3, 3, 2, 2, 2, 2, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1,
};
static unsigned vlen64(uint64_t v) { return VLEN[__builtin_clzll(v | 1u)]; }
static unsigned vlen32(uint32_t v) { return VLEN[32 + __builtin_clz(v | 1u)]; }

size_t sa_pb_varint_len(uint64_t v) { return vlen64(v); }

uint8_t *sa_pb_put_varint(uint8_t *p, uint64_t v) {
    while (v >= 0x80) {
        *p++ = (uint8_t)(v | 0x80);
        v >>= 7;
    }
    *p++ = (uint8_t)v;
    return p;
}

/* Reads one varint of at most 10 bytes. The tenth byte may only be 0 or 1 (a larger one does not fit 64 bits; protobuf-go refuses it
 * too). Returns 0 if the varint is cut off by `end` or too long, else 1 with *pp moved past it. */
static int rd_varint(const uint8_t **pp, const uint8_t *end, uint64_t *out) {
    const uint8_t *p = *pp;
    uint64_t v = 0;
    unsigned shift = 0;
    for (unsigned i = 0; i < 10; i++) {
        uint8_t b;
        if (p == end) return 0;
        b = *p++;
        if (i == 9) {
            if (b > 1) return 0;
            v |= (uint64_t)b << 63;
            *pp = p;
            *out = v;
            return 1;
        }
        v |= (uint64_t)(b & 0x7Fu) << shift;
        if (!(b & 0x80u)) {
            *pp = p;
            *out = v;
            return 1;
        }
        shift += 7;
    }
    return 0;
}

static uint64_t le_bytes(const uint8_t *p, unsigned n) {
    uint64_t v = 0;
    for (unsigned i = 0; i < n; i++) v |= (uint64_t)p[i] << (8u * i);
    return v;
}

int sa_pb_next(sa_pb_rd *r, sa_pb_field *f) {
    const uint8_t *p = r->p, *end = r->end;
    uint64_t tag, v;
    uint32_t wt;
    if (p == end) return 0;
    if (!rd_varint(&p, end, &tag)) return -1;
    if (tag >> 3 == 0 || tag >> 3 > 0x1FFFFFFFu) return -1; /* field numbers are 1 to 2^29 - 1 */
    wt = (uint32_t)(tag & 7u);
    f->num = (uint32_t)(tag >> 3);
    f->wt = wt;
    f->u = 0;
    f->ptr = NULL;
    f->len = 0;
    switch (wt) {
    case 0:
        if (!rd_varint(&p, end, &v)) return -1;
        f->u = v;
        break;
    case 1:
        if ((size_t)(end - p) < 8) return -1;
        f->u = le_bytes(p, 8);
        p += 8;
        break;
    case 2:
        if (!rd_varint(&p, end, &v)) return -1;
        if (v > (uint64_t)(end - p)) return -1;
        f->ptr = p;
        f->len = (size_t)v;
        p += f->len;
        break;
    case 5:
        if ((size_t)(end - p) < 4) return -1;
        f->u = le_bytes(p, 4);
        p += 4;
        break;
    default: /* 3 and 4 (groups: the daemon never sends them), 6 and 7 (invalid) */
        return -1;
    }
    r->p = p;
    return 1;
}

/* ---- UTF-8: the rules of Go's utf8.Valid (no overlong forms, no surrogates, nothing above U+10FFFF; U+0000 is valid) -------- */

static int utf8_ok(const uint8_t *s, size_t n) {
    size_t i = 0;
    while (i < n) {
        uint8_t c = s[i];
        if (c < 0x80) {
            i++;
        } else if (c < 0xC2) { /* a continuation byte, or C0 / C1 (overlong) */
            return 0;
        } else if (c < 0xE0) {
            if (n - i < 2 || (s[i + 1] & 0xC0) != 0x80) return 0;
            i += 2;
        } else if (c < 0xF0) {
            if (n - i < 3 || (s[i + 1] & 0xC0) != 0x80 || (s[i + 2] & 0xC0) != 0x80) return 0;
            if (c == 0xE0 && s[i + 1] < 0xA0) return 0; /* overlong */
            if (c == 0xED && s[i + 1] > 0x9F) return 0; /* a surrogate */
            i += 3;
        } else if (c < 0xF5) {
            if (n - i < 4 || (s[i + 1] & 0xC0) != 0x80 || (s[i + 2] & 0xC0) != 0x80 || (s[i + 3] & 0xC0) != 0x80) return 0;
            if (c == 0xF0 && s[i + 1] < 0x90) return 0; /* overlong */
            if (c == 0xF4 && s[i + 1] > 0x8F) return 0; /* above U+10FFFF */
            i += 4;
        } else {
            return 0;
        }
    }
    return 1;
}

/* ---- request encoders -------------------------------------------------------------------------------------------------------- */

static uint8_t *put_tag(uint8_t *p, unsigned num, unsigned wt) { /* every field number of the requests is below 16 */
    *p++ = (uint8_t)(num << 3 | wt);
    return p;
}

/* A varint field; nothing for 0. */
static uint64_t sz_vf(uint64_t v) { return v ? 1u + vlen64(v) : 0; }
static uint8_t *put_vf(uint8_t *p, unsigned num, uint64_t v) {
    if (!v) return p;
    return sa_pb_put_varint(put_tag(p, num, 0), v);
}

/* A string field; nothing for NULL or "". */
static uint64_t sz_str(const char *s) {
    uint64_t n = s ? strlen(s) : 0;
    return n ? 1u + vlen64(n) + n : 0;
}
static uint8_t *put_str(uint8_t *p, unsigned num, const char *s) {
    size_t n = s ? strlen(s) : 0;
    if (!n) return p;
    p = sa_pb_put_varint(put_tag(p, num, 2), n);
    memcpy(p, s, n);
    return p + n;
}

/* A packed column of n items of w bytes (4 or 8) read from a, a little-endian value each; nothing for n == 0. */
static uint64_t col_payload(const void *a, uint32_t n, unsigned w) {
    const unsigned char *b = (const unsigned char *)a;
    uint64_t l0 = 0, l1 = 0, l2 = 0, l3 = 0; /* four sums: the items do not wait for each other */
    uint32_t i = 0;
    if (w == 4) {
        for (; n - i >= 4; i += 4) {
            uint32_t v0, v1, v2, v3;
            memcpy(&v0, b + (size_t)i * 4, 4);
            memcpy(&v1, b + (size_t)i * 4 + 4, 4);
            memcpy(&v2, b + (size_t)i * 4 + 8, 4);
            memcpy(&v3, b + (size_t)i * 4 + 12, 4);
            l0 += vlen32(v0);
            l1 += vlen32(v1);
            l2 += vlen32(v2);
            l3 += vlen32(v3);
        }
        for (; i < n; i++) {
            uint32_t v;
            memcpy(&v, b + (size_t)i * 4, 4);
            l0 += vlen32(v);
        }
    } else {
        for (; n - i >= 4; i += 4) {
            uint64_t v0, v1, v2, v3;
            memcpy(&v0, b + (size_t)i * 8, 8);
            memcpy(&v1, b + (size_t)i * 8 + 8, 8);
            memcpy(&v2, b + (size_t)i * 8 + 16, 8);
            memcpy(&v3, b + (size_t)i * 8 + 24, 8);
            l0 += vlen64(v0);
            l1 += vlen64(v1);
            l2 += vlen64(v2);
            l3 += vlen64(v3);
        }
        for (; i < n; i++) {
            uint64_t v;
            memcpy(&v, b + (size_t)i * 8, 8);
            l0 += vlen64(v);
        }
    }
    return l0 + l1 + l2 + l3;
}
static uint64_t sz_col(const void *a, uint32_t n, unsigned w) {
    uint64_t len;
    if (!n) return 0;
    len = col_payload(a, n, w);
    return 1u + vlen64(len) + len;
}
static uint8_t *put_col(uint8_t *p, unsigned num, const void *a, uint32_t n, unsigned w) {
    const unsigned char *b = (const unsigned char *)a;
    if (!n) return p;
    p = sa_pb_put_varint(put_tag(p, num, 2), col_payload(a, n, w));
    if (w == 4) {
        for (uint32_t i = 0; i < n; i++) {
            uint32_t v;
            memcpy(&v, b + (size_t)i * 4, 4);
            if (v < 0x80) {
                *p++ = (uint8_t)v;
            } else {
                p = sa_pb_put_varint(p, v);
            }
        }
    } else {
        for (uint32_t i = 0; i < n; i++) {
            uint64_t v;
            memcpy(&v, b + (size_t)i * 8, 8);
            if (v < 0x80) {
                *p++ = (uint8_t)v;
            } else {
                p = sa_pb_put_varint(p, v);
            }
        }
    }
    return p;
}

/* GetDeviceInfoRequest { Version client_version = 1 { major = 1; minor = 2 } }: the submessage is always sent, also when empty. */
uint64_t sa_pb_size_get_device_info(uint32_t major, uint32_t minor) { return 2u + sz_vf(major) + sz_vf(minor); }
uint8_t *sa_pb_put_get_device_info(uint8_t *p, uint32_t major, uint32_t minor) {
    p = put_tag(p, 1, 2);
    p = sa_pb_put_varint(p, sz_vf(major) + sz_vf(minor));
    p = put_vf(p, 1, major);
    return put_vf(p, 2, minor);
}

/* LoadModelRequest { model_id = 1; version = 2; path = 3 } */
uint64_t sa_pb_size_load_model(const char *model_id, const char *version, const char *path) {
    return sz_str(model_id) + sz_str(version) + sz_str(path);
}
uint8_t *sa_pb_put_load_model(uint8_t *p, const char *model_id, const char *version, const char *path) {
    p = put_str(p, 1, model_id);
    p = put_str(p, 2, version);
    return put_str(p, 3, path);
}

/* UnloadModelRequest { model = 1 } */
uint64_t sa_pb_size_unload_model(uint32_t model) { return sz_vf(model); }
uint8_t *sa_pb_put_unload_model(uint8_t *p, uint32_t model) { return put_vf(p, 1, model); }

/* LoadLoRARequest { model = 1; lora_id = 2; version = 3; path = 4 } */
uint64_t sa_pb_size_load_lora(uint32_t model, const char *lora_id, const char *version, const char *path) {
    return sz_vf(model) + sz_str(lora_id) + sz_str(version) + sz_str(path);
}
uint8_t *sa_pb_put_load_lora(uint8_t *p, uint32_t model, const char *lora_id, const char *version, const char *path) {
    p = put_vf(p, 1, model);
    p = put_str(p, 2, lora_id);
    p = put_str(p, 3, version);
    return put_str(p, 4, path);
}

/* UnloadLoRARequest { lora = 1 } */
uint64_t sa_pb_size_unload_lora(uint32_t lora) { return sz_vf(lora); }
uint8_t *sa_pb_put_unload_lora(uint8_t *p, uint32_t lora) { return put_vf(p, 1, lora); }

/* AllocBlocksRequest { n = 1 } */
uint64_t sa_pb_size_alloc_blocks(uint32_t n) { return sz_vf(n); }
uint8_t *sa_pb_put_alloc_blocks(uint8_t *p, uint32_t n) { return put_vf(p, 1, n); }

/* FreeBlocksRequest { repeated uint32 block = 1; uint64 expect_epoch = 2 } */
uint64_t sa_pb_size_free_blocks(const uint32_t *blocks, uint32_t n, uint64_t expect_epoch) {
    return sz_col(blocks, n, 4) + sz_vf(expect_epoch);
}
uint8_t *sa_pb_put_free_blocks(uint8_t *p, const uint32_t *blocks, uint32_t n, uint64_t expect_epoch) {
    p = put_col(p, 1, blocks, n, 4);
    return put_vf(p, 2, expect_epoch);
}

/* ExportKVRequest { uint64 seq = 1; repeated uint32 block = 2 } */
uint64_t sa_pb_size_export_kv(uint64_t seq, const uint32_t *blocks, uint32_t n) { return sz_vf(seq) + sz_col(blocks, n, 4); }
uint8_t *sa_pb_put_export_kv(uint8_t *p, uint64_t seq, const uint32_t *blocks, uint32_t n) {
    p = put_vf(p, 1, seq);
    return put_col(p, 2, blocks, n, 4);
}

/* ImportKVRequest { uint64 seq = 1; string export = 2; repeated uint32 block = 3; bool release = 4 } */
uint64_t sa_pb_size_import_kv(uint64_t seq, const char *handle, const uint32_t *blocks, uint32_t n, int32_t release) {
    return sz_vf(seq) + sz_str(handle) + sz_col(blocks, n, 4) + (release ? 2u : 0u);
}
uint8_t *sa_pb_put_import_kv(uint8_t *p, uint64_t seq, const char *handle, const uint32_t *blocks, uint32_t n, int32_t release) {
    p = put_vf(p, 1, seq);
    p = put_str(p, 2, handle);
    p = put_col(p, 3, blocks, n, 4);
    return put_vf(p, 4, release ? 1u : 0u);
}

/* ReleaseExportRequest { repeated uint64 export_id = 1; repeated string export = 2 }: every handle is sent, also an empty one. */
uint64_t sa_pb_size_release_export(const uint64_t *ids, uint32_t n_ids, const char *const *handles, uint32_t n_handles) {
    uint64_t len = sz_col(ids, n_ids, 8);
    for (uint32_t i = 0; i < n_handles; i++) {
        uint64_t n = handles[i] ? strlen(handles[i]) : 0;
        len += 1u + vlen64(n) + n;
    }
    return len;
}
uint8_t *sa_pb_put_release_export(uint8_t *p, const uint64_t *ids, uint32_t n_ids, const char *const *handles, uint32_t n_handles) {
    p = put_col(p, 1, ids, n_ids, 8);
    for (uint32_t i = 0; i < n_handles; i++) {
        size_t n = handles[i] ? strlen(handles[i]) : 0;
        p = sa_pb_put_varint(put_tag(p, 2, 2), n);
        if (n) memcpy(p, handles[i], n);
        p += n;
    }
    return p;
}

/* OpenSeqRequest { repeated SeqSpec spec = 1 }
 * SeqSpec { string request_tag = 1; uint32 model = 2; uint32 lora = 3; Sampling sampling = 4 }, sampling always sent
 * Sampling { float temperature = 1; float top_p = 2; uint64 seed = 3 } */
static uint32_t float_bits(float f) {
    uint32_t b;
    memcpy(&b, &f, 4);
    return b;
}
static uint64_t sz_sampling(const sa_seq_spec *s) {
    return (float_bits(s->temperature) ? 5u : 0u) + (float_bits(s->top_p) ? 5u : 0u) + sz_vf(s->seed);
}
static uint64_t sz_spec(const sa_seq_spec *s) {
    uint64_t smp = sz_sampling(s);
    return sz_str(s->request_tag) + sz_vf(s->model) + sz_vf(s->lora) + 1u + vlen64(smp) + smp;
}
static uint8_t *put_fixed32(uint8_t *p, unsigned num, uint32_t v) {
    p = put_tag(p, num, 5);
    for (unsigned i = 0; i < 4; i++) *p++ = (uint8_t)(v >> (8u * i));
    return p;
}
uint64_t sa_pb_size_open_seq(const sa_seq_spec *specs, uint32_t n) {
    uint64_t len = 0;
    for (uint32_t i = 0; i < n; i++) {
        uint64_t s = sz_spec(&specs[i]);
        len += 1u + vlen64(s) + s;
    }
    return len;
}
uint8_t *sa_pb_put_open_seq(uint8_t *p, const sa_seq_spec *specs, uint32_t n) {
    for (uint32_t i = 0; i < n; i++) {
        const sa_seq_spec *s = &specs[i];
        uint32_t t = float_bits(s->temperature), tp = float_bits(s->top_p);
        p = sa_pb_put_varint(put_tag(p, 1, 2), sz_spec(s));
        p = put_str(p, 1, s->request_tag);
        p = put_vf(p, 2, s->model);
        p = put_vf(p, 3, s->lora);
        p = sa_pb_put_varint(put_tag(p, 4, 2), sz_sampling(s));
        if (t) p = put_fixed32(p, 1, t);
        if (tp) p = put_fixed32(p, 2, tp);
        p = put_vf(p, 3, s->seed);
    }
    return p;
}

/* CloseSeqRequest { repeated uint64 seq = 1 } */
uint64_t sa_pb_size_close_seq(const sa_seq_t *seqs, uint32_t n) { return sz_col(seqs, n, 8); }
uint8_t *sa_pb_put_close_seq(uint8_t *p, const sa_seq_t *seqs, uint32_t n) { return put_col(p, 1, seqs, n, 8); }

/* StepRequest: eight packed columns, field numbers 1 to 8: seq (uint64), flags, pos, n_in, keep, n_append (n items each), in_tokens
 * (n_in_tokens items), append_blocks (n_append_blocks items). The counts are taken as given. */
uint64_t sa_pb_step_lower_bound(const sa_step_in *in) {
    /* every item is at least one byte, and a column that is not empty has a tag and a length of at least one byte each */
    uint64_t lb = 0;
    if (in->n) lb += 6u * ((uint64_t)in->n + 2u);
    if (in->n_in_tokens) lb += (uint64_t)in->n_in_tokens + 2u;
    if (in->n_append_blocks) lb += (uint64_t)in->n_append_blocks + 2u;
    return lb;
}
uint64_t sa_pb_size_step(const sa_step_in *in) {
    return sz_col(in->seq, in->n, 8) + sz_col(in->flags, in->n, 4) + sz_col(in->pos, in->n, 4) + sz_col(in->n_in, in->n, 4) +
           sz_col(in->keep, in->n, 4) + sz_col(in->n_append, in->n, 4) + sz_col(in->in_tokens, in->n_in_tokens, 4) +
           sz_col(in->append_blocks, in->n_append_blocks, 4);
}
uint8_t *sa_pb_put_step(uint8_t *p, const sa_step_in *in) {
    p = put_col(p, 1, in->seq, in->n, 8);
    p = put_col(p, 2, in->flags, in->n, 4);
    p = put_col(p, 3, in->pos, in->n, 4);
    p = put_col(p, 4, in->n_in, in->n, 4);
    p = put_col(p, 5, in->keep, in->n, 4);
    p = put_col(p, 6, in->n_append, in->n, 4);
    p = put_col(p, 7, in->in_tokens, in->n_in_tokens, 4);
    return put_col(p, 8, in->append_blocks, in->n_append_blocks, 4);
}

/* ---- response decoders: the walker -------------------------------------------------------------------------------------------- */

enum { /* how the value of a field is taken */
    K_U32 = 1, /* varint, the low 32 bits                                        -> uint32_t at off */
    K_I32,     /* varint, the low 32 bits as a signed number (an enum)           -> int32_t at off */
    K_BOOL,    /* varint, 1 if not 0                                             -> int32_t at off */
    K_U64,     /* varint                                                         -> uint64_t at off */
    K_F64,     /* fixed64                                                        -> double at off */
    K_STR,     /* string that must fit: at most aux - 1 bytes                    -> char[aux] at off */
    K_STRT,    /* string, cut at a UTF-8 boundary to aux - 1 bytes if longer     -> char[aux] at off */
    K_MSG,     /* submessage (merged if it occurs again); its table works on the output at off */
    K_RMSG,    /* repeated submessage into an array of cap elements of aux bytes at off, the number of items at noff;
                  aux == 0: the items are only checked and counted */
    K_RSTR,    /* repeated string into char[cap][aux] at off, the number of items at noff; one that does not fit leaves its slot empty */
    K_RPK32,   /* repeated uint32, packed or not: into the array of the caller (ctx.a32) */
    K_RPK64,   /* repeated uint64, packed or not: into the array of the caller (ctx.a64) */
    K_STATUS,  /* the Status message */
    K_VERSION  /* the Version message: major and minor into ctx.iface */
};

typedef struct md md;
typedef struct fd {
    uint16_t num;    /* field number */
    uint8_t kind;    /* K_* */
    uint8_t minlevel; /* the field counts only if the level of the call is at least this; else it is skipped like an unknown field */
    uint32_t off, aux, cap, noff;
    const md *sub;   /* K_MSG, K_RMSG */
} fd;
struct md {
    const fd *f;
    unsigned n;
};

#define NOCNT 0xFFFFFFFFu
#define MAXF 32 /* fields in the largest table */
#define OFF(T, m) ((uint32_t)offsetof(T, m))
#define SZ(T, m) ((uint32_t)sizeof(((T *)0)->m))
#define F_SC(num, kind, ml, T, m) { num, kind, ml, OFF(T, m), 0, 0, NOCNT, NULL }
#define F_ST(num, kind, ml, T, m) { num, kind, ml, OFF(T, m), SZ(T, m), 0, NOCNT, NULL }
#define F_MSG(num, ml, offv, subtab) { num, K_MSG, ml, offv, 0, 0, NOCNT, subtab }
#define F_RM(num, ml, T, arr, cnt, subtab) { num, K_RMSG, ml, OFF(T, arr), SZ(T, arr[0]), SZ(T, arr) / SZ(T, arr[0]), OFF(T, cnt), subtab }
#define F_RS(num, ml, T, arr, cnt) { num, K_RSTR, ml, OFF(T, arr), SZ(T, arr[0]), SZ(T, arr) / SZ(T, arr[0]), OFF(T, cnt), NULL }
#define F_CNT(num, ml, T, cnt, subtab) { num, K_RMSG, ml, 0, 0, 0, OFF(T, cnt), subtab }
#define F_SPEC(num, kind) { num, kind, 0, 0, 0, 0, NOCNT, NULL }
#define MD_OF(name) static const md name = { name##_F, (unsigned)(sizeof name##_F / sizeof name##_F[0]) }

typedef struct ctx {
    int level;       /* 1: the part of interface 0.1, 2: up to 0.2, 3: everything */
    int write;       /* 0: the first pass (check, count), 1: the second (store) */
    int too_long;    /* a string does not fit its array (first pass) */
    int overflow;    /* an array or a name does not fit (first pass) */
    int has_status;  /* Status: merged over all its occurrences */
    int32_t code_raw, reason_raw;
    int has_index;
    uint32_t index;
    const uint8_t *msg;
    size_t msg_len;
    uint32_t iface[2];   /* Version: major, minor (second pass) */
    uint32_t *a32;       /* the array of the caller for K_RPK32 / K_RPK64, with room for acap items */
    uint64_t *a64;
    uint64_t acap;
    uint64_t narr;       /* the number of items of the K_RPK field (first pass) */
} ctx;

static int walk(ctx *c, const md *d, const uint8_t *p, size_t n, uint8_t *base);

static void put_u32(uint8_t *dst, uint32_t v) { memcpy(dst, &v, 4); }
static void put_i32(uint8_t *dst, int32_t v) { memcpy(dst, &v, 4); }
static void put_u64(uint8_t *dst, uint64_t v) { memcpy(dst, &v, 8); }

/* Status { Code code = 1; Reason reason = 2; optional uint32 index = 3; string message = 4 }, merged into c. */
static int parse_status(ctx *c, const uint8_t *p, size_t n) {
    sa_pb_rd r;
    sa_pb_field f;
    int rc;
    r.p = p;
    r.end = p + n;
    while ((rc = sa_pb_next(&r, &f)) > 0) {
        if (f.num == 1 && f.wt == 0) {
            c->code_raw = (int32_t)(uint32_t)f.u;
        } else if (f.num == 2 && f.wt == 0) {
            c->reason_raw = (int32_t)(uint32_t)f.u;
        } else if (f.num == 3 && f.wt == 0) {
            uint32_t idx = (uint32_t)f.u;
            if (idx > 0x7FFFFFFFu) return -1; /* an index that does not fit an int32 */
            c->has_index = 1;
            c->index = idx;
        } else if (f.num == 4 && f.wt == 2) {
            if (!utf8_ok(f.ptr, f.len)) return -1;
            c->msg = f.ptr;
            c->msg_len = f.len;
        }
    }
    return rc < 0 ? -1 : 0;
}

/* Version { uint32 major = 1; uint32 minor = 2 }: checked in the first pass, stored into c->iface in the second. */
static int parse_version(ctx *c, const uint8_t *p, size_t n) {
    sa_pb_rd r;
    sa_pb_field f;
    int rc;
    r.p = p;
    r.end = p + n;
    while ((rc = sa_pb_next(&r, &f)) > 0) {
        if ((f.num == 1 || f.num == 2) && f.wt == 0 && c->write) c->iface[f.num - 1] = (uint32_t)f.u;
    }
    return rc < 0 ? -1 : 0;
}

/* The items of a packed or unpacked repeated integer field. idx is the number of items so far and becomes the number after this
 * occurrence. In the second pass the items that fit are stored. */
static int repeated_ints(ctx *c, const sa_pb_field *f, int wide, uint64_t *idx) {
    uint64_t i = *idx;
    if (f->wt == 0) {
        if (c->write) {
            if (wide && c->a64 && i < c->acap) c->a64[i] = f->u;
            if (!wide && c->a32 && i < c->acap) c->a32[i] = (uint32_t)f->u;
        }
        *idx = i + 1;
        return 0;
    }
    {
        const uint8_t *q = f->ptr, *qe = f->ptr + f->len;
        while (q < qe) {
            uint64_t v;
            if (*q < 0x80) {
                v = *q++;
            } else if (!rd_varint(&q, qe, &v)) {
                return -1;
            }
            if (c->write) {
                if (wide && c->a64 && i < c->acap) c->a64[i] = v;
                if (!wide && c->a32 && i < c->acap) c->a32[i] = (uint32_t)v;
            }
            i++;
        }
    }
    *idx = i;
    return 0;
}

/* Copies string s (n bytes, valid UTF-8, shorter than room unless it is to be cut) into dst[room], zero-filled first. */
static void copy_str(uint8_t *dst, size_t room, const uint8_t *s, size_t n) {
    memset(dst, 0, room);
    if (n >= room) {
        n = room - 1;
        while (n > 0 && (s[n] & 0xC0u) == 0x80u) n--; /* back to the start of a character */
    }
    if (n) memcpy(dst, s, n);
}

/* One field of a message of table d, found at index k. Returns -1 if it makes the message malformed, else 0. */
static int one_field(ctx *c, const fd *e, const sa_pb_field *f, uint64_t *cnt, uint8_t *base) {
    switch (e->kind) {
    case K_U32:
        if (f->wt == 0 && base) put_u32(base + e->off, (uint32_t)f->u);
        return 0;
    case K_I32:
        if (f->wt == 0 && base) put_i32(base + e->off, (int32_t)(uint32_t)f->u);
        return 0;
    case K_BOOL:
        if (f->wt == 0 && base) put_i32(base + e->off, f->u != 0 ? 1 : 0);
        return 0;
    case K_U64:
        if (f->wt == 0 && base) put_u64(base + e->off, f->u);
        return 0;
    case K_F64:
        if (f->wt == 1 && base) memcpy(base + e->off, &f->u, 8);
        return 0;
    case K_STR:
    case K_STRT:
        if (f->wt != 2) return 0;
        if (!c->write) {
            if (!utf8_ok(f->ptr, f->len)) return -1;
            if (e->kind == K_STR && f->len >= e->aux) c->too_long = 1;
        } else if (base) {
            copy_str(base + e->off, e->aux, f->ptr, f->len);
        }
        return 0;
    case K_MSG:
        if (f->wt != 2) return 0;
        return walk(c, e->sub, f->ptr, f->len, base ? base + e->off : NULL);
    case K_RMSG: {
        uint64_t idx;
        if (f->wt != 2) return 0;
        idx = (*cnt)++;
        if (e->aux == 0) return c->write ? 0 : walk(c, e->sub, f->ptr, f->len, NULL); /* counted only */
        if (idx >= e->cap) { /* does not fit: checked in the first pass, not stored */
            if (c->write) return 0;
            c->overflow = 1;
            return walk(c, e->sub, f->ptr, f->len, NULL);
        }
        return walk(c, e->sub, f->ptr, f->len, base ? base + e->off + (size_t)idx * e->aux : NULL);
    }
    case K_RSTR: {
        uint64_t idx;
        if (f->wt != 2) return 0;
        idx = (*cnt)++;
        if (!c->write) {
            if (!utf8_ok(f->ptr, f->len)) return -1;
            if (idx >= e->cap || f->len >= e->aux) c->overflow = 1;
        } else if (base && idx < e->cap && f->len < e->aux) {
            memcpy(base + e->off + (size_t)idx * e->aux, f->ptr, f->len);
        }
        return 0;
    }
    case K_RPK32:
    case K_RPK64:
        if (f->wt != 2 && f->wt != 0) return 0;
        if (repeated_ints(c, f, e->kind == K_RPK64, cnt) < 0) return -1;
        c->narr = *cnt;
        return 0;
    case K_STATUS:
        if (f->wt != 2) return 0;
        c->has_status = 1;
        return c->write ? 0 : parse_status(c, f->ptr, f->len);
    case K_VERSION:
        if (f->wt != 2) return 0;
        return parse_version(c, f->ptr, f->len);
    default:
        return -1;
    }
}

/* Walks one message of table d. base is the output structure the table's offsets refer to, or NULL when nothing is to be stored. */
static int walk(ctx *c, const md *d, const uint8_t *p, size_t n, uint8_t *base) {
    uint64_t cnt[MAXF];
    sa_pb_rd r;
    sa_pb_field f;
    int rc;
    memset(cnt, 0, sizeof cnt);
    r.p = p;
    r.end = p + n;
    while ((rc = sa_pb_next(&r, &f)) > 0) {
        unsigned k;
        for (k = 0; k < d->n; k++)
            if (d->f[k].num == f.num) break;
        if (k == d->n || d->f[k].minlevel > c->level) continue; /* unknown here, or newer than the caller's structure */
        if (one_field(c, &d->f[k], &f, &cnt[k], base) < 0) return -1;
    }
    if (rc < 0) return -1;
    if (base) {
        for (unsigned k = 0; k < d->n; k++) {
            const fd *e = &d->f[k];
            if (e->noff != NOCNT && e->minlevel <= c->level) put_u32(base + e->noff, (uint32_t)cnt[k]);
        }
    }
    return 0;
}

/* ---- the tables ---------------------------------------------------------------------------------------------------------------- */

/* LatencyParams { double c0_ns = 1 ... c5_ns_per_lora = 6 } -> sa_latency_params */
static const fd FD_LAT_F[] = {
    F_SC(1, K_F64, 0, sa_latency_params, c0_ns),         F_SC(2, K_F64, 0, sa_latency_params, c1_ns_per_token),
    F_SC(3, K_F64, 0, sa_latency_params, c2_ns_per_pair), F_SC(4, K_F64, 0, sa_latency_params, c3_ns_per_seq),
    F_SC(5, K_F64, 0, sa_latency_params, c4_ns_per_ctx),  F_SC(6, K_F64, 0, sa_latency_params, c5_ns_per_lora),
};
MD_OF(FD_LAT);

/* ModelInfo -> sa_model_info */
static const fd FD_MODEL_F[] = {
    F_SC(1, K_U32, 0, sa_model_info, model),
    F_ST(2, K_STR, 0, sa_model_info, model_id),
    F_ST(3, K_STR, 0, sa_model_info, version),
    F_SC(4, K_U64, 0, sa_model_info, weights_bytes),
    F_SC(5, K_U64, 0, sa_model_info, kv_bytes_per_token),
    F_SC(6, K_U32, 0, sa_model_info, max_context),
    F_SC(7, K_U32, 0, sa_model_info, max_blocks_per_seq),
    F_SC(8, K_U64, 0, sa_model_info, load_time_ns),
    F_SC(9, K_U64, 0, sa_model_info, t_step_max_ns),
    F_MSG(10, 0, OFF(sa_model_info, latency), &FD_LAT),
};
MD_OF(FD_MODEL);

/* LoRAInfo -> sa_lora_info */
static const fd FD_LORA_F[] = {
    F_SC(1, K_U32, 0, sa_lora_info, lora),
    F_ST(2, K_STR, 0, sa_lora_info, lora_id),
    F_ST(3, K_STR, 0, sa_lora_info, version),
    F_SC(4, K_U32, 0, sa_lora_info, model),
    F_ST(5, K_STR, 0, sa_lora_info, model_id),
    F_ST(6, K_STR, 0, sa_lora_info, model_version),
    F_SC(7, K_U64, 0, sa_lora_info, weights_bytes),
    F_SC(8, K_U64, 0, sa_lora_info, load_time_ns),
};
MD_OF(FD_LORA);

/* GetDeviceInfoResponse -> sa_device_info; Limits and LinkInfo are flattened into it */
static const fd FD_LIMITS_F[] = {
    F_SC(1, K_U32, 0, sa_device_info, max_batch),
    F_SC(2, K_U32, 0, sa_device_info, max_step_tokens),
    F_SC(3, K_U32, 0, sa_device_info, max_open_seqs),
    F_SC(4, K_U32, 0, sa_device_info, max_models),
    F_SC(5, K_U32, 0, sa_device_info, max_tag_len),
    F_SC(6, K_U32, 0, sa_device_info, max_tags),
    F_SC(7, K_U32, 0, sa_device_info, max_list_items),
    F_SC(8, K_U32, 0, sa_device_info, max_queued_calls),
    F_SC(9, K_U32, 2, sa_device_info, max_loras),
    F_SC(10, K_U32, 3, sa_device_info, max_exports),
    F_SC(11, K_U32, 3, sa_device_info, max_imports),
    F_SC(12, K_U32, 3, sa_device_info, max_export_blocks),
    F_SC(13, K_U32, 3, sa_device_info, max_import_blocks),
};
MD_OF(FD_LIMITS);
static const fd FD_LINK_F[] = {
    F_SC(1, K_U64, 3, sa_device_info, link_bandwidth_bytes_per_s),
    F_SC(2, K_U64, 3, sa_device_info, link_latency_ns),
};
MD_OF(FD_LINK);
static const fd FD_DEVINFO_F[] = {
    F_SPEC(1, K_STATUS),
    F_SPEC(2, K_VERSION),
    F_ST(3, K_STR, 0, sa_device_info, core_semantics),
    F_SC(4, K_U64, 0, sa_device_info, core_fingerprint),
    F_ST(5, K_STRT, 0, sa_device_info, daemon_build),
    F_SC(6, K_U32, 0, sa_device_info, device_index),
    F_SC(7, K_I32, 0, sa_device_info, state),
    F_SC(8, K_U64, 0, sa_device_info, epoch),
    F_SC(9, K_U64, 0, sa_device_info, hbm_bytes),
    F_SC(10, K_U32, 0, sa_device_info, block_tokens),
    F_SC(11, K_U32, 0, sa_device_info, kv_blocks_total),
    F_SC(12, K_U64, 0, sa_device_info, kv_block_bytes),
    F_SC(13, K_F64, 0, sa_device_info, time_scale),
    F_MSG(14, 0, 0, &FD_LIMITS),
    F_SC(15, K_U32, 0, sa_device_info, vocab_size),
    F_SC(16, K_U32, 0, sa_device_info, eos_token),
    F_SC(17, K_U64, 0, sa_device_info, vocab_fingerprint),
    F_RM(18, 0, sa_device_info, loaded, n_loaded, &FD_MODEL),
    F_RM(19, 0, sa_device_info, available, n_available, &FD_MODEL),
    F_RS(20, 0, sa_device_info, capabilities, n_capabilities),
    F_RM(21, 2, sa_device_info, loaded_loras, n_loaded_loras, &FD_LORA),
    F_RM(22, 2, sa_device_info, available_loras, n_available_loras, &FD_LORA),
    F_MSG(23, 3, 0, &FD_LINK),
};
MD_OF(FD_DEVINFO);

/* GetStatsResponse -> sa_device_stats; DeviceStats is flattened into it. The fields of interface 0.3 count from level 2 on (there is
 * no 0.2 part of this structure). */
static const fd FD_DSTATS_F[] = {
    F_SC(1, K_I32, 0, sa_device_stats, state),
    F_SC(2, K_U64, 0, sa_device_stats, epoch),
    F_SC(3, K_U32, 0, sa_device_stats, kv_blocks_total),
    F_SC(4, K_U32, 0, sa_device_stats, kv_blocks_allocated),
    F_SC(5, K_U32, 0, sa_device_stats, seqs_open),
    F_SC(6, K_BOOL, 0, sa_device_stats, step_in_flight),
    F_SC(7, K_U64, 0, sa_device_stats, step_in_flight_age_ns),
    F_SC(8, K_U64, 0, sa_device_stats, steps_total),
    F_SC(15, K_U64, 0, sa_device_stats, resets_total),
    F_SC(16, K_U64, 0, sa_device_stats, device_errors_total),
    F_SC(17, K_U64, 0, sa_device_stats, busy_total),
    F_SC(18, K_U32, 0, sa_device_stats, tags_total),
    F_SC(19, K_BOOL, 0, sa_device_stats, load_in_flight),
    F_SC(20, K_U64, 0, sa_device_stats, load_in_flight_age_ns),
    F_SC(21, K_U32, 0, sa_device_stats, queued_calls),
    F_SC(22, K_U32, 2, sa_device_stats, exports_open),
    F_SC(23, K_U32, 2, sa_device_stats, imports_in_flight),
    F_SC(24, K_BOOL, 2, sa_device_stats, link_up),
    F_SC(25, K_U64, 2, sa_device_stats, exports_total),
    F_SC(26, K_U64, 2, sa_device_stats, imports_total),
};
MD_OF(FD_DSTATS);
static const fd FD_STATS_F[] = {
    F_SPEC(1, K_STATUS),
    F_MSG(2, 0, 0, &FD_DSTATS),
};
MD_OF(FD_STATS);

/* ResetResponse -> sa_reset_result (n_loaded: the number of items of `loaded`, which are checked but not kept) */
static const fd FD_RESET_F[] = {
    F_SPEC(1, K_STATUS),
    F_SC(2, K_U64, 0, sa_reset_result, epoch),
    F_SC(3, K_U32, 0, sa_reset_result, kv_blocks_total),
    F_CNT(4, 0, sa_reset_result, n_loaded, &FD_MODEL),
};
MD_OF(FD_RESET);

/* The small responses are decoded into a structure of their own and then copied to the caller's pointers. */
struct t_lmodel { /* LoadModelResponse */
    sa_model_info info;
    int32_t already_loaded;
    uint32_t kv_blocks_total;
};
static const fd FD_LMODEL_F[] = {
    F_SPEC(1, K_STATUS),
    F_MSG(2, 0, OFF(struct t_lmodel, info), &FD_MODEL),
    F_SC(3, K_BOOL, 0, struct t_lmodel, already_loaded),
    F_SC(4, K_U32, 0, struct t_lmodel, kv_blocks_total),
};
MD_OF(FD_LMODEL);

struct t_u32 { /* the responses that have one number: UnloadModel, UnloadLoRA, FreeBlocks */
    uint32_t v;
};
static const fd FD_UNLOADMODEL_F[] = { F_SPEC(1, K_STATUS), F_SC(2, K_U32, 0, struct t_u32, v) };
MD_OF(FD_UNLOADMODEL);
static const fd FD_UNLOADLORA_F[] = { F_SPEC(1, K_STATUS), F_SC(2, K_U32, 0, struct t_u32, v) };
MD_OF(FD_UNLOADLORA);
static const fd FD_FREE_F[] = { F_SPEC(1, K_STATUS), F_SC(2, K_U32, 0, struct t_u32, v) };
MD_OF(FD_FREE);

struct t_llora { /* LoadLoRAResponse */
    sa_lora_info info;
    int32_t already_loaded;
    uint32_t slots_free;
};
static const fd FD_LLORA_F[] = {
    F_SPEC(1, K_STATUS),
    F_MSG(2, 0, OFF(struct t_llora, info), &FD_LORA),
    F_SC(3, K_BOOL, 0, struct t_llora, already_loaded),
    F_SC(4, K_U32, 0, struct t_llora, slots_free),
};
MD_OF(FD_LLORA);
static const fd FD_LLORA_EXC_F[] = { F_SC(4, K_U32, 0, struct t_llora, slots_free) }; /* slots_free is reported on NO_FREE_SLOT too */
MD_OF(FD_LLORA_EXC);

struct t_alloc { /* AllocBlocksResponse */
    uint64_t epoch;
    uint32_t blocks_free;
};
static const fd FD_ALLOC_F[] = {
    F_SPEC(1, K_STATUS),
    F_SPEC(2, K_RPK32),
    F_SC(3, K_U32, 0, struct t_alloc, blocks_free),
    F_SC(4, K_U64, 0, struct t_alloc, epoch),
};
MD_OF(FD_ALLOC);
static const fd FD_ALLOC_EXC_F[] = { F_SC(3, K_U32, 0, struct t_alloc, blocks_free) }; /* blocks_free is reported on OUT_OF_MEMORY too */
MD_OF(FD_ALLOC_EXC);

/* ExportKVResponse -> sa_export_result; ImportKVResponse -> sa_import_result */
static const fd FD_EXPORT_F[] = {
    F_SPEC(1, K_STATUS),
    F_ST(2, K_STR, 0, sa_export_result, export_handle),
    F_SC(3, K_U64, 0, sa_export_result, export_id),
    F_SC(4, K_U32, 0, sa_export_result, blocks),
    F_SC(5, K_U64, 0, sa_export_result, bytes),
    F_SC(6, K_U64, 0, sa_export_result, epoch),
    F_SC(7, K_U32, 0, sa_export_result, exports_open),
};
MD_OF(FD_EXPORT);
static const fd FD_IMPORT_F[] = {
    F_SPEC(1, K_STATUS),
    F_SC(2, K_U64, 0, sa_import_result, t_xfer_ns),
    F_SC(3, K_U64, 0, sa_import_result, bytes),
    F_SC(4, K_U64, 0, sa_import_result, epoch),
    F_SC(5, K_BOOL, 0, sa_import_result, released),
};
MD_OF(FD_IMPORT);

struct t_release { /* ReleaseExportResponse */
    uint32_t released, unknown, exports_open, not_reached;
};
static const fd FD_RELEASE_F[] = {
    F_SPEC(1, K_STATUS),
    F_SC(2, K_U32, 0, struct t_release, released),
    F_SC(3, K_U32, 0, struct t_release, unknown),
    F_SC(4, K_U32, 0, struct t_release, exports_open),
    F_SC(5, K_U32, 0, struct t_release, not_reached),
};
MD_OF(FD_RELEASE);

struct t_open { /* OpenSeqResponse */
    uint64_t epoch;
};
static const fd FD_OPEN_F[] = {
    F_SPEC(1, K_STATUS),
    F_SPEC(2, K_RPK64),
    F_SC(3, K_U64, 0, struct t_open, epoch),
};
MD_OF(FD_OPEN);

struct t_close { /* CloseSeqResponse */
    uint32_t closed, unknown;
};
static const fd FD_CLOSE_F[] = {
    F_SPEC(1, K_STATUS),
    F_SC(2, K_U32, 0, struct t_close, closed),
    F_SC(3, K_U32, 0, struct t_close, unknown),
};
MD_OF(FD_CLOSE);

struct t_step { /* StepResponse */
    uint64_t step_id, t_step_ns, epoch;
};
static const fd FD_STEP_F[] = {
    F_SPEC(1, K_STATUS),
    F_SPEC(2, K_RPK32),
    F_SC(3, K_U64, 0, struct t_step, step_id),
    F_SC(4, K_U64, 0, struct t_step, t_step_ns),
    F_SC(5, K_U64, 0, struct t_step, epoch),
};
MD_OF(FD_STEP);

_Static_assert(sizeof FD_DEVINFO_F / sizeof FD_DEVINFO_F[0] <= MAXF, "a table is larger than the walker's counters");
_Static_assert(sizeof FD_DSTATS_F / sizeof FD_DSTATS_F[0] <= MAXF, "a table is larger than the walker's counters");
_Static_assert(offsetof(sa_device_info, struct_size) == 0 && offsetof(sa_device_stats, struct_size) == 0 &&
                   offsetof(sa_export_result, struct_size) == 0 && offsetof(sa_import_result, struct_size) == 0 &&
                   offsetof(sa_reset_result, struct_size) == 0,
               "struct_size is the first field of the structures that are written");

/* ---- the decoders -------------------------------------------------------------------------------------------------------------- */

static void ctx_init(ctx *c, int level) {
    memset(c, 0, sizeof *c);
    c->level = level < 1 ? 1 : (level > 3 ? 3 : level);
}

/* Code and Reason: a number that the enum does not have is read as the generic member (INTERNAL, UNSPECIFIED). */
static int32_t known_code(int32_t v) { return v >= 0 && v <= 13 ? v : 12; }
static int32_t known_reason(int32_t v) {
    return (v >= 0 && v <= 14) || (v >= 20 && v <= 27) || (v >= 30 && v <= 57) ? v : 0;
}

/* The first pass over a response of table top: checks it whole, takes Status. SA_PB_OK, SA_PB_BAD or SA_PB_NO_STATUS. */
static int first_pass(ctx *c, const md *top, const uint8_t *m, size_t n, sa_pb_status *st) {
    if (walk(c, top, m, n, NULL) < 0) return SA_PB_BAD;
    if (!c->has_status) return SA_PB_NO_STATUS;
    st->code = known_code(c->code_raw);
    st->reason = known_reason(c->reason_raw);
    st->index = c->has_index ? (int32_t)c->index : -1;
    st->msg = c->msg ? (const char *)c->msg : "";
    st->msg_len = c->msg ? c->msg_len : 0;
    return SA_PB_OK;
}

/* The second pass: store into base. The message passed the first pass, so a failure here is a defect of this file. */
static int second_pass(ctx *c, const md *top, const uint8_t *m, size_t n, uint8_t *base) {
    c->write = 1;
    return walk(c, top, m, n, base) < 0 ? SA_PB_BAD : SA_PB_OK;
}

int sa_pb_dec_get_device_info(const uint8_t *m, size_t n, sa_pb_status *st, sa_device_info *out, int level, uint32_t *iface_major,
                              uint32_t *iface_minor) {
    ctx c;
    int rc;
    ctx_init(&c, level);
    rc = first_pass(&c, &FD_DEVINFO, m, n, st);
    if (rc != SA_PB_OK || st->code != 0) return rc;
    if (c.too_long) return SA_PB_TOO_LONG;
    if (out) {
        /* what the caller's struct_size covers is cleared (not struct_size), then filled; nothing beyond it is touched */
        size_t ext = c.level >= 3 ? sizeof(sa_device_info)
                                  : (c.level == 2 ? offsetof(sa_device_info, max_exports) : offsetof(sa_device_info, max_loras));
        memset((uint8_t *)out + sizeof out->struct_size, 0, ext - sizeof out->struct_size);
    }
    if (second_pass(&c, &FD_DEVINFO, m, n, (uint8_t *)out) != SA_PB_OK) return SA_PB_BAD;
    if (out) {
        out->interface_major = c.iface[0];
        out->interface_minor = c.iface[1];
    }
    if (iface_major) *iface_major = c.iface[0];
    if (iface_minor) *iface_minor = c.iface[1];
    return c.overflow && out ? SA_PB_BUFFER : SA_PB_OK;
}

int sa_pb_dec_load_model(const uint8_t *m, size_t n, sa_pb_status *st, sa_model_info *info, int32_t *already_loaded,
                         uint32_t *kv_blocks_total) {
    ctx c;
    struct t_lmodel t;
    int rc;
    ctx_init(&c, 3);
    rc = first_pass(&c, &FD_LMODEL, m, n, st);
    if (rc != SA_PB_OK || st->code != 0) return rc;
    if (c.too_long) return SA_PB_TOO_LONG;
    memset(&t, 0, sizeof t);
    if (second_pass(&c, &FD_LMODEL, m, n, (uint8_t *)&t) != SA_PB_OK) return SA_PB_BAD;
    if (info) memcpy(info, &t.info, sizeof *info);
    if (already_loaded) *already_loaded = t.already_loaded;
    if (kv_blocks_total) *kv_blocks_total = t.kv_blocks_total;
    return SA_PB_OK;
}

/* A response that has Status and one number. */
static int dec_one_u32(const uint8_t *m, size_t n, sa_pb_status *st, const md *top, uint32_t *out) {
    ctx c;
    struct t_u32 t;
    int rc;
    ctx_init(&c, 3);
    rc = first_pass(&c, top, m, n, st);
    if (rc != SA_PB_OK || st->code != 0) return rc;
    memset(&t, 0, sizeof t);
    if (second_pass(&c, top, m, n, (uint8_t *)&t) != SA_PB_OK) return SA_PB_BAD;
    if (out) *out = t.v;
    return SA_PB_OK;
}

int sa_pb_dec_unload_model(const uint8_t *m, size_t n, sa_pb_status *st, uint32_t *kv_blocks_total) {
    return dec_one_u32(m, n, st, &FD_UNLOADMODEL, kv_blocks_total);
}

int sa_pb_dec_load_lora(const uint8_t *m, size_t n, sa_pb_status *st, sa_lora_info *info, int32_t *already_loaded, uint32_t *slots_free) {
    ctx c;
    struct t_llora t;
    int rc;
    ctx_init(&c, 3);
    rc = first_pass(&c, &FD_LLORA, m, n, st);
    if (rc != SA_PB_OK) return rc;
    memset(&t, 0, sizeof t);
    if (st->code != 0) {
        /* no adapter: but when every slot is taken the response also says how many are free (0), and that is reported */
        if (st->code == SA_ERR_OUT_OF_MEMORY && st->reason == SA_REASON_NO_FREE_SLOT && slots_free) {
            if (second_pass(&c, &FD_LLORA_EXC, m, n, (uint8_t *)&t) != SA_PB_OK) return SA_PB_BAD;
            *slots_free = t.slots_free;
        }
        return SA_PB_OK;
    }
    if (c.too_long) return SA_PB_TOO_LONG;
    if (second_pass(&c, &FD_LLORA, m, n, (uint8_t *)&t) != SA_PB_OK) return SA_PB_BAD;
    if (info) memcpy(info, &t.info, sizeof *info);
    if (already_loaded) *already_loaded = t.already_loaded;
    if (slots_free) *slots_free = t.slots_free;
    return SA_PB_OK;
}

int sa_pb_dec_unload_lora(const uint8_t *m, size_t n, sa_pb_status *st, uint32_t *slots_free) {
    return dec_one_u32(m, n, st, &FD_UNLOADLORA, slots_free);
}

int sa_pb_dec_alloc_blocks(const uint8_t *m, size_t n, sa_pb_status *st, uint32_t expect_n, uint32_t *blocks, uint32_t *blocks_free,
                           uint64_t *epoch) {
    ctx c;
    struct t_alloc t;
    int rc;
    ctx_init(&c, 3);
    rc = first_pass(&c, &FD_ALLOC, m, n, st);
    if (rc != SA_PB_OK) return rc;
    memset(&t, 0, sizeof t);
    if (st->code != 0) {
        /* no blocks: but when there are too few free ones the response also says how many are free, and that is reported */
        if (st->code == SA_ERR_OUT_OF_MEMORY && blocks_free) {
            if (second_pass(&c, &FD_ALLOC_EXC, m, n, (uint8_t *)&t) != SA_PB_OK) return SA_PB_BAD;
            *blocks_free = t.blocks_free;
        }
        return SA_PB_OK;
    }
    if (c.narr != expect_n) return SA_PB_COUNT;
    c.a32 = blocks;
    c.acap = expect_n;
    if (second_pass(&c, &FD_ALLOC, m, n, (uint8_t *)&t) != SA_PB_OK) return SA_PB_BAD;
    if (blocks_free) *blocks_free = t.blocks_free;
    if (epoch) *epoch = t.epoch;
    return SA_PB_OK;
}

int sa_pb_dec_free_blocks(const uint8_t *m, size_t n, sa_pb_status *st, uint32_t *blocks_free) {
    return dec_one_u32(m, n, st, &FD_FREE, blocks_free);
}

int sa_pb_dec_export_kv(const uint8_t *m, size_t n, sa_pb_status *st, sa_export_result *out) {
    ctx c;
    int rc;
    ctx_init(&c, 3);
    rc = first_pass(&c, &FD_EXPORT, m, n, st);
    if (rc != SA_PB_OK || st->code != 0) return rc;
    if (c.too_long) return SA_PB_TOO_LONG;
    if (out) memset((uint8_t *)out + sizeof out->struct_size, 0, sizeof *out - sizeof out->struct_size);
    return second_pass(&c, &FD_EXPORT, m, n, (uint8_t *)out);
}

int sa_pb_dec_import_kv(const uint8_t *m, size_t n, sa_pb_status *st, sa_import_result *out) {
    ctx c;
    int rc;
    ctx_init(&c, 3);
    rc = first_pass(&c, &FD_IMPORT, m, n, st);
    if (rc != SA_PB_OK || st->code != 0) return rc;
    if (out) memset((uint8_t *)out + sizeof out->struct_size, 0, sizeof *out - sizeof out->struct_size);
    return second_pass(&c, &FD_IMPORT, m, n, (uint8_t *)out);
}

int sa_pb_dec_release_export(const uint8_t *m, size_t n, sa_pb_status *st, uint32_t *released, uint32_t *unknown, uint32_t *not_reached,
                             uint32_t *exports_open) {
    ctx c;
    struct t_release t;
    int rc;
    ctx_init(&c, 3);
    rc = first_pass(&c, &FD_RELEASE, m, n, st);
    if (rc != SA_PB_OK || st->code != 0) return rc;
    memset(&t, 0, sizeof t);
    if (second_pass(&c, &FD_RELEASE, m, n, (uint8_t *)&t) != SA_PB_OK) return SA_PB_BAD;
    if (released) *released = t.released;
    if (unknown) *unknown = t.unknown;
    if (not_reached) *not_reached = t.not_reached;
    if (exports_open) *exports_open = t.exports_open;
    return SA_PB_OK;
}

int sa_pb_dec_open_seq(const uint8_t *m, size_t n, sa_pb_status *st, uint32_t expect_n, sa_seq_t *seqs, uint64_t *epoch) {
    ctx c;
    struct t_open t;
    int rc;
    ctx_init(&c, 3);
    rc = first_pass(&c, &FD_OPEN, m, n, st);
    if (rc != SA_PB_OK || st->code != 0) return rc;
    if (c.narr != expect_n) return SA_PB_COUNT;
    memset(&t, 0, sizeof t);
    c.a64 = seqs;
    c.acap = expect_n;
    if (second_pass(&c, &FD_OPEN, m, n, (uint8_t *)&t) != SA_PB_OK) return SA_PB_BAD;
    if (epoch) *epoch = t.epoch;
    return SA_PB_OK;
}

int sa_pb_dec_close_seq(const uint8_t *m, size_t n, sa_pb_status *st, uint32_t *closed, uint32_t *unknown) {
    ctx c;
    struct t_close t;
    int rc;
    ctx_init(&c, 3);
    rc = first_pass(&c, &FD_CLOSE, m, n, st);
    if (rc != SA_PB_OK || st->code != 0) return rc;
    memset(&t, 0, sizeof t);
    if (second_pass(&c, &FD_CLOSE, m, n, (uint8_t *)&t) != SA_PB_OK) return SA_PB_BAD;
    if (closed) *closed = t.closed;
    if (unknown) *unknown = t.unknown;
    return SA_PB_OK;
}

int sa_pb_dec_step(const uint8_t *m, size_t n, sa_pb_status *st, uint32_t expect_n, sa_step_out *out) {
    ctx c;
    struct t_step t;
    int rc;
    ctx_init(&c, 3);
    rc = first_pass(&c, &FD_STEP, m, n, st);
    if (rc != SA_PB_OK || st->code != 0) return rc;
    if (c.narr != expect_n) return SA_PB_COUNT;
    memset(&t, 0, sizeof t);
    c.a32 = out ? out->token : NULL;
    c.acap = expect_n;
    if (second_pass(&c, &FD_STEP, m, n, (uint8_t *)&t) != SA_PB_OK) return SA_PB_BAD;
    if (out) {
        out->step_id = t.step_id;
        out->t_step_ns = t.t_step_ns;
        out->epoch = t.epoch;
    }
    return SA_PB_OK;
}

int sa_pb_dec_get_stats(const uint8_t *m, size_t n, sa_pb_status *st, sa_device_stats *out, int level) {
    ctx c;
    int rc;
    ctx_init(&c, level);
    rc = first_pass(&c, &FD_STATS, m, n, st);
    if (rc != SA_PB_OK || st->code != 0) return rc;
    if (out) {
        size_t ext = c.level >= 2 ? sizeof(sa_device_stats) : offsetof(sa_device_stats, exports_open);
        memset((uint8_t *)out + sizeof out->struct_size, 0, ext - sizeof out->struct_size);
    }
    return second_pass(&c, &FD_STATS, m, n, (uint8_t *)out);
}

int sa_pb_dec_reset(const uint8_t *m, size_t n, sa_pb_status *st, sa_reset_result *out) {
    ctx c;
    int rc;
    ctx_init(&c, 3);
    rc = first_pass(&c, &FD_RESET, m, n, st);
    if (rc != SA_PB_OK || st->code != 0) return rc;
    if (out) memset((uint8_t *)out + sizeof out->struct_size, 0, sizeof *out - sizeof out->struct_size);
    return second_pass(&c, &FD_RESET, m, n, (uint8_t *)out);
}
