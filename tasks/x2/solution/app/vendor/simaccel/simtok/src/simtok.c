/* simtok.c - libsimtok: the reference C implementation of the simtok v0 tokenizer.
 *
 * Implements interfaces/simtok.h as defined by docs/tokenizer.md (version 0.1 of the card): the
 * merges file (section 2), the byte-class pre-tokenizer with the 64-byte cap (3), BPE (4), decoding
 * with the WHATWG UTF-8 decoder (5), the held-back bytes and stop strings of the stream decoder
 * (6), the chat template built from token ids (7) and the vocabulary fingerprint (8).
 *
 * Plain C11, no dependency beyond the C library, no global state: a simtok handle is immutable after
 * simtok_load and may be shared by any number of threads; a simtok_stream belongs to one request.
 *
 * Build (the flags the release is checked with):
 *   cc -std=c11 -O2 -fPIC -shared -fvisibility=hidden -Wall -Wextra -pedantic -Werror -o libsimtok.so simtok.c
 * The release library exports exactly the functions of simtok.h. Not part of the ABI, and compiled in
 * only with -DSIMTOK_TESTING (the test builds do): simtok_x_pretokenize (declared in simtok_test.h), a test
 * hook that returns the pre-token boundaries of a text, so that tests can check section 3 on its own.
 */
#include "simtok.h"
#include "simtok_test.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* ---------------------------------------------------------------------------------------------
 * Constants of the format (tokenizer.md, section 1 and 2)
 * ------------------------------------------------------------------------------------------- */

#define ST_N_SPECIAL 16u
#define ST_BYTE_BASE 16u
#define ST_MERGE_BASE 272u                              /* 16 + 256 */
#define ST_VOCAB 32768u
#define ST_N_MERGES (ST_VOCAB - ST_MERGE_BASE)          /* 32496 */
#define ST_PIECE_MAX 64u                                /* pre-token cap, section 3 rule 4 */
#define ST_MAX_STOPS 4u
#define ST_MAX_STOP_LEN 32u
/* The card does not bound the length of a token; encode never produces more than ST_PIECE_MAX bytes
 * per token. The loader refuses a merge that would create a longer token than this, which keeps a
 * hostile file from asking for exponential memory (every merge may double a token). */
#define ST_MAX_TOKEN_BYTES 1024u
#define ST_MAX_FILE_BYTES (1u << 20)                    /* a valid file is about 390 KB */

_Static_assert(ST_VOCAB == SIMTOK_VOCAB_SIZE, "vocabulary size");
_Static_assert(ST_N_SPECIAL == SIMTOK_N_SPECIAL, "special tokens");
_Static_assert(ST_BYTE_BASE == SIMTOK_BYTE_BASE, "byte token base");

static const uint8_t ST_ZERO = 0;                       /* what an empty result points at */

struct simtok {
    uint16_t left[ST_N_MERGES];                         /* merge r: tokens left[r], right[r] -> 272 + r */
    uint16_t right[ST_N_MERGES];
    uint32_t off[ST_VOCAB + 1];                         /* token id -> offset into bytes[]; specials are empty */
    uint8_t *bytes;
    size_t n_bytes;
    uint32_t *ht_key;                                   /* (left << 16 | right), 0 = empty slot */
    uint32_t *ht_rank;
    uint64_t fingerprint;
    uint32_t max_token_len;
};

#define HT_BITS 16u
#define HT_SIZE (1u << HT_BITS)

static inline uint32_t ht_hash(uint32_t key) { return (key * 2654435761u) >> (32u - HT_BITS); }

/* Rank of the merge (l, r), or UINT32_MAX if the pair is not a merge. */
static inline uint32_t pair_rank(const struct simtok *t, uint32_t l, uint32_t r) {
    uint32_t key = (l << 16) | r, h = ht_hash(key);
    for (;;) {
        uint32_t k = t->ht_key[h];
        if (k == key) return t->ht_rank[h];
        if (k == 0) return UINT32_MAX;
        h = (h + 1) & (HT_SIZE - 1);
    }
}

/* Inserts (l, r) -> rank; returns 0 if the pair is already present. */
static int pair_insert(struct simtok *t, uint32_t l, uint32_t r, uint32_t rank) {
    uint32_t key = (l << 16) | r, h = ht_hash(key);
    for (;;) {
        uint32_t k = t->ht_key[h];
        if (k == key) return 0;
        if (k == 0) {
            t->ht_key[h] = key;
            t->ht_rank[h] = rank;
            return 1;
        }
        h = (h + 1) & (HT_SIZE - 1);
    }
}

/* ---------------------------------------------------------------------------------------------
 * SipHash-1-3 (64-bit output), for the vocabulary fingerprint (section 8)
 * ------------------------------------------------------------------------------------------- */

typedef struct { uint64_t v0, v1, v2, v3; uint64_t len; } sip_t;

#define ROTL64(x, b) (((x) << (b)) | ((x) >> (64 - (b))))
#define SIPROUND(s)                                                                          \
    do {                                                                                     \
        (s)->v0 += (s)->v1; (s)->v1 = ROTL64((s)->v1, 13); (s)->v1 ^= (s)->v0;               \
        (s)->v0 = ROTL64((s)->v0, 32);                                                       \
        (s)->v2 += (s)->v3; (s)->v3 = ROTL64((s)->v3, 16); (s)->v3 ^= (s)->v2;               \
        (s)->v0 += (s)->v3; (s)->v3 = ROTL64((s)->v3, 21); (s)->v3 ^= (s)->v0;               \
        (s)->v2 += (s)->v1; (s)->v1 = ROTL64((s)->v1, 17); (s)->v1 ^= (s)->v2;               \
        (s)->v2 = ROTL64((s)->v2, 32);                                                       \
    } while (0)

static uint64_t load_le64(const uint8_t *p) {
    uint64_t x = 0;
    for (int i = 7; i >= 0; i--) x = (x << 8) | p[i];
    return x;
}

static void sip_init(sip_t *s, uint64_t k0, uint64_t k1) {
    s->v0 = k0 ^ 0x736f6d6570736575ULL;
    s->v1 = k1 ^ 0x646f72616e646f6dULL;
    s->v2 = k0 ^ 0x6c7967656e657261ULL;
    s->v3 = k1 ^ 0x7465646279746573ULL;
    s->len = 0;
}

static void sip_word(sip_t *s, uint64_t m) {            /* one aligned 8-byte word */
    s->v3 ^= m;
    SIPROUND(s);                                        /* c = 1 compression round */
    s->v0 ^= m;
    s->len += 8;
}

static uint64_t sip_final(sip_t *s) {                   /* the message length is a multiple of 8 here */
    uint64_t b = (s->len & 0xFF) << 56;
    s->v3 ^= b;
    SIPROUND(s);
    s->v0 ^= b;
    s->v2 ^= 0xFF;
    SIPROUND(s);                                        /* d = 3 finalization rounds */
    SIPROUND(s);
    SIPROUND(s);
    return s->v0 ^ s->v1 ^ s->v2 ^ s->v3;
}

/* LE64(32768) || LE64(16) || LE64(2) || for id = 16 .. 32767: LE64(len) || bytes || zero padding to 8. */
static uint64_t compute_fingerprint(const struct simtok *t) {
    static const uint8_t key[16] = {'s', 'i', 'm', 't', 'o', 'k', '/', 'v', 'o', 'c', 'a', 'b', '/', 'v', '0', 0};
    sip_t s;
    sip_init(&s, load_le64(key), load_le64(key + 8));
    sip_word(&s, ST_VOCAB);
    sip_word(&s, ST_N_SPECIAL);
    sip_word(&s, SIMTOK_EOS);
    for (uint32_t id = ST_N_SPECIAL; id < ST_VOCAB; id++) {
        const uint8_t *p = t->bytes + t->off[id];
        size_t n = t->off[id + 1] - t->off[id], i = 0;
        sip_word(&s, n);
        for (; i + 8 <= n; i += 8) sip_word(&s, load_le64(p + i));
        if (i < n) {
            uint8_t last[8] = {0};
            memcpy(last, p + i, n - i);
            sip_word(&s, load_le64(last));
        }
    }
    return sip_final(&s);
}

/* ---------------------------------------------------------------------------------------------
 * Loading (section 2)
 * ------------------------------------------------------------------------------------------- */

/* One canonical decimal token id: no sign, no leading zero, at most 5 digits, value below `limit`;
 * the next byte must be `term`. Returns the new position or NULL. */
static const uint8_t *parse_id(const uint8_t *p, const uint8_t *end, uint32_t limit, uint8_t term, uint32_t *out) {
    uint32_t v = 0, nd = 0;
    if (p >= end || *p < '1' || *p > '9') return NULL;
    while (p < end && *p >= '0' && *p <= '9') {
        if (++nd > 5) return NULL;
        v = v * 10 + (uint32_t)(*p - '0');
        p++;
    }
    if (p >= end || *p != term || v < ST_BYTE_BASE || v >= limit) return NULL;
    *out = v;
    return p + 1;
}

simtok_status simtok_load_memory(const void *data, size_t len, simtok **out) {
    static const char hdr[] = "#simtok v0\nvocab_size 32768\nn_special 16\n";
    const size_t hdr_len = sizeof hdr - 1;
    struct simtok *t = NULL;
    uint32_t *tlen = NULL;                              /* byte length of every token while loading */
    const uint8_t *p, *end;
    size_t total, pos;
    simtok_status st = SIMTOK_ERR_FORMAT;

    if (!out) return SIMTOK_ERR_ARG;
    *out = NULL;
    if (!data && len) return SIMTOK_ERR_ARG;
    if (len > ST_MAX_FILE_BYTES || len < hdr_len || memcmp(data, hdr, hdr_len) != 0) return SIMTOK_ERR_FORMAT;

    t = (struct simtok *)calloc(1, sizeof *t);
    if (!t) return SIMTOK_ERR_IO;
    t->ht_key = (uint32_t *)calloc(HT_SIZE, sizeof(uint32_t));
    t->ht_rank = (uint32_t *)calloc(HT_SIZE, sizeof(uint32_t));
    tlen = (uint32_t *)malloc(sizeof(uint32_t) * ST_VOCAB);
    if (!t->ht_key || !t->ht_rank || !tlen) { st = SIMTOK_ERR_IO; goto fail; }

    p = (const uint8_t *)data + hdr_len;
    end = (const uint8_t *)data + len;
    for (uint32_t i = 0; i < ST_N_SPECIAL; i++) tlen[i] = 0;
    for (uint32_t i = ST_BYTE_BASE; i < ST_MERGE_BASE; i++) tlen[i] = 1;
    total = 256;
    for (uint32_t r = 0; r < ST_N_MERGES; r++) {
        uint32_t l, rr, id = ST_MERGE_BASE + r;
        p = parse_id(p, end, id, ' ', &l);
        if (!p) goto fail;
        p = parse_id(p, end, id, '\n', &rr);
        if (!p) goto fail;
        if (!pair_insert(t, l, rr, r)) goto fail;                /* the same pair twice */
        t->left[r] = (uint16_t)l;
        t->right[r] = (uint16_t)rr;
        tlen[id] = tlen[l] + tlen[rr];
        if (tlen[id] > ST_MAX_TOKEN_BYTES) goto fail;
        if (tlen[id] > t->max_token_len) t->max_token_len = tlen[id];
        total += tlen[id];
    }
    if (p != end) goto fail;                                     /* trailing bytes, blank lines, comments */

    t->bytes = (uint8_t *)malloc(total + 8);
    if (!t->bytes) { st = SIMTOK_ERR_IO; goto fail; }
    t->n_bytes = total;
    pos = 0;
    for (uint32_t id = 0; id < ST_N_SPECIAL; id++) t->off[id] = 0;
    for (uint32_t id = ST_BYTE_BASE; id < ST_MERGE_BASE; id++) {
        t->off[id] = (uint32_t)pos;
        t->bytes[pos++] = (uint8_t)(id - ST_BYTE_BASE);
    }
    for (uint32_t r = 0; r < ST_N_MERGES; r++) {
        uint32_t id = ST_MERGE_BASE + r, l = t->left[r], rr = t->right[r];
        t->off[id] = (uint32_t)pos;
        memcpy(t->bytes + pos, t->bytes + t->off[l], tlen[l]);
        pos += tlen[l];
        memcpy(t->bytes + pos, t->bytes + t->off[rr], tlen[rr]);
        pos += tlen[rr];
    }
    t->off[ST_VOCAB] = (uint32_t)pos;
    free(tlen);
    t->fingerprint = compute_fingerprint(t);
    *out = t;
    return SIMTOK_OK;

fail:
    free(tlen);
    simtok_free(t);
    return st;
}

simtok_status simtok_load(const char *merges_path, simtok **out) {
    if (!out) return SIMTOK_ERR_ARG;
    *out = NULL;
    if (!merges_path) return SIMTOK_ERR_ARG;
    FILE *f = fopen(merges_path, "rb");
    if (!f) return SIMTOK_ERR_IO;
    uint8_t *buf = (uint8_t *)malloc(ST_MAX_FILE_BYTES + 1);
    if (!buf) { fclose(f); return SIMTOK_ERR_IO; }
    size_t n = 0, got;
    while (n < ST_MAX_FILE_BYTES + 1 && (got = fread(buf + n, 1, ST_MAX_FILE_BYTES + 1 - n, f)) > 0) n += got;
    int bad = ferror(f);
    fclose(f);
    simtok_status st = bad ? SIMTOK_ERR_IO : simtok_load_memory(buf, n, out);   /* too long: a format error */
    free(buf);
    return st;
}

void simtok_free(simtok *t) {
    if (!t) return;
    free(t->ht_key);
    free(t->ht_rank);
    free(t->bytes);
    free(t);
}

uint32_t simtok_vocab_size(const simtok *t) { return t ? ST_VOCAB : 0; }
uint32_t simtok_n_special(const simtok *t) { return t ? ST_N_SPECIAL : 0; }
uint64_t simtok_vocab_fingerprint(const simtok *t) { return t ? t->fingerprint : 0; }

size_t simtok_token_bytes(const simtok *t, uint32_t id, const uint8_t **ptr) {
    if (!t || id >= ST_VOCAB) return (size_t)-1;
    if (ptr) *ptr = t->bytes + t->off[id];
    return t->off[id + 1] - t->off[id];
}

/* ---------------------------------------------------------------------------------------------
 * Pre-tokenizer (section 3)
 * ------------------------------------------------------------------------------------------- */

enum { CL_W = 0, CL_A, CL_D, CL_P, CL_U };

static inline int byte_class(uint8_t c) {
    if (c >= 0x80) return CL_U;
    if ((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')) return CL_A;
    if (c >= '0' && c <= '9') return CL_D;
    if (c <= 0x20 || c == 0x7F) return CL_W;
    return CL_P;                                        /* 21-2F, 3A-40, 5B-60, 7B-7E */
}

/* End (exclusive) of the pre-token that starts at s[i], i < n, before the 64-byte cap is applied. */
static size_t pretoken_end(const uint8_t *s, size_t n, size_t i) {
    size_t j = i;
    if (s[i] == 0x20 && i + 1 < n && byte_class(s[i + 1]) != CL_W) j = i + 1;   /* rule 1: leading space */
    int cl = byte_class(s[j]);
    if (cl != CL_W) {                                                           /* rule 2: run */
        size_t e = j + 1, maxlen = (cl == CL_D) ? 3 : n - j;
        while (e < n && e - j < maxlen && byte_class(s[e]) == cl) e++;
        return e;
    }
    size_t e = i + 1;                                                           /* rule 3: whitespace */
    while (e < n && byte_class(s[e]) == CL_W) e++;
    if (e < n && e - i > 1 && s[e - 1] == 0x20) e--;
    return e;
}

#ifdef SIMTOK_TESTING                                   /* the test hook; see the top of the file */
size_t simtok_x_pretokenize(const uint8_t *text, size_t len, size_t *ends, size_t cap) {
    size_t i = 0, count = 0;
    if (!text && len) return 0;
    while (i < len) {
        size_t e = pretoken_end(text, len, i);
        for (size_t k = i; k < e; k += ST_PIECE_MAX) {                          /* rule 4: length cap */
            size_t pe = (e - k > ST_PIECE_MAX) ? k + ST_PIECE_MAX : e;
            if (ends && count < cap) ends[count] = pe;
            count++;
        }
        i = e;
    }
    return count;
}
#endif

/* ---------------------------------------------------------------------------------------------
 * BPE (section 4) and encode
 * ------------------------------------------------------------------------------------------- */

typedef struct { uint32_t *out; size_t cap; size_t n; } sink_t;

static inline void sink_put(sink_t *k, uint32_t tok) {
    if (k->out && k->n < k->cap) k->out[k->n] = tok;
    k->n++;
}

/* Encodes one piece of at most ST_PIECE_MAX bytes: repeatedly merge the pair of smallest rank, every
 * occurrence from the left without overlap. Returns the number of tokens written to tok[]. */
static size_t bpe_piece(const struct simtok *t, const uint8_t *s, size_t n, uint32_t *tok) {
    size_t m = n;
    for (size_t i = 0; i < n; i++) tok[i] = ST_BYTE_BASE + s[i];
    while (m > 1) {
        uint32_t best = UINT32_MAX;
        for (size_t i = 0; i + 1 < m; i++) {
            uint32_t r = pair_rank(t, tok[i], tok[i + 1]);
            if (r < best) best = r;
        }
        if (best == UINT32_MAX) break;
        uint32_t l = t->left[best], r = t->right[best], id = ST_MERGE_BASE + best;
        size_t w = 0;
        for (size_t i = 0; i < m;) {
            if (i + 1 < m && tok[i] == l && tok[i + 1] == r) { tok[w++] = id; i += 2; }
            else tok[w++] = tok[i++];
        }
        m = w;
    }
    return m;
}

static void encode_to(const struct simtok *t, const uint8_t *text, size_t len, sink_t *k) {
    uint32_t buf[ST_PIECE_MAX];
    size_t i = 0;
    while (i < len) {
        size_t e = pretoken_end(text, len, i);
        for (size_t p = i; p < e; p += ST_PIECE_MAX) {
            size_t pe = (e - p > ST_PIECE_MAX) ? p + ST_PIECE_MAX : e;
            size_t m = bpe_piece(t, text + p, pe - p, buf);
            for (size_t j = 0; j < m; j++) sink_put(k, buf[j]);
        }
        i = e;
    }
}

size_t simtok_encode(const simtok *t, const uint8_t *text, size_t len, uint32_t *out, size_t cap) {
    if (!t || (!text && len)) return 0;
    sink_t k = {out, cap, 0};
    encode_to(t, text, len, &k);
    return k.n;
}

/* ---------------------------------------------------------------------------------------------
 * Chat template (section 7)
 * ------------------------------------------------------------------------------------------- */

static int role_token(const char *role) {
    if (strcmp(role, "system") == 0) return SIMTOK_SYSTEM;
    if (strcmp(role, "user") == 0) return SIMTOK_USER;
    if (strcmp(role, "assistant") == 0) return SIMTOK_ASSISTANT;
    return -1;
}

simtok_status simtok_encode_chat(const simtok *t, const simtok_message *messages, size_t n_messages,
                                 uint32_t *out, size_t cap, size_t *n_out) {
    if (n_out) *n_out = 0;
    if (!t || (n_messages && !messages)) return SIMTOK_ERR_ARG;
    for (size_t i = 0; i < n_messages; i++) {           /* validate everything before writing anything */
        if (!messages[i].role || (!messages[i].content && messages[i].content_len)) return SIMTOK_ERR_ARG;
    }
    for (size_t i = 0; i < n_messages; i++) {
        if (role_token(messages[i].role) < 0) return SIMTOK_ERR_ROLE;
    }
    sink_t k = {out, cap, 0};
    sink_put(&k, SIMTOK_BOS);
    for (size_t i = 0; i < n_messages; i++) {
        sink_put(&k, (uint32_t)role_token(messages[i].role));
        encode_to(t, messages[i].content, messages[i].content_len, &k);
        sink_put(&k, SIMTOK_END);
    }
    sink_put(&k, SIMTOK_ASSISTANT);
    if (n_out) *n_out = k.n;
    return SIMTOK_OK;
}

/* ---------------------------------------------------------------------------------------------
 * Decoding (section 5)
 * ------------------------------------------------------------------------------------------- */

size_t simtok_decode(const simtok *t, const uint32_t *ids, size_t n, uint8_t *out, size_t cap) {
    size_t pos = 0;
    if (!t || (!ids && n)) return 0;
    for (size_t i = 0; i < n; i++) {
        uint32_t id = ids[i];
        if (id < ST_BYTE_BASE || id >= ST_VOCAB) continue;               /* specials and unknown ids: no bytes */
        size_t len = t->off[id + 1] - t->off[id];
        if (out && pos < cap) memcpy(out + pos, t->bytes + t->off[id], len < cap - pos ? len : cap - pos);
        pos += len;
    }
    return pos;
}

/* The decoder of section 5: WHATWG UTF-8, replacement mode (maximal subpart). */
typedef struct { uint32_t cp; uint8_t needed, seen, lower, upper; } u8dec_t;

static void u8dec_reset(u8dec_t *d) { d->cp = 0; d->needed = d->seen = 0; d->lower = 0x80; d->upper = 0xBF; }

static size_t put_scalar(uint8_t *o, uint32_t cp) {
    if (cp < 0x80) { o[0] = (uint8_t)cp; return 1; }
    if (cp < 0x800) { o[0] = (uint8_t)(0xC0 | (cp >> 6)); o[1] = (uint8_t)(0x80 | (cp & 0x3F)); return 2; }
    if (cp < 0x10000) {
        o[0] = (uint8_t)(0xE0 | (cp >> 12)); o[1] = (uint8_t)(0x80 | ((cp >> 6) & 0x3F));
        o[2] = (uint8_t)(0x80 | (cp & 0x3F));
        return 3;
    }
    o[0] = (uint8_t)(0xF0 | (cp >> 18)); o[1] = (uint8_t)(0x80 | ((cp >> 12) & 0x3F));
    o[2] = (uint8_t)(0x80 | ((cp >> 6) & 0x3F)); o[3] = (uint8_t)(0x80 | (cp & 0x3F));
    return 4;
}

/* Feeds one byte; writes the UTF-8 of the text it completes to o[] (at most 6 bytes) and returns the
 * count. U+FFFD is written as EF BF BD. */
static size_t u8dec_push(u8dec_t *d, uint8_t b, uint8_t *o) {
    size_t n = 0;
    for (;;) {
        if (d->needed == 0) {
            if (b <= 0x7F) { o[n++] = b; }
            else if (b >= 0xC2 && b <= 0xDF) { d->needed = 1; d->cp = b & 0x1F; }
            else if (b >= 0xE0 && b <= 0xEF) {
                if (b == 0xE0) d->lower = 0xA0;
                if (b == 0xED) d->upper = 0x9F;
                d->needed = 2; d->cp = b & 0x0F;
            } else if (b >= 0xF0 && b <= 0xF4) {
                if (b == 0xF0) d->lower = 0x90;
                if (b == 0xF4) d->upper = 0x8F;
                d->needed = 3; d->cp = b & 0x07;
            } else { o[n++] = 0xEF; o[n++] = 0xBF; o[n++] = 0xBD; }
            return n;
        }
        if (b < d->lower || b > d->upper) {             /* not a continuation: U+FFFD, then b again */
            u8dec_reset(d);
            o[n++] = 0xEF; o[n++] = 0xBF; o[n++] = 0xBD;
            continue;
        }
        d->lower = 0x80; d->upper = 0xBF;
        d->cp = (d->cp << 6) | (b & 0x3F);
        if (++d->seen == d->needed) { n += put_scalar(o + n, d->cp); u8dec_reset(d); }
        return n;
    }
}

/* End of input: one U+FFFD for an incomplete sequence. */
static size_t u8dec_finish(u8dec_t *d, uint8_t *o) {
    if (d->needed == 0) return 0;
    u8dec_reset(d);
    o[0] = 0xEF; o[1] = 0xBF; o[2] = 0xBD;
    return 3;
}

size_t simtok_utf8_decode(const uint8_t *in, size_t len, uint8_t *out, size_t cap) {
    u8dec_t d;
    uint8_t o[8];
    size_t pos = 0;
    if (!in && len) return 0;
    u8dec_reset(&d);
    for (size_t i = 0; i <= len; i++) {
        size_t n = (i < len) ? u8dec_push(&d, in[i], o) : u8dec_finish(&d, o);
        for (size_t j = 0; j < n; j++, pos++) {
            if (out && pos < cap) out[pos] = o[j];
        }
    }
    return pos;
}

/* Strict UTF-8 validity (what a stop string must be): well-formed, no surrogates, no overlong forms. */
static int utf8_valid(const uint8_t *s, size_t n) {
    size_t i = 0;
    while (i < n) {
        uint8_t b = s[i++], lo = 0x80, hi = 0xBF;
        size_t need;
        if (b <= 0x7F) continue;
        else if (b >= 0xC2 && b <= 0xDF) need = 1;
        else if (b >= 0xE0 && b <= 0xEF) { need = 2; if (b == 0xE0) lo = 0xA0; if (b == 0xED) hi = 0x9F; }
        else if (b >= 0xF0 && b <= 0xF4) { need = 3; if (b == 0xF0) lo = 0x90; if (b == 0xF4) hi = 0x8F; }
        else return 0;
        for (size_t k = 0; k < need; k++, i++) {
            if (i >= n || s[i] < lo || s[i] > hi) return 0;
            lo = 0x80; hi = 0xBF;
        }
    }
    return 1;
}

/* ---------------------------------------------------------------------------------------------
 * Streaming decoder with stop strings (section 6)
 * ------------------------------------------------------------------------------------------- */

#define PEND_CAP (6 * ST_MAX_TOKEN_BYTES + 2 * ST_MAX_STOP_LEN + 16)   /* a byte yields at most 6 bytes of text */

struct simtok_stream {
    const struct simtok *t;
    u8dec_t dec;
    uint8_t stops[ST_MAX_STOPS][ST_MAX_STOP_LEN];
    size_t stop_len[ST_MAX_STOPS];
    size_t n_stops;
    int used, stopped, finished;
    size_t pend_len;                                    /* text that is produced and not released yet */
    uint8_t pend[PEND_CAP];
    uint8_t out[PEND_CAP + 8];                          /* what the last call returned, NUL terminated */
};

simtok_stream *simtok_stream_new(const simtok *t) {
    if (!t) return NULL;
    simtok_stream *s = (simtok_stream *)calloc(1, sizeof *s);
    if (!s) return NULL;
    s->t = t;
    u8dec_reset(&s->dec);
    return s;
}

void simtok_stream_free(simtok_stream *s) { free(s); }

void simtok_stream_reset(simtok_stream *s) {
    if (!s) return;
    u8dec_reset(&s->dec);
    s->n_stops = 0;
    s->used = s->stopped = s->finished = 0;
    s->pend_len = 0;
    s->out[0] = 0;
}

simtok_status simtok_stream_set_stops(simtok_stream *s, const uint8_t *const *stops, const size_t *lens, size_t n) {
    if (!s || s->used || n > ST_MAX_STOPS || (n && (!stops || !lens))) return SIMTOK_ERR_ARG;
    for (size_t i = 0; i < n; i++) {
        if (!stops[i] || lens[i] < 1 || lens[i] > ST_MAX_STOP_LEN || !utf8_valid(stops[i], lens[i])) return SIMTOK_ERR_ARG;
    }
    for (size_t i = 0; i < n; i++) {
        memcpy(s->stops[i], stops[i], lens[i]);
        s->stop_len[i] = lens[i];
    }
    s->n_stops = n;
    return SIMTOK_OK;
}

int simtok_stream_stopped(const simtok_stream *s) { return s && s->stopped; }

/* Releases pend[0 .. n) as the result of the call and keeps the rest at the front of pend. */
static const uint8_t *stream_release(simtok_stream *s, size_t n, size_t *len) {
    memcpy(s->out, s->pend, n);
    s->out[n] = 0;
    memmove(s->pend, s->pend + n, s->pend_len - n);
    s->pend_len -= n;
    *len = n;
    return s->out;
}

const uint8_t *simtok_stream_push(simtok_stream *s, uint32_t id, size_t *len) {
    size_t dummy;
    if (!len) len = &dummy;
    *len = 0;
    if (!s) return &ST_ZERO;
    s->used = 1;
    if (s->stopped || s->finished) { s->out[0] = 0; return s->out; }
    if (id >= ST_BYTE_BASE && id < ST_VOCAB) {
        const uint8_t *b = s->t->bytes + s->t->off[id];
        size_t nb = s->t->off[id + 1] - s->t->off[id];
        for (size_t i = 0; i < nb; i++) s->pend_len += u8dec_push(&s->dec, b[i], s->pend + s->pend_len);
    }
    /* The earliest start of any stop string in the text that is not released yet. Everything before
     * `released` was released because no stop string could start there (the hold-back below), so this
     * finds the same occurrences as a search of the whole text. */
    size_t cut = (size_t)-1;
    for (size_t k = 0; k < s->n_stops; k++) {
        size_t zl = s->stop_len[k];
        for (size_t i = 0; i + zl <= s->pend_len && i < cut; i++) {
            if (memcmp(s->pend + i, s->stops[k], zl) == 0) { cut = i; break; }
        }
    }
    if (cut != (size_t)-1) {
        s->stopped = 1;
        const uint8_t *r = stream_release(s, cut, len);
        s->pend_len = 0;                                 /* the stop string and all that follows are dropped */
        return r;
    }
    size_t hold = 0;                                     /* longest suffix that is a proper prefix of a stop string */
    for (size_t k = 0; k < s->n_stops; k++) {
        size_t zl = s->stop_len[k], m = (zl - 1 < s->pend_len) ? zl - 1 : s->pend_len;
        for (; m > hold; m--) {
            if (memcmp(s->pend + s->pend_len - m, s->stops[k], m) == 0) { hold = m; break; }
        }
    }
    return stream_release(s, s->pend_len - hold, len);
}

const uint8_t *simtok_stream_finish(simtok_stream *s, size_t *len) {
    size_t dummy;
    if (!len) len = &dummy;
    *len = 0;
    if (!s) return &ST_ZERO;
    s->used = 1;
    if (s->stopped || s->finished) { s->out[0] = 0; return s->out; }
    s->finished = 1;
    s->pend_len += u8dec_finish(&s->dec, s->pend + s->pend_len);   /* held-back bytes of a character: U+FFFD */
    return stream_release(s, s->pend_len, len);
}
