/* sac_internal.h - declarations shared by the files of the device core library. Not installed, not
 * part of the API: everything here is hidden in the shared library and visible to the tests that link
 * the static library. The normative definitions are in simaccel_core.h, section 3.
 *
 * Build rules (see Makefile): C11, -O2 -march=x86-64-v3 -ffp-contract=off -fno-fast-math. No function
 * on the output path calls libm; binary64 arithmetic is + - * / and comparisons only. */
#ifndef SAC_INTERNAL_H
#define SAC_INTERNAL_H

#include <stdint.h>
#include <string.h>

#include "simaccel_core.h"

__extension__ typedef unsigned __int128 sac_u128;

#define SAC_PHI 0x9E3779B97F4A7C15ull
#define SAC_C_EOS 0x6a09e667f3bcc908ull
#define SAC_DOM_U 0x55ull

/* UTF-8 states, section 3.4 */
enum { SAC_U_BOUNDARY = 0, SAC_U_NEED1, SAC_U_NEED2, SAC_U_NEED3, SAC_U_E0, SAC_U_ED, SAC_U_F0,
       SAC_U_F4, SAC_U_INVALID, SAC_U_COUNT };

/* ---- hashing (sac_hash.c), section 3.1 ------------------------------------------------------- */

#define SAC_ROTL(x, b) (((x) << (b)) | ((x) >> (64 - (b))))
#define SAC_SIPROUND(v0, v1, v2, v3) \
    do {                                                                     \
        v0 += v1; v1 = SAC_ROTL(v1, 13); v1 ^= v0; v0 = SAC_ROTL(v0, 32);   \
        v2 += v3; v3 = SAC_ROTL(v3, 16); v3 ^= v2;                           \
        v0 += v3; v3 = SAC_ROTL(v3, 21); v3 ^= v0;                           \
        v2 += v1; v1 = SAC_ROTL(v1, 17); v1 ^= v2; v2 = SAC_ROTL(v2, 32);   \
    } while (0)

/* Streaming SipHash-1-3 over little-endian 64-bit words (the input of every hash of section 3 is a
 * whole number of words). out128 selects the 128-bit variant. */
typedef struct sac_sipw {
    uint64_t v0, v1, v2, v3, nbytes;
    int out128;
} sac_sipw;

void sac_sipw_init(sac_sipw *s, uint64_t k0, uint64_t k1, int out128);
static inline void sac_sipw_word(sac_sipw *s, uint64_t m) {
    s->v3 ^= m;
    SAC_SIPROUND(s->v0, s->v1, s->v2, s->v3);
    s->v0 ^= m;
    s->nbytes += 8;
}
uint64_t sac_sipw_final64(sac_sipw *s);                   /* out128 = 0 */
void sac_sipw_final128(sac_sipw *s, uint64_t *lo, uint64_t *hi); /* out128 = 1 */

/* sip13_128 / sip13_64 of n words (generic; the hot paths use the fixed-size inline versions). */
void sac_sip13_128(uint64_t k0, uint64_t k1, const uint64_t *w, size_t n, uint64_t *lo, uint64_t *hi);
uint64_t sac_sip13_64(uint64_t k0, uint64_t k1, const uint64_t *w, size_t n);
/* SipHash-1-3, 64-bit output, over len bytes (any length). */
uint64_t sac_sip13_bytes(uint64_t k0, uint64_t k1, const uint8_t *data, size_t len);

/* kdf(label) = sip13_128(label): the pair (lo, hi). */
void sac_kdf(uint64_t k0, uint64_t k1, uint64_t label, uint64_t *lo, uint64_t *hi);

static inline uint64_t sac_fmix64(uint64_t x) {
    x ^= x >> 33;
    x *= 0xff51afd7ed558ccdull;
    x ^= x >> 33;
    x *= 0xc4ceb9fe1a85ec53ull;
    x ^= x >> 33;
    return x;
}

static inline uint64_t sac_wymix(uint64_t a, uint64_t b) {
    sac_u128 r = (sac_u128)a * b;
    return (uint64_t)r ^ (uint64_t)(r >> 64);
}

/* sip13_128 of the six words of the chain (3.2): c(p) = H(c.lo, c.hi, t | p << 32, mv, lv, A). */
static inline void sac_sip13_128_w6(uint64_t k0, uint64_t k1, uint64_t w0, uint64_t w1, uint64_t w2,
                                    uint64_t w3, uint64_t w4, uint64_t w5, uint64_t *lo, uint64_t *hi) {
    uint64_t v0 = k0 ^ 0x736f6d6570736575ull, v1 = (k1 ^ 0x646f72616e646f6dull) ^ 0xee,
             v2 = k0 ^ 0x6c7967656e657261ull, v3 = k1 ^ 0x7465646279746573ull;
    const uint64_t b = 48ull << 56;
    v3 ^= w0; SAC_SIPROUND(v0, v1, v2, v3); v0 ^= w0;
    v3 ^= w1; SAC_SIPROUND(v0, v1, v2, v3); v0 ^= w1;
    v3 ^= w2; SAC_SIPROUND(v0, v1, v2, v3); v0 ^= w2;
    v3 ^= w3; SAC_SIPROUND(v0, v1, v2, v3); v0 ^= w3;
    v3 ^= w4; SAC_SIPROUND(v0, v1, v2, v3); v0 ^= w4;
    v3 ^= w5; SAC_SIPROUND(v0, v1, v2, v3); v0 ^= w5;
    v3 ^= b; SAC_SIPROUND(v0, v1, v2, v3); v0 ^= b;
    v2 ^= 0xee;
    SAC_SIPROUND(v0, v1, v2, v3); SAC_SIPROUND(v0, v1, v2, v3); SAC_SIPROUND(v0, v1, v2, v3);
    *lo = v0 ^ v1 ^ v2 ^ v3;
    v1 ^= 0xdd;
    SAC_SIPROUND(v0, v1, v2, v3); SAC_SIPROUND(v0, v1, v2, v3); SAC_SIPROUND(v0, v1, v2, v3);
    *hi = v0 ^ v1 ^ v2 ^ v3;
}

/* sip13_64 of three words (kappa of 3.5, the draw of 3.7). */
static inline uint64_t sac_sip13_64_w3(uint64_t k0, uint64_t k1, uint64_t w0, uint64_t w1, uint64_t w2) {
    uint64_t v0 = k0 ^ 0x736f6d6570736575ull, v1 = k1 ^ 0x646f72616e646f6dull,
             v2 = k0 ^ 0x6c7967656e657261ull, v3 = k1 ^ 0x7465646279746573ull;
    const uint64_t b = 24ull << 56;
    v3 ^= w0; SAC_SIPROUND(v0, v1, v2, v3); v0 ^= w0;
    v3 ^= w1; SAC_SIPROUND(v0, v1, v2, v3); v0 ^= w1;
    v3 ^= w2; SAC_SIPROUND(v0, v1, v2, v3); v0 ^= w2;
    v3 ^= b; SAC_SIPROUND(v0, v1, v2, v3); v0 ^= b;
    v2 ^= 0xff;
    SAC_SIPROUND(v0, v1, v2, v3); SAC_SIPROUND(v0, v1, v2, v3); SAC_SIPROUND(v0, v1, v2, v3);
    return v0 ^ v1 ^ v2 ^ v3;
}

/* SplitMix64 (3.10) */
typedef struct sac_splitmix { uint64_t state; } sac_splitmix;
static inline uint64_t sac_splitmix_next(sac_splitmix *g) {
    uint64_t z = (g->state += 0x9E3779B97F4A7C15ull);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
    return z ^ (z >> 31);
}

/* ---- vocabulary (sac_vocab.c) --------------------------------------------------------------- */

struct sac_vocab; /* defined in sac_vocab.c; the device reads it through these accessors */

uint8_t sac_utf8_step(uint8_t state, uint8_t byte);
/* State after token t is appended in state s: table of n_tokens * SAC_U_COUNT entries. */
const uint8_t *sac_vocab_next_table(const sac_vocab *v);
uint32_t sac_vocab_n_special(const sac_vocab *v);
/* The allowed ordinary tokens from state s (3.5): count, and the id of item i. */
uint32_t sac_vocab_n_allowed(const sac_vocab *v, unsigned state);
uint32_t sac_vocab_allowed_at(const sac_vocab *v, unsigned state, uint32_t i);
/* Cumulative Zipf table for k in [1, 200] (3.7): N = n_tokens - n_special entries. Builds it on first
 * use (*built is set to 1 if this call built it). NULL if memory is exhausted. */
const double *sac_vocab_cum(const sac_vocab *v, unsigned k, int *built);

/* k of 3.7 for a binary32 temperature: max(1, floor((double)t * 100.0 + 0.5)), two binary64 operations on
 * the binary32 value converted to binary64; 0 for t == 0 (greedy). t is in [0, 2]. */
uint32_t sac_temp_to_k(float t);

/* The keyed permutation pi of [0, n) (3.6). */
uint32_t sac_perm(uint32_t x, uint32_t n, uint64_t kappa);

/* The next token (3.5 - 3.7) given the aggregated state; cum is NULL for greedy decoding. */
uint32_t sac_next_token(const sac_vocab *v, const double *cum, uint64_t k0, uint64_t k1, uint64_t c_lo,
                        uint64_t c_hi, uint64_t agg, unsigned us, float top_p, uint64_t seed, uint32_t pos);

/* ---- latency (sac_latency.c) ---------------------------------------------------------------- */

/* floor(a * b / c) for c >= 1 and b <= c or a * b / c < 2^64: the quotient must fit in 64 bits. */
uint64_t sac_mul_div(uint64_t a, uint64_t b, uint64_t c);
/* Splits total over weights exactly: floor(total * w_e / W) for every entry (all weights taken as 1 if
 * W = 0), the remainder to the entry with the largest weight, the lowest index on a tie. */
void sac_split_exact(uint64_t total, const uint64_t *w, uint32_t n, uint64_t *out);
/* The per-entry device time of sac_dev_step_end: charged_ns scaled by entry_ns / t_step_ns, exactly,
 * the remainder to the largest entry_ns (lowest index on a tie). */
void sac_charge_shares(uint64_t charged_ns, const uint64_t *entry_ns, uint32_t n, uint64_t t_step_ns,
                       uint64_t *out);
/* The grammar of model_id and version (5): 1 to 31 bytes. */
int sac_name_ok(const char *s);

/* ---- helpers (sac_device.c) ------------------------------------------------------------------ */

void sac_set_err(sac_err *err, int32_t code, int32_t reason, int32_t index, const char *msg);

/* The fingerprint of the self-test (sac_selftest.c). The words that are hashed can be fetched for
 * tests; the number of words is 811. */
uint64_t sac_selftest_words(uint64_t *out, size_t cap, size_t *count);
/* The vocabulary of 3.10: fills offsets[657] and bytes[<= 4256]; returns the number of bytes. */
uint32_t sac_selftest_vocab(uint32_t *offsets, uint8_t *bytes);

#endif /* SAC_INTERNAL_H */
