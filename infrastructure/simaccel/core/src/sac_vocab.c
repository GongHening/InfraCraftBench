/* sac_vocab.c - the vocabulary of the device core: UTF-8 transition tables (3.4), the allowed-token
 * lists of each state (3.5), the keyed permutation (3.6), the Zipf tables and the rank draw (3.7),
 * and the vocabulary fingerprint. A vocabulary is logically immutable; only the Zipf tables are
 * built lazily, under a mutex, and published with release/acquire atomics, so any number of devices
 * and threads can share it. */
#include <pthread.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>

#include "sac_internal.h"

#define SAC_K_MAX 200

struct sac_vocab {
    uint32_t n_tokens, n_special, eos, n_ord;
    uint64_t fingerprint;
    uint8_t *next;                       /* [n_tokens][SAC_U_COUNT]: state after the token */
    uint32_t *allowed[SAC_U_COUNT];      /* ids of the allowed ordinary tokens; NULL for INVALID (all) */
    uint32_t n_allowed[SAC_U_COUNT];
    pthread_mutex_t mu;
    _Atomic(double *) cum[SAC_K_MAX + 1]; /* Zipf tables by k, built on first use */
};

uint8_t sac_utf8_step(uint8_t s, uint8_t b) {
    uint8_t lo, hi, nxt;
    switch (s) {
    case SAC_U_BOUNDARY:
        if (b < 0x80) return SAC_U_BOUNDARY;
        if (b >= 0xC2 && b <= 0xDF) return SAC_U_NEED1;
        if (b == 0xE0) return SAC_U_E0;
        if ((b >= 0xE1 && b <= 0xEC) || b == 0xEE || b == 0xEF) return SAC_U_NEED2;
        if (b == 0xED) return SAC_U_ED;
        if (b == 0xF0) return SAC_U_F0;
        if (b >= 0xF1 && b <= 0xF3) return SAC_U_NEED3;
        if (b == 0xF4) return SAC_U_F4;
        return SAC_U_INVALID;
    case SAC_U_NEED1: lo = 0x80; hi = 0xBF; nxt = SAC_U_BOUNDARY; break;
    case SAC_U_NEED2: lo = 0x80; hi = 0xBF; nxt = SAC_U_NEED1; break;
    case SAC_U_NEED3: lo = 0x80; hi = 0xBF; nxt = SAC_U_NEED2; break;
    case SAC_U_E0: lo = 0xA0; hi = 0xBF; nxt = SAC_U_NEED1; break;
    case SAC_U_ED: lo = 0x80; hi = 0x9F; nxt = SAC_U_NEED1; break;
    case SAC_U_F0: lo = 0x90; hi = 0xBF; nxt = SAC_U_NEED2; break;
    case SAC_U_F4: lo = 0x80; hi = 0x8F; nxt = SAC_U_NEED2; break;
    default: return SAC_U_INVALID;
    }
    return (b >= lo && b <= hi) ? nxt : SAC_U_INVALID;
}

static uint64_t le64(const uint8_t *p) {
    uint64_t x = 0;
    for (int i = 7; i >= 0; i--) x = (x << 8) | p[i];
    return x;
}

/* Fingerprint of 4: SipHash-1-3 with the key "simtok/vocab/v0\0" over LE64(n_tokens) || LE64(n_special)
 * || LE64(eos) || for every ordinary token: LE64(length) || bytes || zero padding to 8. */
static uint64_t vocab_fingerprint(const sac_vocab_desc *d) {
    static const uint8_t key[16] = {'s', 'i', 'm', 't', 'o', 'k', '/', 'v', 'o', 'c', 'a', 'b', '/', 'v', '0', 0};
    sac_sipw s;
    sac_sipw_init(&s, le64(key), le64(key + 8), 0);
    sac_sipw_word(&s, d->n_tokens);
    sac_sipw_word(&s, d->n_special);
    sac_sipw_word(&s, d->eos_token);
    uint32_t n_ord = d->n_tokens - d->n_special;
    for (uint32_t i = 0; i < n_ord; i++) {
        const uint8_t *p = d->bytes + d->offsets[i];
        uint32_t len = d->offsets[i + 1] - d->offsets[i], j = 0;
        sac_sipw_word(&s, len);
        for (; j + 8 <= len; j += 8) sac_sipw_word(&s, le64(p + j));
        if (j < len) {
            uint64_t w = 0;
            for (uint32_t t = len - j; t > 0; t--) w = (w << 8) | p[j + t - 1];
            sac_sipw_word(&s, w);
        }
    }
    return sac_sipw_final64(&s);
}

int32_t sac_vocab_create(const sac_vocab_desc *desc, sac_vocab **out, sac_err *err) {
    sac_vocab *v;
    uint32_t n_ord, t, s;
    if (!desc || !out) {
        sac_set_err(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_UNSPECIFIED, -1, "null pointer");
        return SAC_ERR_INVALID_ARGUMENT;
    }
    *out = NULL;
    if (desc->struct_size < sizeof(sac_vocab_desc)) {
        sac_set_err(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_UNSPECIFIED, -1, "struct_size too small");
        return SAC_ERR_INVALID_ARGUMENT;
    }
    if (desc->n_tokens < 3 || desc->n_tokens > 65536 || desc->n_special < 1 || desc->n_special >= desc->n_tokens ||
        desc->eos_token >= desc->n_special || !desc->offsets || desc->offsets[0] != 0) {
        sac_set_err(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_BAD_MODEL, -1, "malformed vocabulary description");
        return SAC_ERR_INVALID_ARGUMENT;
    }
    n_ord = desc->n_tokens - desc->n_special;
    for (t = 0; t < n_ord; t++) {
        if (desc->offsets[t + 1] <= desc->offsets[t]) {
            sac_set_err(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_BAD_MODEL, -1,
                        "an ordinary token has no bytes, or the offsets decrease");
            return SAC_ERR_INVALID_ARGUMENT;
        }
    }
    if (!desc->bytes) {
        sac_set_err(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_BAD_MODEL, -1, "no bytes");
        return SAC_ERR_INVALID_ARGUMENT;
    }
    v = (sac_vocab *)calloc(1, sizeof *v);
    if (!v) {
        sac_set_err(err, SAC_ERR_OUT_OF_MEMORY, SAC_REASON_UNSPECIFIED, -1, "out of host memory");
        return SAC_ERR_OUT_OF_MEMORY;
    }
    v->n_tokens = desc->n_tokens;
    v->n_special = desc->n_special;
    v->eos = desc->eos_token;
    v->n_ord = n_ord;
    v->fingerprint = vocab_fingerprint(desc);
    pthread_mutex_init(&v->mu, NULL);
    v->next = (uint8_t *)malloc((size_t)v->n_tokens * SAC_U_COUNT);
    if (!v->next) goto oom;
    for (t = 0; t < v->n_special; t++)
        for (s = 0; s < SAC_U_COUNT; s++) v->next[(size_t)t * SAC_U_COUNT + s] = (uint8_t)s;
    for (t = 0; t < n_ord; t++) {
        const uint8_t *p = desc->bytes + desc->offsets[t];
        uint32_t len = desc->offsets[t + 1] - desc->offsets[t];
        for (s = 0; s < SAC_U_COUNT; s++) {
            uint8_t st = (uint8_t)s;
            for (uint32_t j = 0; j < len; j++) st = sac_utf8_step(st, p[j]);
            v->next[(size_t)(v->n_special + t) * SAC_U_COUNT + s] = st;
        }
    }
    for (s = 0; s < SAC_U_INVALID; s++) {
        uint32_t cnt = 0, w = 0;
        for (t = 0; t < n_ord; t++)
            if (v->next[(size_t)(v->n_special + t) * SAC_U_COUNT + s] != SAC_U_INVALID) cnt++;
        if (cnt == 0) {
            sac_vocab_destroy(v);
            sac_set_err(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_BAD_MODEL, -1,
                        "a UTF-8 state would have no allowed token");
            return SAC_ERR_INVALID_ARGUMENT;
        }
        v->allowed[s] = (uint32_t *)malloc(sizeof(uint32_t) * cnt);
        if (!v->allowed[s]) goto oom;
        for (t = 0; t < n_ord; t++)
            if (v->next[(size_t)(v->n_special + t) * SAC_U_COUNT + s] != SAC_U_INVALID) v->allowed[s][w++] = v->n_special + t;
        v->n_allowed[s] = cnt;
    }
    v->allowed[SAC_U_INVALID] = NULL;
    v->n_allowed[SAC_U_INVALID] = n_ord;
    *out = v;
    return SAC_OK;
oom:
    sac_vocab_destroy(v);
    sac_set_err(err, SAC_ERR_OUT_OF_MEMORY, SAC_REASON_UNSPECIFIED, -1, "out of host memory");
    return SAC_ERR_OUT_OF_MEMORY;
}

void sac_vocab_destroy(sac_vocab *v) {
    if (!v) return;
    for (int k = 0; k <= SAC_K_MAX; k++) free(atomic_load_explicit(&v->cum[k], memory_order_relaxed));
    for (int s = 0; s < SAC_U_COUNT; s++) free(v->allowed[s]);
    free(v->next);
    pthread_mutex_destroy(&v->mu);
    free(v);
}

uint32_t sac_vocab_size(const sac_vocab *v) { return v->n_tokens; }
uint32_t sac_vocab_eos(const sac_vocab *v) { return v->eos; }
uint64_t sac_vocab_fingerprint(const sac_vocab *v) { return v->fingerprint; }
const uint8_t *sac_vocab_next_table(const sac_vocab *v) { return v->next; }
uint32_t sac_vocab_n_special(const sac_vocab *v) { return v->n_special; }
uint32_t sac_vocab_n_allowed(const sac_vocab *v, unsigned state) { return v->n_allowed[state]; }
uint32_t sac_vocab_allowed_at(const sac_vocab *v, unsigned state, uint32_t i) {
    return state == SAC_U_INVALID ? v->n_special + i : v->allowed[state][i];
}

/* 3.7: w_j = sac_pow_neg(1 + j, s), cum_j = cum_{j-1} + w_j, sums in index order. */
static double *build_cum(const sac_vocab *v, unsigned k) {
    double s = 120.0 / (double)k, acc = 0.0;
    double *c = (double *)malloc(sizeof(double) * v->n_ord);
    if (!c) return NULL;
    for (uint32_t j = 0; j < v->n_ord; j++) {
        acc = acc + sac_pow_neg(1u + j, s);
        c[j] = acc;
    }
    return c;
}

const double *sac_vocab_cum(const sac_vocab *vc, unsigned k, int *built) {
    sac_vocab *v = (sac_vocab *)vc; /* only the guard and the table cache change; logically const */
    double *p;
    if (k < 1 || k > SAC_K_MAX) return NULL;
    p = atomic_load_explicit(&v->cum[k], memory_order_acquire);
    if (p) return p;
    pthread_mutex_lock(&v->mu);
    p = atomic_load_explicit(&v->cum[k], memory_order_relaxed);
    if (!p) {
        p = build_cum(v, k);
        if (p) {
            atomic_store_explicit(&v->cum[k], p, memory_order_release);
            if (built) *built = 1;
        }
    }
    pthread_mutex_unlock(&v->mu);
    return p;
}

int32_t sac_vocab_prewarm(const sac_vocab *v) {
    int built = 0;
    for (unsigned k = 1; k <= SAC_K_MAX; k++)
        if (!sac_vocab_cum(v, k, &built)) return SAC_ERR_OUT_OF_MEMORY;
    return SAC_OK;
}

uint32_t sac_temp_to_k(float t) {
    double y;
    uint32_t k;
    if (t == 0.0f) return 0;
    y = (double)t * 100.0;
    y = y + 0.5;
    k = (uint32_t)(int64_t)y; /* y >= 0.5: truncation is floor */
    return k < 1 ? 1 : k;
}

/* 3.6 */
uint32_t sac_perm(uint32_t x, uint32_t n, uint64_t kappa) {
    unsigned bits, h;
    uint32_t mask;
    if (n <= 1) return 0;
    bits = 32u - (unsigned)__builtin_clz(n - 1u); /* bit length of n - 1 = ceil(log2 n) for n >= 2 */
    if (bits < 2) bits = 2;
    bits += bits & 1u;
    h = bits / 2;
    mask = (1u << h) - 1u;
    for (;;) {
        uint32_t l = x >> h, r = x & mask;
        for (uint64_t i = 0; i < 4; i++) {
            uint32_t f = (uint32_t)(sac_fmix64(kappa + i * SAC_PHI + ((uint64_t)r << 32)) >> 40) & mask;
            uint32_t t = l ^ f;
            l = r;
            r = t;
        }
        x = (l << h) | r;
        if (x < n) return x;
    }
}

/* smallest j in [0, n) with a[j] >= x; n if none */
static uint32_t lower_bound(const double *a, uint32_t n, double x) {
    uint32_t lo = 0, hi = n;
    while (lo < hi) {
        uint32_t mid = lo + (hi - lo) / 2;
        if (a[mid] < x) lo = mid + 1;
        else hi = mid;
    }
    return lo;
}

uint32_t sac_next_token(const sac_vocab *v, const double *cum, uint64_t k0, uint64_t k1, uint64_t c_lo,
                        uint64_t c_hi, uint64_t agg, unsigned us, float top_p, uint64_t seed, uint32_t pos) {
    uint64_t kappa = sac_sip13_64_w3(k0, k1, c_lo, c_hi, agg);
    uint32_t n, r = 0, idx;
    if ((sac_fmix64(kappa ^ SAC_C_EOS) >> 50) == 0) return v->eos;
    n = v->n_allowed[us];
    if (cum) {
        uint32_t big_r = n;
        if (!(top_p >= 1.0f)) {
            uint32_t j = lower_bound(cum, n, (double)top_p * cum[n - 1]);
            big_r = (j < n - 1) ? j + 1 : n;
        }
        uint64_t u64 = sac_sip13_64_w3(k0, k1, kappa, seed, (uint64_t)pos | (SAC_DOM_U << 32));
        double u = (double)(u64 >> 11) * 0x1p-53;
        r = lower_bound(cum, big_r, u * cum[big_r - 1]);
        if (r > big_r - 1) r = big_r - 1;
    }
    idx = sac_perm(r, n, kappa);
    return us == SAC_U_INVALID ? v->n_special + idx : v->allowed[us][idx];
}
