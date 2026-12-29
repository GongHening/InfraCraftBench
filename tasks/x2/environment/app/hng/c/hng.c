// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
/*
 * hng: hashed n-gram embedder (immutable). See hng.h and task/interfaces/embedding.md.
 * Mirrors hng/python/hng.py statement by statement; any change breaks the golden vectors.
 */
#include "hng.h"

#include <string.h>

#define FNV_OFFSET 0xCBF29CE484222325ULL
#define FNV_PRIME 0x00000100000001B3ULL
#define GOLDEN 0x9E3779B97F4A7C15ULL
#define TAG_GRAM 0x9E3779B97F4A7C15ULL
#define TAG_WORD 0xBF58476D1CE4E5B9ULL
#define TAG_BIGRAM 0x94D049BB133111EBULL
#define QMAX 32767u

typedef struct {
    const char *name;
    int id;
    uint64_t seed;
    int gram_weight[6]; /* weight of byte n-grams of length n = index (0 = unused) */
    int max_gram;
    int word_weight;
    int bigram_weight;
} hng_model;

static const hng_model MODELS[2] = {
    {"hng-128-v1", HNG_MODEL_V1, 0x5851F42D4C957F2DULL, {0, 0, 0, 1, 1, 1}, 5, 2, 1},
    {"hng-128-v2", HNG_MODEL_V2, 0x2545F4914F6CDD1DULL, {0, 0, 1, 1, 1, 0}, 4, 3, 2},
};

static const hng_model *find_model(int id) {
    size_t i;
    for (i = 0; i < sizeof(MODELS) / sizeof(MODELS[0]); i++) {
        if (MODELS[i].id == id) {
            return &MODELS[i];
        }
    }
    return NULL;
}

int hng_model_id(const char *name) {
    size_t i;
    if (name == NULL) {
        return 0;
    }
    for (i = 0; i < sizeof(MODELS) / sizeof(MODELS[0]); i++) {
        if (strcmp(MODELS[i].name, name) == 0) {
            return MODELS[i].id;
        }
    }
    return 0;
}

const char *hng_model_name(int model) {
    const hng_model *m = find_model(model);
    return m ? m->name : NULL;
}

const char *hng_version(void) {
    return "hng 1.0.0";
}

static uint64_t splitmix64(uint64_t x) {
    uint64_t z = x + GOLDEN;
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31);
}

static uint64_t fnv1a64(const unsigned char *p, size_t n) {
    uint64_t h = FNV_OFFSET;
    size_t i;
    for (i = 0; i < n; i++) {
        h ^= (uint64_t)p[i];
        h *= FNV_PRIME;
    }
    return h;
}

static void add_feature(int64_t v[HNG_DIM], uint64_t h, uint64_t tag, const hng_model *m, int weight) {
    uint64_t z = splitmix64(h ^ tag ^ m->seed);
    int j;
    for (j = 0; j < 4; j++) {
        unsigned s = (unsigned)((z >> (16 * j)) & 0xFFFFu);
        unsigned d = s & (unsigned)(HNG_DIM - 1);
        if ((s >> 7) & 1u) {
            v[d] -= weight;
        } else {
            v[d] += weight;
        }
    }
}

static int is_space(unsigned char c) {
    return c == 9 || c == 10 || c == 11 || c == 12 || c == 13 || c == 32;
}

/* ASCII case folding and white-space collapsing; out needs room for len bytes. */
static size_t normalize(const unsigned char *in, size_t len, unsigned char *out) {
    size_t n = 0;
    size_t i;
    int pending = 0;
    for (i = 0; i < len; i++) {
        unsigned char c = in[i];
        if (is_space(c)) {
            pending = 1;
            continue;
        }
        if (c >= 65 && c <= 90) {
            c = (unsigned char)(c + 32);
        }
        if (pending && n > 0) {
            out[n++] = 32;
        }
        pending = 0;
        out[n++] = c;
    }
    return n;
}

static void accumulate(const hng_model *m, const unsigned char *text, size_t len, int64_t v[HNG_DIM]) {
    unsigned char p[HNG_MAX_INPUT + 2];
    size_t u, n, i, g, start, prev_start = 0, prev_len = 0;
    int have_prev = 0;

    memset(v, 0, sizeof(int64_t) * HNG_DIM);
    u = normalize(text, len, p + 1);
    if (u == 0) {
        return;
    }
    p[0] = 32;
    p[u + 1] = 32;
    n = u + 2;

    /* byte n-grams of the padded text */
    for (i = 0; i < n; i++) {
        uint64_t h = FNV_OFFSET;
        for (g = 1; g <= (size_t)m->max_gram; g++) {
            if (i + g > n) {
                break;
            }
            h ^= (uint64_t)p[i + g - 1];
            h *= FNV_PRIME;
            if (m->gram_weight[g] != 0) {
                add_feature(v, h, TAG_GRAM * (uint64_t)g, m, m->gram_weight[g]);
            }
        }
    }

    /* words p[1 .. u] separated by single spaces, and pairs of consecutive words */
    start = 1;
    for (i = 1; i <= u + 1; i++) {
        if (i == u + 1 || p[i] == 32) {
            size_t wl = i - start;
            add_feature(v, fnv1a64(p + start, wl), TAG_WORD, m, m->word_weight);
            if (have_prev) {
                add_feature(v, fnv1a64(p + prev_start, prev_len + 1 + wl), TAG_BIGRAM, m, m->bigram_weight);
            }
            have_prev = 1;
            prev_start = start;
            prev_len = wl;
            start = i + 1;
        }
    }
}

static uint64_t isqrt_u64(uint64_t n) {
    uint64_t res = 0;
    uint64_t bit = (uint64_t)1 << 62;
    while (bit > n) {
        bit >>= 2;
    }
    while (bit != 0) {
        if (n >= res + bit) {
            n -= res + bit;
            res = (res >> 1) + bit;
        } else {
            res >>= 1;
        }
        bit >>= 2;
    }
    return res;
}

static uint64_t magnitude(int64_t x) {
    return x < 0 ? (uint64_t)(-x) : (uint64_t)x;
}

static void quantize(const int64_t v[HNG_DIM], int16_t out[HNG_DIM]) {
    uint64_t n2 = 0;
    uint64_t r;
    int d;
    for (d = 0; d < HNG_DIM; d++) {
        uint64_t a = magnitude(v[d]);
        n2 += a * a;
    }
    if (n2 == 0) {
        memset(out, 0, sizeof(int16_t) * HNG_DIM);
        return;
    }
    r = isqrt_u64(n2 << 16);
    for (d = 0; d < HNG_DIM; d++) {
        uint64_t a = magnitude(v[d]);
        uint64_t q = (a * (uint64_t)QMAX * 512u + r) / (2u * r);
        if (q > QMAX) {
            q = QMAX;
        }
        out[d] = (int16_t)(v[d] < 0 ? -(int64_t)q : (int64_t)q);
    }
}

int hng_embed(int model, const unsigned char *text, size_t len, int16_t out[HNG_DIM]) {
    int64_t v[HNG_DIM];
    const hng_model *m = find_model(model);
    if (m == NULL) {
        return HNG_E_MODEL;
    }
    if (out == NULL || (text == NULL && len != 0)) {
        return HNG_E_ARG;
    }
    if (len > HNG_MAX_INPUT) {
        return HNG_E_TOO_LONG;
    }
    accumulate(m, text != NULL ? text : (const unsigned char *)"", len, v);
    quantize(v, out);
    return HNG_OK;
}

int64_t hng_dot(const int16_t *a, const int16_t *b) {
    int64_t s = 0;
    int d;
    for (d = 0; d < HNG_DIM; d++) {
        s += (int64_t)a[d] * (int64_t)b[d];
    }
    return s;
}

void hng_scores(const int16_t *query, const int16_t *matrix, size_t count, int64_t *out_score) {
    size_t i;
    if (query == NULL || matrix == NULL || out_score == NULL) {
        return;
    }
    for (i = 0; i < count; i++) {
        out_score[i] = hng_dot(query, matrix + i * HNG_DIM);
    }
}

size_t hng_topk(const int16_t *query, const int16_t *matrix, size_t count, size_t k,
                uint32_t *out_index, int64_t *out_score) {
    size_t i;
    size_t found = 0;
    if (query == NULL || (matrix == NULL && count != 0)) {
        return 0;
    }
    if (k > count) {
        k = count;
    }
    if (k == 0 || out_index == NULL || out_score == NULL) {
        return 0;
    }
    for (i = 0; i < count; i++) {
        int64_t s = hng_dot(query, matrix + i * HNG_DIM);
        size_t pos;
        if (found == k) {
            if (s <= out_score[k - 1]) {
                continue; /* equal scores keep the earlier (lower) index */
            }
            pos = k - 1;
        } else {
            pos = found++;
        }
        while (pos > 0 && out_score[pos - 1] < s) {
            out_score[pos] = out_score[pos - 1];
            out_index[pos] = out_index[pos - 1];
            pos--;
        }
        out_score[pos] = s;
        out_index[pos] = (uint32_t)i;
    }
    return found;
}

void hng_encode_le(const int16_t *v, unsigned char out[2 * HNG_DIM]) {
    int d;
    for (d = 0; d < HNG_DIM; d++) {
        uint16_t u = (uint16_t)v[d];
        out[2 * d] = (unsigned char)(u & 0xFFu);
        out[2 * d + 1] = (unsigned char)(u >> 8);
    }
}

void hng_decode_le(const unsigned char in[2 * HNG_DIM], int16_t *v) {
    int d;
    for (d = 0; d < HNG_DIM; d++) {
        uint16_t u = (uint16_t)((uint16_t)in[2 * d] | (uint16_t)((uint16_t)in[2 * d + 1] << 8));
        v[d] = (int16_t)u;
    }
}
