/* sac_hash.c - SipHash-1-3 (64 and 128 bit output), the key derivation of 3.1, the version id and the
 * public salt. Word-oriented streaming interface for the hashes of section 3 (their input is whole
 * words) and a byte-oriented function for the version id. Checked against tests/refmodel.py
 * (siphash13). */
#include <stdlib.h>
#include <string.h>

#include "sac_internal.h"

void sac_sipw_init(sac_sipw *s, uint64_t k0, uint64_t k1, int out128) {
    s->v0 = k0 ^ 0x736f6d6570736575ull;
    s->v1 = k1 ^ 0x646f72616e646f6dull;
    s->v2 = k0 ^ 0x6c7967656e657261ull;
    s->v3 = k1 ^ 0x7465646279746573ull;
    if (out128) s->v1 ^= 0xee;
    s->nbytes = 0;
    s->out128 = out128;
}

uint64_t sac_sipw_final64(sac_sipw *s) {
    uint64_t b = (s->nbytes & 0xff) << 56;
    uint64_t v0 = s->v0, v1 = s->v1, v2 = s->v2, v3 = s->v3;
    v3 ^= b; SAC_SIPROUND(v0, v1, v2, v3); v0 ^= b;
    v2 ^= 0xff;
    SAC_SIPROUND(v0, v1, v2, v3); SAC_SIPROUND(v0, v1, v2, v3); SAC_SIPROUND(v0, v1, v2, v3);
    return v0 ^ v1 ^ v2 ^ v3;
}

void sac_sipw_final128(sac_sipw *s, uint64_t *lo, uint64_t *hi) {
    uint64_t b = (s->nbytes & 0xff) << 56;
    uint64_t v0 = s->v0, v1 = s->v1, v2 = s->v2, v3 = s->v3;
    v3 ^= b; SAC_SIPROUND(v0, v1, v2, v3); v0 ^= b;
    v2 ^= 0xee;
    SAC_SIPROUND(v0, v1, v2, v3); SAC_SIPROUND(v0, v1, v2, v3); SAC_SIPROUND(v0, v1, v2, v3);
    *lo = v0 ^ v1 ^ v2 ^ v3;
    v1 ^= 0xdd;
    SAC_SIPROUND(v0, v1, v2, v3); SAC_SIPROUND(v0, v1, v2, v3); SAC_SIPROUND(v0, v1, v2, v3);
    *hi = v0 ^ v1 ^ v2 ^ v3;
}

void sac_sip13_128(uint64_t k0, uint64_t k1, const uint64_t *w, size_t n, uint64_t *lo, uint64_t *hi) {
    sac_sipw s;
    sac_sipw_init(&s, k0, k1, 1);
    for (size_t i = 0; i < n; i++) sac_sipw_word(&s, w[i]);
    sac_sipw_final128(&s, lo, hi);
}

uint64_t sac_sip13_64(uint64_t k0, uint64_t k1, const uint64_t *w, size_t n) {
    sac_sipw s;
    sac_sipw_init(&s, k0, k1, 0);
    for (size_t i = 0; i < n; i++) sac_sipw_word(&s, w[i]);
    return sac_sipw_final64(&s);
}

uint64_t sac_sip13_bytes(uint64_t k0, uint64_t k1, const uint8_t *data, size_t len) {
    uint64_t v0 = k0 ^ 0x736f6d6570736575ull, v1 = k1 ^ 0x646f72616e646f6dull,
             v2 = k0 ^ 0x6c7967656e657261ull, v3 = k1 ^ 0x7465646279746573ull;
    size_t i = 0;
    for (; i + 8 <= len; i += 8) {
        uint64_t m = 0;
        for (int j = 7; j >= 0; j--) m = (m << 8) | data[i + (size_t)j];
        v3 ^= m; SAC_SIPROUND(v0, v1, v2, v3); v0 ^= m;
    }
    uint64_t b = ((uint64_t)len & 0xff) << 56;
    for (size_t j = len - i; j > 0; j--) b |= (uint64_t)data[i + j - 1] << (8 * (j - 1));
    v3 ^= b; SAC_SIPROUND(v0, v1, v2, v3); v0 ^= b;
    v2 ^= 0xff;
    SAC_SIPROUND(v0, v1, v2, v3); SAC_SIPROUND(v0, v1, v2, v3); SAC_SIPROUND(v0, v1, v2, v3);
    return v0 ^ v1 ^ v2 ^ v3;
}

void sac_kdf(uint64_t k0, uint64_t k1, uint64_t label, uint64_t *lo, uint64_t *hi) {
    sac_sip13_128(k0, k1, &label, 1, lo, hi);
}

static uint64_t le64(const uint8_t *p) {
    uint64_t x = 0;
    for (int i = 7; i >= 0; i--) x = (x << 8) | p[i];
    return x;
}

uint64_t sac_version_id(const char *kind, const char *name, const char *version) {
    static const uint8_t key[16] = {'s', 'i', 'm', 'a', 'c', 'c', 'e', 'l', '/', 'v', 'i', 'd', '/', 'v', '0', 0};
    uint8_t stack[160];
    uint8_t *buf = stack, *heap = NULL;
    size_t lk = strlen(kind), ln = strlen(name), lv = strlen(version), n = 0;
    uint64_t r;
    if (lk + ln + lv + 2 > sizeof stack) {
        heap = (uint8_t *)malloc(lk + ln + lv + 2);
        if (!heap) return 0;
        buf = heap;
    }
    memcpy(buf + n, kind, lk); n += lk;
    buf[n++] = 0;
    memcpy(buf + n, name, ln); n += ln;
    buf[n++] = 0;
    memcpy(buf + n, version, lv); n += lv;
    r = sac_sip13_bytes(le64(key), le64(key + 8), buf, n);
    free(heap);
    return r;
}

void sac_dev_salt(uint8_t out[16]) {
    static const uint8_t salt[16] = {0xa8, 0xf0, 0x7f, 0xe2, 0xda, 0xc7, 0x00, 0x78,
                                     0x3e, 0xb2, 0x32, 0x3a, 0x17, 0x01, 0xf6, 0xb8};
    memcpy(out, salt, 16);
}
