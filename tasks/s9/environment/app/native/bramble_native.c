// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
/* bramble_native.c - SHA-256 and mmap helpers used by bramble_loader through ctypes.
 * Plain C99 + POSIX; no external libraries. */
#define _POSIX_C_SOURCE 200809L
#define _FILE_OFFSET_BITS 64

#include "bramble_native.h"

#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

typedef struct {
    uint32_t state[8];
    unsigned char block[64];
    size_t used;
    uint64_t total;
} bn_ctx;

static const uint32_t K[64] = {
    0x428a2f98u, 0x71374491u, 0xb5c0fbcfu, 0xe9b5dba5u, 0x3956c25bu, 0x59f111f1u, 0x923f82a4u, 0xab1c5ed5u,
    0xd807aa98u, 0x12835b01u, 0x243185beu, 0x550c7dc3u, 0x72be5d74u, 0x80deb1feu, 0x9bdc06a7u, 0xc19bf174u,
    0xe49b69c1u, 0xefbe4786u, 0x0fc19dc6u, 0x240ca1ccu, 0x2de92c6fu, 0x4a7484aau, 0x5cb0a9dcu, 0x76f988dau,
    0x983e5152u, 0xa831c66du, 0xb00327c8u, 0xbf597fc7u, 0xc6e00bf3u, 0xd5a79147u, 0x06ca6351u, 0x14292967u,
    0x27b70a85u, 0x2e1b2138u, 0x4d2c6dfcu, 0x53380d13u, 0x650a7354u, 0x766a0abbu, 0x81c2c92eu, 0x92722c85u,
    0xa2bfe8a1u, 0xa81a664bu, 0xc24b8b70u, 0xc76c51a3u, 0xd192e819u, 0xd6990624u, 0xf40e3585u, 0x106aa070u,
    0x19a4c116u, 0x1e376c08u, 0x2748774cu, 0x34b0bcb5u, 0x391c0cb3u, 0x4ed8aa4au, 0x5b9cca4fu, 0x682e6ff3u,
    0x748f82eeu, 0x78a5636fu, 0x84c87814u, 0x8cc70208u, 0x90befffau, 0xa4506cebu, 0xbef9a3f7u, 0xc67178f2u,
};

#define ROTR(x, n) (((x) >> (n)) | ((x) << (32 - (n))))

static void bn_compress(uint32_t state[8], const unsigned char *p) {
    uint32_t w[64];
    uint32_t a, b, c, d, e, f, g, h;
    int i;
    for (i = 0; i < 16; i++) {
        w[i] = ((uint32_t)p[4 * i] << 24) | ((uint32_t)p[4 * i + 1] << 16) |
               ((uint32_t)p[4 * i + 2] << 8) | (uint32_t)p[4 * i + 3];
    }
    for (i = 16; i < 64; i++) {
        uint32_t s0 = ROTR(w[i - 15], 7) ^ ROTR(w[i - 15], 18) ^ (w[i - 15] >> 3);
        uint32_t s1 = ROTR(w[i - 2], 17) ^ ROTR(w[i - 2], 19) ^ (w[i - 2] >> 10);
        w[i] = w[i - 16] + s0 + w[i - 7] + s1;
    }
    a = state[0]; b = state[1]; c = state[2]; d = state[3];
    e = state[4]; f = state[5]; g = state[6]; h = state[7];
    for (i = 0; i < 64; i++) {
        uint32_t s1 = ROTR(e, 6) ^ ROTR(e, 11) ^ ROTR(e, 25);
        uint32_t ch = (e & f) ^ (~e & g);
        uint32_t t1 = h + s1 + ch + K[i] + w[i];
        uint32_t s0 = ROTR(a, 2) ^ ROTR(a, 13) ^ ROTR(a, 22);
        uint32_t maj = (a & b) ^ (a & c) ^ (b & c);
        uint32_t t2 = s0 + maj;
        h = g; g = f; f = e; e = d + t1;
        d = c; c = b; b = a; a = t1 + t2;
    }
    state[0] += a; state[1] += b; state[2] += c; state[3] += d;
    state[4] += e; state[5] += f; state[6] += g; state[7] += h;
}

static void bn_init(bn_ctx *ctx) {
    static const uint32_t H0[8] = {0x6a09e667u, 0xbb67ae85u, 0x3c6ef372u, 0xa54ff53au,
                                   0x510e527fu, 0x9b05688cu, 0x1f83d9abu, 0x5be0cd19u};
    memcpy(ctx->state, H0, sizeof(H0));
    ctx->used = 0;
    ctx->total = 0;
}

static void bn_update(bn_ctx *ctx, const unsigned char *data, size_t len) {
    ctx->total += len;
    if (ctx->used > 0) {
        size_t take = 64 - ctx->used;
        if (take > len) {
            take = len;
        }
        memcpy(ctx->block + ctx->used, data, take);
        ctx->used += take;
        data += take;
        len -= take;
        if (ctx->used == 64) {
            bn_compress(ctx->state, ctx->block);
            ctx->used = 0;
        }
    }
    while (len >= 64) {
        bn_compress(ctx->state, data);
        data += 64;
        len -= 64;
    }
    if (len > 0) {
        memcpy(ctx->block, data, len);
        ctx->used = len;
    }
}

static void bn_final(bn_ctx *ctx, unsigned char out[BN_DIGEST_LEN]) {
    uint64_t bits = ctx->total * 8u;
    unsigned char pad[72];
    size_t padlen;
    int i;
    memset(pad, 0, sizeof(pad));
    pad[0] = 0x80;
    padlen = (ctx->used < 56) ? (56 - ctx->used) : (120 - ctx->used);
    for (i = 0; i < 8; i++) {
        pad[padlen + i] = (unsigned char)(bits >> (56 - 8 * i));
    }
    {
        uint64_t saved = ctx->total;
        bn_update(ctx, pad, padlen + 8);
        ctx->total = saved;
    }
    for (i = 0; i < 8; i++) {
        out[4 * i] = (unsigned char)(ctx->state[i] >> 24);
        out[4 * i + 1] = (unsigned char)(ctx->state[i] >> 16);
        out[4 * i + 2] = (unsigned char)(ctx->state[i] >> 8);
        out[4 * i + 3] = (unsigned char)(ctx->state[i]);
    }
}

int bn_sha256_buffer(const unsigned char *data, size_t len, unsigned char out[BN_DIGEST_LEN]) {
    bn_ctx ctx;
    bn_init(&ctx);
    bn_update(&ctx, data, len);
    bn_final(&ctx, out);
    return 0;
}

int bn_sha256_range(int fd, long offset, int length, unsigned char out[BN_DIGEST_LEN]) {
    bn_ctx ctx;
    unsigned char *buf;
    int remaining = length;
    off_t pos = (off_t)offset;
    if (length < 0 || offset < 0) {
        errno = EINVAL;
        return -1;
    }
    buf = (unsigned char *)malloc(1 << 20);
    if (buf == NULL) {
        return -1;
    }
    bn_init(&ctx);
    while (remaining > 0) {
        size_t want = remaining < (1 << 20) ? (size_t)remaining : (size_t)(1 << 20);
        ssize_t n = pread(fd, buf, want, pos);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            free(buf);
            return -1;
        }
        if (n == 0) {
            free(buf);
            errno = EIO; /* file shorter than requested */
            return -1;
        }
        bn_update(&ctx, buf, (size_t)n);
        remaining -= (int)n;
        pos += n;
    }
    free(buf);
    bn_final(&ctx, out);
    return 0;
}

void *bn_map_file(const char *path, long *out_len) {
    struct stat st;
    void *addr;
    int fd = open(path, O_RDONLY | O_CLOEXEC);
    *out_len = 0;
    if (fd < 0) {
        return NULL;
    }
    if (fstat(fd, &st) != 0) {
        close(fd);
        return NULL;
    }
    if (st.st_size == 0) {
        close(fd);
        errno = 0;
        return NULL;
    }
    addr = mmap(NULL, (size_t)st.st_size, PROT_READ, MAP_SHARED, fd, 0);
    close(fd);
    if (addr == MAP_FAILED) {
        return NULL;
    }
    *out_len = (long)st.st_size;
    return addr;
}

int bn_unmap(void *addr, long len) {
    if (addr == NULL || len <= 0) {
        return 0;
    }
    return munmap(addr, (size_t)len);
}

const char *bn_version(void) {
    return "bramble_native 0.9.1";
}
