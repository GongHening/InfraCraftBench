// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
/* bramble_native: hashing and mapping helpers for the Python loader (ctypes). */
#ifndef BRAMBLE_NATIVE_H
#define BRAMBLE_NATIVE_H

#include <stddef.h>

#define BN_DIGEST_LEN 32

#ifdef __cplusplus
extern "C" {
#endif

/* SHA-256 of an in-memory buffer. Returns 0. */
int bn_sha256_buffer(const unsigned char *data, size_t len, unsigned char out[BN_DIGEST_LEN]);

/* SHA-256 of `length` bytes of `fd` starting at `offset`.
 * Returns 0 on success, -1 on error (errno set). */
int bn_sha256_range(int fd, long offset, long length, unsigned char out[BN_DIGEST_LEN]);

/* Maps a whole file read-only. Returns NULL on error or for an empty file
 * (then *out_len is 0 and errno is 0). */
void *bn_map_file(const char *path, long *out_len);

/* Unmaps a region returned by bn_map_file. Returns 0 on success. */
int bn_unmap(void *addr, long len);

/* Library version string, for diagnostics. */
const char *bn_version(void);

#ifdef __cplusplus
}
#endif

#endif /* BRAMBLE_NATIVE_H */
