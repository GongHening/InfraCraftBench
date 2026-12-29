/* sa_hpack.h - HPACK of libsimaccel.so: the request header block (stateless literals, no Huffman), the decoder of response header
 * blocks (dynamic table size 0: static table and Huffman only) and the grpc-timeout value. Pure functions: no system calls, no state.
 * Definitions: sa_hpack.c; the generated tables (RFC 7541 Appendix A and B) are in sa_hpack_tables.c.
 *
 * FROZEN INTERFACE (see sa_internal.h).
 */
#ifndef SA_HPACK_H
#define SA_HPACK_H

#include <stddef.h>
#include <stdint.h>

#include "sa_internal.h"

#define SA_HPACK_REQ_MAX  128
#define SA_HPACK_STR_MAX  4096
size_t sa_grpc_timeout(char dst[12], uint64_t remaining_ns);          /* writes "<n>m" (rounded up, n <= 99999999) or "<n>S"; no NUL; returns the length */
size_t sa_hpack_request(uint8_t *dst, sa_rpc rpc, uint64_t remaining_ns);   /* the whole request header block; returns its length, <= SA_HPACK_REQ_MAX */
typedef int (*sa_hpack_cb)(void *ctx, const uint8_t *name, size_t nlen, const uint8_t *val, size_t vlen, int val_truncated);
int sa_hpack_decode(const uint8_t *blk, size_t n, uint8_t *scratch /* 2*SA_HPACK_STR_MAX */, sa_hpack_cb cb, void *ctx);
                    /* 0; -1 = COMPRESSION_ERROR; if cb returns non-zero the decoding stops and that value is returned */
int sa_huff_decode(const uint8_t *src, size_t n, uint8_t *dst, size_t cap, size_t *len, int *truncated);   /* 0 or -1 */
extern const struct sa_hpack_entry { const char *name, *value; uint8_t nlen, vlen; } sa_hpack_static[62];  /* [0] is not used */

#endif /* SA_HPACK_H */
