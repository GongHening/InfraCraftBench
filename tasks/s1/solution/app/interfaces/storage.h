// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#ifndef HARBORSTONE_STORAGE_H
#define HARBORSTONE_STORAGE_H
#include <stddef.h>
#include <stdint.h>
/* All returned byte buffers belong to the engine until s1_free is called.
 * Return 0 success, 1 not found, -1 invalid/engine error, -2 output too small.
 * Key/value buffers may contain NUL. Handle must outlive all concurrent calls.
 * close is exclusive: caller has stopped every request before closing. */
void *s1_open(const char *path, char *error, size_t error_cap);
void s1_close(void *handle);
int s1_get(void *handle, const unsigned char *key, size_t key_len,
           unsigned char **value, size_t *value_len);
int s1_put_pair(void *handle, const unsigned char *key, size_t key_len,
                const unsigned char *value, size_t value_len,
                const unsigned char *session_key, size_t session_key_len,
                const unsigned char *session_value, size_t session_value_len);
/* prefix scan is a length-prefixed binary stream: u32 key_len, u32 value_len,
 * key, value. Native endianness is deliberately NOT used: lengths are BE. */
int s1_scan(void *handle, const unsigned char *prefix, size_t prefix_len,
            unsigned char **output, size_t *output_len);
void s1_free(unsigned char *value, size_t value_len);
uint64_t s1_calls(void *handle, int op);
uint64_t s1_elapsed_ns(void *handle, int op);
int s1_scan_page(void *handle, const unsigned char *prefix, size_t prefix_len,
                 const unsigned char *after, size_t after_len, unsigned char **out, size_t *out_len);
int s1_delete(void *handle, const unsigned char *key, size_t key_len);
#endif
