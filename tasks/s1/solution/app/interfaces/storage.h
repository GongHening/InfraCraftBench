// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
#ifndef HARBORSTONE_STORAGE_H
#define HARBORSTONE_STORAGE_H
#include <stddef.h>
/* Keys and values are binary and can contain NUL. The engine allocates the
 * buffers it returns, and the caller gives each of them back with s1_free. An
 * empty buffer is a null pointer.
 * Calls can run concurrently. s1_close is exclusive: the caller has made sure
 * that no other call is running and that none will follow. */
void *s1_open(const char *path, char *error, size_t error_cap);
void s1_close(void *handle);
void s1_free(unsigned char *value, size_t value_len);

/* 0 found, 1 not found (nothing is returned), -1 storage error. */
int s1_get(void *handle, const unsigned char *key, size_t key_len,
           unsigned char **value, size_t *value_len);

/* A batch collects puts and deletes. s1_write applies it atomically, returns
 * after the log is flushed, and frees the batch in any case. 0 or -1. */
void *s1_batch(void);
void s1_batch_put(void *batch, const unsigned char *key, size_t key_len,
                  const unsigned char *value, size_t value_len);
void s1_batch_delete(void *batch, const unsigned char *key, size_t key_len);
int s1_write(void *handle, void *batch);

/* The next rows with this prefix behind the key `after`, in key order, as a
 * stream of u32 key_len, u32 value_len, key, value with big-endian lengths. A
 * page has at most `limit` rows, or fewer if they are large. It is empty at the
 * end. 0 or -1. */
int s1_scan_page(void *handle, const unsigned char *prefix, size_t prefix_len,
                 const unsigned char *after, size_t after_len, size_t limit,
                 unsigned char **page, size_t *page_len);
#endif
