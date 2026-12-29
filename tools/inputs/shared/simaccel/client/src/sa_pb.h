/* sa_pb.h - the protobuf subset of libsimaccel.so: wire primitives, the 13 request encoders (size + put; GetStats and Reset have an
 * empty request) and the 15 response decoders. Pure functions: no system calls, no state, no HTTP/2.
 *
 * FROZEN INTERFACE (see sa_internal.h). Definitions: sa_pb.c.
 */
#ifndef SA_PB_H
#define SA_PB_H

#include <stddef.h>
#include <stdint.h>

#include "simaccel.h"

/* ---- primitives (the tests and the fuzz drivers use them too) ---- */
size_t   sa_pb_varint_len(uint64_t v);
uint8_t *sa_pb_put_varint(uint8_t *p, uint64_t v);
typedef struct sa_pb_rd { const uint8_t *p, *end; } sa_pb_rd;
typedef struct sa_pb_field { uint32_t num, wt; uint64_t u; const uint8_t *ptr; size_t len; } sa_pb_field;
int sa_pb_next(sa_pb_rd *r, sa_pb_field *f);             /* 1: a field was read; 0: end; -1: malformed (wire types 3 and 4 included) */

/* ---- requests: size returns the exact number of bytes (64 bits wide), put writes that many and returns p + size ---- *
 * The arguments have been checked by the API layer: an array that has items is not NULL; strings are not NULL, end in a NUL and
 * are valid UTF-8. Arrays are read memcpy-style (no alignment is assumed).                                                      */
uint64_t sa_pb_size_get_device_info(uint32_t major, uint32_t minor);
uint8_t *sa_pb_put_get_device_info(uint8_t *p, uint32_t major, uint32_t minor);
uint64_t sa_pb_size_load_model(const char *model_id, const char *version, const char *path);   /* path NULL or "": not sent */
uint8_t *sa_pb_put_load_model(uint8_t *p, const char *model_id, const char *version, const char *path);
uint64_t sa_pb_size_unload_model(uint32_t model);
uint8_t *sa_pb_put_unload_model(uint8_t *p, uint32_t model);
uint64_t sa_pb_size_load_lora(uint32_t model, const char *lora_id, const char *version, const char *path);
uint8_t *sa_pb_put_load_lora(uint8_t *p, uint32_t model, const char *lora_id, const char *version, const char *path);
uint64_t sa_pb_size_unload_lora(uint32_t lora);
uint8_t *sa_pb_put_unload_lora(uint8_t *p, uint32_t lora);
uint64_t sa_pb_size_alloc_blocks(uint32_t n);
uint8_t *sa_pb_put_alloc_blocks(uint8_t *p, uint32_t n);
uint64_t sa_pb_size_free_blocks(const uint32_t *blocks, uint32_t n, uint64_t expect_epoch);
uint8_t *sa_pb_put_free_blocks(uint8_t *p, const uint32_t *blocks, uint32_t n, uint64_t expect_epoch);
uint64_t sa_pb_size_export_kv(uint64_t seq, const uint32_t *blocks, uint32_t n);
uint8_t *sa_pb_put_export_kv(uint8_t *p, uint64_t seq, const uint32_t *blocks, uint32_t n);
uint64_t sa_pb_size_import_kv(uint64_t seq, const char *handle, const uint32_t *blocks, uint32_t n, int32_t release);
uint8_t *sa_pb_put_import_kv(uint8_t *p, uint64_t seq, const char *handle, const uint32_t *blocks, uint32_t n, int32_t release);
uint64_t sa_pb_size_release_export(const uint64_t *ids, uint32_t n_ids, const char *const *handles, uint32_t n_handles);
uint8_t *sa_pb_put_release_export(uint8_t *p, const uint64_t *ids, uint32_t n_ids, const char *const *handles, uint32_t n_handles);
uint64_t sa_pb_size_open_seq(const sa_seq_spec *specs, uint32_t n);
uint8_t *sa_pb_put_open_seq(uint8_t *p, const sa_seq_spec *specs, uint32_t n);
uint64_t sa_pb_size_close_seq(const sa_seq_t *seqs, uint32_t n);
uint8_t *sa_pb_put_close_seq(uint8_t *p, const sa_seq_t *seqs, uint32_t n);
uint64_t sa_pb_step_lower_bound(const sa_step_in *in);  /* O(1), reads no array */
uint64_t sa_pb_size_step(const sa_step_in *in);
uint8_t *sa_pb_put_step(uint8_t *p, const sa_step_in *in);
/* The requests of GetStats and Reset are the empty message: length 0 */

/* ---- responses: validate first, then commit ---- */
typedef struct sa_pb_status { int32_t code, reason, index; const char *msg; size_t msg_len; } sa_pb_status;
enum { SA_PB_OK = 0, SA_PB_BUFFER = 1, SA_PB_BAD = -1, SA_PB_NO_STATUS = -2, SA_PB_COUNT = -3, SA_PB_TOO_LONG = -4 };
/* SA_PB_OK: st is filled; the outputs are written only if st->code == 0 (exceptions: blocks_free of alloc on OUT_OF_MEMORY and
 * slots_free of load_lora on NO_FREE_SLOT are written too). A negative value: nothing was written. SA_PB_BUFFER: only
 * device_info; the outputs have been written by the overflow rule of the header. Every output pointer may be NULL (nothing is
 * written). st->msg points into m. level: 1 = the part of interface 0.1, 2 = up to 0.2, 3 = everything.                      */
int sa_pb_dec_get_device_info(const uint8_t *m, size_t n, sa_pb_status *st, sa_device_info *out, int level,
                              uint32_t *iface_major, uint32_t *iface_minor);
int sa_pb_dec_load_model(const uint8_t *m, size_t n, sa_pb_status *st, sa_model_info *info, int32_t *already_loaded,
                         uint32_t *kv_blocks_total);
int sa_pb_dec_unload_model(const uint8_t *m, size_t n, sa_pb_status *st, uint32_t *kv_blocks_total);
int sa_pb_dec_load_lora(const uint8_t *m, size_t n, sa_pb_status *st, sa_lora_info *info, int32_t *already_loaded,
                        uint32_t *slots_free);
int sa_pb_dec_unload_lora(const uint8_t *m, size_t n, sa_pb_status *st, uint32_t *slots_free);
int sa_pb_dec_alloc_blocks(const uint8_t *m, size_t n, sa_pb_status *st, uint32_t expect_n, uint32_t *blocks,
                           uint32_t *blocks_free, uint64_t *epoch);
int sa_pb_dec_free_blocks(const uint8_t *m, size_t n, sa_pb_status *st, uint32_t *blocks_free);
int sa_pb_dec_export_kv(const uint8_t *m, size_t n, sa_pb_status *st, sa_export_result *out);   /* does not write struct_size */
int sa_pb_dec_import_kv(const uint8_t *m, size_t n, sa_pb_status *st, sa_import_result *out);
int sa_pb_dec_release_export(const uint8_t *m, size_t n, sa_pb_status *st, uint32_t *released, uint32_t *unknown,
                             uint32_t *not_reached, uint32_t *exports_open);
int sa_pb_dec_open_seq(const uint8_t *m, size_t n, sa_pb_status *st, uint32_t expect_n, sa_seq_t *seqs, uint64_t *epoch);
int sa_pb_dec_close_seq(const uint8_t *m, size_t n, sa_pb_status *st, uint32_t *closed, uint32_t *unknown);
int sa_pb_dec_step(const uint8_t *m, size_t n, sa_pb_status *st, uint32_t expect_n, sa_step_out *out);
int sa_pb_dec_get_stats(const uint8_t *m, size_t n, sa_pb_status *st, sa_device_stats *out, int level);
int sa_pb_dec_reset(const uint8_t *m, size_t n, sa_pb_status *st, sa_reset_result *out);   /* n_loaded = the number of items of `loaded` */

#endif /* SA_PB_H */
