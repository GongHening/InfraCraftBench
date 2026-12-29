// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
/*
 * hng: hashed n-gram embedder of the Quarry task, C ABI (immutable).
 *
 * Normative description: task/interfaces/embedding.md. Reference implementation:
 * hng/python/hng.py. Golden vectors: hng/vectors/golden-v{1,2}.tsv. All arithmetic is on
 * unsigned 64-bit integers with wrap-around, so results are identical on every platform.
 *
 * Thread safety: every function is reentrant; there is no global mutable state.
 */
#ifndef HNG_H
#define HNG_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define HNG_DIM 128
#define HNG_MAX_INPUT 16384

#define HNG_OK 0
#define HNG_E_MODEL 1      /* unknown model id */
#define HNG_E_TOO_LONG 2   /* input longer than HNG_MAX_INPUT bytes */
#define HNG_E_ARG 3        /* NULL pointer where data is required */

#define HNG_MODEL_V1 1     /* "hng-128-v1" */
#define HNG_MODEL_V2 2     /* "hng-128-v2" */

/* The model id of a model name ("hng-128-v1" -> 1, "hng-128-v2" -> 2), 0 if unknown. */
int hng_model_id(const char *name);

/* The name of a model id, NULL if unknown. */
const char *hng_model_name(int model);

/*
 * Embeds len bytes of text (the exact UTF-8 bytes; no Unicode processing is done) with the model
 * and writes 128 int16 values in [-32767, 32767] to out. Returns HNG_OK or an HNG_E_* code;
 * out is unchanged on error. An input that normalizes to nothing yields the zero vector.
 */
int hng_embed(int model, const unsigned char *text, size_t len, int16_t out[HNG_DIM]);

/* The exact similarity score: sum of a[d] * b[d] over the 128 dimensions, as int64. */
int64_t hng_dot(const int16_t *a, const int16_t *b);

/* Writes the score of the query against each of count vectors (count * 128 int16) to out_score. */
void hng_scores(const int16_t *query, const int16_t *matrix, size_t count, int64_t *out_score);

/*
 * Exact top-k by score over count vectors stored contiguously in matrix (count * 128 int16).
 * Writes at most min(k, count) entries to out_index/out_score in descending score order; equal
 * scores keep the lower index first. Returns the number of entries written (0 on bad arguments).
 */
size_t hng_topk(const int16_t *query, const int16_t *matrix, size_t count, size_t k,
                uint32_t *out_index, int64_t *out_score);

/* Wire encoding of a vector: 256 bytes, each value as little-endian two's complement int16. */
void hng_encode_le(const int16_t *v, unsigned char out[2 * HNG_DIM]);

/* Decodes the wire encoding (inverse of hng_encode_le). */
void hng_decode_le(const unsigned char in[2 * HNG_DIM], int16_t *v);

/* Library version string, for example "hng 1.0.0". */
const char *hng_version(void);

#ifdef __cplusplus
}
#endif

#endif /* HNG_H */
