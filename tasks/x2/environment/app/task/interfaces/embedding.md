<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# hng embedding library, models hng-128-v1 and hng-128-v2

SimAccel has no embedding model. Quarry embeds text with **hng**, a provided, immutable,
deterministic hashed n-gram embedder: `hng/c` (C11 library `libhng.so`/`libhng.a`, header
`hng.h`) and `hng/python/hng.py` (pure Python reference, plus a ctypes binding of the C
library). Both are bit-identical; `hng/vectors/golden-v1.tsv` and `golden-v2.tsv` are the golden
vectors (`make -C hng/c check`). The files are listed in `task/immutable.json` and MUST NOT be
modified. You may call the library from any language through its C ABI; a reimplementation is
allowed only if it is bit-identical.

hng embeddings are not semantic in a linguistic sense. They make similar byte sequences similar,
which is all the synthetic workload needs, and make every score exactly reproducible.

## 1. Interface

```
int     hng_model_id(const char *name);           // "hng-128-v1" -> 1, "hng-128-v2" -> 2, else 0
int     hng_embed(int model, const unsigned char *text, size_t len, int16_t out[128]);  // 0 = OK
int64_t hng_dot(const int16_t *a, const int16_t *b);
void    hng_scores(const int16_t *query, const int16_t *matrix, size_t count, int64_t *out_score);
size_t  hng_topk(const int16_t *query, const int16_t *matrix, size_t count, size_t k,
                 uint32_t *out_index, int64_t *out_score);   // ties: lower index first
void    hng_encode_le(const int16_t *v, unsigned char out[256]);
void    hng_decode_le(const unsigned char in[256], int16_t *v);
```
Errors: 1 unknown model, 2 input longer than 16384 bytes, 3 NULL argument. The functions are
reentrant. Input is the exact UTF-8 byte string (a chunk's bytes, or the query string's UTF-8
encoding after JSON decoding). Python: `hng.embed(model, data: bytes) -> list[int]`,
`hng.dot(a, b)`, `hng.vector_b64(v)`, `hng.load_library(path)`.

## 2. Normalization (bytes in, bytes out)

Bytes `A`..`Z` become `a`..`z`. Every maximal run of the ASCII white-space bytes 0x09 to 0x0D and
0x20 becomes a single 0x20; leading and trailing white space is removed. Every other byte,
including all bytes >= 0x80, is copied unchanged: NFC and NFD forms of a word give different
embeddings, and invalid UTF-8 is hashed as given. If the result is empty the embedding is the
zero vector.

## 3. Features

Let `u` be the normalized bytes and `p = " " + u + " "`.

| Feature | hng-128-v1 weight | hng-128-v2 weight | Hashed bytes | Tag |
| --- | --- | --- | --- | --- |
| byte n-grams of p, every start position | n = 3, 4, 5: weight 1 each | n = 2, 3, 4: weight 1 each | the n bytes | `0x9E3779B97F4A7C15 * n` |
| words (u split at 0x20) | 2 | 3 | the word | `0xBF58476D1CE4E5B9` |
| pairs of consecutive words | 1 | 2 | `word1 + " " + word2` | `0x94D049BB133111EB` |

Seeds: v1 `0x5851F42D4C957F2D`, v2 `0x2545F4914F6CDD1D`. For each feature, `h` is FNV-1a 64
(offset `0xCBF29CE484222325`, prime `0x100000001B3`) of the hashed bytes, `z =
splitmix64(h XOR tag XOR seed)` with the standard splitmix64 finalizer (add
`0x9E3779B97F4A7C15`, then xor-shift-multiply by `0xBF58476D1CE4E5B9` and `0x94D049BB133111EB`
with shifts 30, 27, 31). For j = 0..3, the 16-bit field `s = (z >> 16j) & 0xFFFF` selects
dimension `s & 127` and the sign of the weight from bit 7 of `s` (1 = negative). All arithmetic is
modulo 2^64; the accumulator `v` is a vector of 128 signed 64-bit integers.

## 4. Quantization

```
n2 = sum(v[d]^2)                       # < 2^46 for inputs <= 16384 bytes
if n2 == 0: q = 0
r = isqrt(n2 << 16)                     # exact floor square root
q[d] = sign(v[d]) * min(32767, floor((|v[d]| * 32767 * 512 + r) / (2 * r)))
```
The result is an int16 vector of Euclidean length close to 32767.

## 5. Score

`score(q, c) = sum over d of q[d] * c[d]`, an exact int64 (|score| < 2^38). The score of a
chunk for a query is computed from the query's and the chunk's embeddings under **the same
model**. A score computed from embeddings of two different models is meaningless; the platform
must never produce one (`index.md` section 6).

## 6. Wire encoding

`vector_b64` is the standard base64 alphabet with padding of the 256 bytes obtained by writing
the 128 values as little-endian two's-complement int16 (`hng_encode_le`).

## 7. Ranking key and exact neighbors

Retrieval ranks candidates by (score descending, collection ascending, chunk_id ascending), the
last two compared as byte strings. The exact top-k of a query is the first k candidates of that
order over the chunks that satisfy the request's filter and visibility (`index.md`). The
evaluator computes exact neighbors with this library and this key.

## 8. Building

`make -C hng/c` (C11 compiler, `ar`) builds `build/libhng.so`, `build/libhng.a` and
`build/hng_golden`; `make -C hng/c check` verifies the golden vectors; `python3
tests/test_hng_golden.py` checks the Python reference. The ABI has no global state, so it can be
linked into any number of processes and threads. The model names are the values of
`embedding_model` in every API response and in the `embedding.model` configuration key.
