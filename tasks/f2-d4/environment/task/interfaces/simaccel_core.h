// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
/* simaccel_core.h - SimAccel device core library, C API.
 *
 * STATUS: FROZEN (API and semantics), together with SimAccel interface 0.3, on 2026-10-22.
 *
 * The device core is the one implementation of what a SimAccel device *is*: its block pool, the
 * per-sequence KV hash chain, the next-token function, the T_step hook, and the accounting. The
 * SimAccel daemon (gRPC server, timing, fault injection) and the oracle (`simaccel oracle`) both
 * link this library, so they cannot disagree about outputs, errors or accounting. The core never
 * reads a clock, never sleeps, never does I/O and is deterministic: the same salt, vocabulary and
 * call sequence give the same results on every machine.
 *
 * API 0.2 (SimAccel interface 0.2) adds adapters (LoRA): a table of adapter slots, a two-phase load, the unload,
 * the lora handle of a sequence, the lora_count of a Step, the reasons NO_FREE_SLOT, LORA_IN_USE, UNKNOWN_LORA, BAD_LORA
 * and BAD_WEIGHTS, and the accessor of the entries of the Step in flight. A device without adapter slots
 * (max_loras 0) behaves exactly as in API 0.1; no definition of section 3 and no vector of API 0.1 changes.
 *
 * API 0.3 (SimAccel interface 0.3) adds the export and import of KV (section 7.1): a table of open exports, the
 * two-phase import into blocks of the device, the committed view of the blocks of an export, limits on their number and on
 * their blocks, gauges and per-tag counters, the code LINK_ERROR and the reasons UNKNOWN_EXPORT, BAD_EXPORT, KV_MISMATCH,
 * EXPORT_LIMIT, LINK_DOWN, DUPLICATE_BLOCK and SAME_DEVICE.
 * A device without exports (max_exports 0) behaves exactly as in API 0.2; no definition of section 3, no self-test and no
 * vector of API 0.1 or 0.2 changes (sac_core_fingerprint() is the same).
 *
 * ---------------------------------------------------------------------------------------------
 * Status and freeze
 *
 *   This header was frozen on 2026-10-22, together with SimAccel interface 0.3. From then on
 *   every change follows the change policy below. The implementation reproduces the committed
 *   test vectors bit for bit, including sac_pow_grid_hash() and sac_core_fingerprint().
 *
 * What the freeze covers
 *
 *   * Every declaration in this header: names, signatures, struct layouts, enum numbers.
 *   * The meaning of every function as written here, including the normative definitions of
 *     section 3 (keys, hash chain, history aggregate, next-token function, numeric rules, self-test),
 *     the validation order of every call, the block allocation order, and the accounting rules.
 *   * sac_pow.c, which is the definition of sac_pow_neg.
 *   * The numbers of SAC_* status codes and reasons: they are the numbers of simaccel.v0.Code and
 *     simaccel.v0.Reason in simaccel.proto and of SA_* in simaccel.h.
 *
 * What it does not cover: the constants of the builtin model table (device parameters, tuned per
 * variant), the internal data structures, the digest counters of sac_step_out (3.3), performance.
 *
 * Change policy (from the freeze on)
 *
 *   PATCH  No change to this header. Bug fixes, speedups and memory fixes that change no result of
 *          any function for any valid input.
 *   MINOR  (SAC_API_MINOR) Additions only: new functions, new enum members, new fields appended to
 *          the end of an input struct (one that the caller fills and passes in; it starts with
 *          struct_size, and a library reads a field only if the caller's struct_size covers it).
 *          Existing behavior is unchanged. An output struct (one that the library fills) is written
 *          whole, at the size of its v0.1 layout, and is not extended in place: a MINOR version that
 *          needs more output adds a function (see "Struct sizes" at sac_dev_get_info).
 *   MAJOR  (v1) Anything that can change an observable result: any definition in section 3, the
 *          validation order, accounting rules, allocation order, the meaning of a field. It needs
 *          a new SAC_SEMANTICS id, regenerated test vectors, a new simaccel proto package, and a
 *          decision of the benchmark owner, because it invalidates every stored oracle output.
 *
 * The test vectors that are committed with the first implementation (they are among the cases of
 * vectors/device-v0.jsonl) are part of v0: an implementation that does not reproduce them bit for
 * bit is not v0.
 *
 * ---------------------------------------------------------------------------------------------
 * Thread safety
 *
 *   * A sac_device is NOT thread safe. The caller serializes all calls that take the same device
 *     (the daemon holds one mutex around every call). Different devices are independent. Every
 *     call is short and never blocks: the wait for T_step (or for a model load) happens in the
 *     daemon, between sac_dev_step_begin and sac_dev_step_end (or sac_dev_load_begin and
 *     sac_dev_load_end), while the device is "in flight" but no core call is running, so the
 *     daemon can still serve statistics and Reset.
 *   * A sac_vocab is logically immutable after sac_vocab_create and may be shared by any number of
 *     devices and threads; it must outlive every device created with it. Its Zipf tables (3.7) are
 *     built once, on first use or by sac_vocab_prewarm, under a guard inside the library; the
 *     result does not depend on when they were built.
 *   * The functions of section 1 are pure and thread safe.
 *
 * Typical use
 *
 *   daemon:  sac_vocab_create; sac_vocab_prewarm; sac_dev_create; sac_dev_load_model (or begin,
 *            sleep, end); then per RPC sac_dev_alloc_blocks / open_seqs / step_begin ... sleep
 *            until T_step ... step_end.
 *   oracle:  sac_vocab_create; sac_dev_create (dev or secret salt); sac_dev_load_model; open one
 *            sequence; sac_dev_step() for the prompt and then one token at a time.
 *
 * Build: C11, -ffp-contract=off -fno-fast-math, binary64 arithmetic in SSE2 or NEON registers (no
 * x87 extended precision). With a compiler that fuses a*b+c into an FMA the results differ in the
 * last bits and the library is not v0.
 */
#ifndef SIMACCEL_CORE_H
#define SIMACCEL_CORE_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#if defined(__GNUC__) || defined(__clang__)
#define SAC_API __attribute__((visibility("default")))
#else
#define SAC_API
#endif

/* A caller built with the header of an older MINOR version works unchanged against a newer library, with ONE exception that a
 * caller must know: sac_dev_config_init writes all sizeof(sac_dev_config) bytes of the struct of THIS header (the struct grew in
 * API 0.2 and 0.3), so a caller that is built with an older header and calls it must be recompiled with this one; it cannot be
 * told by the library, and there is no flag to select the old size (see sac_dev_config_init). */
#define SAC_API_MAJOR 0
#define SAC_API_MINOR 3
#define SAC_SEMANTICS "simaccel-core/v0"

/* Compile-time check usable from C and C++ (a negative array size is an error). */
#define SAC_STATIC_ASSERT(name, cond) typedef char sac_static_assert_##name[(cond) ? 1 : -1]

/* ============================================================================================
 * 1. Library identity and pure helpers
 * ========================================================================================== */

/* SAC_API_MAJOR << 16 | SAC_API_MINOR of the linked library. */
SAC_API uint32_t sac_api_version(void);

/* SAC_SEMANTICS of the linked library. Static string. */
SAC_API const char *sac_semantics(void);

/* 64-bit fingerprint of the self-test run defined in 3.10 (self-test vocabulary, public salt,
 * fixed call list): chain, aggregate, next-token function, numeric kernels, block pool order,
 * latency and accounting. Equal fingerprints mean equal semantics. The value for v0 is published
 * with the test vectors. */
SAC_API uint64_t sac_core_fingerprint(void);

/* Runs the built-in known-answer tests. Returns SAC_OK, or SAC_ERR_INTERNAL and a one-line
 * description of the first failure in report (NUL terminated, truncated to report_cap). */
SAC_API int32_t sac_selftest(char *report, size_t report_cap);

/* The public salt of the agent environment and of self-test runs. 16 bytes:
 * the fixed SimAccel v0 test vector in hexadecimal is
 * a8f07fe2dac700783eb2323a1701f6b8. */
SAC_API void sac_dev_salt(uint8_t out[16]);

/* x^(-s) as defined by sac_pow.c (3.8), for integer x in [1, 65536] and s in [0.6, 120];
 * other arguments return 0.0. Exported for tests and for generating the vectors. */
SAC_API double sac_pow_neg(uint32_t x, double s);

/* Test vector of the numeric kernel: the hash over the whole grid k = 1 .. 200, x = 1 .. 65536 of
 * the bits of sac_pow_neg(x, 120.0 / k), defined in sac_pow.c. Takes about one second.
 * The value of the release candidate is dd3c5903f6de556c. */
SAC_API uint64_t sac_pow_grid_hash(void);

/* Version id of a model or LoRA release, as used in the hash chain: SipHash-1-3 (64-bit output)
 * with the fixed public key "simaccel/vid/v0\0" (16 bytes, as two little-endian words) over the
 * bytes kind || 0x00 || name || 0x00 || version (no terminating NUL). kind is "model" or "lora";
 * for the model "sim-7b-v1" the call is sac_version_id("model", "sim-7b", "v1"). The id of "no
 * LoRA" is 0, not sac_version_id of anything. Names and versions obey the grammar of 5 (no NUL,
 * so the encoding is unambiguous). */
SAC_API uint64_t sac_version_id(const char *kind, const char *name, const char *version);

/* ============================================================================================
 * 2. Status codes, reasons, errors
 * ========================================================================================== */

/* Same numbers as simaccel.v0.Code. All functions return one of these (as int32_t). */
enum {
    SAC_OK = 0,
    SAC_ERR_INVALID_ARGUMENT = 1,
    SAC_ERR_NOT_FOUND = 2,
    SAC_ERR_FAILED_PRECONDITION = 3,
    SAC_ERR_OUT_OF_MEMORY = 4,
    SAC_ERR_LIMIT_EXCEEDED = 5,
    SAC_ERR_BUSY = 6,
    SAC_ERR_DEVICE_ERROR = 7,
    SAC_ERR_ABORTED = 8,
    SAC_ERR_UNSUPPORTED = 9,
    SAC_ERR_VERSION_MISMATCH = 10,
    SAC_ERR_STALE_EPOCH = 11,
    SAC_ERR_INTERNAL = 12,
    SAC_ERR_LINK_ERROR = 13 /* API 0.3: the fabric could not complete a transfer; produced by the daemon only */
};

/* Same numbers as simaccel.v0.Reason (the meaning of each is documented there). SAC_REASON_QUEUE_FULL (except for an
 * import: 7.1), SAC_REASON_VERSION, SAC_REASON_MODEL_FILES, SAC_REASON_INJECTED_FAULT and SAC_REASON_RESET are
 * produced by the daemon only (so are SAC_REASON_BAD_WEIGHTS, SAC_REASON_LINK_DOWN and SAC_REASON_SAME_DEVICE); they are
 * listed so that the numbers are the same everywhere. */
enum {
    SAC_REASON_UNSPECIFIED = 0,
    SAC_REASON_COLUMN_LENGTH = 1,
    SAC_REASON_BAD_FLAGS = 2,
    SAC_REASON_BAD_COUNT = 3,
    SAC_REASON_BAD_TOKEN = 4,
    SAC_REASON_BAD_POSITION = 5,
    SAC_REASON_TABLE_TOO_SHORT = 6,
    SAC_REASON_KEEP_TOO_LARGE = 7,
    SAC_REASON_BLOCK_OUT_OF_RANGE = 8,
    SAC_REASON_BLOCK_NOT_ALLOCATED = 9,
    SAC_REASON_DUPLICATE_SEQ = 10,
    SAC_REASON_BAD_SAMPLING = 11,
    SAC_REASON_BAD_TAG = 12,
    SAC_REASON_MIXED_MODELS = 13,
    SAC_REASON_BAD_MODEL = 14,
    SAC_REASON_BATCH_TOO_LARGE = 20,
    SAC_REASON_STEP_TOKENS = 21,
    SAC_REASON_TOO_MANY_SEQS = 22,
    SAC_REASON_TOO_MANY_TAGS = 23,
    SAC_REASON_TOO_MANY_MODELS = 24,
    SAC_REASON_TABLE_TOO_LONG = 25,
    SAC_REASON_LIST_TOO_LONG = 26,
    SAC_REASON_QUEUE_FULL = 27,
    SAC_REASON_UNKNOWN_SEQ = 30,
    SAC_REASON_UNKNOWN_MODEL = 31,
    SAC_REASON_MODEL_FILES = 32,
    SAC_REASON_KV_IN_USE = 33,
    SAC_REASON_MODEL_IN_USE = 34,
    SAC_REASON_NO_MODEL = 35,
    SAC_REASON_NO_FREE_BLOCKS = 36,
    SAC_REASON_HBM_FULL = 37,
    SAC_REASON_STEP_IN_FLIGHT = 38,
    SAC_REASON_FAULTED = 39,
    SAC_REASON_INJECTED_FAULT = 40,
    SAC_REASON_RESET = 41,
    SAC_REASON_FEATURE = 42,
    SAC_REASON_VERSION = 43,
    SAC_REASON_EPOCH = 44,
    SAC_REASON_LOAD_IN_FLIGHT = 45,
    SAC_REASON_NO_FREE_SLOT = 46,
    SAC_REASON_LORA_IN_USE = 47,
    SAC_REASON_UNKNOWN_LORA = 48,
    SAC_REASON_BAD_LORA = 49,
    SAC_REASON_BAD_WEIGHTS = 50,
    SAC_REASON_UNKNOWN_EXPORT = 51, /* API 0.3 */
    SAC_REASON_BAD_EXPORT = 52,
    SAC_REASON_KV_MISMATCH = 53,
    SAC_REASON_EXPORT_LIMIT = 54,
    SAC_REASON_LINK_DOWN = 55,
    SAC_REASON_DUPLICATE_BLOCK = 56,
    SAC_REASON_SAME_DEVICE = 57 /* the daemon's: an import of an export of the importing device itself; the core never returns it */
};

/* Detail of a failed call. Every function that can fail takes a nullable `sac_err *err`; on
 * success it is left untouched, on failure all fields are written. The salt never appears in a
 * message. */
typedef struct sac_err {
    int32_t code;     /* SAC_ERR_*, same as the return value */
    int32_t reason;   /* SAC_REASON_* */
    int32_t index;    /* zero-based offending item, or -1; what the index names for each reason is
                         tabulated at Status.index in simaccel.proto */
    char message[96]; /* English, NUL terminated, for logs; not part of the contract */
} sac_err;

/* ============================================================================================
 * 3. Normative definitions
 *
 * Words are unsigned 64-bit little-endian. "||" is concatenation of words. "x ^ y" is xor.
 * All arithmetic on tokens, positions, counts and ids is unsigned and exact: sums and products
 * (sums of n_in, pos + n_in, (keep + n_append) * block_tokens, ...) are evaluated in at least 64
 * bits, so that no wrap-around can hide an error. Positions are < 2^32.
 * ========================================================================================== */

/* 3.1 Keys
 *
 *   salt S is 16 bytes. K = (k0, k1) = (LE64(S[0..8)), LE64(S[8..16))).
 *   sip13_128(w...) : SipHash-1-3 keyed with K, 128-bit output (the 128-bit variant of the
 *                     SipHash paper: v1 ^= 0xee at init, v2 ^= 0xee and v1 ^= 0xdd before the two
 *                     finalizations), over the 8n bytes of the n words w..., little endian.
 *                     The result is (lo, hi), two words.
 *   sip13_64(w...)  : SipHash-1-3 keyed with K, 64-bit output, same input encoding.
 *   fmix64(x)       : the MurmurHash3 64-bit finalizer
 *                     x ^= x >> 33; x *= 0xff51afd7ed558ccd; x ^= x >> 33;
 *                     x *= 0xc4ceb9fe1a85ec53; x ^= x >> 33.
 *   wymix(a, b)     : lo64(a * b) ^ hi64(a * b), the 64x64 -> 128 bit product folded.
 *   kdf(label)      : sip13_128(label), label a word. Derived keys:
 *                       kdf(1) = (lo, hi): k2 = lo, k3 = hi | (1 << 63)      keys of H'
 *                     labels >= 2 are reserved.
 *   Constants       : PHI = 0x9E3779B97F4A7C15, C_EOS = 0x6a09e667f3bcc908, DOM_U = 0x55.
 *
 * 3.2 Slot content and the hash chain
 *
 *   A slot holds (c, us): a 128-bit chain value c = (lo, hi), and a UTF-8 state us (3.4).
 *   g(c) = c.lo is the 64-bit slot label. Position p of a sequence is written with token t:
 *
 *     c(p) = sip13_128( c(p-1).lo, c(p-1).hi, t | (p << 32), mv, lv, A(p-1) )
 *     us(p) = utf8_step(us(p-1), bytes of t)
 *
 *   where mv is the model version id and lv the LoRA version id (0 without LoRA) of the sequence,
 *   and A(p-1) is the history aggregate of 3.3 read through the sequence's block table *before*
 *   slot p is written. Initial values for p = 0:
 *
 *     c(-1) = sip13_128( 0, 0, 0xFFFFFFFF | (0xFFFFFFFF << 32), mv, lv, 0 ),  us(-1) = BOUNDARY,
 *     A(-1) = 0.
 *
 *   An entry that writes n tokens at positions pos .. pos + n - 1 reads c(pos-1), us(pos-1) from
 *   slot pos-1 through the block table (the initial values if pos = 0) and computes A(pos-1) by
 *   reading slots 0 .. pos-1 through the table (as the table is after this Step's table update).
 *   Then it writes the n slots in order, maintaining A incrementally: after writing position p,
 *   A(p) = A(p-1) ^ H'(g(c(p)), p), using the value just computed, not a value read back.
 *   The slot of position p lives in physical block table[p / block_tokens] at offset
 *   p % block_tokens.
 *
 * 3.3 History aggregate
 *
 *   H'(g, q) = wymix(g ^ k2, q ^ k3), with q the position zero-extended to a word.
 *   A(p) = XOR over q = 0 .. p of H'(g_read(q), q), where g_read(q) is the label of the slot
 *   currently stored for position q in the block table. The result is the same whether it is
 *   computed slot by slot or with the block digest cache (the implementation caches
 *   XOR_i H'(g(slot_i), block_tokens * b + i) per (physical block, logical block b, write
 *   version)). A block that is read before it was ever written has label 0 in every slot
 *   (contents are zero at creation and after Reset, a device fault, and every model load or
 *   unload, which re-derive the pool).
 *
 *   The digest cache is an optimization with no effect on any output of the library. Its policy
 *   (capacity, replacement) is free, and the digest_* counters of sac_step_out are NOT normative:
 *   they are excluded from the vectors and from the fingerprint. Two rules are not free: the write
 *   version is at least 64 bits wide (a wrapped version could make a stale digest look valid, and
 *   the daemon and the oracle would disagree), and every digest is dropped at Reset, at a device
 *   fault and at a model load or unload.
 *
 * 3.4 UTF-8 states
 *
 *   us is one of BOUNDARY=0, NEED1=1, NEED2=2, NEED3=3, E0=4, ED=5, F0=6, F4=7, INVALID=8, the
 *   state of a WHATWG UTF-8 decoder (bytes needed, lower and upper boundary) after consuming all
 *   bytes of the sequence so far, the prompt included. Special tokens have no bytes and leave the
 *   state unchanged. INVALID is absorbing. The transition table is in interfaces/simaccel.md
 *   ("UTF-8 states").
 *
 * 3.5 Next token
 *
 *   The token sampled at position p (the last position written by an entry) is a function of
 *   c = c(p), A = A(p), us = us(p), the sampling parameters and p:
 *
 *     kappa = sip13_64( c.lo, c.hi, A )
 *     EOS   if (fmix64(kappa ^ C_EOS) >> 50) == 0            (probability 2^-14)
 *     else  let L be the list of ordinary tokens (ids >= n_special) in increasing id order whose
 *           bytes keep the text a valid UTF-8 prefix from state us, i.e. utf8_step(us, bytes)
 *           != INVALID; if us is INVALID, L is all ordinary tokens. Let n = |L| and pi the keyed
 *           permutation of [0, n) of 3.6 with key kappa.
 *       greedy (temperature == 0):  L[pi(0)]
 *       otherwise: rank r from the rank distribution of 3.7, result L[pi(r)].
 *
 * 3.6 Keyed permutation pi of [0, n)
 *
 *   bits = smallest even number >= max(2, ceil(log2 n)); h = bits / 2; mask = 2^h - 1.
 *   For x in [0, n):  repeat { L = x >> h; R = x & mask;
 *                              for r = 0 .. 3 { f = (fmix64(kappa + r * PHI + (R << 32)) >> 40) & mask;
 *                                               t = L ^ f; L = R; R = t; }
 *                              x = (L << h) | R; } while x >= n;      (cycle walking)
 *   pi(x) is the final x. (n <= 1: pi(0) = 0.)
 *
 * 3.7 Rank distribution (temperature > 0)
 *
 *   Inputs. temperature and top_p are binary32 values (the fields of sac_seq_spec); seed is a
 *   uint64. A caller that starts from a decimal text or from a binary64 value converts once:
 *   decimal -> binary64 (correctly rounded) -> binary32 (round to nearest even), never decimal ->
 *   binary32 in one step. The int64 seed of the HTTP API is reinterpreted as uint64 (two's
 *   complement).
 *
 *   k = max(1, floor((double)temperature * 100.0 + 0.5))
 *       two binary64 operations, the multiplication first, on the binary32 value converted to
 *       binary64 (so a temperature that is a half hundredth in decimal, such as 0.015, is rounded
 *       by the binary32 value and not by its decimal text: k(0.015) = 1, k(0.145) = 14);
 *   s = 120.0 / k                               (this is alpha / T with alpha = 1.2 [initial
 *                                                value] and T = k / 100; one binary64 division);
 *   w_j = sac_pow_neg(1 + j, s) for j = 0 .. N-1 and cum_j = cum_{j-1} + w_j with cum_{-1} = 0
 *       (sums in index order, binary64), where N = n_tokens - n_special is the number of ordinary
 *       tokens. cum depends on (k, j) only, not on n or on the UTF-8 state, so the library keeps
 *       one table of N entries for each of the 200 values of k (about 50 MiB for N = 32752) and
 *       uses the prefix [0, n);
 *   R = n if top_p >= 1, else min(n, 1 + smallest j in [0, n) with cum_j >= (double)top_p * cum_{n-1});
 *   u64 = sip13_64( kappa, seed, p | (DOM_U << 32) );  u = (u64 >> 11) * 2^-53;
 *   r = smallest j in [0, R) with cum_j >= u * cum_{R-1}  (R - 1 if none).
 *
 * 3.8 Numeric rules
 *
 *   Everything that influences an output is integer arithmetic or binary64 arithmetic with only
 *   + - * / and comparisons, evaluated exactly as written, with no fused multiply-add, no
 *   extended precision and no fast-math (the library is built with -ffp-contract=off). libm
 *   transcendental functions are not used anywhere on the output path. The function
 *   sac_pow_neg(x, s) = x^(-s) for integer x in [1, 65536] and s in [0.6, 120] is defined by the
 *   C source sac_pow.c, which is normative: argument reduction by the integer part of
 *   log2 x, an odd atanh series for ln of the mantissa, a Taylor series for exp of the fraction,
 *   all constants as hexadecimal floating literals, a result below 2^-1022 (z >= 1022) exactly 0,
 *   so denormals and flush-to-zero modes cannot matter. Its relative error is below 2e-13 over
 *   the domain (measured 1.2e-13 at the largest exponents). Its bits over the whole grid are fixed
 *   by sac_pow_grid_hash(). Latency and accounting use binary64 as well (5) but are not part of
 *   the output path.
 *
 * 3.9 Block pool order
 *
 *   Blocks are 0 .. kv_blocks_total-1. The free list is a stack. Initially block 0 is on top,
 *   then 1, 2, ... sac_dev_alloc_blocks(n) pops n blocks and returns them in pop order.
 *   sac_dev_free_blocks pushes the listed blocks in list order, so the last block listed is the
 *   first one the next allocation returns. Reset and device faults rebuild the initial stack.
 *   The pool size is floor((hbm_bytes - sum of weights of loaded models) / kv_block_bytes) with
 *   kv_block_bytes = block_tokens * max kv_bytes_per_token over the loaded models (0 blocks if
 *   no model is loaded; if the product does not fit 64 bits, kv_block_bytes reports 2^64 - 1 and the pool
 *   has 0 blocks, which is the exact size). A model load or unload re-derives the pool, rebuilds the
 *   initial stack and zeroes all slots (it needs an empty pool, 7).
 *
 * 3.10 Self-test and fingerprint
 *
 *   sac_core_fingerprint() and sac_selftest() run the following, and nothing else.
 *
 *   SplitMix64 generator, state a uint64: next() { state += 0x9E3779B97F4A7C15; z = state;
 *     z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9; z = (z ^ (z >> 27)) * 0x94D049BB133111EB;
 *     return z ^ (z >> 31); }
 *
 *   Self-test vocabulary: n_tokens 672, n_special 16, eos 2. Ids 16 .. 271 are the single-byte
 *   tokens (id 16 + b has the byte b). Ids 272 .. 671 are generated with state 0x5E1F7E57C0FFEE00,
 *   chars = [C3 A9, E4 B8 AD, E6 97 A5, F0 9F 98 80, CE B1, E2 82 AC]; for each token: a = next();
 *     a % 10 in 0..4 (word): b = next(); lead = b & 1; len = 2 + ((b >> 8) % 7); the bytes are 0x20
 *       if lead, then len letters, letter j = 'a' + next() % 26;
 *     a % 10 in 5..7 (characters): b = next(); cnt = 1 + (b & 1); the bytes are cnt characters,
 *       character j = chars[next() % 6];
 *     a % 10 in 8..9 (partial character): c = chars[next() % 6]; cut = 1 + next() % (len(c) - 1);
 *       the bytes are the first cut bytes of c.
 *
 *   Self-test model: model_id "sim-7b", version "v1", weights_bytes 14495514624, kv_bytes_per_token
 *   524288, max_context 8192, load_time_ns 6750000000, latency c0 8.5e6, c1 60e3, c2 2.6, c3 60e3,
 *   c4 260.0, c5 0.5e6 (ns). Device: public salt, hbm_bytes 24 GiB, block_tokens 16, the default
 *   limits of section 6, the default latency hook. These constants are fixed here for good (they are
 *   the initial values of sim-7b) and are not the row of the builtin table of section 5: the table
 *   holds device parameters that may be tuned, and changing it does not change the fingerprint.
 *
 *   Every Step of the self-test is ended with completed = 1 and charged_ns = t_step_ns, except
 *   step M2 below.
 *
 *   Calls. For i = 0 .. 5 with (temperature, top_p, seed) = (0, 1, 0), (0.7, 0.9, 1234),
 *   (1.0, 1.0, 99), (0.015, 1.0, 7), (2.0, 0.5, 5), (0.01, 1.0, 3), temperature and top_p
 *   converted to binary32 (3.7):
 *     tag "selftest/<i>" (decimal i); m = 50 + 7 * i prompt tokens, token j being
 *     16 + next() % 656 with a fresh generator of state 0xA11CE000 + i;
 *     AllocBlocks(ceil((m + 39) / 16)); OpenSeq with the tag, the model and the sampling;
 *     Step 1: one PREFILL|NO_SAMPLE entry, pos 0, the first 16 prompt tokens, keep 0, all blocks
 *       appended; Step 2: one PREFILL entry, pos 16, the other m - 16 tokens, keep = all blocks,
 *       nothing appended; it samples the generated token 1; then 39 DECODE steps: step j + 2
 *       (j = 1 .. 39) feeds generated token j at position m + j - 1 and samples generated token
 *       j + 1; CloseSeq; FreeBlocks of the blocks in the order they were returned.
 *   Then the mixed scenario, three sequences q = 0, 1, 2 with the tags "selftest/mix/<q>", greedy
 *   (temperature 0, top_p 1, seed 0): prompt lengths 40, 7, 1, prompt token j of sequence q being
 *   16 + next() % 656 with a fresh generator of state 0xFEED0000 + q. AllocBlocks(5), whose
 *   result is split in order: 3 blocks for sequence 0, 1 for sequence 1, 1 for sequence 2; one
 *   OpenSeq with the three specs; Step M1 with the three entries PREFILL, pos 0, n_in = the prompt
 *   length, keep 0, the blocks appended, all sampling; Step M2 with the three DECODE entries, pos =
 *   the prompt length, the token that M1 returned for that sequence, keep = its number of blocks,
 *   nothing appended. M1 is ended with charged_ns = t_step_ns, M2 with charged_ns = 3 * t_step_ns
 *   (a SLOW(3) fault); then CloseSeq of the three and FreeBlocks of the five blocks in the order
 *   AllocBlocks returned them.
 *   Finally AllocBlocks(4), and 256 evaluations of sac_pow_neg at x = 1 + next() % 65536 and
 *   k = 1 + next() % 200 (s = 120.0 / k, one division), the pair drawn in this order, with a
 *   generator of state 0xB0B0B0B0.
 *
 *   The fingerprint is SipHash-1-3 (64-bit output) with the fixed public key "simaccel/fpr/v0\0"
 *   (16 bytes, two little-endian words) over the little-endian words, in this order:
 *     for i = 0 .. 5, for each of the 41 steps of run i: the returned token (0 for NO_SAMPLE) and
 *       t_step_ns;
 *     for M1 and M2: the three returned tokens, t_step_ns, the three entries' charged shares;
 *     the four block ids of the last AllocBlocks;
 *     for the tags selftest/0 .. selftest/5, selftest/mix/0 .. selftest/mix/2 in this order:
 *       prefill_tokens, decode_tokens, tokens_produced, device_ns, steps;
 *     the bits of the 256 pow results.
 */

/* ============================================================================================
 * 4. Vocabulary
 * ========================================================================================== */

typedef struct sac_vocab sac_vocab;

/* Description of a vocabulary (the content of the simtok vocabulary, interfaces/tokenizer.md). */
typedef struct sac_vocab_desc {
    uint32_t struct_size;
    uint32_t n_tokens;         /* vocabulary size, 3 .. 65536 */
    uint32_t n_special;        /* ids [0, n_special) are special: no bytes, never sampled except
                                  eos_token. 1 .. n_tokens - 1 */
    uint32_t eos_token;        /* < n_special: the id returned by the EOS rule of 3.5 */
    const uint32_t *offsets;   /* [n_tokens - n_special + 1], offsets[0] = 0, non-decreasing:
                                  token n_special + i has the bytes bytes[offsets[i] .. offsets[i+1]) */
    const uint8_t *bytes;
} sac_vocab_desc;

/* Copies the description and builds the UTF-8 tables. A token may have 0 bytes only if it is
 * special. SAC_ERR_INVALID_ARGUMENT (reason BAD_MODEL) on a malformed description, and when some
 * UTF-8 state of 3.4 would leave no allowed ordinary token (a vocabulary that has all 256
 * single-byte tokens always passes). The Zipf tables of 3.7 are not built yet. */
SAC_API int32_t sac_vocab_create(const sac_vocab_desc *desc, sac_vocab **out, sac_err *err);
SAC_API void sac_vocab_destroy(sac_vocab *v); /* NULL is allowed */
SAC_API uint32_t sac_vocab_size(const sac_vocab *v);
SAC_API uint32_t sac_vocab_eos(const sac_vocab *v);

/* Builds all 200 Zipf tables of 3.7 now (about 0.4 s and 200 * 8 * (n_tokens - n_special) bytes:
 * 50 MiB for the 32768-token vocabulary of simtok v0). Thread safe and idempotent. The daemon and
 * a long-running oracle call it before they serve; without it each table is built on its first
 * use, about 2.5 ms inside the call that needs it (counted in sac_step_out.tables_built). It does
 * not change any result. SAC_ERR_OUT_OF_MEMORY if the tables do not fit. */
SAC_API int32_t sac_vocab_prewarm(const sac_vocab *v);

/* Fingerprint of the vocabulary: SipHash-1-3 (64-bit output) with the fixed public key
 * "simtok/vocab/v0\0" (16 bytes, two little-endian words) over the byte string
 * LE64(n_tokens) || LE64(n_special) || LE64(eos_token) || for every ordinary token in id order:
 * LE64(byte length) || bytes || zero padding to a multiple of 8. The same value is computed by
 * libsimtok (interfaces/tokenizer.md). */
SAC_API uint64_t sac_vocab_fingerprint(const sac_vocab *v);

/* ============================================================================================
 * 5. Models and the latency model
 * ========================================================================================== */

typedef uint32_t sac_model_t; /* handle, 0 is never valid, never reused by a device */
typedef uint64_t sac_seq_t;   /* handle, 0 is never valid, never reused by a device */

#define SAC_NAME_MAX 32 /* bytes including the NUL */
#define SAC_TAG_MAX 64  /* bytes, request tag, without NUL */

/* Grammar of model_id and version: 1 to 31 bytes, [A-Za-z0-9][A-Za-z0-9._-]*. No '/', no '..' as a
 * path element, no NUL, no space. A name outside the grammar is INVALID_ARGUMENT/BAD_MODEL. */

/* Constants of the default T_step model, nanoseconds (see sac_latency_linear). All finite and >= 0. */
typedef struct sac_latency_params {
    double c0_ns;          /* fixed cost of a step */
    double c1_ns_per_token;/* per prefill input token */
    double c2_ns_per_pair; /* per (query position, key position) pair of prefill attention */
    double c3_ns_per_seq;  /* per decode entry */
    double c4_ns_per_ctx;  /* per context token read from the KV cache: pos + 1 for a decode entry,
                              pos (the prefix) for a prefill entry */
    double c5_ns_per_lora; /* per distinct LoRA */
} sac_latency_params;

typedef struct sac_model_spec {
    uint32_t struct_size;
    char model_id[SAC_NAME_MAX]; /* family, "sim-7b" */
    char version[SAC_NAME_MAX];  /* release, "v1" */
    uint64_t weights_bytes;      /* HBM taken by the weights, > 0 */
    uint64_t kv_bytes_per_token; /* > 0 */
    uint32_t max_context;        /* largest position + 1, 1 .. 65536 */
    uint32_t reserved0;
    uint64_t load_time_ns;       /* modelled duration of loading, reported only */
    sac_latency_params latency;
} sac_model_spec;

typedef struct sac_model_info {
    uint32_t struct_size;
    sac_model_t model;
    uint64_t version_id;         /* sac_version_id("model", model_id, version) */
    uint32_t max_blocks_per_seq; /* ceil(max_context / block_tokens) */
    uint32_t reserved0;
    uint64_t t_step_max_ns;      /* watchdog bound, defined below */
    sac_model_spec spec;
} sac_model_info;

/* t_step_max_ns is defined as the T_step that the device's latency hook gives (before time scale
 * and fault slowdowns) for one fixed shape, the most expensive Step the device limits allow.
 * With B = max_batch, S = max_step_tokens, C = spec.max_context, D = min(B - 1, S - 1) and
 * n = min(S - D, C), the shape is: D DECODE entries at pos C - 1 and one PREFILL entry of n tokens
 * at pos C - n, without LoRA. Prefix sharing lets every entry read a full context, which is why
 * the bound is so loose. For the default hook and the builtin models (B = 1024, S = C = 8192) it
 * is 0.94 s (sim-1b), 2.53 s (sim-3b), 3.00 s (sim-7b): 100 to 300 times a typical step, and no
 * valid Step is longer. It is a bound for a hang watchdog, not an expectation of what a batch
 * takes; for that, evaluate the public formula (simaccel.md, "Latency model") on the batch.
 * sac_dev_load_begin computes it (the hook runs on a shape of max_batch entries, 20 bytes each of host memory)
 * and fails with INTERNAL, with no effect, if it cannot: a model is never published with a bound of 0. */

/* The builtin device model table (spec 3.1): families "sim-1b", "sim-3b", "sim-7b", any version
 * string of the grammar above. weights 2.5 / 6 / 13.5 GiB, KV 128 / 320 / 512 KiB per token,
 * max_context 8192, load time = weights_bytes / 2 GiB/s, latency constants as in
 * interfaces/simaccel.md (the A100 values fitted to the public Vidur profiles; sim-1b is extrapolated; they are
 * tunable parameters and not frozen, and the self-test of 3.10 does not use them).
 * NOT_FOUND (MODEL_FILES) for another family. */
SAC_API int32_t sac_builtin_model(const char *model_id, const char *version, sac_model_spec *out);

/* Step shape handed to the latency hook. n_entries >= 1. */
typedef struct sac_step_shape {
    uint32_t n_entries;
    uint32_t decode_seqs;     /* entries without SAC_STEP_PREFILL */
    uint32_t lora_count;      /* distinct non-zero LoRA handles */
    uint32_t reserved0;
    uint64_t prefill_tokens;  /* sum of n_in over PREFILL entries */
    uint64_t prefill_pairs;   /* sum over PREFILL entries of n * pos + n * (n + 1) / 2 */
    uint64_t decode_ctx;      /* sum of (pos + 1) over DECODE entries */
    uint64_t prefill_prefix;  /* sum of pos over PREFILL entries: prefix tokens read from the cache */
    const uint32_t *n_in;     /* [n_entries] */
    const uint32_t *pos;      /* [n_entries] */
    const uint32_t *flags;    /* [n_entries] SAC_STEP_* */
    const sac_model_spec *model;
} sac_step_shape;

/* Latency hook: T_step from the batch composition. Must be a pure function of its arguments and
 * of the hook's own constant state. Requires shape->n_entries >= 1 and returns
 * SAC_ERR_INVALID_ARGUMENT for 0. Writes *t_step_ns (>= 1, modelled duration before time scale and
 * fault slowdowns) and entry_ns[0 .. n_entries-1], the share of each entry, summing to
 * *t_step_ns exactly. Returns SAC_OK. */
typedef int32_t (*sac_latency_fn)(void *user, const sac_step_shape *shape, uint64_t *t_step_ns,
                                  uint64_t *entry_ns);

/* The default hook (user is ignored; constants come from shape->model->latency):
 *
 *   T = c0 + c1 * prefill_tokens + c2 * prefill_pairs + c3 * decode_seqs
 *          + c4 * (decode_ctx + prefill_prefix) + c5 * lora_count       (binary64, nanoseconds,
 *                                                                        each operation in the order written)
 *   *t_step_ns = max(1, floor(T + 0.5)).
 *
 * (A T of 2^62 ns, 146 years, or more is clamped to 2^62, and so is every weight w_e below. A model spec
 * that sac_dev_load_begin accepts cannot reach this: it bounds the T of every Step the device's limits
 * allow by 2^60. The clamp only makes the function total for a hand-made shape and model.)
 *
 * A PREFILL entry with a single token costs about the same as a DECODE entry (c1 = c3 in the
 * builtin table, and c2 * (pos + 1) is small against c4): flagging a decode as PREFILL cannot make
 * a Step cheaper by more than c4 per entry.
 *
 * Shares. The cost of entry e is v_e = c1 * n + c2 * (n * pos + n * (n + 1) / 2) + c4 * pos for a
 * PREFILL entry and v_e = c3 + c4 * (pos + 1) for a DECODE entry; the fixed part f = (c0 + c5 *
 * lora_count) / n_entries is the same for every entry. The weight is w_e = floor(v_e + f + 0.5) as a
 * uint64. With W = sum w_e (all weights taken as 1 if W = 0; W is summed in 128 bits), the share is
 *   entry_ns[e] = floor(*t_step_ns * w_e / W)       computed exactly (128-bit intermediate),
 * and the remainder *t_step_ns - sum entry_ns[e] (0 <= remainder < n_entries) goes to the entry
 * with the largest w_e, the lowest index on a tie. */
SAC_API int32_t sac_latency_linear(void *user, const sac_step_shape *shape, uint64_t *t_step_ns,
                                   uint64_t *entry_ns);

/* 5.1 Adapters (LoRA), API 0.2
 *
 * An adapter is a release of a small set of weights (an adapter name and a version, grammar of 5) of a loaded base model.
 * It takes one adapter slot of the device (sac_dev_config.max_loras of them) and no HBM: loading or unloading adapters
 * changes neither the pool nor any block. A sequence is bound to at most one adapter when it is opened; the version id of
 * the adapter, sac_version_id("lora", lora_id, version), is the lv of the hash chain (3.2) of every slot that the sequence
 * writes, so the KV of a sequence with an adapter is never valid for a sequence without it or with another release, and
 * the tokens differ. The latency hook sees the number of distinct adapters in a Step as lora_count (c5 each).
 * The core does not know where the weights of an adapter come from: weights_bytes and load_time_ns of the spec are
 * reported only, as for a model. Which releases a device may load, the files and their check are the daemon's. */

typedef uint32_t sac_lora_t; /* handle, 0 means "no adapter", never reused by a device */

typedef struct sac_lora_spec {
    uint32_t struct_size;
    sac_model_t model;           /* handle of the loaded base model the adapter belongs to */
    char lora_id[SAC_NAME_MAX];  /* adapter name, "lora-alpha": the grammar of model names (5) */
    char version[SAC_NAME_MAX];  /* adapter release, "v1" */
    uint64_t weights_bytes;      /* real size of the adapter weights, reported only */
    uint64_t load_time_ns;       /* modelled duration of loading, reported only */
} sac_lora_spec;

typedef struct sac_lora_info {
    uint32_t struct_size;
    sac_lora_t lora;
    sac_model_t model;           /* the base model (also spec.model) */
    uint32_t seqs_open;          /* open sequences bound to this adapter */
    uint64_t version_id;         /* sac_version_id("lora", lora_id, version) */
    sac_lora_spec spec;
} sac_lora_info;

/* ============================================================================================
 * 6. Device
 * ========================================================================================== */

typedef struct sac_device sac_device;

enum { SAC_STATE_READY = 1, SAC_STATE_FAULTED = 2 };

enum { SAC_STEP_PREFILL = 1u, SAC_STEP_NO_SAMPLE = 2u };

#define SAC_DEFAULT_HBM_BYTES (24ull << 30)
#define SAC_DEFAULT_BLOCK_TOKENS 16u
#define SAC_DEFAULT_MAX_BATCH 1024u
#define SAC_DEFAULT_MAX_STEP_TOKENS 8192u
#define SAC_DEFAULT_MAX_OPEN_SEQS 4096u
#define SAC_DEFAULT_MAX_MODELS 4u
#define SAC_DEFAULT_MAX_TAGS 4194304u
#define SAC_DEFAULT_MAX_LIST_ITEMS 16384u
#define SAC_DEFAULT_MAX_LORAS 8u
#define SAC_DEFAULT_MAX_EXPORTS 4096u /* API 0.3 */
#define SAC_DEFAULT_MAX_IMPORTS 256u
#define SAC_DEFAULT_MAX_EXPORT_BLOCKS 1048576u /* the blocks of all open exports together */
#define SAC_DEFAULT_MAX_IMPORT_BLOCKS 65536u   /* the blocks of all imports in flight together */

/* sac_dev_config.flags */
#define SAC_DEV_FLAG_PUBLIC_SALT 1u /* use the public dev salt; the salt field is ignored */

typedef struct sac_dev_config {
    uint32_t struct_size;
    uint32_t device_index;
    uint64_t hbm_bytes;
    uint32_t block_tokens;     /* 16 or 32 */
    uint32_t max_batch;        /* entries per Step */
    uint32_t max_step_tokens;  /* sum of n_in per Step */
    uint32_t max_open_seqs;
    uint32_t max_models;
    uint32_t max_tags;         /* distinct request tags over the life of the device; each takes about
                                  90 bytes (measured), so the default is about 400 MB at the cap,
                                  allocated on use; a tag that took part in an export or an import
                                  takes 32 bytes more (its KV counters, which a Reset keeps), about
                                  134 MB more at the cap */
    uint32_t max_list_items;   /* items in any list argument (blocks, sequences, specs) */
    uint32_t flags;            /* SAC_DEV_FLAG_* */
    uint8_t salt[16];
    const sac_vocab *vocab;    /* required; must outlive the device */
    sac_latency_fn latency;    /* NULL: sac_latency_linear */
    void *latency_user;
    double time_scale;         /* reported in sac_dev_info only; the core never sleeps */
    uint64_t epoch0;           /* first epoch (0: 1); the daemon passes a random value so that
                                  epochs differ between daemon processes */
    uint64_t seq0;             /* sequence handles are seq0 + 1, seq0 + 2, ...; the daemon passes a
                                  random multiple of 2^32 so that the handles of different daemon
                                  processes do not overlap */
    /* API 0.2; read only if struct_size covers it (else 0, as in API 0.1) */
    uint32_t max_loras;        /* adapter slots (5.1); 0: the device has no adapters and every call that
                                  concerns them is UNSUPPORTED/FEATURE, as in API 0.1 */
    uint32_t reserved1;        /* 0 */
    /* API 0.3; read only if struct_size covers them (else 0, as in API 0.2; for the two limits on blocks, the default) */
    uint32_t max_exports;      /* open exports at a time (7.1); 0: the device has no KV transfer and the calls of 7.1 are
                                  UNSUPPORTED/FEATURE */
    uint32_t max_imports;      /* imports between sac_dev_import_begin and sac_dev_import_end; with max_exports 0 unused */
    uint32_t max_export_blocks;/* the blocks of all open exports together (a block that is in two exports counts twice): an
                                  export that would take the sum above this is EXPORT_LIMIT; 0: the default,
                                  SAC_DEFAULT_MAX_EXPORT_BLOCKS. With max_exports 0 unused. It bounds the memory that exports hold:
                                  4 bytes a block */
    uint32_t max_import_blocks;/* the blocks of all imports in flight together (each counts the blocks of the export it takes): an
                                  import that would take the sum above this is QUEUE_FULL; 0: the default,
                                  SAC_DEFAULT_MAX_IMPORT_BLOCKS. With max_exports 0 unused. It bounds the memory that imports
                                  hold: 4 bytes a block, and the image of block_tokens * 17 bytes a block while it is written */
} sac_dev_config;

/* Fills the whole struct of this header (sizeof(sac_dev_config), the size of API 0.3) with the defaults above, device_index 0,
 * time_scale 1.0, epoch0 0, seq0 0, vocab NULL, flags 0 and an all-zero salt, and sets struct_size to that size. It does not
 * read the struct on entry (the memory need not be zeroed or preset), and it writes all sizeof(sac_dev_config) bytes: the struct
 * grows with the minor versions of the API (112 bytes in API 0.1, 120 in API 0.2, 136 in API 0.3), so a caller must be built
 * with the header of the library that it links; one built with an older header has a smaller struct that this function would
 * overrun. (Presetting struct_size to select an older size was considered and not adopted: one symbol cannot be right for the
 * callers of three sizes, and it makes every call site that does not clear its struct hand an uninitialised value to the
 * library.) sac_dev_create reads struct_size bytes, so it takes the struct of an older header as it is. The salt is NOT set:
 * sac_dev_create fails unless the caller either writes a salt or sets SAC_DEV_FLAG_PUBLIC_SALT, so that a launcher that forgets
 * to inject the run's secret salt fails at start-up instead of silently running with the public one. */
SAC_API void sac_dev_config_init(sac_dev_config *cfg);

/* Creates a device in state READY with no model loaded, an empty pool, epoch epoch0 (1 if 0). The
 * salt is copied; the library wipes its copy at sac_dev_destroy, and the caller should wipe
 * cfg->salt (explicit_bzero) right after this call. The salt appears in no message, statistic or
 * log of the library. SAC_ERR_INVALID_ARGUMENT for a block_tokens other than 16 and 32, a missing
 * vocabulary, a max_batch or max_step_tokens of 0, or an all-zero salt without SAC_DEV_FLAG_PUBLIC_SALT.
 * (The latency constants belong to the model spec and are checked by sac_dev_load_begin.) */
SAC_API int32_t sac_dev_create(const sac_dev_config *cfg, sac_device **out, sac_err *err);
SAC_API void sac_dev_destroy(sac_device *d); /* NULL is allowed */

typedef struct sac_dev_info {
    uint32_t struct_size;
    uint32_t device_index;
    int32_t state;             /* SAC_STATE_* */
    int32_t step_in_flight;    /* 0 or 1 */
    uint64_t epoch;
    uint64_t hbm_bytes;
    uint64_t kv_block_bytes;
    uint32_t block_tokens;
    uint32_t kv_blocks_total;
    uint32_t kv_blocks_free;
    uint32_t seqs_open;
    uint32_t n_models;
    uint32_t vocab_size;
    uint32_t eos_token;
    uint32_t max_batch;
    uint32_t max_step_tokens;
    uint32_t max_open_seqs;
    uint32_t max_models;
    uint32_t max_tags;
    uint32_t max_list_items;
    int32_t load_in_flight;    /* 0 or 1; at most one of step_in_flight and load_in_flight is 1 */
    uint64_t vocab_fingerprint;
    double time_scale;
} sac_dev_info;

/* Struct sizes. An input struct (sac_vocab_desc, sac_model_spec, sac_dev_config, sac_step_in, sac_lora_spec,
 * sac_export_desc) must have struct_size >= its size, else INVALID_ARGUMENT. The one exception is sac_dev_config, which
 * API 0.2 and API 0.3 extended at its end: a struct_size of 112 or more (the size of API 0.1) is accepted, and the fields
 * after that (max_loras; max_exports and max_imports; max_export_blocks and max_import_blocks) are read only if struct_size
 * covers them (else they are 0, except the two limits on blocks, which then have their defaults). An
 * output struct (sac_dev_info, sac_load_out, sac_lora_load_out, sac_lora_info, sac_dev_stats, sac_tag_stats,
 * sac_entry_info, sac_export_out, sac_import_out, sac_kv_stats, sac_tag_kv_stats, the items of the arrays of
 * sac_dev_list_models, sac_dev_list_loras and sac_dev_list_exports) is written whole, struct_size included where it has
 * one: the caller provides sizeof of the struct in
 * this header, and its own struct_size is not read, so an uninitialized output struct is fine. sac_step_out is the exception
 * that carries the caller's array pointers: its struct_size must be 0 or >= its size, and the library sets its result
 * fields and leaves struct_size alone. */
SAC_API int32_t sac_dev_get_info(const sac_device *d, sac_dev_info *out);

/* Loaded models in load order; writes min(cap, n_models) items and sets *n to n_models. */
SAC_API int32_t sac_dev_list_models(const sac_device *d, sac_model_info *out, uint32_t cap, uint32_t *n);

/* ============================================================================================
 * 7. Models, blocks, sequences
 *
 * The device performs one operation at a time: a Step (section 8), a model load or an adapter load. Every call of
 * this section that changes state starts with the same two checks, in this order:
 *   1. the device is faulted: SAC_ERR_DEVICE_ERROR, reason FAULTED;
 *   2. an operation is in flight: SAC_ERR_BUSY, reason STEP_IN_FLIGHT (a Step) or LOAD_IN_FLIGHT
 *      (a load).
 * The daemon turns BUSY into waiting (spec: only Step returns BUSY to the client; the order of
 * the waiting calls is the daemon's FIFO, see simaccel.proto). The remaining checks are listed
 * per call, in the order in which they are made; the first failure is reported and the call has
 * no effect. A list argument (blocks, sequences, specs, the count n of AllocBlocks) is checked
 * where its call lists it: n == 0 is INVALID_ARGUMENT/BAD_COUNT, n > max_list_items is
 * LIMIT_EXCEEDED/LIST_TOO_LONG, index -1 for both.
 * Read-only calls (info, stats, list) never fail for these reasons.
 * ========================================================================================== */

/* Output of sac_dev_load_begin. */
typedef struct sac_load_out {
    uint32_t struct_size;
    int32_t already_loaded;   /* 1: the model was already loaded, no operation was started */
    sac_model_t model;        /* with already_loaded: the handle of the loaded model, else 0 */
    uint32_t reserved0;
    uint64_t load_id;         /* identity of the load in flight (never 0), 0 if already_loaded */
    uint64_t load_time_ns;    /* spec->load_time_ns, the modelled duration the daemon waits */
} sac_load_out;

/* Starts loading a model. Checks, in order: the common checks above; spec: model_id and version
 * obey the grammar of 5, weights_bytes > 0, kv_bytes_per_token > 0, 1 <= max_context <= 65536,
 * the latency constants finite and >= 0 and small enough that no Step within this device's limits can
 * take 2^60 ns (c0 + c1 S + c2 S C + c3 B + c4 B C + c5 B < 2^60, evaluated in binary64 in this order,
 * with S = max_step_tokens, C = the spec's max_context, B = max_batch), else INVALID_ARGUMENT/BAD_MODEL;
 * an identical (model_id, version) is loaded already: if the other fields of spec equal those of the
 * loaded model, success with already_loaded = 1 and the handle in out->model (the checks below are
 * skipped, no operation starts, load_id and load_time_ns are 0), else INVALID_ARGUMENT/BAD_MODEL;
 * n_models == max_models: LIMIT_EXCEEDED/TOO_MANY_MODELS; a block is allocated or a sequence is open, an export is open
 * or an import is in flight (7.1): FAILED_PRECONDITION/KV_IN_USE; the weights do not fit next to the loaded ones:
 * OUT_OF_MEMORY/HBM_FULL. Then t_step_max_ns (5) and the new pool are computed; if that fails (host
 * memory, or the latency hook fails or returns 0 on the t_step_max shape) the call returns INTERNAL
 * (reason UNSPECIFIED) and has no effect, so that sac_dev_load_end cannot fail. On success the device is
 * "in flight" with the load and nothing is visible yet: the model is not in the list, not usable by
 * OpenSeq, the pool is unchanged. */
SAC_API int32_t sac_dev_load_begin(sac_device *d, const sac_model_spec *spec, sac_load_out *out,
                                   sac_err *err);

/* Ends the load in flight (the daemon calls it when the modelled load time has passed).
 * completed != 0: publishes the model (handle 1, 2, 3, ... never reused), re-derives the pool
 * (3.9) and rebuilds the free stack; all slot contents are zero afterwards. completed == 0: the
 * load is dropped and the model never appears. FAILED_PRECONDITION (reason UNSPECIFIED) if load_id
 * is not the load in flight, for instance because sac_dev_reset or sac_dev_fault dropped it
 * (those two calls drop the load in flight with the model never published). */
SAC_API int32_t sac_dev_load_end(sac_device *d, uint64_t load_id, int32_t completed,
                                 sac_model_t *model, uint32_t *kv_blocks_total, sac_err *err);

/* sac_dev_load_begin followed by sac_dev_load_end(d, load_id, 1, ...). For the oracle and for
 * tests. */
SAC_API int32_t sac_dev_load_model(sac_device *d, const sac_model_spec *spec, sac_model_t *model,
                                   int32_t *already_loaded, sac_err *err);

/* Unloads a model and re-derives the pool like a load (all slot contents are zero afterwards).
 * Checks, in order: the common checks; the handle is loaded, else NOT_FOUND/UNKNOWN_MODEL; a
 * sequence bound to this model is open, or an adapter of this model is loaded: FAILED_PRECONDITION/MODEL_IN_USE;
 * a block is allocated, any other sequence is open, an export is open or an import is in flight (7.1):
 * FAILED_PRECONDITION/KV_IN_USE. */
SAC_API int32_t sac_dev_unload_model(sac_device *d, sac_model_t model, sac_err *err);

/* Adapters (5.1), API 0.2. The calls below are UNSUPPORTED/FEATURE (reason FEATURE, index -1, right after the common
 * checks) on a device whose max_loras is 0. */

/* Output of sac_dev_lora_load_begin. */
typedef struct sac_lora_load_out {
    uint32_t struct_size;
    int32_t already_loaded;   /* 1: the adapter was already loaded, no operation was started */
    sac_lora_t lora;          /* with already_loaded: the handle of the loaded adapter, else 0 */
    uint32_t reserved0;
    uint64_t load_id;         /* identity of the load in flight (never 0), 0 if already_loaded */
    uint64_t load_time_ns;    /* spec->load_time_ns, the modelled duration the daemon waits */
} sac_lora_load_out;

/* Slots: the number of adapter slots of the device (sac_dev_config.max_loras). */
SAC_API uint32_t sac_dev_max_loras(const sac_device *d);

/* Loaded adapters in load order; writes min(cap, n) items and sets *n to the number of loaded adapters. */
SAC_API int32_t sac_dev_list_loras(const sac_device *d, sac_lora_info *out, uint32_t cap, uint32_t *n);

/* Starts loading an adapter of a loaded model into a free slot. Checks, in order: the common checks; FEATURE (max_loras
 * is 0); spec->model is a loaded model, else NOT_FOUND/UNKNOWN_MODEL; lora_id and version obey the grammar of 5, else
 * INVALID_ARGUMENT/BAD_LORA; an adapter with the same model, lora_id and version is loaded already: if weights_bytes and
 * load_time_ns equal those of the loaded adapter, success with already_loaded = 1 and its handle in out->lora (nothing
 * else is looked at, no operation starts, load_id and load_time_ns are 0), else INVALID_ARGUMENT/BAD_LORA; every slot
 * is taken: OUT_OF_MEMORY/NO_FREE_SLOT. On success the device is "in flight" with the load (the operation of a model
 * load: a Step is BUSY/LOAD_IN_FLIGHT, GetStats shows load_in_flight) and the adapter is not visible yet: not in
 * the list, not usable by sac_dev_open_seqs. The pool and the models are not touched. */
SAC_API int32_t sac_dev_lora_load_begin(sac_device *d, const sac_lora_spec *spec, sac_lora_load_out *out, sac_err *err);

/* Ends the adapter load in flight. completed != 0: the adapter is published (handle 1, 2, 3, ..., never reused) and its
 * handle is written to *lora; completed == 0: the load is dropped and the adapter never appears (*lora = 0).
 * FAILED_PRECONDITION (reason UNSPECIFIED) if load_id is not the adapter load in flight, for instance because
 * sac_dev_reset or sac_dev_fault dropped it, or because the load in flight is a model load. */
SAC_API int32_t sac_dev_lora_load_end(sac_device *d, uint64_t load_id, int32_t completed, sac_lora_t *lora, sac_err *err);

/* sac_dev_lora_load_begin followed by sac_dev_lora_load_end(d, load_id, 1, ...). For the oracle and for tests. */
SAC_API int32_t sac_dev_load_lora(sac_device *d, const sac_lora_spec *spec, sac_lora_t *lora, int32_t *already_loaded,
                                  sac_err *err);

/* Unloads an adapter and frees its slot. Checks, in order: the common checks; FEATURE; the handle is loaded, else
 * NOT_FOUND/UNKNOWN_LORA (0 is never loaded); a sequence bound to the adapter is open: FAILED_PRECONDITION/LORA_IN_USE.
 * The pool is not touched. */
SAC_API int32_t sac_dev_unload_lora(sac_device *d, sac_lora_t lora, sac_err *err);

/* Allocates n >= 1 blocks, all or nothing, in the order of 3.9. out_blocks has room for n.
 * Checks, in order: the common checks; n == 0: BAD_COUNT; n > max_list_items: LIST_TOO_LONG;
 * FAILED_PRECONDITION/NO_MODEL if no model is loaded; OUT_OF_MEMORY/NO_FREE_BLOCKS. */
SAC_API int32_t sac_dev_alloc_blocks(sac_device *d, uint32_t n, uint32_t *out_blocks, sac_err *err);

/* Frees blocks, all or nothing. expect_epoch: 0 = do not check, else it must be the current epoch.
 * Checks, in order: the common checks; STALE_EPOCH/EPOCH if expect_epoch is not 0 and not the
 * current epoch (so after a Reset the client sees STALE_EPOCH and not BLOCK_NOT_ALLOCATED);
 * n == 0: BAD_COUNT; n > max_list_items: LIST_TOO_LONG; then the items in index order, for each
 * item: INVALID_ARGUMENT/BLOCK_OUT_OF_RANGE (>= kv_blocks_total),
 * then INVALID_ARGUMENT/BLOCK_NOT_ALLOCATED (also for a block already listed earlier in the same
 * call); index = the offending item. Does not look at sequence tables and does not change slot
 * contents. */
SAC_API int32_t sac_dev_free_blocks(sac_device *d, const uint32_t *blocks, uint32_t n,
                                    uint64_t expect_epoch, sac_err *err);

/* One sequence to open. The array layout is fixed in v0 (no struct_size). */
typedef struct sac_seq_spec {
    const char *request_tag; /* NUL terminated, 1 .. SAC_TAG_MAX bytes of [A-Za-z0-9._:/@=+-] */
    sac_model_t model;
    uint32_t lora;           /* the handle of a loaded adapter of `model`, or 0 (none); must be 0 if max_loras is 0 */
    float temperature;       /* [0, 2] */
    float top_p;             /* [0, 1] */
    uint64_t seed;
    uint64_t reserved[2];    /* must be 0 */
} sac_seq_spec;

/* Opens n sequences, all or nothing; out[i] is the handle of specs[i]. Handles are seq0 + 1,
 * seq0 + 2, ... in open order and never reused, not even after Reset. Checks, in order:
 * the common checks; n == 0: BAD_COUNT; n > max_list_items: LIST_TOO_LONG; then the specs in index
 * order (index = the spec), for each: INVALID_ARGUMENT/BAD_TAG (empty, longer than SAC_TAG_MAX, a
 * character outside the set), INVALID_ARGUMENT/BAD_SAMPLING (NaN or outside [0, 2] / [0, 1]),
 * NOT_FOUND/UNKNOWN_MODEL, then for lora: on a device with max_loras 0, UNSUPPORTED/FEATURE if lora != 0 (API 0.1
 * behavior); else NOT_FOUND/UNKNOWN_LORA (lora != 0 is not a loaded adapter) and INVALID_ARGUMENT/BAD_LORA (the
 * adapter belongs to another model); then UNSUPPORTED/FEATURE (reserved != 0); then, for the batch as
 * a whole, LIMIT_EXCEEDED/TOO_MANY_SEQS (open + n > max_open_seqs), then
 * LIMIT_EXCEEDED/TOO_MANY_TAGS (the new distinct tags of the batch would take the total over
 * max_tags). A tag record is created only by a successful call: a failed batch does not use up
 * max_tags. Each sequence is bound to its tag's accounting record. */
SAC_API int32_t sac_dev_open_seqs(sac_device *d, const sac_seq_spec *specs, uint32_t n,
                                  sac_seq_t *out, sac_err *err);

/* Closes sequences. Handles that are not open (never opened, closed already, or invalidated by a
 * Reset) are counted in *unknown, not an error. Blocks are not freed. Checks, in order: the common
 * checks; n == 0: BAD_COUNT; n > max_list_items: LIST_TOO_LONG. */
SAC_API int32_t sac_dev_close_seqs(sac_device *d, const sac_seq_t *seqs, uint32_t n,
                                   uint32_t *closed, uint32_t *unknown, sac_err *err);

/* 7.1 KV export and import, API 0.3
 *
 * A device can hand the content of a list of its KV blocks to another device of the deployment, and take such content
 * into blocks of its own. The core does the bookkeeping and the memory; the movement between two devices (the handle that
 * the SUT sees, the link, the time a transfer takes, what happens when a link is down) belongs to the daemon and the fabric:
 * the core has no clock and no I/O, and does not know another device.
 *
 *   * An **export** is a record of the device: an id (uint64, 1, 2, 3, ..., never 0, never reused, not restarted by Reset), the
 *     tag, model release and adapter release of the sequence it was made for, the epoch, and the list of blocks. It copies
 *     nothing and pins nothing: the blocks stay the caller's, may be freed, reallocated and rewritten, and the device behaves
 *     like memory. The export stays open until it is released (sac_dev_release_exports, sac_dev_export_close), or until Reset
 *     or a fault of the device; sac_dev_load_begin and sac_dev_unload_model, which would re-derive the pool, fail with
 *     KV_IN_USE while an export is open. At most max_exports are open, and their block counts add up to at most
 *     max_export_blocks (the record holds a copy of the block list: 4 bytes a block, which the second limit bounds).
 *   * The **committed content** of an export is what its blocks hold after the last completed Step of the device
 *     (sac_dev_step_end): sac_dev_export_read returns it as an **image** of 17 bytes per slot (the chain value c.lo and c.hi
 *     as little-endian words, then the UTF-8 state), the slots of the block of item 0 first, in block order. The device
 *     computes a Step at sac_dev_step_begin, so the slots that the Step in flight has written are already in the pool; the
 *     core keeps the contents they replaced (while an export is open) and sac_dev_export_read puts them back into the image:
 *     the reader sees the blocks as if the Step in flight had not started. A Step that ends (completed or not) makes its writes
 *     the committed content.
 *   * An **import** takes an image into blocks of the device in two phases, like a Step or a load but without taking the
 *     device's operation slot: sac_dev_import_begin makes every check (the order is below) and records the import, which
 *     counts as in flight until sac_dev_import_end; the image arrives with sac_dev_import_end(completed = 1), which writes it
 *     into the listed blocks, gives each block a new content version (so no digest of the cache survives) and counts the
 *     import. The daemon calls it when the transfer has ended and no operation of the device is in flight (BUSY otherwise: the
 *     daemon waits for the Step that ends, then calls again, so that the content of an import is never visible to a Step that
 *     began before it). Reset and a fault drop every import in flight (sac_dev_import_end then fails with FAILED_PRECONDITION,
 *     like a stale sac_dev_step_end). While an import is in flight sac_dev_load_begin and sac_dev_unload_model fail with
 *     KV_IN_USE. At most max_imports are in flight, and the block counts of the exports they take add up to at most
 *     max_import_blocks (an import holds a copy of the block list, and the daemon holds the image until it is written). The
 *     block tables of sequences are not touched: the SUT maps the imported blocks with the table update of a Step.
 *
 * The calls that make or release an export are state-changing calls and start with the checks of this section (faulted,
 * operation in flight: BUSY, which the daemon turns into waiting); the calls on the import side do not wait for an operation
 * (an import is not an operation of the device) and start with the faulted check only. Every call is UNSUPPORTED/FEATURE
 * (index -1) on a device whose max_exports is 0, right after those checks. */

#define SAC_SLOT_IMAGE_BYTES 17u /* bytes of one slot in an image: c.lo (8, little endian), c.hi (8), the UTF-8 state (1) */

typedef struct sac_export_out {
    uint32_t struct_size;
    uint32_t n_blocks;              /* blocks of the export */
    uint64_t export_id;
    uint64_t epoch;                 /* the epoch of the device when the export was made */
    uint64_t bytes;                 /* n_blocks * kv_block_bytes of the device (2^64 - 1 if that overflows) */
    uint64_t kv_bytes_per_token;    /* of the model of the sequence: the family the KV belongs to (the check of an import) */
    uint64_t model_version_id;      /* mv of 3.2 of the sequence */
    uint64_t lora_version_id;       /* lv of 3.2, 0 without an adapter */
    uint64_t seq;                   /* the handle of the sequence the export was made for (it may be closed since) */
    uint32_t tag_id;                /* the dense tag id of that sequence */
    uint32_t block_tokens;          /* of the device */
    uint32_t exports_open;          /* open exports, this one included, after the call (sac_dev_export_kv); else 0 */
    uint32_t reserved0;
} sac_export_out;

/* Makes an export of the listed blocks for an open sequence and fills *out. Checks, in order: the common checks above;
 * FEATURE (max_exports 0); NOT_FOUND/UNKNOWN_SEQ (index -1); n == 0: BAD_COUNT; n > max_list_items: LIST_TOO_LONG; then the
 * items in index order, for each INVALID_ARGUMENT/BLOCK_OUT_OF_RANGE (>= kv_blocks_total), BLOCK_NOT_ALLOCATED, and
 * DUPLICATE_BLOCK (the block was listed earlier in the call), index = the item; then max_exports exports are open, or the
 * blocks of the open exports plus n are more than max_export_blocks: LIMIT_EXCEEDED/EXPORT_LIMIT (index -1). The device does
 * not check that the blocks are in the table of the sequence. */
SAC_API int32_t sac_dev_export_kv(sac_device *d, sac_seq_t seq, const uint32_t *blocks, uint32_t n, sac_export_out *out,
                                  sac_err *err);

/* Releases exports by id, tolerant like sac_dev_close_seqs: an id that is not open (never made, released already, made
 * before a Reset) is counted in *unknown and is not an error. Checks, in order: the common checks; FEATURE;
 * BAD_COUNT if n_listed_ids and n_listed_handles are both 0; LIST_TOO_LONG if either exceeds max_list_items. These two are
 * the lengths of the two lists of the request (the ids, and the handles that the daemon resolved to ids of this device or
 * sent to other devices); `ids` are the n ids of this device that are to be released, n <= n_listed_ids + n_listed_handles. */
SAC_API int32_t sac_dev_release_exports(sac_device *d, const uint64_t *ids, uint32_t n, uint32_t n_listed_ids,
                                        uint32_t n_listed_handles, uint32_t *released, uint32_t *unknown, sac_err *err);

/* Closes one export without any check: the release that an import with release = true brings about, which the daemon makes
 * at the moment the transfer has ended and not in the queue. Returns 1 if the export was open, else 0. */
SAC_API int32_t sac_dev_export_close(sac_device *d, uint64_t export_id);

/* The record of an open export (the fields of sac_export_out; exports_open is 0); NOT_FOUND/UNKNOWN_EXPORT if it is not open.
 * Never touches the device. */
SAC_API int32_t sac_dev_get_export(const sac_device *d, uint64_t export_id, sac_export_out *out, sac_err *err);

/* The open exports in the order they were made: writes min(cap, n) items and sets *n to the number of open exports. */
SAC_API int32_t sac_dev_list_exports(const sac_device *d, sac_export_out *out, uint32_t cap, uint32_t *n);

/* The blocks of an open export in list order: writes min(cap, n_blocks) block ids and sets *n to n_blocks.
 * NOT_FOUND/UNKNOWN_EXPORT if it is not open. */
SAC_API int32_t sac_dev_export_blocks(const sac_device *d, uint64_t export_id, uint32_t *out, uint32_t cap, uint32_t *n,
                                      sac_err *err);

/* The committed content of an open export as an image of n_blocks * block_tokens * SAC_SLOT_IMAGE_BYTES bytes (see above).
 * NOT_FOUND/UNKNOWN_EXPORT if the export is not open; INVALID_ARGUMENT (reason UNSPECIFIED) if cap is smaller than the image.
 * Sets *len to the size of the image. Does not change the device; works while an operation is in flight. */
SAC_API int32_t sac_dev_export_read(const sac_device *d, uint64_t export_id, uint8_t *image, size_t cap, size_t *len,
                                    sac_err *err);

enum { SAC_EXPORT_OK = 0, SAC_EXPORT_MALFORMED = 1, SAC_EXPORT_UNKNOWN = 2 };

/* What the importing device is told about an export, by the daemon, which has it from the fabric: whether the handle is
 * one of this deployment (MALFORMED: it is not), whether it names an export that is open (UNKNOWN: it is not), and the facts
 * of the export that the checks of an import use. The fields after verdict are read only when verdict is SAC_EXPORT_OK. */
typedef struct sac_export_desc {
    uint32_t struct_size;
    int32_t verdict;                /* SAC_EXPORT_* */
    uint32_t n_blocks;
    uint32_t block_tokens;          /* of the exporting device */
    uint64_t kv_bytes_per_token;    /* of the exported sequence's model */
    uint64_t bytes;                 /* the size of the export (sac_export_out.bytes) */
} sac_export_desc;

typedef struct sac_import_out {
    uint32_t struct_size;
    uint32_t tag_id;                /* the dense tag id of the importing sequence: where the import is counted */
    uint64_t import_id;             /* 1, 2, 3, ..., never 0, never reused, not restarted by Reset */
    uint64_t epoch;
    uint64_t bytes;                 /* the size of the export, desc->bytes */
    uint64_t image_bytes;           /* n * block_tokens * SAC_SLOT_IMAGE_BYTES: the size of the image that sac_dev_import_end takes */
    uint32_t imports_in_flight;     /* this one included */
    uint32_t reserved0;
} sac_import_out;

/* Starts an import of the export described by *desc into the n listed blocks of this device, for the open sequence seq (the
 * tag and the model family of the import). Block i of the list receives block i of the export. Checks, in order: the device
 * is faulted: DEVICE_ERROR/FAULTED (there is no operation check: an import is not an operation); FEATURE (max_exports 0);
 * NOT_FOUND/UNKNOWN_SEQ; desc->verdict MALFORMED: INVALID_ARGUMENT/BAD_EXPORT (the daemon, which has the handle, refuses here
 * a handle of this device itself: INVALID_ARGUMENT/SAME_DEVICE; the core does not see handles); max_imports imports are in
 * flight, or the verdict is OK and the blocks of the imports in flight plus desc->n_blocks are more than max_import_blocks:
 * LIMIT_EXCEEDED/QUEUE_FULL (the same reason that the daemon gives a call that finds its queue full); desc->verdict UNKNOWN:
 * NOT_FOUND/UNKNOWN_EXPORT; the kv_bytes_per_token of the model of seq or the block_tokens of the device differ from the
 * export's: INVALID_ARGUMENT/KV_MISMATCH (the release of the model and of the adapter are not compared); n == 0 or
 * n != desc->n_blocks: BAD_COUNT; n > max_list_items: LIST_TOO_LONG; then the items in index order, for each
 * BLOCK_OUT_OF_RANGE, BLOCK_NOT_ALLOCATED, DUPLICATE_BLOCK, index = the item. All of these have index -1 except the last
 * three. On success the import is in flight and the device is otherwise unchanged. */
SAC_API int32_t sac_dev_import_begin(sac_device *d, sac_seq_t seq, const sac_export_desc *desc, const uint32_t *blocks,
                                     uint32_t n, sac_import_out *out, sac_err *err);

/* Ends the import in flight with this id. completed == 0 drops it: nothing is written and nothing is counted. completed != 0
 * writes the image into the blocks of the import (the blocks need not be allocated any more: the device behaves like memory),
 * counts the import in the tag it was begun for (kv_import_blocks, kv_import_bytes += the size of the export, kv_xfer_ns +=
 * t_xfer_ns, the wall time of the transfer) and in imports_total, and ends it. Fails, in order: FAILED_PRECONDITION
 * (reason UNSPECIFIED) if no import with this id is in flight (Reset and a fault dropped it); with completed != 0 BUSY
 * (STEP_IN_FLIGHT or LOAD_IN_FLIGHT) if an operation is in flight, in which case the import stays in flight and the daemon
 * calls again when the operation has ended; INVALID_ARGUMENT (reason UNSPECIFIED, the import stays in flight) if image_len is not
 * image_bytes or a UTF-8 state of the image is not one of 3.4. */
SAC_API int32_t sac_dev_import_end(sac_device *d, uint64_t import_id, int32_t completed, const uint8_t *image,
                                   size_t image_len, uint64_t t_xfer_ns, sac_err *err);

/* KV gauges and counters of the device (the export and import part of GetStats). Output struct: written whole. */
typedef struct sac_kv_stats {
    uint32_t struct_size;
    uint32_t exports_open;          /* gauge */
    uint32_t imports_in_flight;     /* gauge: begun and not ended */
    uint32_t max_exports;
    uint32_t max_imports;
    uint32_t max_export_blocks;     /* the limits in force (a 0 of the configuration is its default here; 0 on a device without KV transfer) */
    uint32_t max_import_blocks;
    uint32_t reserved0;
    uint64_t exports_total;         /* exports made since the device was created (Reset does not restart it) */
    uint64_t imports_total;         /* imports ended with completed != 0 */
    uint64_t export_blocks_open;    /* gauge: the blocks of the open exports together (what max_export_blocks bounds) */
    uint64_t import_blocks_in_flight; /* gauge: the blocks of the imports in flight together (what max_import_blocks bounds) */
} sac_kv_stats;
SAC_API int32_t sac_dev_get_kv_stats(const sac_device *d, sac_kv_stats *out);

/* The per-tag counters of KV transfer, admin plane only (like sac_tag_stats). Output struct: written whole.
 * kv_export_blocks: blocks of the exports of the sequences of the tag; kv_import_blocks, kv_import_bytes, kv_xfer_ns: the
 * blocks and bytes written and the transfer time of the imports into sequences of the tag that ended with completed != 0.
 * An import that failed or was dropped counts nothing. NOT_FOUND for a tag_id that does not exist. */
typedef struct sac_tag_kv_stats {
    uint32_t struct_size;
    uint32_t tag_id;
    uint64_t kv_export_blocks;
    uint64_t kv_import_blocks;
    uint64_t kv_import_bytes;
    uint64_t kv_xfer_ns;
} sac_tag_kv_stats;
SAC_API int32_t sac_dev_tag_kv_stats(const sac_device *d, uint32_t tag_id, sac_tag_kv_stats *out);

/* ============================================================================================
 * 8. Step
 * ========================================================================================== */

/* Column-wise input; see simaccel.proto StepRequest for the meaning of every column and for the
 * list of checks. Pointers are borrowed for the duration of the call. n >= 1.
 * From Go (cgo): allocate this struct with C.malloc, or pin the arrays with runtime.Pinner;
 * cgocheck rejects a Go-allocated struct that holds Go pointers. */
typedef struct sac_step_in {
    uint32_t struct_size;
    uint32_t n;                    /* number of entries */
    const sac_seq_t *seq;          /* [n] */
    const uint32_t *flags;         /* [n] SAC_STEP_* bits */
    const uint32_t *pos;           /* [n] */
    const uint32_t *n_in;          /* [n] */
    const uint32_t *keep;          /* [n] */
    const uint32_t *n_append;      /* [n] */
    const uint32_t *in_tokens;     /* [n_in_tokens] */
    const uint32_t *append_blocks; /* [n_append_blocks] */
    uint32_t n_in_tokens;          /* items in in_tokens; must equal sum(n_in) */
    uint32_t n_append_blocks;      /* items in append_blocks; must equal sum(n_append) */
} sac_step_in;

/* Output. The caller provides the arrays; token has room for n items, the optional arrays too. */
typedef struct sac_step_out {
    uint32_t struct_size;
    uint32_t reserved0;
    uint32_t *token;       /* [n] sampled token, 0 for NO_SAMPLE entries */
    uint64_t *entry_ns;    /* optional [n]: share of t_step_ns per entry (sums to t_step_ns) */
    uint32_t *entry_tag;   /* optional [n]: tag id of the entry's sequence (name: sac_dev_tag_at) */
    uint64_t step_id;      /* 1, 2, 3, ...: counter of steps begun that were not rejected; never
                              reset, not even by Reset */
    uint64_t t_step_ns;    /* modelled duration, before time scale and slowdowns */
    /* Not normative (3.3): excluded from the vectors and the fingerprint. */
    uint64_t digest_blocks_hit;      /* block digests found valid in the cache */
    uint64_t digest_blocks_computed; /* block digests (re)computed */
    uint64_t digest_slots_hashed;    /* slots hashed for digests, including partial tail blocks */
    uint64_t tables_built;           /* Zipf tables built during this call (0 after sac_vocab_prewarm) */
} sac_step_out;

/* Starts a step. In this order, and with no effect on the device if one of them fails:
 *   1. an operation is in flight: BUSY/STEP_IN_FLIGHT (a Step) or BUSY/LOAD_IN_FLIGHT (a load);
 *      counted in busy_total. The device is faulted: DEVICE_ERROR/FAULTED. (A faulted device has
 *      nothing in flight, so the order of these two does not matter.)
 *   2. n == 0: INVALID_ARGUMENT/BAD_COUNT, index -1.
 *   3. COLUMN_LENGTH, index 7 (in_tokens) if n_in_tokens != sum(n_in), index 8 (append_blocks) if
 *      n_append_blocks != sum(n_append), the sums in 64 bits. (The length of the [n] columns is
 *      checked by whoever knows it, the daemon, with index = the field number of the column.)
 *   4. n > max_batch: LIMIT_EXCEEDED/BATCH_TOO_LARGE; sum(n_in) > max_step_tokens:
 *      LIMIT_EXCEEDED/STEP_TOKENS (index -1 for both).
 *   5. Per entry in index order: UNKNOWN_SEQ, DUPLICATE_SEQ, MIXED_MODELS, BAD_FLAGS, BAD_COUNT
 *      (n_in == 0, or n_in != 1 for a DECODE), BAD_TOKEN (index = the item of in_tokens),
 *      BAD_POSITION (pos + n_in > max_context), KEEP_TOO_LARGE, TABLE_TOO_LONG, BLOCK_OUT_OF_RANGE
 *      and BLOCK_NOT_ALLOCATED (per appended block, index = the item of append_blocks),
 *      TABLE_TOO_SHORT ((keep + n_append) * block_tokens < pos + n_in). All of these arithmetic
 *      expressions are evaluated in 64 bits. err->index is the entry unless stated otherwise.
 * Then: updates the block tables, computes entries in index order (3.2 - 3.5), writes the tokens,
 * calls the latency hook (with lora_count, the number of distinct adapters among the entries, 0 without any),
 * and leaves the device with a step in flight, identified by
 * out->step_id. Counters and per-tag accounting are NOT changed until sac_dev_step_end. */
SAC_API int32_t sac_dev_step_begin(sac_device *d, const sac_step_in *in, sac_step_out *out,
                                   sac_err *err);

/* Ends the step in flight, which must be the step with this step_id.
 * completed != 0: the response was released; counts the step (device counters, per-tag
 * prefill_tokens / decode_tokens / tokens_produced / steps) and adds charged_ns (the wall time
 * the daemon charges, including time scale and slowdown; 0 is a legal value) as device time:
 *   share_e = floor(charged_ns * entry_ns[e] / t_step_ns), computed exactly (128-bit
 *   intermediate), and the remainder charged_ns - sum share_e (0 <= remainder < n) goes to the
 *   entry with the largest entry_ns, the lowest index on a tie. If entry_charged_ns is not NULL
 *   it receives the n shares, which are the device time of the entries' tokens in the event log.
 * completed == 0: the step is dropped without any accounting (slot writes of the step are not
 * undone, which does not matter because Reset and device faults destroy KV).
 * FAILED_PRECONDITION (reason UNSPECIFIED) if no step is in flight or step_id is not the step in
 * flight, for instance because sac_dev_reset or sac_dev_fault dropped it and another step began
 * since; the stale caller then changes nothing. */
SAC_API int32_t sac_dev_step_end(sac_device *d, uint64_t step_id, int32_t completed,
                                 uint64_t charged_ns, uint64_t *entry_charged_ns, sac_err *err);

/* The entries of the Step in flight, API 0.2: what the daemon needs for the grader's logs besides the tokens. Entry i is
 * entry i of the request. Valid from sac_dev_step_begin to sac_dev_step_end of that Step; never touches the device. */
typedef struct sac_entry_info {
    uint64_t seq;                /* sequence handle */
    uint64_t seed;               /* the sampling seed bound to the sequence (OpenSeq; used when temperature > 0) */
    uint64_t model_version_id;   /* mv of 3.2: sac_version_id("model", ...) of the sequence's model */
    uint64_t lora_version_id;    /* lv of 3.2: sac_version_id("lora", ...) of its adapter, 0 without one */
    uint32_t tag_id;             /* the dense tag id of the sequence (sac_dev_tag_at gives the name) */
    sac_model_t model;           /* model handle */
    sac_lora_t lora;             /* adapter handle, 0 without one */
    uint32_t reserved0;
    float temperature;           /* the sampling parameters of the sequence, binary32 */
    float top_p;
} sac_entry_info;

/* Writes min(cap, n) items for the n entries of the Step with this step_id and sets *n to n. FAILED_PRECONDITION
 * (reason UNSPECIFIED) if that Step is not the one in flight. */
SAC_API int32_t sac_dev_step_entries(const sac_device *d, uint64_t step_id, sac_entry_info *out, uint32_t cap, uint32_t *n,
                                     sac_err *err);

/* sac_dev_step_begin followed by sac_dev_step_end(d, out->step_id, 1, out->t_step_ns, NULL, err).
 * For the oracle and for tests. */
SAC_API int32_t sac_dev_step(sac_device *d, const sac_step_in *in, sac_step_out *out, sac_err *err);

/* ============================================================================================
 * 9. Faults and reset
 * ========================================================================================== */

/* Effect of an injected DEVICE_ERROR: drops the operation in flight (a step as sac_dev_step_end
 * with completed = 0, a load as sac_dev_load_end with completed = 0, so the model never appears),
 * frees every block (initial stack), closes every sequence, releases every export and drops every import in flight (7.1),
 * destroys all slot contents, and puts the device in state FAULTED. Until sac_dev_reset every call that changes state returns
 * DEVICE_ERROR/FAULTED. The epoch does not change. Counts device_errors_total. A second call
 * while the device is already faulted changes nothing. */
SAC_API int32_t sac_dev_fault(sac_device *d);

/* Recovery: like sac_dev_fault (without counting an error; the exports are released and the imports in flight dropped),
 * then state READY, epoch + 1 (an epoch
 * that would wrap to 0 becomes 1: 0 means "do not check" in sac_dev_free_blocks) and resets_total
 * + 1. Models and adapters stay loaded; counters and per-tag accounting stay. Never fails except for INTERNAL. */
SAC_API int32_t sac_dev_reset(sac_device *d, sac_err *err);

/* ============================================================================================
 * 10. Accounting
 * ========================================================================================== */

enum { SAC_TAG_REQUEST = 0, SAC_TAG_SPEC = 1, SAC_TAG_SYS = 2 };

/* Device-wide statistics: the content of GetStats for the SUT (simaccel.proto DeviceStats). The accounting
 * per request tag below (sac_tag_stats, sac_dev_get_tag_stats, sac_dev_tag_count, sac_dev_tag_at) is for
 * the grader's admin interface only: the daemon must not hand it to the SUT (the per-tag accounting is
 * what the usage the service reports is checked against, so the SUT does not get it). The device-wide counters here are the sums over all tags of
 * prefill_tokens, decode_tokens, tokens_produced and device_ns; steps_total counts each completed Step once
 * (the per-tag steps count a Step once for every tag it contains, so they add up to more). */
typedef struct sac_dev_stats {
    uint32_t struct_size;
    int32_t state;
    int32_t step_in_flight;
    uint32_t kv_blocks_total;
    uint32_t kv_blocks_allocated;
    uint32_t seqs_open;
    uint32_t tags_total;
    int32_t load_in_flight;
    uint64_t epoch;
    uint64_t steps_total;
    uint64_t prefill_tokens_total;
    uint64_t decode_tokens_total;
    uint64_t tokens_produced_total;
    uint64_t device_ns_total;
    uint64_t device_ns_spec; /* tags starting with "spec:" (also included in device_ns_total) */
    uint64_t device_ns_sys;  /* tags starting with "sys:" (also included in device_ns_total) */
    uint64_t resets_total;
    uint64_t device_errors_total;
    uint64_t busy_total;     /* step_begin calls rejected with BUSY; the daemon calls step_begin
                                for every Step, under the device lock, so the core is the single
                                source of this number */
} sac_dev_stats;

/* Accounting of one request tag. Admin plane only (see sac_dev_stats). */
typedef struct sac_tag_stats {
    uint32_t struct_size;
    int32_t known;      /* 0: the tag was never used; all counters are zero */
    uint32_t tag_id;    /* dense id in first-use order, 0, 1, 2, ... */
    int32_t tag_class;  /* SAC_TAG_* by prefix */
    uint64_t prefill_tokens;  /* n_in of PREFILL entries, sampled or not, recomputation included */
    uint64_t decode_tokens;   /* DECODE entries */
    uint64_t tokens_produced; /* entries without NO_SAMPLE (EOS counts) */
    uint64_t device_ns;
    uint64_t steps;           /* completed steps with at least one entry of the tag */
    uint32_t seqs_open;       /* gauge */
    uint32_t table_blocks;    /* gauge: sum of the table lengths of the open sequences of the tag */
} sac_tag_stats;

SAC_API int32_t sac_dev_get_stats(const sac_device *d, sac_dev_stats *out);

/* Stats of one tag by name (NUL terminated). Never fails: a name that is not a valid tag, or was
 * never used, gives known = 0. */
SAC_API int32_t sac_dev_get_tag_stats(const sac_device *d, const char *tag, sac_tag_stats *out);

/* Number of tags seen so far, and the name and stats of tag_id in [0, count). The name is
 * truncated to cap - 1 bytes and NUL terminated. NOT_FOUND for tag_id >= count. */
SAC_API uint32_t sac_dev_tag_count(const sac_device *d);
SAC_API int32_t sac_dev_tag_at(const sac_device *d, uint32_t tag_id, char *name, size_t cap,
                               sac_tag_stats *out);

/* The accounting rules, for reference (they are the contract):
 *   * only steps ended with completed != 0 count; a step that ends in DEVICE_ERROR, ABORTED or a
 *     validation error counts nothing;
 *   * a repeated Step counts again (the device did the work again);
 *   * the tag of an entry is the tag of its sequence, captured when the step began (closing the
 *     sequence while the step is in flight does not change where the step is charged); the share
 *     of the step time is entry_ns scaled to charged_ns as in sac_dev_step_end;
 *   * tag records are created by OpenSeq only, and never removed (max_tags);
 *   * counters survive Reset and faults; gauges describe the present state.
 */

/* ============================================================================================
 * Layout (frozen at the freeze). On LP64 targets (x86-64, aarch64 Linux) the sizes are:
 * ========================================================================================== */

#if UINTPTR_MAX == 0xffffffffffffffffu
SAC_STATIC_ASSERT(err, sizeof(sac_err) == 108);
SAC_STATIC_ASSERT(vocab_desc, sizeof(sac_vocab_desc) == 32);
SAC_STATIC_ASSERT(latency_params, sizeof(sac_latency_params) == 48);
SAC_STATIC_ASSERT(model_spec, sizeof(sac_model_spec) == 152);
SAC_STATIC_ASSERT(model_info, sizeof(sac_model_info) == 184);
SAC_STATIC_ASSERT(step_shape, sizeof(sac_step_shape) == 80);
SAC_STATIC_ASSERT(dev_config, sizeof(sac_dev_config) == 136);
SAC_STATIC_ASSERT(dev_info, sizeof(sac_dev_info) == 112);
SAC_STATIC_ASSERT(load_out, sizeof(sac_load_out) == 32);
SAC_STATIC_ASSERT(seq_spec, sizeof(sac_seq_spec) == 48);
SAC_STATIC_ASSERT(step_in, sizeof(sac_step_in) == 80);
SAC_STATIC_ASSERT(step_out, sizeof(sac_step_out) == 80);
SAC_STATIC_ASSERT(dev_stats, sizeof(sac_dev_stats) == 120);
SAC_STATIC_ASSERT(tag_stats, sizeof(sac_tag_stats) == 64);
SAC_STATIC_ASSERT(lora_spec, sizeof(sac_lora_spec) == 88);
SAC_STATIC_ASSERT(lora_info, sizeof(sac_lora_info) == 112);
SAC_STATIC_ASSERT(lora_load_out, sizeof(sac_lora_load_out) == 32);
SAC_STATIC_ASSERT(entry_info, sizeof(sac_entry_info) == 56);
SAC_STATIC_ASSERT(export_out, sizeof(sac_export_out) == 80);
SAC_STATIC_ASSERT(export_desc, sizeof(sac_export_desc) == 32);
SAC_STATIC_ASSERT(import_out, sizeof(sac_import_out) == 48);
SAC_STATIC_ASSERT(kv_stats, sizeof(sac_kv_stats) == 64);
SAC_STATIC_ASSERT(tag_kv_stats, sizeof(sac_tag_kv_stats) == 40);
#endif

#ifdef __cplusplus
} /* extern "C" */
#endif

#endif /* SIMACCEL_CORE_H */
