// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
/* simtok.h - simtok C ABI (libsimtok.so), tokenizer version 0.
 *
 * simtok is the benchmark's tokenizer: a 32768-entry byte-level BPE with 16 special tokens and a
 * fixed chat template. This header is the C interface of the reference library; the exact
 * definitions (pre-tokenizer, merge order, chat template, UTF-8 handling, test vectors) are in
 * tokenizer.md and are normative. Python (module `simtok`) and TypeScript (package `simtok`)
 * reference implementations have the same functions under the names given in tokenizer.md.
 *
 * Conventions
 *
 *   Strings     Text is passed as (pointer, length) UTF-8 bytes, not NUL terminated, unless a
 *               parameter says "NUL terminated". The library does not validate UTF-8 on input:
 *               it tokenizes bytes.
 *   Sizes       Functions that write into a caller buffer return the number of items the result
 *               needs, like snprintf. If the result is larger than `cap` only `cap` items were
 *               written; call again with a larger buffer. A call with cap = 0 and out = NULL
 *               just measures.
 *   Memory      Everything is caller-allocated, except the handles created by simtok_load /
 *               simtok_stream_new, which are freed by the matching *_free. simtok_free(NULL) and
 *               simtok_stream_free(NULL) do nothing. A simtok_stream points into the simtok
 *               handle it was created from: free every stream before simtok_free.
 *   Threads     A simtok handle is immutable after loading and may be used by any number of
 *               threads. A simtok_stream is per request and must not be used concurrently.
 */
#ifndef SIMTOK_H
#define SIMTOK_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#if defined(__GNUC__) || defined(__clang__)
#define SIMTOK_API __attribute__((visibility("default")))
#else
#define SIMTOK_API
#endif

#define SIMTOK_VERSION_MAJOR 0
#define SIMTOK_VERSION_MINOR 1

typedef int32_t simtok_status;
enum {
    SIMTOK_OK = 0,
    SIMTOK_ERR_IO = 1,      /* the merges file cannot be read */
    SIMTOK_ERR_FORMAT = 2,  /* the merges file is malformed (tokenizer.md, "Merges file") */
    SIMTOK_ERR_ARG = 3,     /* NULL or inconsistent argument */
    SIMTOK_ERR_ROLE = 4     /* chat role other than "system", "user", "assistant" */
};

/* Token ids that the format fixes for every simtok v0 vocabulary. */
enum {
    SIMTOK_PAD = 0,
    SIMTOK_BOS = 1,
    SIMTOK_EOS = 2,
    SIMTOK_UNK = 3,        /* reserved, never produced */
    SIMTOK_SYSTEM = 4,
    SIMTOK_USER = 5,
    SIMTOK_ASSISTANT = 6,
    SIMTOK_END = 7,        /* end of a chat message */
    SIMTOK_N_SPECIAL = 16, /* ids 0..15 are special; 8..15 are reserved */
    SIMTOK_BYTE_BASE = 16, /* the single-byte token of byte b has id 16 + b */
    SIMTOK_VOCAB_SIZE = 32768
};

typedef struct simtok simtok;

/* Loads a vocabulary from a merges file (tokenizer.md, "Merges file"). */
SIMTOK_API simtok_status simtok_load(const char *merges_path, simtok **out);
/* Same, from memory (the whole file). */
SIMTOK_API simtok_status simtok_load_memory(const void *data, size_t len, simtok **out);
SIMTOK_API void simtok_free(simtok *t); /* NULL is allowed */

SIMTOK_API uint32_t simtok_vocab_size(const simtok *t);
SIMTOK_API uint32_t simtok_n_special(const simtok *t);

/* Fingerprint of the vocabulary, the same value as sac_vocab_fingerprint of the device core and
 * as GetDeviceInfoResponse.vocab_fingerprint of the daemon (definition in tokenizer.md). */
SIMTOK_API uint64_t simtok_vocab_fingerprint(const simtok *t);

/* The bytes of token `id`: *ptr points into the table and stays valid until simtok_free; returns
 * the length (0 for special tokens; *ptr is then still a valid non-NULL pointer, to be read for 0
 * bytes). Returns (size_t)-1 and leaves *ptr alone if id is out of range. */
SIMTOK_API size_t simtok_token_bytes(const simtok *t, uint32_t id, const uint8_t **ptr);

/* Encodes text bytes with the pre-tokenizer and BPE of tokenizer.md. No special tokens are
 * added or recognized: the characters "<|end|>" in the text are ordinary text. Returns the
 * number of tokens. */
SIMTOK_API size_t simtok_encode(const simtok *t, const uint8_t *text, size_t len, uint32_t *out,
                                size_t cap);

typedef struct simtok_message {
    const char *role;          /* NUL terminated: "system", "user" or "assistant" */
    const uint8_t *content;
    size_t content_len;
} simtok_message;

/* Applies the chat template and tokenizes: BOS, then for every message its role token, the
 * encoded content and END, then the ASSISTANT token that opens the reply. The number of tokens
 * is the prompt_tokens of a request. *n_out receives the number of tokens (like the return value
 * of simtok_encode); the function returns SIMTOK_ERR_ROLE for an unknown role. */
SIMTOK_API simtok_status simtok_encode_chat(const simtok *t, const simtok_message *messages,
                                            size_t n_messages, uint32_t *out, size_t cap,
                                            size_t *n_out);

/* Concatenates the bytes of the tokens. Special tokens and ids >= vocab size contribute no bytes.
 * Returns the number of bytes. The result is not necessarily valid UTF-8 (a token may end inside a
 * character). */
SIMTOK_API size_t simtok_decode(const simtok *t, const uint32_t *ids, size_t n, uint8_t *out,
                                size_t cap);

/* WHATWG UTF-8 decode with replacement of a complete byte string, re-encoded as UTF-8: the
 * result is valid UTF-8 in which every maximal subpart of an ill-formed sequence is one U+FFFD
 * (3 bytes). Returns the number of bytes, at most 3 * len. */
SIMTOK_API size_t simtok_utf8_decode(const uint8_t *in, size_t len, uint8_t *out, size_t cap);

/* Incremental decoder for streaming: feed the generated tokens one by one and send what comes
 * out. A token that ends in the middle of a UTF-8 character does not produce that character yet:
 * the incomplete bytes are held back until the character is complete, or until the next byte
 * shows that it never will be (then one U+FFFD is produced for them). With no stop strings, the
 * concatenation of all outputs, plus the output of simtok_stream_finish, equals
 * simtok_utf8_decode of the concatenated token bytes. With stop strings the stream also holds back
 * text that may still become a stop string and ends at the first stop (tokenizer.md, section 6.2).
 * The text of the token that ends the generation (EOS, the max_tokens-th token, the token that
 * completes a stop string) belongs to the event of that token: the caller appends the output of
 * simtok_stream_finish to it. */
typedef struct simtok_stream simtok_stream;

SIMTOK_API simtok_stream *simtok_stream_new(const simtok *t);
SIMTOK_API void simtok_stream_free(simtok_stream *s); /* NULL is allowed */
SIMTOK_API void simtok_stream_reset(simtok_stream *s); /* also clears the stop strings */

/* Sets the stop strings of the stream (tokenizer.md, section 6.2). Call it right after
 * simtok_stream_new or simtok_stream_reset, before the first push. stops[i] points to lens[i] bytes
 * of valid UTF-8, 1 <= lens[i] <= 32; n <= 4; n = 0 clears. SIMTOK_ERR_ARG on a violation or if the
 * stream has been used. */
SIMTOK_API simtok_status simtok_stream_set_stops(simtok_stream *s, const uint8_t *const *stops,
                                                 const size_t *lens, size_t n);

/* 1 if a stop string has completed (the stream is then over: later pushes and finish return
 * nothing), else 0. */
SIMTOK_API int simtok_stream_stopped(const simtok_stream *s);

/* Feeds one token. Returns a pointer to the UTF-8 text that is ready (possibly empty, *len = 0)
 * valid until the next call on this stream; the pointer is never NULL, and for an empty result it
 * points at a zero byte. When this token completes a stop string, the text is what precedes the
 * stop string and was not released yet, and simtok_stream_stopped is 1 afterwards. Token ids >=
 * vocab size and special tokens feed no bytes. */
SIMTOK_API const uint8_t *simtok_stream_push(simtok_stream *s, uint32_t id, size_t *len);

/* Ends the stream after EOS or after the last token of a length-limited generation: returns the
 * text that was held back as a possible stop string, followed by one U+FFFD if bytes of an
 * incomplete character are held back. After a stop it returns nothing. Same pointer rules. */
SIMTOK_API const uint8_t *simtok_stream_finish(simtok_stream *s, size_t *len);

#ifdef __cplusplus
} /* extern "C" */
#endif

#endif /* SIMTOK_H */
