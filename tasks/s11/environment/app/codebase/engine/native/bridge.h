// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
/* bridge.h - the small C surface that fennel-engine links against.
 *
 * The engine is written in Rust; this file keeps every libsimaccel and libsimtok call behind
 * plain structs with fixed layouts (mirrored in src/ffi.rs). Nothing here computes tokens:
 * all generation is real SimAccel Step work, all text is libsimtok's stream decoder.
 */
#ifndef FENNEL_BRIDGE_H
#define FENNEL_BRIDGE_H

#include <stddef.h>
#include <stdint.h>

typedef struct fx_error {
    int32_t code;        /* SA_ERR_* or SIMTOK_ERR_* (tokenizer calls), 0 on success */
    int32_t reason;      /* SA_REASON_* */
    int32_t definite;    /* sa_status_is_definite(code) */
    int32_t grpc;        /* gRPC status for transport failures */
    char message[160];
} fx_error;

typedef struct fx_info {
    uint32_t block_tokens;
    uint32_t kv_blocks_total;
    uint32_t eos_token;
    uint32_t max_batch;
    uint32_t max_step_tokens;
    uint32_t max_context;
    uint32_t max_list_items;
    uint32_t kv_transfer;          /* 1 if the device reports the capability */
    uint32_t max_exports;
    uint32_t max_imports;
    uint32_t max_export_blocks;
    uint32_t max_import_blocks;
    uint64_t epoch;
    uint64_t kv_block_bytes;
    uint64_t t_step_max_ns;
    uint64_t link_bandwidth;
    uint64_t link_latency_ns;
    uint64_t vocab_fingerprint;
    double c0, c1, c2, c3, c4;
    uint32_t model_loaded;         /* 1 if sim-7b-v1 is loaded */
    uint32_t reserved;
} fx_info;

typedef struct fx_stats {
    int32_t state;
    uint32_t kv_blocks_total;
    uint32_t kv_blocks_allocated;
    uint32_t seqs_open;
    uint32_t exports_open;
    uint32_t imports_in_flight;
    int32_t link_up;
    int32_t step_in_flight;
    uint64_t epoch;
    uint64_t step_in_flight_age_ns;
} fx_stats;

/* One Step entry; the token and block columns are passed separately (concatenated). */
typedef struct fx_entry {
    uint64_t seq;
    uint32_t flags;      /* 1 PREFILL, 2 NO_SAMPLE */
    uint32_t pos;
    uint32_t n_in;
    uint32_t keep;
    uint32_t n_append;
    uint32_t reserved;
} fx_entry;

typedef struct fx_engine fx_engine;
typedef struct fx_tok fx_tok;
typedef struct fx_text fx_text;

/* Device */
fx_engine *fx_open(const char *socket_path, fx_error *err);
void fx_close(fx_engine *e);
int fx_device_info(fx_engine *e, const char *family, const char *version, fx_info *out, fx_error *err);
int fx_load_model(fx_engine *e, const char *family, const char *version, const char *path, fx_error *err);
int fx_reset(fx_engine *e, uint64_t *epoch, fx_error *err);
int fx_stats_read(fx_engine *e, fx_stats *out, fx_error *err);
int fx_alloc(fx_engine *e, uint32_t n, uint32_t *out_blocks, uint32_t *blocks_free, uint64_t *epoch, fx_error *err);
int fx_free(fx_engine *e, const uint32_t *blocks, uint32_t n, uint64_t expect_epoch, uint32_t *blocks_free, fx_error *err);
int fx_open_seq(fx_engine *e, const char *tag, float temperature, float top_p, uint64_t seed, uint64_t *seq,
                uint64_t *epoch, fx_error *err);
int fx_close_seqs(fx_engine *e, const uint64_t *seqs, uint32_t n, fx_error *err);
int fx_step(fx_engine *e, const fx_entry *entries, uint32_t n, const uint32_t *tokens, uint32_t n_tokens,
            const uint32_t *append, uint32_t n_append, uint32_t *out_tokens, uint64_t *t_step_ns, fx_error *err);

/* KV transfer (interface 0.3). Added for the disaggregation pilot. */
int fx_export(fx_engine *e, uint64_t seq, const uint32_t *blocks, uint32_t n, char *handle, size_t handle_cap,
              uint64_t *export_id, uint64_t *bytes, fx_error *err);
int fx_import(fx_engine *e, uint64_t seq, const char *handle, const uint32_t *blocks, uint32_t n,
              uint64_t *t_xfer_ns, uint64_t *bytes, fx_error *err);
int fx_release(fx_engine *e, const char *const *handles, uint32_t n, uint32_t *released, fx_error *err);

/* Tokenizer and text streams */
fx_tok *fx_tok_load(const char *merges_path, fx_error *err);
void fx_tok_free(fx_tok *t);
uint64_t fx_tok_fingerprint(const fx_tok *t);
int fx_tok_chat(fx_tok *t, const char *const *roles, const uint8_t *const *contents, const size_t *lens, size_t n,
                uint32_t *out, size_t cap, size_t *len, fx_error *err);
fx_text *fx_text_new(fx_tok *t);
void fx_text_free(fx_text *s);
int fx_text_set_stops(fx_text *s, const uint8_t *const *stops, const size_t *lens, size_t n);
/* Pushes one token; with finish != 0 also flushes. Returns the number of bytes of text (may exceed cap:
 * then nothing is copied and the caller retries with a larger buffer). *stopped is 1 when a stop string
 * completed with this token. */
size_t fx_text_push(fx_text *s, uint32_t token, int32_t finish, uint8_t *out, size_t cap, int32_t *stopped);

#endif
