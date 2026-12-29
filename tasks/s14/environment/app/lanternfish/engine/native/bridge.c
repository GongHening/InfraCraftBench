// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
/* Lanternfish engine bridge.
 *
 * Owns the SimAccel client and the simtok tokenizer for one device and exposes a small, flat C
 * API to the Rust engine (src/device.rs). Every generated token comes from an actual sa_step call;
 * this file computes no token and implements no accelerator arithmetic. Calls are made from the
 * engine's single device thread, so no locking is needed here.
 */
#include "simaccel.h"
#include "simtok.h"

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct lfb_engine {
    sa_client *client;
    simtok *tok;
    sa_device_info info;
    sa_model_info model;
    sa_error last;
    uint64_t epoch;
    char message[256];
} lfb_engine;

typedef struct lfb_text {
    simtok_stream *stream;
} lfb_text;

static void remember(lfb_engine *e, const char *what) {
    snprintf(e->message, sizeof(e->message), "%s: %s [%s/%s]", what, e->last.message,
             sa_status_name(e->last.code), sa_reason_name(e->last.reason));
}

lfb_engine *lfb_open(const char *socket, const char *model_id, const char *version, const char *path,
                     const char *merges, char *err, size_t errcap) {
    lfb_engine *e = calloc(1, sizeof(*e));
    if (!e) {
        snprintf(err, errcap, "out of memory");
        return NULL;
    }
    e->last.struct_size = sizeof(e->last);
    e->info.struct_size = sizeof(e->info);
    sa_connect_options opts;
    memset(&opts, 0, sizeof(opts));
    opts.struct_size = sizeof(opts);
    opts.connect_timeout_ms = 5000;
    /* State-changing calls wait behind a Step; t_step_max_ns of sim-7b is about 3 s. */
    opts.call_deadline_ms = 30000;
    opts.step_deadline_ms = 30000;
    opts.load_deadline_ms = 120000;
    opts.import_deadline_ms = 120000;
    sa_reset_result reset;
    memset(&reset, 0, sizeof(reset));
    reset.struct_size = sizeof(reset);
    sa_status_t rc = sa_connect(socket, &opts, &e->client, &e->last);
    if (rc == SA_OK) rc = sa_reset(e->client, &reset, &e->last);
    if (rc == SA_OK) rc = sa_load_model(e->client, model_id, version, path, &e->model, NULL, NULL, &e->last);
    if (rc == SA_OK) rc = sa_get_device_info(e->client, &e->info, &e->last);
    if (rc != SA_OK) {
        snprintf(err, errcap, "device initialisation failed: %s [%s]", e->last.message, sa_status_name(rc));
        sa_close(e->client);
        free(e);
        return NULL;
    }
    e->epoch = e->info.epoch;
    if (simtok_load(merges, &e->tok) != SIMTOK_OK) {
        snprintf(err, errcap, "cannot load the simtok vocabulary %s", merges);
        sa_close(e->client);
        free(e);
        return NULL;
    }
    if (simtok_vocab_fingerprint(e->tok) != e->info.vocab_fingerprint) {
        snprintf(err, errcap, "simtok vocabulary does not match the device");
        simtok_free(e->tok);
        sa_close(e->client);
        free(e);
        return NULL;
    }
    snprintf(e->message, sizeof(e->message), "ok");
    return e;
}

uint32_t lfb_param(const lfb_engine *e, uint32_t which) {
    switch (which) {
    case 0: return e->info.max_batch;
    case 1: return e->info.max_step_tokens;
    case 2: return e->model.max_context;
    case 3: return e->info.eos_token;
    case 4: return e->info.block_tokens;
    case 5: return e->info.kv_blocks_total;
    case 6: return e->info.max_open_seqs;
    default: return 0;
    }
}

uint64_t lfb_epoch(const lfb_engine *e) { return e->epoch; }

int lfb_definite(int code) { return sa_status_is_definite((sa_status_t)code); }

const char *lfb_last_error(const lfb_engine *e) { return e->message; }

int lfb_tokenize(lfb_engine *e, const char *const *roles, const uint8_t *const *contents, const size_t *lens,
                 size_t n, uint32_t *out, size_t cap, size_t *n_out) {
    simtok_message *messages = calloc(n ? n : 1, sizeof(*messages));
    if (!messages) {
        snprintf(e->message, sizeof(e->message), "out of memory");
        return SA_ERR_CLIENT;
    }
    for (size_t i = 0; i < n; ++i) {
        messages[i].role = roles[i];
        messages[i].content = contents[i];
        messages[i].content_len = lens[i];
    }
    simtok_status st = simtok_encode_chat(e->tok, messages, n, out, cap, n_out);
    free(messages);
    if (st != SIMTOK_OK) {
        snprintf(e->message, sizeof(e->message), "chat template rejected the messages (simtok %d)", (int)st);
        return SA_ERR_INVALID_ARGUMENT;
    }
    return SA_OK;
}

int lfb_alloc(lfb_engine *e, uint32_t n, uint32_t *blocks) {
    uint64_t epoch = 0;
    sa_status_t rc = sa_alloc_blocks(e->client, n, blocks, NULL, &epoch, &e->last);
    if (rc != SA_OK) {
        remember(e, "AllocBlocks");
        return rc;
    }
    e->epoch = epoch;
    return SA_OK;
}

int lfb_free(lfb_engine *e, const uint32_t *blocks, uint32_t n) {
    if (n == 0) return SA_OK;
    sa_status_t rc = sa_free_blocks(e->client, blocks, n, e->epoch, NULL, &e->last);
    if (rc != SA_OK) remember(e, "FreeBlocks");
    return rc;
}

int lfb_open_seq(lfb_engine *e, const char *tag, float temperature, float top_p, uint64_t seed, uint64_t *seq) {
    sa_seq_spec spec;
    memset(&spec, 0, sizeof(spec));
    spec.request_tag = tag;
    spec.model = e->model.model;
    spec.lora = 0;
    spec.temperature = temperature;
    spec.top_p = top_p;
    spec.seed = seed;
    sa_seq_t handle = 0;
    sa_status_t rc = sa_open_seqs(e->client, &spec, 1, &handle, NULL, &e->last);
    if (rc != SA_OK) {
        remember(e, "OpenSeq");
        return rc;
    }
    *seq = handle;
    return SA_OK;
}

int lfb_close_seq(lfb_engine *e, uint64_t seq) {
    sa_seq_t handle = seq;
    sa_status_t rc = sa_close_seqs(e->client, &handle, 1, NULL, NULL, &e->last);
    if (rc != SA_OK) remember(e, "CloseSeq");
    return rc;
}

int lfb_step(lfb_engine *e, uint32_t n, const uint64_t *seqs, const uint32_t *flags, const uint32_t *pos,
             const uint32_t *n_in, const uint32_t *keep, const uint32_t *n_append, const uint32_t *in_tokens,
             uint32_t n_in_tokens, const uint32_t *append_blocks, uint32_t n_append_blocks, uint32_t *out_tokens) {
    sa_step_in in;
    memset(&in, 0, sizeof(in));
    in.struct_size = sizeof(in);
    in.n = n;
    in.seq = (const sa_seq_t *)seqs;
    in.flags = flags;
    in.pos = pos;
    in.n_in = n_in;
    in.keep = keep;
    in.n_append = n_append;
    in.in_tokens = in_tokens;
    in.append_blocks = append_blocks;
    in.n_in_tokens = n_in_tokens;
    in.n_append_blocks = n_append_blocks;
    sa_step_out out;
    memset(&out, 0, sizeof(out));
    out.struct_size = sizeof(out);
    out.token_capacity = n;
    out.token = out_tokens;
    sa_status_t rc = sa_step(e->client, &in, &out, &e->last);
    if (rc != SA_OK) {
        remember(e, "Step");
        return rc;
    }
    e->epoch = out.epoch;
    return SA_OK;
}

int lfb_reset(lfb_engine *e) {
    sa_reset_result reset;
    memset(&reset, 0, sizeof(reset));
    reset.struct_size = sizeof(reset);
    sa_status_t rc = sa_reset(e->client, &reset, &e->last);
    if (rc != SA_OK) {
        remember(e, "Reset");
        return rc;
    }
    e->epoch = reset.epoch;
    return SA_OK;
}

lfb_text *lfb_text_new(lfb_engine *e) {
    lfb_text *t = calloc(1, sizeof(*t));
    if (!t) return NULL;
    t->stream = simtok_stream_new(e->tok);
    if (!t->stream) {
        free(t);
        return NULL;
    }
    return t;
}

/* Returns the number of bytes of text that the token releases (plus the held-back tail when
 * finish != 0). The bytes are copied only if they fit; callers pass a 64 KiB buffer. */
size_t lfb_text_push(lfb_text *t, uint32_t token, int finish, uint8_t *out, size_t cap) {
    size_t n = 0, total = 0;
    const uint8_t *p = simtok_stream_push(t->stream, token, &n);
    if (n <= cap) memcpy(out, p, n);
    total = n;
    if (finish) {
        p = simtok_stream_finish(t->stream, &n);
        if (total + n <= cap) memcpy(out + total, p, n);
        total += n;
    }
    return total;
}

void lfb_text_free(lfb_text *t) {
    if (!t) return;
    simtok_stream_free(t->stream);
    free(t);
}
