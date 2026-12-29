// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
/* Juniper engine bridge.
 *
 * Owns the SimAccel client, the tokenizer and the per-sequence block lists. Every generated token is
 * the result of a real Step RPC; nothing here computes device arithmetic. The Rust scheduler thread
 * is the only caller of the stateful functions. */
#include "bridge.h"
#include "simaccel.h"
#include "simtok.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifndef JN_MERGES
#define JN_MERGES "/opt/infracraftbench/share/simtok-v0.merges"
#endif
#define JN_DEFAULT_LORA_LOAD_NS 64000000ull

struct jn_engine {
    sa_client *client;
    simtok *tok;
    sa_model_info model;
    sa_device_info info;
    sa_error last;
    char message[256];
};

struct jn_seq {
    sa_seq_t handle;
    uint32_t *blocks;
    uint32_t n_blocks;
    uint64_t epoch;
    simtok_stream *text;
    int mapped; /* this handle has a block table, independent of decode position */
};

static void note(jn_engine *e, const char *what, int rc) {
    snprintf(e->message, sizeof e->message, "%s: %s/%s %s", what, sa_status_name(rc),
             sa_reason_name(e->last.reason), e->last.message);
}

/* GetDeviceInfo. A deployment with a large adapter catalog reports more available releases than
 * the fixed array of the C ABI holds; the library then answers SA_ERR_BUFFER and fills the first
 * entries. The engine only needs the limits, the model and the first catalog entries. */
static int refresh_info(jn_engine *e) {
    e->info.struct_size = sizeof e->info;
    int rc = sa_get_device_info(e->client, &e->info, &e->last);
    if (rc == SA_ERR_BUFFER) {
        rc = SA_OK;
    }
    if (rc) {
        note(e, "GetDeviceInfo", rc);
    }
    return rc;
}

void jn_close(jn_engine *e) {
    if (!e) {
        return;
    }
    simtok_free(e->tok);
    sa_close(e->client);
    free(e);
}

jn_engine *jn_open(const char *socket, const char *model_dir, const char *model_version,
                   char *err, size_t err_cap) {
    jn_engine *e = calloc(1, sizeof *e);
    if (!e) {
        if (err && err_cap) {
            snprintf(err, err_cap, "out of memory");
        }
        return NULL;
    }
    e->last.struct_size = sizeof e->last;
    sa_connect_options opts;
    memset(&opts, 0, sizeof opts);
    opts.struct_size = sizeof opts;
    opts.connect_timeout_ms = 5000;
    opts.call_deadline_ms = 30000;
    opts.step_deadline_ms = 10000;
    opts.load_deadline_ms = 120000;
    opts.import_deadline_ms = 120000;
    int rc = sa_connect(socket, &opts, &e->client, &e->last);
    if (rc) {
        note(e, "connect", rc);
    }
    if (!rc) {
        rc = refresh_info(e);
    }
    if (!rc) {
        rc = sa_reset(e->client, NULL, &e->last);
        if (rc) {
            note(e, "Reset", rc);
        }
    }
    if (!rc) {
        rc = sa_load_model(e->client, "sim-7b", model_version, model_dir, &e->model, NULL, NULL, &e->last);
        if (rc) {
            note(e, "LoadModel", rc);
        }
    }
    if (!rc) {
        rc = refresh_info(e);
    }
    if (!rc) {
        simtok_status status = simtok_load(JN_MERGES, &e->tok);
        if (status != SIMTOK_OK) {
            rc = -1;
            snprintf(e->message, sizeof e->message, "simtok_load failed with %d", (int)status);
        }
    }
    if (!rc && simtok_vocab_fingerprint(e->tok) != e->info.vocab_fingerprint) {
        rc = -1;
        snprintf(e->message, sizeof e->message, "tokenizer vocabulary differs from the device");
    }
    if (rc) {
        if (err && err_cap) {
            snprintf(err, err_cap, "%s", e->message);
        }
        jn_close(e);
        return NULL;
    }
    return e;
}

static uint32_t listed_loras(const jn_engine *e) {
    return e->info.n_available_loras < SA_MAX_AVAILABLE_LORAS ? e->info.n_available_loras
                                                               : SA_MAX_AVAILABLE_LORAS;
}

int jn_limits_get(jn_engine *e, jn_limits *out) {
    memset(out, 0, sizeof *out);
    out->max_batch = e->info.max_batch;
    out->max_step_tokens = e->info.max_step_tokens;
    out->max_context = e->model.max_context;
    out->eos_token = e->info.eos_token;
    out->block_tokens = e->info.block_tokens;
    out->max_loras = e->info.max_loras;
    out->n_available_loras = e->info.n_available_loras;
    out->n_available_listed = listed_loras(e);
    out->c0_ns = e->model.latency.c0_ns;
    out->c1_ns = e->model.latency.c1_ns_per_token;
    out->c2_ns = e->model.latency.c2_ns_per_pair;
    out->c3_ns = e->model.latency.c3_ns_per_seq;
    out->c4_ns = e->model.latency.c4_ns_per_ctx;
    out->c5_ns = e->model.latency.c5_ns_per_lora;
    out->lora_load_time_ns = out->n_available_listed ? e->info.available_loras[0].load_time_ns
                                                     : JN_DEFAULT_LORA_LOAD_NS;
    out->hbm_bytes = e->info.hbm_bytes;
    out->kv_block_bytes = e->info.kv_block_bytes;
    out->kv_blocks_total = e->info.kv_blocks_total;
    return 0;
}

int jn_available_lora(jn_engine *e, uint32_t index, char *lora_id, char *version, size_t cap) {
    if (index >= listed_loras(e) || cap == 0) {
        return -1;
    }
    const sa_lora_info *item = &e->info.available_loras[index];
    snprintf(lora_id, cap, "%s", item->lora_id);
    snprintf(version, cap, "%s", item->version);
    return 0;
}

int jn_loaded_loras(jn_engine *e, uint32_t *handles, char *releases, uint32_t cap, uint32_t *n) {
    int rc = refresh_info(e);
    if (rc) {
        return rc;
    }
    uint32_t count = e->info.n_loaded_loras < SA_MAX_LOADED_LORAS ? e->info.n_loaded_loras
                                                                  : SA_MAX_LOADED_LORAS;
    if (count > cap) {
        count = cap;
    }
    for (uint32_t i = 0; i < count; ++i) {
        const sa_lora_info *item = &e->info.loaded_loras[i];
        handles[i] = item->lora;
        snprintf(releases + (size_t)i * JN_RELEASE_MAX, JN_RELEASE_MAX, "%s-%s", item->lora_id,
                 item->version);
    }
    *n = count;
    return 0;
}

int jn_load_lora(jn_engine *e, const char *lora_id, const char *version, const char *path,
                 uint32_t *handle, int32_t *already, uint32_t *slots_free, int32_t *reason) {
    sa_lora_info info;
    memset(&info, 0, sizeof info);
    int32_t was_loaded = 0;
    uint32_t free_slots = 0;
    e->last.reason = 0;
    int rc = sa_load_lora(e->client, e->model.model, lora_id, version, path, &info, &was_loaded,
                          &free_slots, &e->last);
    if (reason) {
        *reason = rc ? e->last.reason : 0;
    }
    if (rc) {
        note(e, "LoadLoRA", rc);
        return rc;
    }
    if (handle) {
        *handle = info.lora;
    }
    if (already) {
        *already = was_loaded;
    }
    if (slots_free) {
        *slots_free = free_slots;
    }
    return 0;
}

int jn_unload_lora(jn_engine *e, uint32_t handle, uint32_t *slots_free, int32_t *reason) {
    uint32_t free_slots = 0;
    e->last.reason = 0;
    int rc = sa_unload_lora(e->client, handle, &free_slots, &e->last);
    if (reason) {
        *reason = rc ? e->last.reason : 0;
    }
    if (rc) {
        note(e, "UnloadLoRA", rc);
        return rc;
    }
    if (slots_free) {
        *slots_free = free_slots;
    }
    return 0;
}

int jn_tokenize(jn_engine *e, const char *const *roles, const char *const *contents,
                const size_t *lengths, size_t n, uint32_t *out, size_t cap, size_t *len) {
    simtok_message *messages = calloc(n ? n : 1, sizeof *messages);
    if (!messages) {
        return SIMTOK_ERR_ARG;
    }
    for (size_t i = 0; i < n; ++i) {
        messages[i].role = roles[i];
        messages[i].content = (const uint8_t *)contents[i];
        messages[i].content_len = lengths[i];
    }
    size_t produced = 0;
    simtok_status status = simtok_encode_chat(e->tok, messages, n, out, cap, &produced);
    free(messages);
    if (status != SIMTOK_OK) {
        return status;
    }
    if (produced > cap) {
        return SIMTOK_ERR_ARG;
    }
    *len = produced;
    return SIMTOK_OK;
}

int jn_begin(jn_engine *e, const char *tag, uint32_t lora, uint32_t tokens, float temperature,
             float top_p, uint64_t seed, jn_seq **out, int32_t *reason) {
    jn_seq *s = calloc(1, sizeof *s);
    if (!s) {
        return SA_ERR_OUT_OF_MEMORY;
    }
    uint32_t block = e->info.block_tokens ? e->info.block_tokens : 16;
    s->n_blocks = (tokens + block - 1) / block;
    if (s->n_blocks == 0) {
        s->n_blocks = 1;
    }
    s->blocks = calloc(s->n_blocks, sizeof(uint32_t));
    s->text = simtok_stream_new(e->tok);
    if (!s->blocks || !s->text) {
        free(s->blocks);
        simtok_stream_free(s->text);
        free(s);
        return SA_ERR_OUT_OF_MEMORY;
    }
    e->last.reason = 0;
    int rc = sa_alloc_blocks(e->client, s->n_blocks, s->blocks, NULL, &s->epoch, &e->last);
    if (rc) {
        note(e, "AllocBlocks", rc);
    } else {
        sa_seq_spec spec;
        memset(&spec, 0, sizeof spec);
        spec.request_tag = tag;
        spec.model = e->model.model;
        spec.lora = lora;
        spec.temperature = temperature;
        spec.top_p = top_p;
        spec.seed = seed;
        rc = sa_open_seqs(e->client, &spec, 1, &s->handle, NULL, &e->last);
        if (rc) {
            note(e, "OpenSeq", rc);
            int32_t saved = e->last.reason;
            sa_free_blocks(e->client, s->blocks, s->n_blocks, s->epoch, NULL, NULL);
            e->last.reason = saved;
        }
    }
    if (rc) {
        if (reason) {
            *reason = e->last.reason;
        }
        free(s->blocks);
        simtok_stream_free(s->text);
        free(s);
        return rc;
    }
    *out = s;
    return 0;
}

int jn_park(jn_engine *e, jn_seq *s) {
    if (!s->handle) {
        return SA_ERR_INVALID_ARGUMENT;
    }
    int rc = sa_close_seqs(e->client, &s->handle, 1, NULL, NULL, &e->last);
    if (rc) {
        note(e, "CloseSeq", rc);
        return rc;
    }
    s->handle = 0;
    s->mapped = 0;
    return SA_OK;
}

int jn_resume(jn_engine *e, jn_seq *s, const char *tag, uint32_t lora, float temperature,
              float top_p, uint64_t seed) {
    if (s->handle) {
        return SA_ERR_INVALID_ARGUMENT;
    }
    sa_seq_spec spec = {0};
    spec.request_tag = tag;
    spec.model = e->model.model;
    spec.lora = lora;
    spec.temperature = temperature;
    spec.top_p = top_p;
    spec.seed = seed;
    uint64_t epoch = 0;
    sa_seq_t handle = 0;
    int rc = sa_open_seqs(e->client, &spec, 1, &handle, &epoch, &e->last);
    if (rc) {
        note(e, "OpenSeq", rc);
        return rc;
    }
    if (epoch != s->epoch) {
        sa_close_seqs(e->client, &handle, 1, NULL, NULL, NULL);
        return SA_ERR_STALE_EPOCH;
    }
    s->handle = handle;
    return SA_OK;
}

int jn_step(jn_engine *e, const jn_entry *entries, uint32_t n, uint32_t *tokens,
            uint64_t *charged_ns, int32_t *reason) {
    if (n == 0) {
        return SA_ERR_INVALID_ARGUMENT;
    }
    uint32_t total_in = 0, total_blocks = 0;
    for (uint32_t i = 0; i < n; ++i) {
        total_in += entries[i].n_input;
        if (!entries[i].seq->mapped) {
            total_blocks += entries[i].seq->n_blocks;
        }
    }
    sa_seq_t *seq = calloc(n, sizeof *seq);
    uint32_t *flags = calloc(n, sizeof *flags);
    uint32_t *pos = calloc(n, sizeof *pos);
    uint32_t *nin = calloc(n, sizeof *nin);
    uint32_t *keep = calloc(n, sizeof *keep);
    uint32_t *append = calloc(n, sizeof *append);
    uint32_t *input = calloc(total_in ? total_in : 1, sizeof *input);
    uint32_t *blocks = calloc(total_blocks ? total_blocks : 1, sizeof *blocks);
    int rc = SA_ERR_OUT_OF_MEMORY;
    if (seq && flags && pos && nin && keep && append && input && blocks) {
        uint32_t ti = 0, bi = 0;
        for (uint32_t i = 0; i < n; ++i) {
            const jn_entry *x = &entries[i];
            seq[i] = x->seq->handle;
            flags[i] = x->flags;
            pos[i] = x->position;
            nin[i] = x->n_input;
            keep[i] = x->seq->mapped ? x->seq->n_blocks : 0;
            append[i] = x->seq->mapped ? 0 : x->seq->n_blocks;
            memcpy(input + ti, x->input, (size_t)x->n_input * sizeof *input);
            ti += x->n_input;
            if (append[i]) {
                memcpy(blocks + bi, x->seq->blocks, (size_t)append[i] * sizeof *blocks);
                bi += append[i];
            }
        }
        sa_step_in in;
        memset(&in, 0, sizeof in);
        in.struct_size = sizeof in;
        in.n = n;
        in.seq = seq;
        in.flags = flags;
        in.pos = pos;
        in.n_in = nin;
        in.keep = keep;
        in.n_append = append;
        in.in_tokens = input;
        in.append_blocks = blocks;
        in.n_in_tokens = total_in;
        in.n_append_blocks = total_blocks;
        sa_step_out out;
        memset(&out, 0, sizeof out);
        out.struct_size = sizeof out;
        out.token_capacity = n;
        out.token = tokens;
        e->last.reason = 0;
        rc = sa_step(e->client, &in, &out, &e->last);
        if (rc) {
            note(e, "Step", rc);
            if (reason) {
                *reason = e->last.reason;
            }
        } else {
            for (uint32_t i = 0; i < n; ++i) {
                entries[i].seq->mapped = 1;
            }
            if (charged_ns) {
                *charged_ns = out.t_step_ns;
            }
        }
    }
    free(seq);
    free(flags);
    free(pos);
    free(nin);
    free(keep);
    free(append);
    free(input);
    free(blocks);
    return rc;
}

size_t jn_text(jn_seq *s, uint32_t token, int finish, uint8_t *out, size_t cap) {
    size_t n = 0, total = 0;
    const uint8_t *piece = simtok_stream_push(s->text, token, &n);
    if (n <= cap) {
        memcpy(out, piece, n);
    }
    total = n;
    if (finish) {
        piece = simtok_stream_finish(s->text, &n);
        if (total + n <= cap) {
            memcpy(out + total, piece, n);
        }
        total += n;
    }
    return total;
}

void jn_end(jn_engine *e, jn_seq *s) {
    if (!s) {
        return;
    }
    if (s->handle) {
        sa_close_seqs(e->client, &s->handle, 1, NULL, NULL, NULL);
    }
    sa_free_blocks(e->client, s->blocks, s->n_blocks, s->epoch, NULL, NULL);
    simtok_stream_free(s->text);
    free(s->blocks);
    free(s);
}

int jn_reset(jn_engine *e, uint64_t *epoch) {
    sa_reset_result result;
    memset(&result, 0, sizeof result);
    result.struct_size = sizeof result;
    int rc = sa_reset(e->client, &result, &e->last);
    if (rc) {
        note(e, "Reset", rc);
    } else if (epoch) {
        *epoch = result.epoch;
    }
    return rc;
}

int jn_epoch(jn_engine *e, uint64_t *epoch, int32_t *state) {
    sa_device_stats stats;
    memset(&stats, 0, sizeof stats);
    stats.struct_size = sizeof stats;
    int rc = sa_get_stats(e->client, &stats, &e->last);
    if (rc) {
        note(e, "GetStats", rc);
        return rc;
    }
    if (epoch) {
        *epoch = stats.epoch;
    }
    if (state) {
        *state = stats.state;
    }
    return 0;
}

const char *jn_last_error(jn_engine *e) {
    return e ? e->message : "no engine";
}

int jn_definite(int status) {
    return sa_status_is_definite(status);
}
