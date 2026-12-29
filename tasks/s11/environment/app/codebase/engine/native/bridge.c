// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
/* bridge.c - fennel-engine's ownership adapter over libsimaccel (C ABI 0.3) and libsimtok.
 *
 * Every function returns 0 on success or the SimAccel/simtok status code, and fills fx_error.
 * Arrays are caller-owned. The client handle is thread safe (simaccel.h); the tokenizer is not
 * documented as such, so the Rust side serialises encode calls.
 */
#include "bridge.h"
#include "simaccel.h"
#include "simtok.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

struct fx_engine {
    sa_client *client;
    sa_model_t model;
    uint32_t block_tokens;
};

struct fx_tok {
    simtok *tok;
};

struct fx_text {
    simtok_stream *stream;
};

static void clear_error(fx_error *err) {
    if (!err) return;
    memset(err, 0, sizeof(*err));
}

static int fail(fx_error *err, sa_status_t code, const sa_error *src) {
    if (err) {
        err->code = code;
        err->reason = src ? src->reason : 0;
        err->definite = sa_status_is_definite(code);
        err->grpc = src ? src->grpc_code : 0;
        if (src) {
            snprintf(err->message, sizeof(err->message), "%s/%s: %s", sa_status_name(code),
                     sa_reason_name(src->reason), src->message);
        } else {
            snprintf(err->message, sizeof(err->message), "%s", sa_status_name(code));
        }
    }
    return code;
}

static int fail_text(fx_error *err, int32_t code, const char *message) {
    if (err) {
        err->code = code;
        err->reason = 0;
        err->definite = 1;
        err->grpc = 0;
        snprintf(err->message, sizeof(err->message), "%s", message);
    }
    return code;
}

fx_engine *fx_open(const char *socket_path, fx_error *err) {
    clear_error(err);
    fx_engine *e = calloc(1, sizeof(*e));
    if (!e) {
        fail_text(err, SA_ERR_CLIENT, "out of memory");
        return NULL;
    }
    sa_connect_options opts;
    memset(&opts, 0, sizeof(opts));
    opts.struct_size = sizeof(opts);
    opts.connect_timeout_ms = 5000;
    opts.call_deadline_ms = 30000;   /* above t_step_max of sim-7b (3.0 s) with margin */
    opts.step_deadline_ms = 10000;
    opts.load_deadline_ms = 120000;
    opts.flags = 0;
    opts.import_deadline_ms = 0;      /* library default */
    sa_error se = {sizeof se};
    sa_status_t rc = sa_connect(socket_path, &opts, &e->client, &se);
    if (rc != SA_OK) {
        fail(err, rc, &se);
        free(e);
        return NULL;
    }
    return e;
}

void fx_close(fx_engine *e) {
    if (!e) return;
    sa_close(e->client);
    free(e);
}

static int has_capability(const sa_device_info *info, const char *name) {
    uint32_t n = info->n_capabilities < SA_MAX_CAPABILITIES ? info->n_capabilities : SA_MAX_CAPABILITIES;
    for (uint32_t i = 0; i < n; ++i) {
        if (strncmp(info->capabilities[i], name, SA_CAPABILITY_MAX) == 0) return 1;
    }
    return 0;
}

int fx_device_info(fx_engine *e, const char *family, const char *version, fx_info *out, fx_error *err) {
    clear_error(err);
    sa_device_info *info = calloc(1, sizeof(*info));
    if (!info) return fail_text(err, SA_ERR_CLIENT, "out of memory");
    info->struct_size = sizeof(*info);
    sa_error se = {sizeof se};
    sa_status_t rc = sa_get_device_info(e->client, info, &se);
    if (rc != SA_OK && rc != SA_ERR_BUFFER) {
        free(info);
        return fail(err, rc, &se);
    }
    memset(out, 0, sizeof(*out));
    out->block_tokens = info->block_tokens;
    out->kv_blocks_total = info->kv_blocks_total;
    out->eos_token = info->eos_token;
    out->max_batch = info->max_batch;
    out->max_step_tokens = info->max_step_tokens;
    out->max_list_items = info->max_list_items;
    out->kv_transfer = (uint32_t)has_capability(info, "kv_transfer");
    out->max_exports = info->max_exports;
    out->max_imports = info->max_imports;
    out->max_export_blocks = info->max_export_blocks;
    out->max_import_blocks = info->max_import_blocks;
    out->epoch = info->epoch;
    out->kv_block_bytes = info->kv_block_bytes;
    out->link_bandwidth = info->link_bandwidth_bytes_per_s;
    out->link_latency_ns = info->link_latency_ns;
    out->vocab_fingerprint = info->vocab_fingerprint;
    e->block_tokens = info->block_tokens;
    e->model = 0;
    uint32_t loaded = info->n_loaded < SA_MAX_LOADED_MODELS ? info->n_loaded : SA_MAX_LOADED_MODELS;
    for (uint32_t i = 0; i < loaded; ++i) {
        const sa_model_info *m = &info->loaded[i];
        if (strncmp(m->model_id, family, SA_NAME_MAX) == 0 && strncmp(m->version, version, SA_NAME_MAX) == 0) {
            e->model = m->model;
            out->model_loaded = 1;
            out->max_context = m->max_context;
            out->t_step_max_ns = m->t_step_max_ns;
            out->c0 = m->latency.c0_ns;
            out->c1 = m->latency.c1_ns_per_token;
            out->c2 = m->latency.c2_ns_per_pair;
            out->c3 = m->latency.c3_ns_per_seq;
            out->c4 = m->latency.c4_ns_per_ctx;
        }
    }
    free(info);
    return SA_OK;
}

int fx_load_model(fx_engine *e, const char *family, const char *version, const char *path, fx_error *err) {
    clear_error(err);
    sa_model_info model;
    memset(&model, 0, sizeof(model));
    int32_t already = 0;
    uint32_t total = 0;
    sa_error se = {sizeof se};
    sa_status_t rc = sa_load_model(e->client, family, version, path, &model, &already, &total, &se);
    if (rc != SA_OK) return fail(err, rc, &se);
    e->model = model.model;
    return SA_OK;
}

int fx_reset(fx_engine *e, uint64_t *epoch, fx_error *err) {
    clear_error(err);
    sa_reset_result result;
    memset(&result, 0, sizeof(result));
    result.struct_size = sizeof(result);
    sa_error se = {sizeof se};
    sa_status_t rc = sa_reset(e->client, &result, &se);
    if (rc != SA_OK) return fail(err, rc, &se);
    if (epoch) *epoch = result.epoch;
    return SA_OK;
}

int fx_stats_read(fx_engine *e, fx_stats *out, fx_error *err) {
    clear_error(err);
    sa_device_stats stats;
    memset(&stats, 0, sizeof(stats));
    stats.struct_size = sizeof(stats);
    sa_error se = {sizeof se};
    sa_status_t rc = sa_get_stats(e->client, &stats, &se);
    if (rc != SA_OK) return fail(err, rc, &se);
    out->state = stats.state;
    out->kv_blocks_total = stats.kv_blocks_total;
    out->kv_blocks_allocated = stats.kv_blocks_allocated;
    out->seqs_open = stats.seqs_open;
    out->exports_open = stats.exports_open;
    out->imports_in_flight = stats.imports_in_flight;
    out->link_up = stats.link_up;
    out->step_in_flight = stats.step_in_flight;
    out->epoch = stats.epoch;
    out->step_in_flight_age_ns = stats.step_in_flight_age_ns;
    return SA_OK;
}

int fx_alloc(fx_engine *e, uint32_t n, uint32_t *out_blocks, uint32_t *blocks_free, uint64_t *epoch, fx_error *err) {
    clear_error(err);
    sa_error se = {sizeof se};
    sa_status_t rc = sa_alloc_blocks(e->client, n, out_blocks, blocks_free, epoch, &se);
    if (rc != SA_OK) return fail(err, rc, &se);
    return SA_OK;
}

int fx_free(fx_engine *e, const uint32_t *blocks, uint32_t n, uint64_t expect_epoch, uint32_t *blocks_free,
            fx_error *err) {
    clear_error(err);
    if (n == 0) return SA_OK;
    sa_error se = {sizeof se};
    sa_status_t rc = sa_free_blocks(e->client, blocks, n, expect_epoch, blocks_free, &se);
    if (rc != SA_OK) return fail(err, rc, &se);
    return SA_OK;
}

int fx_open_seq(fx_engine *e, const char *tag, float temperature, float top_p, uint64_t seed, uint64_t *seq,
                uint64_t *epoch, fx_error *err) {
    clear_error(err);
    sa_seq_spec spec;
    memset(&spec, 0, sizeof(spec));
    spec.request_tag = tag;
    spec.model = e->model;
    spec.lora = 0;
    spec.temperature = temperature;
    spec.top_p = top_p;
    spec.seed = seed;
    sa_error se = {sizeof se};
    sa_status_t rc = sa_open_seqs(e->client, &spec, 1, seq, epoch, &se);
    if (rc != SA_OK) return fail(err, rc, &se);
    return SA_OK;
}

int fx_close_seqs(fx_engine *e, const uint64_t *seqs, uint32_t n, fx_error *err) {
    clear_error(err);
    if (n == 0) return SA_OK;
    uint32_t closed = 0, unknown = 0;
    sa_error se = {sizeof se};
    sa_status_t rc = sa_close_seqs(e->client, seqs, n, &closed, &unknown, &se);
    if (rc != SA_OK) return fail(err, rc, &se);
    return SA_OK;
}

int fx_step(fx_engine *e, const fx_entry *entries, uint32_t n, const uint32_t *tokens, uint32_t n_tokens,
            const uint32_t *append, uint32_t n_append, uint32_t *out_tokens, uint64_t *t_step_ns, fx_error *err) {
    clear_error(err);
    if (n == 0) return fail_text(err, SA_ERR_CLIENT, "empty step");
    sa_seq_t *seq = calloc(n, sizeof(sa_seq_t));
    uint32_t *cols = calloc((size_t)n * 5u, sizeof(uint32_t));
    if (!seq || !cols) {
        free(seq);
        free(cols);
        return fail_text(err, SA_ERR_CLIENT, "out of memory");
    }
    uint32_t *flags = cols, *pos = cols + n, *n_in = cols + 2u * n, *keep = cols + 3u * n, *n_app = cols + 4u * n;
    for (uint32_t i = 0; i < n; ++i) {
        seq[i] = entries[i].seq;
        flags[i] = entries[i].flags;
        pos[i] = entries[i].pos;
        n_in[i] = entries[i].n_in;
        keep[i] = entries[i].keep;
        n_app[i] = entries[i].n_append;
    }
    sa_step_in in;
    memset(&in, 0, sizeof(in));
    in.struct_size = sizeof(in);
    in.n = n;
    in.seq = seq;
    in.flags = flags;
    in.pos = pos;
    in.n_in = n_in;
    in.keep = keep;
    in.n_append = n_app;
    in.in_tokens = tokens;
    in.append_blocks = append;
    in.n_in_tokens = n_tokens;
    in.n_append_blocks = n_append;
    sa_step_out out;
    memset(&out, 0, sizeof(out));
    out.struct_size = sizeof(out);
    out.token_capacity = n;
    out.token = out_tokens;
    sa_error se = {sizeof se};
    sa_status_t rc = sa_step(e->client, &in, &out, &se);
    free(seq);
    free(cols);
    if (rc != SA_OK) return fail(err, rc, &se);
    if (t_step_ns) *t_step_ns = out.t_step_ns;
    return SA_OK;
}

int fx_export(fx_engine *e, uint64_t seq, const uint32_t *blocks, uint32_t n, char *handle, size_t handle_cap,
              uint64_t *export_id, uint64_t *bytes, fx_error *err) {
    clear_error(err);
    sa_export_result result;
    memset(&result, 0, sizeof(result));
    result.struct_size = sizeof(result);
    sa_error se = {sizeof se};
    sa_status_t rc = sa_export_kv(e->client, seq, blocks, n, &result, &se);
    if (rc != SA_OK) return fail(err, rc, &se);
    if (strlen(result.export_handle) + 1 > handle_cap) return fail_text(err, SA_ERR_BUFFER, "handle buffer");
    memcpy(handle, result.export_handle, strlen(result.export_handle) + 1);
    if (export_id) *export_id = result.export_id;
    if (bytes) *bytes = result.bytes;
    return SA_OK;
}

int fx_import(fx_engine *e, uint64_t seq, const char *handle, const uint32_t *blocks, uint32_t n,
              uint64_t *t_xfer_ns, uint64_t *bytes, fx_error *err) {
    clear_error(err);
    sa_import_result result;
    memset(&result, 0, sizeof(result));
    result.struct_size = sizeof(result);
    sa_error se = {sizeof se};
    sa_status_t rc = sa_import_kv(e->client, seq, handle, blocks, n, 1, &result, &se);
    if (rc != SA_OK) return fail(err, rc, &se);
    if (t_xfer_ns) *t_xfer_ns = result.t_xfer_ns;
    if (bytes) *bytes = result.bytes;
    return SA_OK;
}

int fx_release(fx_engine *e, const char *const *handles, uint32_t n, uint32_t *released, fx_error *err) {
    clear_error(err);
    if (n == 0) return SA_OK;
    uint32_t done = 0, unknown = 0, not_reached = 0, open = 0;
    sa_error se = {sizeof se};
    sa_status_t rc = sa_release_export(e->client, NULL, 0, handles, n, &done, &unknown, &not_reached, &open, &se);
    if (rc != SA_OK) return fail(err, rc, &se);
    if (released) *released = done + unknown;
    return SA_OK;
}

fx_tok *fx_tok_load(const char *merges_path, fx_error *err) {
    clear_error(err);
    fx_tok *t = calloc(1, sizeof(*t));
    if (!t) {
        fail_text(err, SIMTOK_ERR_ARG, "out of memory");
        return NULL;
    }
    simtok_status rc = simtok_load(merges_path, &t->tok);
    if (rc != SIMTOK_OK) {
        fail_text(err, rc, "simtok_load failed");
        free(t);
        return NULL;
    }
    return t;
}

void fx_tok_free(fx_tok *t) {
    if (!t) return;
    simtok_free(t->tok);
    free(t);
}

uint64_t fx_tok_fingerprint(const fx_tok *t) {
    return simtok_vocab_fingerprint(t->tok);
}

int fx_tok_chat(fx_tok *t, const char *const *roles, const uint8_t *const *contents, const size_t *lens, size_t n,
                uint32_t *out, size_t cap, size_t *len, fx_error *err) {
    clear_error(err);
    simtok_message *messages = calloc(n ? n : 1, sizeof(*messages));
    if (!messages) return fail_text(err, SIMTOK_ERR_ARG, "out of memory");
    for (size_t i = 0; i < n; ++i) {
        messages[i].role = roles[i];
        messages[i].content = contents[i];
        messages[i].content_len = lens[i];
    }
    simtok_status rc = simtok_encode_chat(t->tok, messages, n, out, cap, len);
    free(messages);
    if (rc != SIMTOK_OK) return fail_text(err, rc, "simtok_encode_chat failed");
    return 0;
}

fx_text *fx_text_new(fx_tok *t) {
    fx_text *s = calloc(1, sizeof(*s));
    if (!s) return NULL;
    s->stream = simtok_stream_new(t->tok);
    if (!s->stream) {
        free(s);
        return NULL;
    }
    return s;
}

void fx_text_free(fx_text *s) {
    if (!s) return;
    simtok_stream_free(s->stream);
    free(s);
}

int fx_text_set_stops(fx_text *s, const uint8_t *const *stops, const size_t *lens, size_t n) {
    return simtok_stream_set_stops(s->stream, stops, lens, n);
}

size_t fx_text_push(fx_text *s, uint32_t token, int32_t finish, uint8_t *out, size_t cap, int32_t *stopped) {
    size_t n = 0, total = 0;
    const uint8_t *p = simtok_stream_push(s->stream, token, &n);
    if (n <= cap) memcpy(out, p, n);
    total = n;
    int was_stopped = simtok_stream_stopped(s->stream);
    if (finish && !was_stopped) {
        size_t m = 0;
        const uint8_t *q = simtok_stream_finish(s->stream, &m);
        if (total + m <= cap) memcpy(out + total, q, m);
        total += m;
    }
    if (stopped) *stopped = was_stopped;
    return total;
}
