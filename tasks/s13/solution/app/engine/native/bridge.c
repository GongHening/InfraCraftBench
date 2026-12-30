// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
/* Halyard engine bridge to the SimAccel C client (interfaces/simaccel.h).
 *
 * The engine is written in Rust without bindgen; this file keeps every SimAccel struct (and its
 * struct_size bookkeeping) on the C side and exposes flat functions with plain integer and pointer
 * arguments. All device work goes through the real client library: there is no local arithmetic
 * that imitates the device. */
#include "simaccel.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct hy_device {
    sa_client *client;
    sa_error err;
} hy_device;

/* Mirrors `Info` in src/ffi.rs. */
typedef struct hy_info {
    uint32_t block_tokens;
    uint32_t kv_blocks_total;
    uint32_t eos;
    uint32_t max_batch;
    uint32_t max_step_tokens;
    uint32_t n_loaded;
    int32_t state;
    uint32_t reserved;
    uint64_t epoch;
    uint64_t vocab_fingerprint;
} hy_info;

/* Mirrors `Stats` in src/ffi.rs. */
typedef struct hy_stats {
    uint32_t kv_blocks_total;
    uint32_t kv_blocks_allocated;
    uint32_t seqs_open;
    int32_t state;
    uint64_t epoch;
    uint64_t step_in_flight_age_ns;
} hy_stats;

static void reset_error(hy_device *d) {
    memset(&d->err, 0, sizeof d->err);
    d->err.struct_size = sizeof d->err;
}

hy_device *hy_open(const char *socket_path, uint32_t step_deadline_ms) {
    hy_device *d = calloc(1, sizeof *d);
    if (!d) return NULL;
    reset_error(d);
    sa_connect_options opts;
    memset(&opts, 0, sizeof opts);
    opts.struct_size = sizeof opts;
    opts.connect_timeout_ms = 5000;
    opts.call_deadline_ms = 30000;
    opts.step_deadline_ms = step_deadline_ms;
    opts.load_deadline_ms = 180000;
    opts.import_deadline_ms = 120000;
    if (sa_connect(socket_path, &opts, &d->client, &d->err) != SA_OK) {
        fprintf(stderr, "halyard-engine: sa_connect %s: %s\n", socket_path, d->err.message);
        free(d);
        return NULL;
    }
    return d;
}

void hy_close(hy_device *d) {
    if (!d) return;
    sa_close(d->client);
    free(d);
}

const char *hy_error_message(const hy_device *d) { return d->err.message; }
int32_t hy_error_reason(const hy_device *d) { return d->err.reason; }

int32_t hy_info_get(hy_device *d, hy_info *out) {
    sa_device_info *info = calloc(1, sizeof *info);
    if (!info) return SA_ERR_CLIENT;
    info->struct_size = sizeof *info;
    reset_error(d);
    int32_t rc = sa_get_device_info(d->client, info, &d->err);
    if (rc == SA_OK || rc == SA_ERR_BUFFER) {
        out->block_tokens = info->block_tokens;
        out->kv_blocks_total = info->kv_blocks_total;
        out->eos = info->eos_token;
        out->max_batch = info->max_batch;
        out->max_step_tokens = info->max_step_tokens;
        out->n_loaded = info->n_loaded;
        out->state = info->state;
        out->reserved = 0;
        out->epoch = info->epoch;
        out->vocab_fingerprint = info->vocab_fingerprint;
        rc = SA_OK;
    }
    free(info);
    return rc;
}

int32_t hy_stats_get(hy_device *d, hy_stats *out) {
    sa_device_stats stats;
    memset(&stats, 0, sizeof stats);
    stats.struct_size = sizeof stats;
    reset_error(d);
    int32_t rc = sa_get_stats(d->client, &stats, &d->err);
    if (rc == SA_OK) {
        out->kv_blocks_total = stats.kv_blocks_total;
        out->kv_blocks_allocated = stats.kv_blocks_allocated;
        out->seqs_open = stats.seqs_open;
        out->state = stats.state;
        out->epoch = stats.epoch;
        out->step_in_flight_age_ns = stats.step_in_flight_age_ns;
    }
    return rc;
}

int32_t hy_reset(hy_device *d, uint64_t *epoch) {
    sa_reset_result res;
    int32_t rc = SA_ERR_UNAVAILABLE;
    for (int attempt = 0; attempt < 5 && rc != SA_OK; ++attempt) {
        memset(&res, 0, sizeof res);
        res.struct_size = sizeof res;
        reset_error(d);
        rc = sa_reset(d->client, &res, &d->err);
    }
    if (rc == SA_OK) *epoch = res.epoch;
    return rc;
}

int32_t hy_load_model(hy_device *d, const char *model_id, const char *version, const char *path,
                      uint32_t *model, uint32_t *kv_blocks_total) {
    sa_model_info info;
    memset(&info, 0, sizeof info);
    int32_t already = 0;
    uint32_t total = 0;
    reset_error(d);
    int32_t rc = sa_load_model(d->client, model_id, version, path, &info, &already, &total, &d->err);
    if (rc == SA_OK) {
        if (model) *model = info.model;
        if (kv_blocks_total) *kv_blocks_total = total;
    }
    return rc;
}

/* Unloads every model except this one. The adapters of a model have to go before it. */
int32_t hy_unload_others(hy_device *d, const char *model_id, const char *version) {
    sa_device_info *info = calloc(1, sizeof *info);
    if (!info) return SA_ERR_CLIENT;
    info->struct_size = sizeof *info;
    reset_error(d);
    int32_t rc = sa_get_device_info(d->client, info, &d->err);
    if (rc == SA_ERR_BUFFER) rc = SA_OK; /* The arrays hold the first items. */
    uint32_t models = info->n_loaded < SA_MAX_LOADED_MODELS ? info->n_loaded : SA_MAX_LOADED_MODELS;
    uint32_t loras = info->n_loaded_loras < SA_MAX_LOADED_LORAS ? info->n_loaded_loras : SA_MAX_LOADED_LORAS;
    for (uint32_t m = 0; rc == SA_OK && m < models; ++m) {
        const sa_model_info *model = &info->loaded[m];
        if (strcmp(model->model_id, model_id) == 0 && strcmp(model->version, version) == 0) continue;
        for (uint32_t l = 0; rc == SA_OK && l < loras; ++l) {
            if (info->loaded_loras[l].model != model->model) continue;
            reset_error(d);
            rc = sa_unload_lora(d->client, info->loaded_loras[l].lora, NULL, &d->err);
        }
        if (rc != SA_OK) break;
        reset_error(d);
        rc = sa_unload_model(d->client, model->model, NULL, &d->err);
    }
    free(info);
    return rc;
}

int32_t hy_load_lora(hy_device *d, uint32_t model, const char *lora_id, const char *version,
                     const char *path, uint32_t *lora) {
    sa_lora_info info;
    memset(&info, 0, sizeof info);
    int32_t already = 0;
    uint32_t slots = 0;
    reset_error(d);
    int32_t rc = sa_load_lora(d->client, model, lora_id, version, path, &info, &already, &slots, &d->err);
    if (rc == SA_OK && lora) *lora = info.lora;
    return rc;
}

int32_t hy_alloc(hy_device *d, uint32_t n, uint32_t *blocks) {
    reset_error(d);
    return sa_alloc_blocks(d->client, n, blocks, NULL, NULL, &d->err);
}

int32_t hy_free(hy_device *d, const uint32_t *blocks, uint32_t n, uint64_t expect_epoch) {
    if (n == 0) return SA_OK;
    reset_error(d);
    return sa_free_blocks(d->client, blocks, n, expect_epoch, NULL, &d->err);
}

int32_t hy_open_seq(hy_device *d, const char *tag, uint32_t model, uint32_t lora, float temperature,
                    float top_p, uint64_t seed, uint64_t *seq) {
    sa_seq_spec spec;
    memset(&spec, 0, sizeof spec);
    spec.request_tag = tag;
    spec.model = model;
    spec.lora = lora;
    spec.temperature = temperature;
    spec.top_p = top_p;
    spec.seed = seed;
    uint64_t epoch = 0;
    reset_error(d);
    return sa_open_seqs(d->client, &spec, 1, seq, &epoch, &d->err);
}

int32_t hy_close_seq(hy_device *d, uint64_t seq) {
    reset_error(d);
    return sa_close_seqs(d->client, &seq, 1, NULL, NULL, &d->err);
}

int32_t hy_step(hy_device *d, uint32_t n, const uint64_t *seq, const uint32_t *flags, const uint32_t *pos,
                const uint32_t *n_in, const uint32_t *keep, const uint32_t *n_append, const uint32_t *in_tokens,
                uint32_t n_in_tokens, const uint32_t *append_blocks, uint32_t n_append_blocks,
                uint32_t *tokens) {
    sa_step_in in;
    memset(&in, 0, sizeof in);
    in.struct_size = sizeof in;
    in.n = n;
    in.seq = seq;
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
    memset(&out, 0, sizeof out);
    out.struct_size = sizeof out;
    out.token_capacity = n;
    out.token = tokens;
    reset_error(d);
    return sa_step(d->client, &in, &out, &d->err);
}
