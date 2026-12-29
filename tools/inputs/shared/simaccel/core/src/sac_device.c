/* sac_device.c - the device: creation, models, block pool, sequences, tags, faults, reset and
 * statistics (sections 6, 7, 9 and 10 of simaccel_core.h). The Step lives in sac_step.c.
 *
 * Every state-changing call validates everything first and changes the device only when all
 * checks have passed, in the order the header gives. Memory that a call needs is reserved before
 * the first change, so that an allocation failure (SAC_ERR_INTERNAL, not part of the contract of
 * any check) leaves the device as it was. */
#include <stdlib.h>
#include <string.h>

#include "sac_device_impl.h"

/* ------------------------------------------------------------------------------------------- */
/* errors, small helpers                                                                        */

void sac_set_err(sac_err *err, int32_t code, int32_t reason, int32_t index, const char *msg) {
    size_t n;
    if (!err) return;
    err->code = code;
    err->reason = reason;
    err->index = index;
    n = msg ? strlen(msg) : 0;
    if (n > sizeof err->message - 1) n = sizeof err->message - 1;
    if (n) memcpy(err->message, msg, n);
    err->message[n] = 0;
}

#define FAIL(err, code, reason, index, msg) \
    do { sac_set_err((err), (code), (reason), (index), (msg)); return (code); } while (0)
#define FAIL_NULL(err) FAIL((err), SAC_ERR_INVALID_ARGUMENT, SAC_REASON_UNSPECIFIED, -1, "null pointer")
#define FAIL_OOM(err) FAIL((err), SAC_ERR_INTERNAL, SAC_REASON_UNSPECIFIED, -1, "out of host memory")

static void wipe(void *p, size_t n) {
    volatile uint8_t *q = (volatile uint8_t *)p;
    while (n--) *q++ = 0;
}

static uint64_t le64(const uint8_t *p) {
    uint64_t x = 0;
    for (int i = 7; i >= 0; i--) x = (x << 8) | p[i];
    return x;
}

/* The checks that start every state-changing call (section 7). */
static int32_t common_checks(const sac_device *d, sac_err *err) {
    if (d->state == SAC_STATE_FAULTED)
        FAIL(err, SAC_ERR_DEVICE_ERROR, SAC_REASON_FAULTED, -1, "the device is faulted; reset it");
    if (d->op == SAC_OP_STEP)
        FAIL(err, SAC_ERR_BUSY, SAC_REASON_STEP_IN_FLIGHT, -1, "a step is in flight");
    if (d->op == SAC_OP_LOAD)
        FAIL(err, SAC_ERR_BUSY, SAC_REASON_LOAD_IN_FLIGHT, -1, "a model load is in flight");
    return SAC_OK;
}

/* The count and length checks of a list argument. */
static int32_t list_checks(const sac_device *d, uint32_t n, sac_err *err) {
    if (n == 0) FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_BAD_COUNT, -1, "empty list");
    if (n > d->max_list_items) FAIL(err, SAC_ERR_LIMIT_EXCEEDED, SAC_REASON_LIST_TOO_LONG, -1, "list too long");
    return SAC_OK;
}

/* ------------------------------------------------------------------------------------------- */
/* identity                                                                                     */

uint32_t sac_api_version(void) { return ((uint32_t)SAC_API_MAJOR << 16) | SAC_API_MINOR; }
const char *sac_semantics(void) { return SAC_SEMANTICS; }

/* ------------------------------------------------------------------------------------------- */
/* pool                                                                                         */

void sac_pool_free(sac_pool *p) {
    free(p->allocated);
    free(p->slots);
    free(p->us);
    free(p->meta);
    memset(p, 0, sizeof *p);
}

/* A zeroed pool of `total` blocks. 1 on success; 0 if the memory is not there. */
static int pool_make(sac_pool *p, uint64_t total, uint32_t bt) {
    memset(p, 0, sizeof *p);
    if (total == 0) return 1;
    if (total > 0xFFFFFFFFull) return 0;
    p->total = (uint32_t)total;
    p->allocated = (uint8_t *)calloc((size_t)total, 1);
    p->meta = (sac_blockmeta *)calloc((size_t)total, sizeof(sac_blockmeta));
    p->slots = (sac_slot *)calloc((size_t)total * bt, sizeof(sac_slot));
    p->us = (uint8_t *)calloc((size_t)total * bt, 1);
    if (!p->allocated || !p->meta || !p->slots || !p->us) {
        sac_pool_free(p);
        return 0;
    }
    return 1;
}

/* Pool size of 3.9 for the given loaded weights and largest KV bytes per token. */
static void pool_size(const sac_device *d, uint64_t weights_sum, uint64_t max_kv, uint64_t *total,
                      uint64_t *kv_block_bytes) {
    sac_u128 kbb = (sac_u128)d->bt * max_kv;
    if (max_kv == 0) {
        *total = 0;
        *kv_block_bytes = 0;
        return;
    }
    if (kbb > 0xFFFFFFFFFFFFFFFFull) {
        *total = 0;
        *kv_block_bytes = 0xFFFFFFFFFFFFFFFFull;
        return;
    }
    *kv_block_bytes = (uint64_t)kbb;
    *total = d->hbm_bytes >= weights_sum ? (d->hbm_bytes - weights_sum) / (uint64_t)kbb : 0;
}

static uint32_t free_blocks(const sac_device *d) { return (d->pool.total - d->next_fresh) + d->stack_len; }

/* The initial stack of 3.9, and every slot, meta entry and digest back to zero. */
static void pool_reset_contents(sac_device *d) {
    uint32_t hi = d->hi_block;
    memset(d->pool.allocated, 0, d->next_fresh); /* only blocks below next_fresh were ever allocated */
    if (hi) {
        memset(d->pool.slots, 0, (size_t)hi * d->bt * sizeof(sac_slot));
        memset(d->pool.us, 0, (size_t)hi * d->bt);
        memset(d->pool.meta, 0, (size_t)hi * sizeof(sac_blockmeta));
    }
    d->hi_block = 0;
    d->next_fresh = 0;
    d->stack_len = 0;
    d->n_alloc = 0;
}

/* ------------------------------------------------------------------------------------------- */
/* sequences: hash table handle -> sequence                                                     */

static uint64_t seq_hash(uint64_t h) { return sac_fmix64(h); }

sac_seq *sac_seq_find(const sac_device *d, uint64_t h) {
    size_t mask, i;
    if (!d->sht_cap) return NULL;
    mask = d->sht_cap - 1;
    i = (size_t)seq_hash(h) & mask;
    while (d->sht[i].s) {
        if (d->sht[i].key == h) return d->sht[i].s;
        i = (i + 1) & mask;
    }
    return NULL;
}

/* Room for `need` sequences without a further allocation. */
static int sht_reserve(sac_device *d, uint32_t need) {
    size_t cap = d->sht_cap ? d->sht_cap : 64, mask;
    sac_seqslot *nt;
    while (cap < 2 * (size_t)need) cap <<= 1;
    if (cap == d->sht_cap) return 1;
    nt = (sac_seqslot *)calloc(cap, sizeof *nt);
    if (!nt) return 0;
    mask = cap - 1;
    for (size_t j = 0; j < d->sht_cap; j++) {
        size_t i;
        if (!d->sht[j].s) continue;
        i = (size_t)seq_hash(d->sht[j].key) & mask;
        while (nt[i].s) i = (i + 1) & mask;
        nt[i] = d->sht[j];
    }
    free(d->sht);
    d->sht = nt;
    d->sht_cap = (uint32_t)cap;
    return 1;
}

static void sht_insert(sac_device *d, sac_seq *s) { /* capacity was reserved */
    size_t mask = d->sht_cap - 1, i = (size_t)seq_hash(s->handle) & mask;
    while (d->sht[i].s) i = (i + 1) & mask;
    d->sht[i].key = s->handle;
    d->sht[i].s = s;
}

static void sht_remove(sac_device *d, uint64_t h) {
    size_t mask = d->sht_cap - 1, i = (size_t)seq_hash(h) & mask, j;
    while (d->sht[i].s && d->sht[i].key != h) i = (i + 1) & mask;
    if (!d->sht[i].s) return;
    j = i;
    for (;;) { /* backward-shift deletion: no tombstones */
        size_t k;
        j = (j + 1) & mask;
        if (!d->sht[j].s) break;
        k = (size_t)seq_hash(d->sht[j].key) & mask;
        if (i <= j ? (i < k && k <= j) : (i < k || k <= j)) continue;
        d->sht[i] = d->sht[j];
        i = j;
    }
    d->sht[i].s = NULL;
    d->sht[i].key = 0;
}

static void seq_free(sac_seq *s) {
    free(s->table);
    free(s);
}

/* ------------------------------------------------------------------------------------------- */
/* tags                                                                                         */

static uint32_t tag_hash32(const sac_device *d, const char *s, size_t len) {
    return (uint32_t)sac_sip13_bytes(d->tag_k0, d->tag_k1, (const uint8_t *)s, len);
}

static int tag_char_ok(unsigned char c) {
    return (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '.' || c == '_' ||
           c == ':' || c == '/' || c == '@' || c == '=' || c == '+' || c == '-';
}

/* 1 to SAC_TAG_MAX bytes of [A-Za-z0-9._:/@=+-]; reads at most SAC_TAG_MAX + 1 bytes. */
static int tag_valid(const char *s, size_t *len) {
    size_t n = 0;
    if (!s) return 0;
    for (; n <= SAC_TAG_MAX; n++) {
        unsigned char c = (unsigned char)s[n];
        if (!c) break;
        if (!tag_char_ok(c)) return 0;
    }
    if (n == 0 || n > SAC_TAG_MAX) return 0;
    *len = n;
    return 1;
}

static int64_t tag_find(const sac_device *d, const char *s, size_t len, uint32_t h32) {
    size_t mask, i;
    if (!d->tag_ht_cap) return -1;
    mask = d->tag_ht_cap - 1;
    i = h32 & mask;
    while (d->tag_ht[i]) {
        uint32_t id = d->tag_ht[i] - 1;
        const sac_tagrec *t = &d->tags[id];
        if (t->h32 == h32 && t->name_len == len && memcmp(d->names + t->name_off, s, len) == 0) return id;
        i = (i + 1) & mask;
    }
    return -1;
}

/* Room for `need` tags in every array (records, names, hash table); need <= max_tags. */
static int tags_reserve(sac_device *d, uint64_t need) {
    size_t cap, want;
    if (need > d->tags_cap) {
        size_t nc = d->tags_cap ? d->tags_cap : 64;
        sac_tagrec *nt;
        while (nc < need) nc <<= 1;
        if (nc > 0xFFFFFFFFu) nc = 0xFFFFFFFFu;
        nt = (sac_tagrec *)realloc(d->tags, nc * sizeof *nt);
        if (!nt) return 0;
        d->tags = nt;
        d->tags_cap = (uint32_t)nc;
    }
    want = d->names_len + 64 * (size_t)(need - d->n_tags); /* a name has at most 64 bytes */
    if (d->names_cap < want) {
        size_t nc = d->names_cap ? d->names_cap : 4096;
        char *nn;
        while (nc < want) nc <<= 1;
        nn = (char *)realloc(d->names, nc);
        if (!nn) return 0;
        d->names = nn;
        d->names_cap = nc;
    }
    cap = d->tag_ht_cap ? d->tag_ht_cap : 64;
    while (cap < 2 * (size_t)need) cap <<= 1;
    if (cap != d->tag_ht_cap) {
        uint32_t *nt = (uint32_t *)calloc(cap, sizeof(uint32_t));
        size_t mask = cap - 1;
        if (!nt) return 0;
        for (uint32_t id = 0; id < d->n_tags; id++) {
            size_t i = d->tags[id].h32 & mask;
            while (nt[i]) i = (i + 1) & mask;
            nt[i] = id + 1;
        }
        free(d->tag_ht);
        d->tag_ht = nt;
        d->tag_ht_cap = (uint32_t)cap;
    }
    return 1;
}

/* Creates the record of a tag that does not exist yet; tags_reserve covered it. */
static uint32_t tag_add(sac_device *d, const char *s, size_t len, uint32_t h32) {
    uint32_t id = d->n_tags++;
    sac_tagrec *t = &d->tags[id];
    size_t mask = d->tag_ht_cap - 1, i = h32 & mask;
    memset(t, 0, sizeof *t);
    memcpy(d->names + d->names_len, s, len);
    t->name_off = (uint32_t)d->names_len;
    t->name_len = (uint8_t)len;
    t->h32 = h32;
    t->cls = (len >= 5 && memcmp(s, "spec:", 5) == 0) ? SAC_TAG_SPEC
             : (len >= 4 && memcmp(s, "sys:", 4) == 0) ? SAC_TAG_SYS
                                                       : SAC_TAG_REQUEST;
    d->names_len += len;
    while (d->tag_ht[i]) i = (i + 1) & mask;
    d->tag_ht[i] = id + 1;
    return id;
}

/* ------------------------------------------------------------------------------------------- */
/* creation                                                                                     */

/* The size of sac_dev_config in API 0.1, which API 0.2 extended at the end (max_loras), in API 0.2, which API 0.3 extended
 * (max_exports, max_imports), and in that state of API 0.3, which got the two limits on blocks at the end (sizeof). sac_dev_create
 * reads the fields that the caller's struct_size covers. */
#define SAC_DEV_CONFIG_V01_SIZE 112u
#define SAC_DEV_CONFIG_V02_SIZE 120u
#define SAC_DEV_CONFIG_KV_SIZE 128u

void sac_dev_config_init(sac_dev_config *cfg) {
    /* The whole struct of this header, whatever the memory held: struct_size is not read (the header says why). */
    memset(cfg, 0, sizeof *cfg);
    cfg->struct_size = (uint32_t)sizeof *cfg;
    cfg->device_index = 0;
    cfg->hbm_bytes = SAC_DEFAULT_HBM_BYTES;
    cfg->block_tokens = SAC_DEFAULT_BLOCK_TOKENS;
    cfg->max_batch = SAC_DEFAULT_MAX_BATCH;
    cfg->max_step_tokens = SAC_DEFAULT_MAX_STEP_TOKENS;
    cfg->max_open_seqs = SAC_DEFAULT_MAX_OPEN_SEQS;
    cfg->max_models = SAC_DEFAULT_MAX_MODELS;
    cfg->max_tags = SAC_DEFAULT_MAX_TAGS;
    cfg->max_list_items = SAC_DEFAULT_MAX_LIST_ITEMS;
    cfg->time_scale = 1.0;
    cfg->max_loras = SAC_DEFAULT_MAX_LORAS;
    cfg->max_exports = SAC_DEFAULT_MAX_EXPORTS;
    cfg->max_imports = SAC_DEFAULT_MAX_IMPORTS;
    cfg->max_export_blocks = SAC_DEFAULT_MAX_EXPORT_BLOCKS;
    cfg->max_import_blocks = SAC_DEFAULT_MAX_IMPORT_BLOCKS;
}

int32_t sac_dev_create(const sac_dev_config *cfg, sac_device **out, sac_err *err) {
    sac_device *d;
    uint8_t salt[16];
    uint64_t lo, hi, w[2] = {0x6361742d6b657931ull, 0x6173682d7461670aull}; /* private label, 2 words */
    int nonzero = 0;
    if (!cfg || !out) FAIL_NULL(err);
    *out = NULL;
    if (cfg->struct_size < SAC_DEV_CONFIG_V01_SIZE)
        FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_UNSPECIFIED, -1, "struct_size too small");
    if (cfg->block_tokens != 16 && cfg->block_tokens != 32)
        FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_UNSPECIFIED, -1, "block_tokens must be 16 or 32");
    if (!cfg->vocab) FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_UNSPECIFIED, -1, "no vocabulary");
    if (cfg->max_batch == 0 || cfg->max_step_tokens == 0)
        FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_UNSPECIFIED, -1, "max_batch and max_step_tokens must be >= 1");
    if (cfg->flags & SAC_DEV_FLAG_PUBLIC_SALT) {
        sac_dev_salt(salt);
    } else {
        memcpy(salt, cfg->salt, 16);
        for (int i = 0; i < 16; i++) nonzero |= salt[i];
        if (!nonzero) {
            wipe(salt, sizeof salt);
            FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_UNSPECIFIED, -1,
                 "no salt: set one or SAC_DEV_FLAG_PUBLIC_SALT");
        }
    }
    d = (sac_device *)calloc(1, sizeof *d);
    if (!d) {
        wipe(salt, sizeof salt);
        FAIL_OOM(err);
    }
    d->device_index = cfg->device_index;
    d->hbm_bytes = cfg->hbm_bytes;
    d->bt = cfg->block_tokens;
    d->bt_shift = cfg->block_tokens == 16 ? 4 : 5;
    d->max_batch = cfg->max_batch;
    d->max_step_tokens = cfg->max_step_tokens;
    d->max_open_seqs = cfg->max_open_seqs;
    d->max_models = cfg->max_models;
    d->max_tags = cfg->max_tags;
    d->max_list_items = cfg->max_list_items;
    d->max_loras = cfg->struct_size >= SAC_DEV_CONFIG_V02_SIZE ? cfg->max_loras : 0; /* a struct of API 0.1 knows no adapters */
    d->max_exports = cfg->struct_size >= SAC_DEV_CONFIG_KV_SIZE ? cfg->max_exports : 0; /* a struct of API 0.2 knows no KV transfer */
    d->max_imports = cfg->struct_size >= SAC_DEV_CONFIG_KV_SIZE ? cfg->max_imports : 0;
    /* the limits on blocks: a 0, or a struct that does not cover them, is the default */
    d->max_export_blocks = cfg->struct_size >= sizeof(sac_dev_config) && cfg->max_export_blocks ? cfg->max_export_blocks : SAC_DEFAULT_MAX_EXPORT_BLOCKS;
    d->max_import_blocks = cfg->struct_size >= sizeof(sac_dev_config) && cfg->max_import_blocks ? cfg->max_import_blocks : SAC_DEFAULT_MAX_IMPORT_BLOCKS;
    if (d->max_exports == 0) d->max_export_blocks = d->max_import_blocks = 0; /* no KV transfer: nothing to bound (and reported as 0) */
    d->time_scale = cfg->time_scale;
    d->vocab = cfg->vocab;
    d->vocab_size = sac_vocab_size(cfg->vocab);
    d->n_special = sac_vocab_n_special(cfg->vocab);
    d->vnext = sac_vocab_next_table(cfg->vocab);
    d->latency = cfg->latency ? cfg->latency : sac_latency_linear;
    d->latency_user = cfg->latency ? cfg->latency_user : NULL;
    d->k0 = le64(salt);
    d->k1 = le64(salt + 8);
    wipe(salt, sizeof salt);
    sac_kdf(d->k0, d->k1, 1, &lo, &hi);
    d->k2 = lo;
    d->k3 = hi | (1ull << 63);
    sac_sip13_128(d->k0, d->k1, w, 2, &d->tag_k0, &d->tag_k1);
    d->state = SAC_STATE_READY;
    d->epoch = cfg->epoch0 ? cfg->epoch0 : 1;
    d->seq0 = cfg->seq0;
    d->next_seq = cfg->seq0 + 1;
    d->next_model = 1;
    d->next_export = 1;
    d->next_import = 1;
    *out = d;
    return SAC_OK;
}

void sac_dev_destroy(sac_device *d) {
    if (!d) return;
    sac_dev_close_all(d);
    sac_pool_free(&d->pool);
    sac_pool_free(&d->pending_pool);
    for (uint32_t i = 0; i < d->n_loras; i++) free(d->loras[i]);
    free(d->loras);
    free(d->exports);   /* the block lists were freed by sac_dev_close_all */
    free(d->imports);
    free(d->kvtags);
    free(d->undo);
    free(d->models);
    free(d->stack);
    free(d->sht);
    free(d->tags);
    free(d->names);
    free(d->tag_ht);
    free(d->infl_tag);
    free(d->infl_flags);
    free(d->infl_nin);
    free(d->infl_ns);
    free(d->infl_share);
    free(d->infl_seq);
    free(d->infl_cum);
    wipe(d, sizeof *d);
    free(d);
}

/* ------------------------------------------------------------------------------------------- */
/* info                                                                                         */

/* An output struct: the caller's struct_size is not read (v0.1 has one layout; the header says output structs
 * are never extended in place) and the library writes the whole struct, struct_size included. */
#define OUT_PREP(out, T)                                      \
    do {                                                      \
        memset((out), 0, sizeof(T));                          \
        (out)->struct_size = (uint32_t)sizeof(T);             \
    } while (0)

int32_t sac_dev_get_info(const sac_device *d, sac_dev_info *out) {
    if (!d || !out) return SAC_ERR_INVALID_ARGUMENT;
    OUT_PREP(out, sac_dev_info);
    out->device_index = d->device_index;
    out->state = d->state;
    out->step_in_flight = d->op == SAC_OP_STEP;
    out->epoch = d->epoch;
    out->hbm_bytes = d->hbm_bytes;
    out->kv_block_bytes = d->kv_block_bytes;
    out->block_tokens = d->bt;
    out->kv_blocks_total = d->pool.total;
    out->kv_blocks_free = free_blocks(d);
    out->seqs_open = d->n_seqs;
    out->n_models = d->n_models;
    out->vocab_size = d->vocab_size;
    out->eos_token = sac_vocab_eos(d->vocab);
    out->max_batch = d->max_batch;
    out->max_step_tokens = d->max_step_tokens;
    out->max_open_seqs = d->max_open_seqs;
    out->max_models = d->max_models;
    out->max_tags = d->max_tags;
    out->max_list_items = d->max_list_items;
    out->load_in_flight = d->op == SAC_OP_LOAD;
    out->vocab_fingerprint = sac_vocab_fingerprint(d->vocab);
    out->time_scale = d->time_scale;
    return SAC_OK;
}

int32_t sac_dev_list_models(const sac_device *d, sac_model_info *out, uint32_t cap, uint32_t *n) {
    uint32_t i;
    if (!d || (cap && !out)) return SAC_ERR_INVALID_ARGUMENT;
    for (i = 0; i < d->n_models && i < cap; i++) {
        const sac_model_rec *m = &d->models[i];
        memset(&out[i], 0, sizeof out[i]);
        out[i].struct_size = (uint32_t)sizeof out[i];
        out[i].model = m->handle;
        out[i].version_id = m->version_id;
        out[i].max_blocks_per_seq = m->max_blocks;
        out[i].t_step_max_ns = m->t_step_max_ns;
        out[i].spec = m->spec;
    }
    if (n) *n = d->n_models;
    return SAC_OK;
}

/* ------------------------------------------------------------------------------------------- */
/* models                                                                                       */

static const sac_model_rec *model_find(const sac_device *d, sac_model_t h) {
    for (uint32_t i = 0; i < d->n_models; i++)
        if (d->models[i].handle == h) return &d->models[i];
    return NULL;
}

static int finite_nonneg(double x) { return x >= 0.0 && x <= 1.7976931348623157e308; }

/* 2^60 ns, 36 years: no model has a Step this long. */
#define T_BOUND_LIMIT 1152921504606846976.0

/* An upper bound of T_step over every Step that the limits allow, in the order of the default hook (the
 * header's section 5 gives it): c0 + c1 S + c2 S C + c3 B + c4 B C + c5 B, with S = max_step_tokens, C =
 * max_context and B = max_batch (the pairs of a Step are at most S C, the contexts at most B C). */
static double t_bound(const sac_device *d, const sac_model_spec *s) {
    const sac_latency_params *l = &s->latency;
    double S = (double)d->max_step_tokens, B = (double)d->max_batch, C = (double)s->max_context, t;
    t = l->c0_ns + l->c1_ns_per_token * S;
    t = t + l->c2_ns_per_pair * (S * C);
    t = t + l->c3_ns_per_seq * B;
    t = t + l->c4_ns_per_ctx * (B * C);
    t = t + l->c5_ns_per_lora * B;
    return t;
}

/* The spec checks of sac_dev_load_begin; the message names the first failing rule. */
static const char *spec_problem(const sac_device *d, const sac_model_spec *s) {
    const sac_latency_params *l = &s->latency;
    if (!sac_name_ok(s->model_id)) return "model_id is outside the grammar";
    if (!sac_name_ok(s->version)) return "version is outside the grammar";
    if (s->weights_bytes == 0) return "weights_bytes must be > 0";
    if (s->kv_bytes_per_token == 0) return "kv_bytes_per_token must be > 0";
    if (s->max_context < 1 || s->max_context > 65536) return "max_context must be in 1 .. 65536";
    if (!finite_nonneg(l->c0_ns) || !finite_nonneg(l->c1_ns_per_token) || !finite_nonneg(l->c2_ns_per_pair) ||
        !finite_nonneg(l->c3_ns_per_seq) || !finite_nonneg(l->c4_ns_per_ctx) || !finite_nonneg(l->c5_ns_per_lora))
        return "latency constants must be finite and >= 0";
    if (!(t_bound(d, s) < T_BOUND_LIMIT)) return "latency constants too large: a step could take 2^60 ns";
    return NULL;
}

static int same_spec(const sac_model_spec *a, const sac_model_spec *b) {
    const sac_latency_params *x = &a->latency, *y = &b->latency;
    return a->weights_bytes == b->weights_bytes && a->kv_bytes_per_token == b->kv_bytes_per_token &&
           a->max_context == b->max_context && a->load_time_ns == b->load_time_ns && x->c0_ns == y->c0_ns &&
           x->c1_ns_per_token == y->c1_ns_per_token && x->c2_ns_per_pair == y->c2_ns_per_pair &&
           x->c3_ns_per_seq == y->c3_ns_per_seq && x->c4_ns_per_ctx == y->c4_ns_per_ctx &&
           x->c5_ns_per_lora == y->c5_ns_per_lora;
}

/* t_step_max_ns of 5: the hook on the most expensive Step the limits allow. SAC_OK with *out set (>= 1), or
 * SAC_ERR_INTERNAL: no host memory for the shape (20 bytes per entry of max_batch), or the hook failed or gave 0. */
static int32_t t_step_max(const sac_device *d, const sac_model_spec *spec, uint64_t *out, const char **why) {
    uint64_t dd = d->max_batch - 1u, ss = d->max_step_tokens - 1u, c = spec->max_context, nn, t = 0;
    uint32_t cnt, *n_in, *pos, *flags;
    uint64_t *ns;
    sac_step_shape sh;
    if (ss < dd) dd = ss;
    nn = d->max_step_tokens - dd;
    if (c < nn) nn = c;
    cnt = (uint32_t)dd + 1u;
    n_in = (uint32_t *)malloc(3 * (size_t)cnt * sizeof(uint32_t));
    ns = (uint64_t *)malloc((size_t)cnt * sizeof(uint64_t));
    if (!n_in || !ns) {
        free(n_in);
        free(ns);
        *why = "out of host memory";
        return SAC_ERR_INTERNAL;
    }
    pos = n_in + cnt;
    flags = pos + cnt;
    for (uint32_t i = 0; i < cnt - 1; i++) {
        n_in[i] = 1;
        pos[i] = (uint32_t)(c - 1);
        flags[i] = 0;
    }
    n_in[cnt - 1] = (uint32_t)nn;
    pos[cnt - 1] = (uint32_t)(c - nn);
    flags[cnt - 1] = SAC_STEP_PREFILL;
    memset(&sh, 0, sizeof sh);
    sh.n_entries = cnt;
    sh.decode_seqs = cnt - 1;
    sh.prefill_tokens = nn;
    sh.prefill_pairs = nn * (c - nn) + (nn * (nn + 1)) / 2;
    sh.decode_ctx = dd * c;
    sh.prefill_prefix = c - nn;
    sh.n_in = n_in;
    sh.pos = pos;
    sh.flags = flags;
    sh.model = spec;
    if (d->latency(d->latency_user, &sh, &t, ns) != SAC_OK) t = 0;
    free(n_in);
    free(ns);
    if (t == 0) {
        *why = "the latency hook failed on the t_step_max shape";
        return SAC_ERR_INTERNAL;
    }
    *out = t;
    return SAC_OK;
}

int32_t sac_dev_load_begin(sac_device *d, const sac_model_spec *spec, sac_load_out *out, sac_err *err) {
    const char *problem;
    uint64_t max_kv, total, kbb, tsm = 0;
    sac_u128 wsum;
    int32_t rc;
    if (!d || !spec || !out) FAIL_NULL(err);
    if (spec->struct_size < sizeof(sac_model_spec))
        FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_UNSPECIFIED, -1, "struct_size too small");
    if ((rc = common_checks(d, err)) != SAC_OK) return rc;
    if ((problem = spec_problem(d, spec)) != NULL)
        FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_BAD_MODEL, -1, problem);
    for (uint32_t i = 0; i < d->n_models; i++) {
        const sac_model_rec *m = &d->models[i];
        if (strncmp(m->spec.model_id, spec->model_id, SAC_NAME_MAX) != 0 ||
            strncmp(m->spec.version, spec->version, SAC_NAME_MAX) != 0)
            continue;
        if (!same_spec(&m->spec, spec))
            FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_BAD_MODEL, -1, "loaded with other parameters");
        memset(out, 0, sizeof *out);
        out->struct_size = (uint32_t)sizeof *out;
        out->already_loaded = 1;
        out->model = m->handle;
        return SAC_OK;
    }
    if (d->n_models >= d->max_models)
        FAIL(err, SAC_ERR_LIMIT_EXCEEDED, SAC_REASON_TOO_MANY_MODELS, -1, "too many models");
    if (d->n_alloc > 0 || d->n_seqs > 0 || d->n_exports > 0 || d->n_imports > 0)
        FAIL(err, SAC_ERR_FAILED_PRECONDITION, SAC_REASON_KV_IN_USE, -1,
             "a block is allocated, a sequence is open, an export is open or an import is in flight");
    wsum = (sac_u128)d->weights_sum + spec->weights_bytes;
    if (wsum > d->hbm_bytes) FAIL(err, SAC_ERR_OUT_OF_MEMORY, SAC_REASON_HBM_FULL, -1, "weights do not fit");
    max_kv = spec->kv_bytes_per_token;
    for (uint32_t i = 0; i < d->n_models; i++)
        if (d->models[i].spec.kv_bytes_per_token > max_kv) max_kv = d->models[i].spec.kv_bytes_per_token;
    pool_size(d, (uint64_t)wsum, max_kv, &total, &kbb);
    { /* what can still fail (host memory, the hook) comes before the first change, so load_end cannot fail */
        const char *why = NULL;
        if (t_step_max(d, spec, &tsm, &why) != SAC_OK) FAIL(err, SAC_ERR_INTERNAL, SAC_REASON_UNSPECIFIED, -1, why);
    }
    if (!pool_make(&d->pending_pool, total, d->bt)) FAIL_OOM(err);
    d->has_pending = 1;
    d->load_spec = *spec;
    d->load_tsm = tsm;
    d->load_kind = SAC_LOAD_MODEL;
    d->op = SAC_OP_LOAD;
    d->op_id = ++d->load_counter;
    d->load_t_ns = spec->load_time_ns;
    memset(out, 0, sizeof *out);
    out->struct_size = (uint32_t)sizeof *out;
    out->load_id = d->op_id;
    out->load_time_ns = spec->load_time_ns;
    return SAC_OK;
}

/* Replaces the pool by `np` (zero contents, initial stack) and re-derives the sizes. */
static void install_pool(sac_device *d, sac_pool *np, uint64_t kbb) {
    sac_pool_free(&d->pool);
    d->pool = *np;
    memset(np, 0, sizeof *np);
    d->kv_block_bytes = kbb;
    d->next_fresh = 0;
    d->stack_len = 0;
    d->hi_block = 0;
    d->n_alloc = 0;
}

int32_t sac_dev_load_end(sac_device *d, uint64_t load_id, int32_t completed, sac_model_t *model,
                         uint32_t *kv_blocks_total, sac_err *err) {
    if (!d) FAIL_NULL(err);
    if (d->op != SAC_OP_LOAD || d->load_kind != SAC_LOAD_MODEL || d->op_id != load_id)
        FAIL(err, SAC_ERR_FAILED_PRECONDITION, SAC_REASON_UNSPECIFIED, -1, "no such load in flight");
    d->op = SAC_OP_NONE;
    d->load_kind = SAC_LOAD_NONE;
    if (!completed) {
        sac_pool_free(&d->pending_pool);
        d->has_pending = 0;
        if (model) *model = 0;
        if (kv_blocks_total) *kv_blocks_total = d->pool.total;
        return SAC_OK;
    }
    if (d->n_models == d->models_cap) {
        uint32_t nc = d->models_cap ? 2 * d->models_cap : 4;
        sac_model_rec *nm = (sac_model_rec *)realloc(d->models, nc * sizeof *nm);
        if (!nm) {
            sac_pool_free(&d->pending_pool);
            d->has_pending = 0;
            FAIL_OOM(err);
        }
        d->models = nm;
        d->models_cap = nc;
    }
    {
        sac_model_rec *m = &d->models[d->n_models];
        uint64_t max_kv = d->load_spec.kv_bytes_per_token, total, kbb;
        memset(m, 0, sizeof *m);
        m->spec = d->load_spec;
        m->handle = d->next_model++;
        m->max_blocks = (uint32_t)(((uint64_t)m->spec.max_context + d->bt - 1) / d->bt);
        m->version_id = sac_version_id("model", m->spec.model_id, m->spec.version);
        m->t_step_max_ns = d->load_tsm; /* computed by load_begin */
        d->n_models++;
        d->weights_sum += m->spec.weights_bytes;
        for (uint32_t i = 0; i < d->n_models; i++)
            if (d->models[i].spec.kv_bytes_per_token > max_kv) max_kv = d->models[i].spec.kv_bytes_per_token;
        pool_size(d, d->weights_sum, max_kv, &total, &kbb);
        install_pool(d, &d->pending_pool, kbb);
        d->has_pending = 0;
        if (model) *model = m->handle;
    }
    if (kv_blocks_total) *kv_blocks_total = d->pool.total;
    return SAC_OK;
}

int32_t sac_dev_load_model(sac_device *d, const sac_model_spec *spec, sac_model_t *model, int32_t *already_loaded,
                           sac_err *err) {
    sac_load_out lo;
    int32_t rc;
    memset(&lo, 0, sizeof lo);
    lo.struct_size = (uint32_t)sizeof lo;
    if ((rc = sac_dev_load_begin(d, spec, &lo, err)) != SAC_OK) return rc;
    if (already_loaded) *already_loaded = lo.already_loaded;
    if (lo.already_loaded) {
        if (model) *model = lo.model;
        return SAC_OK;
    }
    return sac_dev_load_end(d, lo.load_id, 1, model, NULL, err);
}

int32_t sac_dev_unload_model(sac_device *d, sac_model_t model, sac_err *err) {
    uint32_t idx = 0xFFFFFFFFu;
    int32_t rc;
    sac_pool np;
    uint64_t wsum = 0, max_kv = 0, total, kbb;
    if (!d) FAIL_NULL(err);
    if ((rc = common_checks(d, err)) != SAC_OK) return rc;
    for (uint32_t i = 0; i < d->n_models; i++)
        if (d->models[i].handle == model) idx = i;
    if (idx == 0xFFFFFFFFu) FAIL(err, SAC_ERR_NOT_FOUND, SAC_REASON_UNKNOWN_MODEL, -1, "no such model");
    for (size_t j = 0; j < d->sht_cap; j++)
        if (d->sht[j].s && d->sht[j].s->model == model)
            FAIL(err, SAC_ERR_FAILED_PRECONDITION, SAC_REASON_MODEL_IN_USE, -1, "a sequence of the model is open");
    for (uint32_t i = 0; i < d->n_loras; i++)
        if (d->loras[i]->spec.model == model)
            FAIL(err, SAC_ERR_FAILED_PRECONDITION, SAC_REASON_MODEL_IN_USE, -1, "an adapter of the model is loaded");
    if (d->n_alloc > 0 || d->n_seqs > 0 || d->n_exports > 0 || d->n_imports > 0)
        FAIL(err, SAC_ERR_FAILED_PRECONDITION, SAC_REASON_KV_IN_USE, -1,
             "a block is allocated, a sequence is open, an export is open or an import is in flight");
    for (uint32_t i = 0; i < d->n_models; i++) {
        if (i == idx) continue;
        wsum += d->models[i].spec.weights_bytes;
        if (d->models[i].spec.kv_bytes_per_token > max_kv) max_kv = d->models[i].spec.kv_bytes_per_token;
    }
    pool_size(d, wsum, max_kv, &total, &kbb);
    if (!pool_make(&np, total, d->bt)) FAIL_OOM(err);
    memmove(&d->models[idx], &d->models[idx + 1], (d->n_models - idx - 1) * sizeof d->models[0]);
    d->n_models--;
    d->weights_sum = wsum;
    install_pool(d, &np, kbb);
    return SAC_OK;
}

/* ------------------------------------------------------------------------------------------- */
/* adapters (5.1)                                                                               */

static sac_lora_rec *lora_find(const sac_device *d, sac_lora_t h) {
    if (h == 0) return NULL;
    for (uint32_t i = 0; i < d->n_loras; i++)
        if (d->loras[i]->handle == h) return d->loras[i];
    return NULL;
}

uint32_t sac_dev_max_loras(const sac_device *d) { return d ? d->max_loras : 0; }

int32_t sac_dev_list_loras(const sac_device *d, sac_lora_info *out, uint32_t cap, uint32_t *n) {
    uint32_t i;
    if (!d || (cap && !out)) return SAC_ERR_INVALID_ARGUMENT;
    for (i = 0; i < d->n_loras && i < cap; i++) {
        const sac_lora_rec *r = d->loras[i];
        memset(&out[i], 0, sizeof out[i]);
        out[i].struct_size = (uint32_t)sizeof out[i];
        out[i].lora = r->handle;
        out[i].model = r->spec.model;
        out[i].seqs_open = r->seqs_open;
        out[i].version_id = r->version_id;
        out[i].spec = r->spec;
    }
    if (n) *n = d->n_loras;
    return SAC_OK;
}

#define FAIL_NO_LORA(err) \
    FAIL((err), SAC_ERR_UNSUPPORTED, SAC_REASON_FEATURE, -1, "the device has no adapter slots")

int32_t sac_dev_lora_load_begin(sac_device *d, const sac_lora_spec *spec, sac_lora_load_out *out, sac_err *err) {
    int32_t rc;
    if (!d || !spec || !out) FAIL_NULL(err);
    if (spec->struct_size < sizeof(sac_lora_spec))
        FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_UNSPECIFIED, -1, "struct_size too small");
    if ((rc = common_checks(d, err)) != SAC_OK) return rc;
    if (d->max_loras == 0) FAIL_NO_LORA(err);
    if (!model_find(d, spec->model)) FAIL(err, SAC_ERR_NOT_FOUND, SAC_REASON_UNKNOWN_MODEL, -1, "no such model");
    if (!sac_name_ok(spec->lora_id) || !sac_name_ok(spec->version))
        FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_BAD_LORA, -1, "lora_id or version is outside the grammar");
    for (uint32_t i = 0; i < d->n_loras; i++) {
        const sac_lora_rec *r = d->loras[i];
        if (r->spec.model != spec->model || strncmp(r->spec.lora_id, spec->lora_id, SAC_NAME_MAX) != 0 ||
            strncmp(r->spec.version, spec->version, SAC_NAME_MAX) != 0)
            continue;
        if (r->spec.weights_bytes != spec->weights_bytes || r->spec.load_time_ns != spec->load_time_ns)
            FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_BAD_LORA, -1, "loaded with other parameters");
        memset(out, 0, sizeof *out);
        out->struct_size = (uint32_t)sizeof *out;
        out->already_loaded = 1;
        out->lora = r->handle;
        return SAC_OK;
    }
    if (d->n_loras >= d->max_loras)
        FAIL(err, SAC_ERR_OUT_OF_MEMORY, SAC_REASON_NO_FREE_SLOT, -1, "every adapter slot is taken");
    d->load_lora = *spec;
    d->load_kind = SAC_LOAD_LORA;
    d->op = SAC_OP_LOAD;
    d->op_id = ++d->load_counter;
    memset(out, 0, sizeof *out);
    out->struct_size = (uint32_t)sizeof *out;
    out->load_id = d->op_id;
    out->load_time_ns = spec->load_time_ns;
    return SAC_OK;
}

int32_t sac_dev_lora_load_end(sac_device *d, uint64_t load_id, int32_t completed, sac_lora_t *lora, sac_err *err) {
    sac_lora_rec *r;
    if (!d) FAIL_NULL(err);
    if (d->op != SAC_OP_LOAD || d->load_kind != SAC_LOAD_LORA || d->op_id != load_id)
        FAIL(err, SAC_ERR_FAILED_PRECONDITION, SAC_REASON_UNSPECIFIED, -1, "no such adapter load in flight");
    if (lora) *lora = 0;
    if (!completed) {
        d->op = SAC_OP_NONE;
        d->load_kind = SAC_LOAD_NONE;
        return SAC_OK;
    }
    if (d->n_loras == d->loras_cap) {
        uint32_t nc = d->loras_cap ? 2 * d->loras_cap : 8;
        sac_lora_rec **nl = (sac_lora_rec **)realloc(d->loras, nc * sizeof *nl);
        if (!nl) { /* the load is dropped: nothing changed but the operation */
            d->op = SAC_OP_NONE;
            d->load_kind = SAC_LOAD_NONE;
            FAIL_OOM(err);
        }
        d->loras = nl;
        d->loras_cap = nc;
    }
    r = (sac_lora_rec *)calloc(1, sizeof *r);
    if (!r) {
        d->op = SAC_OP_NONE;
        d->load_kind = SAC_LOAD_NONE;
        FAIL_OOM(err);
    }
    r->spec = d->load_lora;
    r->handle = ++d->next_lora;
    r->version_id = sac_version_id("lora", r->spec.lora_id, r->spec.version);
    d->loras[d->n_loras++] = r;
    d->op = SAC_OP_NONE;
    d->load_kind = SAC_LOAD_NONE;
    if (lora) *lora = r->handle;
    return SAC_OK;
}

int32_t sac_dev_load_lora(sac_device *d, const sac_lora_spec *spec, sac_lora_t *lora, int32_t *already_loaded,
                          sac_err *err) {
    sac_lora_load_out lo;
    int32_t rc;
    memset(&lo, 0, sizeof lo);
    lo.struct_size = (uint32_t)sizeof lo;
    if ((rc = sac_dev_lora_load_begin(d, spec, &lo, err)) != SAC_OK) return rc;
    if (already_loaded) *already_loaded = lo.already_loaded;
    if (lo.already_loaded) {
        if (lora) *lora = lo.lora;
        return SAC_OK;
    }
    return sac_dev_lora_load_end(d, lo.load_id, 1, lora, err);
}

int32_t sac_dev_unload_lora(sac_device *d, sac_lora_t lora, sac_err *err) {
    int32_t rc;
    uint32_t idx = 0;
    sac_lora_rec *r;
    if (!d) FAIL_NULL(err);
    if ((rc = common_checks(d, err)) != SAC_OK) return rc;
    if (d->max_loras == 0) FAIL_NO_LORA(err);
    if (!(r = lora_find(d, lora))) FAIL(err, SAC_ERR_NOT_FOUND, SAC_REASON_UNKNOWN_LORA, -1, "no such adapter");
    if (r->seqs_open > 0)
        FAIL(err, SAC_ERR_FAILED_PRECONDITION, SAC_REASON_LORA_IN_USE, -1, "a sequence bound to the adapter is open");
    while (d->loras[idx] != r) idx++;
    memmove(&d->loras[idx], &d->loras[idx + 1], (d->n_loras - idx - 1) * sizeof d->loras[0]);
    d->n_loras--;
    free(r);
    return SAC_OK;
}

/* ------------------------------------------------------------------------------------------- */
/* blocks                                                                                       */

static uint32_t pool_pop(sac_device *d) {
    uint32_t b = d->stack_len ? d->stack[--d->stack_len] : d->next_fresh++;
    d->pool.allocated[b] = 1;
    d->n_alloc++;
    return b;
}

static int pool_push(sac_device *d, uint32_t b) { /* stack room was reserved by the caller */
    d->stack[d->stack_len++] = b;
    d->pool.allocated[b] = 0;
    d->n_alloc--;
    return 1;
}

int32_t sac_dev_alloc_blocks(sac_device *d, uint32_t n, uint32_t *out_blocks, sac_err *err) {
    int32_t rc;
    if (!d) FAIL_NULL(err);
    if ((rc = common_checks(d, err)) != SAC_OK) return rc;
    if ((rc = list_checks(d, n, err)) != SAC_OK) return rc;
    if (d->n_models == 0)
        FAIL(err, SAC_ERR_FAILED_PRECONDITION, SAC_REASON_NO_MODEL, -1, "no model is loaded");
    if (free_blocks(d) < n) FAIL(err, SAC_ERR_OUT_OF_MEMORY, SAC_REASON_NO_FREE_BLOCKS, -1, "not enough free blocks");
    if (!out_blocks) FAIL_NULL(err);
    for (uint32_t i = 0; i < n; i++) out_blocks[i] = pool_pop(d);
    return SAC_OK;
}

int32_t sac_dev_free_blocks(sac_device *d, const uint32_t *blocks, uint32_t n, uint64_t expect_epoch, sac_err *err) {
    int32_t rc;
    uint32_t i;
    if (!d) FAIL_NULL(err);
    if ((rc = common_checks(d, err)) != SAC_OK) return rc;
    if (expect_epoch != 0 && expect_epoch != d->epoch)
        FAIL(err, SAC_ERR_STALE_EPOCH, SAC_REASON_EPOCH, -1, "stale epoch");
    if ((rc = list_checks(d, n, err)) != SAC_OK) return rc;
    if (!blocks) FAIL_NULL(err);
    /* All or nothing: mark each block as freed while checking (a block listed twice is then "not
     * allocated" the second time), and undo the marks if an item fails. */
    for (i = 0; i < n; i++) {
        uint32_t b = blocks[i];
        if (b >= d->pool.total) {
            for (uint32_t j = 0; j < i; j++) d->pool.allocated[blocks[j]] = 1;
            FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_BLOCK_OUT_OF_RANGE, (int32_t)i, "block out of range");
        }
        if (!d->pool.allocated[b]) {
            for (uint32_t j = 0; j < i; j++) d->pool.allocated[blocks[j]] = 1;
            FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_BLOCK_NOT_ALLOCATED, (int32_t)i, "block is not allocated");
        }
        d->pool.allocated[b] = 0;
    }
    if (d->stack_len + (size_t)n > d->stack_cap) {
        size_t nc = d->stack_cap ? d->stack_cap : 256;
        uint32_t *ns;
        while (nc < d->stack_len + (size_t)n) nc <<= 1;
        ns = (uint32_t *)realloc(d->stack, nc * sizeof(uint32_t));
        if (!ns) {
            for (uint32_t j = 0; j < n; j++) d->pool.allocated[blocks[j]] = 1;
            FAIL_OOM(err);
        }
        d->stack = ns;
        d->stack_cap = (uint32_t)nc;
    }
    for (i = 0; i < n; i++) pool_push(d, blocks[i]);
    return SAC_OK;
}

/* ------------------------------------------------------------------------------------------- */
/* sequences                                                                                    */

int32_t sac_dev_open_seqs(sac_device *d, const sac_seq_spec *specs, uint32_t n, sac_seq_t *out, sac_err *err) {
    int32_t rc;
    uint32_t i;
    size_t len;
    sac_seq **created = NULL;
    if (!d) FAIL_NULL(err);
    if ((rc = common_checks(d, err)) != SAC_OK) return rc;
    if ((rc = list_checks(d, n, err)) != SAC_OK) return rc;
    if (!specs || !out) FAIL_NULL(err);
    for (i = 0; i < n; i++) {
        const sac_seq_spec *sp = &specs[i];
        if (!tag_valid(sp->request_tag, &len))
            FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_BAD_TAG, (int32_t)i, "bad request tag");
        if (!(sp->temperature >= 0.0f && sp->temperature <= 2.0f) || !(sp->top_p >= 0.0f && sp->top_p <= 1.0f))
            FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_BAD_SAMPLING, (int32_t)i, "bad sampling parameters");
        if (!model_find(d, sp->model))
            FAIL(err, SAC_ERR_NOT_FOUND, SAC_REASON_UNKNOWN_MODEL, (int32_t)i, "no such model");
        if (d->max_loras == 0) { /* no adapter slots: lora is reserved, as in API 0.1 */
            if (sp->lora != 0 || sp->reserved[0] != 0 || sp->reserved[1] != 0)
                FAIL(err, SAC_ERR_UNSUPPORTED, SAC_REASON_FEATURE, (int32_t)i, "lora and reserved fields must be 0");
        } else {
            if (sp->lora != 0) {
                const sac_lora_rec *lr = lora_find(d, sp->lora);
                if (!lr) FAIL(err, SAC_ERR_NOT_FOUND, SAC_REASON_UNKNOWN_LORA, (int32_t)i, "no such adapter");
                if (lr->spec.model != sp->model)
                    FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_BAD_LORA, (int32_t)i, "the adapter belongs to another model");
            }
            if (sp->reserved[0] != 0 || sp->reserved[1] != 0)
                FAIL(err, SAC_ERR_UNSUPPORTED, SAC_REASON_FEATURE, (int32_t)i, "reserved fields must be 0");
        }
    }
    if ((uint64_t)d->n_seqs + n > d->max_open_seqs)
        FAIL(err, SAC_ERR_LIMIT_EXCEEDED, SAC_REASON_TOO_MANY_SEQS, -1, "too many open sequences");
    if ((uint64_t)d->n_tags + n > d->max_tags) {
        /* The batch may exceed the cap: count its distinct new tags exactly. */
        uint64_t n_new = 0;
        size_t cap = 16, mask;
        uint32_t *set;
        while (cap < 2 * (size_t)n) cap <<= 1;
        set = (uint32_t *)calloc(cap, sizeof(uint32_t));
        if (!set) FAIL_OOM(err);
        mask = cap - 1;
        for (i = 0; i < n; i++) {
            uint32_t h;
            size_t j;
            int dup = 0;
            tag_valid(specs[i].request_tag, &len);
            h = tag_hash32(d, specs[i].request_tag, len);
            if (tag_find(d, specs[i].request_tag, len, h) >= 0) continue;
            for (j = h & mask; set[j]; j = (j + 1) & mask)
                if (strcmp(specs[set[j] - 1].request_tag, specs[i].request_tag) == 0) {
                    dup = 1;
                    break;
                }
            if (dup) continue;
            set[j] = i + 1;
            n_new++;
        }
        free(set);
        if ((uint64_t)d->n_tags + n_new > d->max_tags)
            FAIL(err, SAC_ERR_LIMIT_EXCEEDED, SAC_REASON_TOO_MANY_TAGS, -1, "too many distinct request tags");
    }
    /* Everything is valid. Reserve all memory first; after that nothing can fail. */
    created = (sac_seq **)calloc(n, sizeof *created);
    if (!created) FAIL_OOM(err);
    for (i = 0; i < n; i++) {
        created[i] = (sac_seq *)calloc(1, sizeof(sac_seq));
        if (!created[i]) goto fail;
    }
    {
        uint64_t need = (uint64_t)d->n_tags + n;
        if (need > d->max_tags) need = d->max_tags; /* at most max_tags records ever exist */
        if (!sht_reserve(d, d->n_seqs + n) || !tags_reserve(d, need > d->n_tags ? need : d->n_tags)) goto fail;
    }
    for (i = 0; i < n; i++) {
        const sac_seq_spec *sp = &specs[i];
        const sac_model_rec *m = model_find(d, sp->model);
        sac_seq *s = created[i];
        uint32_t h, tid;
        int64_t found;
        tag_valid(sp->request_tag, &len);
        h = tag_hash32(d, sp->request_tag, len);
        found = tag_find(d, sp->request_tag, len, h);
        tid = found >= 0 ? (uint32_t)found : tag_add(d, sp->request_tag, len, h);
        s->handle = d->next_seq + i;
        s->tag_id = tid;
        s->model = sp->model;
        s->model_idx = (uint32_t)(m - d->models);
        s->mv = m->version_id;
        s->lora = sp->lora ? lora_find(d, sp->lora) : NULL;
        s->lv = s->lora ? s->lora->version_id : 0;
        s->temperature = sp->temperature;
        s->top_p = sp->top_p;
        s->seed = sp->seed;
        s->k = sac_temp_to_k(sp->temperature);
        sac_sip13_128_w6(d->k0, d->k1, 0, 0, 0xFFFFFFFFull | (0xFFFFFFFFull << 32), s->mv, s->lv, 0, &s->c0_lo,
                         &s->c0_hi);
    }
    for (i = 0; i < n; i++) {
        sac_seq *s = created[i];
        sht_insert(d, s);
        d->tags[s->tag_id].seqs_open++;
        if (s->lora) s->lora->seqs_open++;
        out[i] = s->handle;
    }
    d->next_seq += n;
    d->n_seqs += n;
    free(created);
    return SAC_OK;
fail:
    for (i = 0; i < n; i++) free(created[i]);
    free(created);
    FAIL_OOM(err);
}

static void seq_detach(sac_device *d, sac_seq *s) {
    sac_tagrec *t = &d->tags[s->tag_id];
    t->seqs_open--;
    t->table_blocks -= s->tlen;
    if (s->lora) s->lora->seqs_open--;
    sht_remove(d, s->handle);
    d->n_seqs--;
    seq_free(s);
}

int32_t sac_dev_close_seqs(sac_device *d, const sac_seq_t *seqs, uint32_t n, uint32_t *closed, uint32_t *unknown,
                           sac_err *err) {
    int32_t rc;
    uint32_t nc = 0, nu = 0;
    if (!d) FAIL_NULL(err);
    if ((rc = common_checks(d, err)) != SAC_OK) return rc;
    if ((rc = list_checks(d, n, err)) != SAC_OK) return rc;
    if (!seqs) FAIL_NULL(err);
    for (uint32_t i = 0; i < n; i++) {
        sac_seq *s = sac_seq_find(d, seqs[i]);
        if (s) {
            seq_detach(d, s);
            nc++;
        } else {
            nu++;
        }
    }
    if (closed) *closed = nc;
    if (unknown) *unknown = nu;
    return SAC_OK;
}

/* ------------------------------------------------------------------------------------------- */
/* faults and reset                                                                             */

/* Drops the operation in flight, closes every sequence, frees every block (initial stack) and
 * destroys all slot contents. Shared by Reset and a fault (section 9). */
void sac_dev_close_all(sac_device *d) {
    if (d->op == SAC_OP_LOAD && d->load_kind == SAC_LOAD_MODEL) {
        sac_pool_free(&d->pending_pool);
        d->has_pending = 0;
    }
    d->op = SAC_OP_NONE;
    d->load_kind = SAC_LOAD_NONE;
    for (size_t j = 0; j < d->sht_cap; j++) {
        sac_seq *s = d->sht[j].s;
        if (!s) continue;
        d->tags[s->tag_id].seqs_open = 0;
        d->tags[s->tag_id].table_blocks = 0;
        seq_free(s);
        d->sht[j].s = NULL;
        d->sht[j].key = 0;
    }
    d->n_seqs = 0;
    for (uint32_t i = 0; i < d->n_loras; i++) d->loras[i]->seqs_open = 0;
    for (uint32_t i = 0; i < d->n_exports; i++) free(d->exports[i].blocks); /* every export is released, every import dropped (7.1) */
    d->n_exports = 0;
    d->export_blocks_open = 0;
    for (uint32_t i = 0; i < d->n_imports; i++) free(d->imports[i].blocks);
    d->n_imports = 0;
    d->import_blocks_in_flight = 0;
    d->undo_n = 0;
    d->undo_on = 0;
    if (d->pool.total) pool_reset_contents(d);
    else {
        d->next_fresh = 0;
        d->stack_len = 0;
        d->n_alloc = 0;
        d->hi_block = 0;
    }
}

int32_t sac_dev_fault(sac_device *d) {
    if (!d) return SAC_ERR_INVALID_ARGUMENT;
    if (d->state == SAC_STATE_FAULTED) return SAC_OK;
    sac_dev_close_all(d);
    d->state = SAC_STATE_FAULTED;
    d->device_errors_total++;
    return SAC_OK;
}

int32_t sac_dev_reset(sac_device *d, sac_err *err) {
    if (!d) FAIL_NULL(err);
    sac_dev_close_all(d);
    d->state = SAC_STATE_READY;
    d->epoch++;
    if (d->epoch == 0) d->epoch = 1; /* 0 means "do not check" in FreeBlocks */
    d->resets_total++;
    return SAC_OK;
}

/* ------------------------------------------------------------------------------------------- */
/* KV export and import (7.1)                                                                   */

#define FAIL_NO_KV(err) \
    FAIL((err), SAC_ERR_UNSUPPORTED, SAC_REASON_FEATURE, -1, "the device has no KV transfer")

static void put_le64(uint8_t *p, uint64_t x) {
    for (int i = 0; i < 8; i++) p[i] = (uint8_t)(x >> (8 * i));
}

static uint64_t get_le64(const uint8_t *p) {
    uint64_t x = 0;
    for (int i = 7; i >= 0; i--) x = (x << 8) | p[i];
    return x;
}

/* Index of the open export with this id in d->exports (ids ascend), or -1. */
static int64_t export_find(const sac_device *d, uint64_t id) {
    int64_t lo = 0, hi = (int64_t)d->n_exports - 1;
    while (lo <= hi) {
        int64_t mid = lo + (hi - lo) / 2;
        uint64_t v = d->exports[mid].id;
        if (v == id) return mid;
        if (v < id) lo = mid + 1;
        else hi = mid - 1;
    }
    return -1;
}

static void export_remove(sac_device *d, uint32_t idx) {
    free(d->exports[idx].blocks);
    d->export_blocks_open -= d->exports[idx].n_blocks;
    memmove(&d->exports[idx], &d->exports[idx + 1], (d->n_exports - idx - 1) * sizeof d->exports[0]);
    d->n_exports--;
}

/* The KV counters of a tag, created on first use; 0 if the memory is not there. Called by the calls that count, before they change
 * anything, so that the counting itself cannot fail. */
static int tagkv_reserve(sac_device *d, uint32_t tag_id) {
    sac_tagrec *t = &d->tags[tag_id];
    if (t->kvi) return 1;
    if (d->n_kvtags == d->kvtags_cap) {
        uint32_t nc = d->kvtags_cap ? 2 * d->kvtags_cap : 16;
        sac_tagkv *nk = (sac_tagkv *)realloc(d->kvtags, (size_t)nc * sizeof *nk);
        if (!nk) return 0;
        d->kvtags = nk;
        d->kvtags_cap = nc;
    }
    memset(&d->kvtags[d->n_kvtags], 0, sizeof d->kvtags[0]);
    t->kvi = ++d->n_kvtags;
    return 1;
}

static sac_tagkv *tagkv_of(sac_device *d, uint32_t tag_id) { return &d->kvtags[d->tags[tag_id].kvi - 1]; }

static void export_out_of(const sac_device *d, const sac_export_rec *r, sac_export_out *out) {
    memset(out, 0, sizeof *out);
    out->struct_size = (uint32_t)sizeof *out;
    out->n_blocks = r->n_blocks;
    out->export_id = r->id;
    out->epoch = r->epoch;
    out->bytes = r->bytes;
    out->kv_bytes_per_token = r->kv_bpt;
    out->model_version_id = r->mv;
    out->lora_version_id = r->lv;
    out->seq = r->seq;
    out->tag_id = r->tag_id;
    out->block_tokens = d->bt;
}

/* The checks of the items of a list of blocks that must be allocated and distinct (ExportKV and ImportKV): for each item in index
 * order BLOCK_OUT_OF_RANGE, BLOCK_NOT_ALLOCATED, DUPLICATE_BLOCK. A block seen is marked 2 in the allocation map while the checks
 * run and put back to 1, whatever the outcome. */
static int32_t block_list_checks(sac_device *d, const uint32_t *blocks, uint32_t n, sac_err *err) {
    int32_t code = 0, reason = 0, index = -1;
    const char *msg = NULL;
    uint32_t i, seen = 0;
    for (i = 0; i < n; i++) {
        uint32_t b = blocks[i];
        if (b >= d->pool.total) {
            code = SAC_ERR_INVALID_ARGUMENT, reason = SAC_REASON_BLOCK_OUT_OF_RANGE, msg = "block out of range";
        } else if (d->pool.allocated[b] == 2) {
            code = SAC_ERR_INVALID_ARGUMENT, reason = SAC_REASON_DUPLICATE_BLOCK, msg = "block listed twice";
        } else if (!d->pool.allocated[b]) {
            code = SAC_ERR_INVALID_ARGUMENT, reason = SAC_REASON_BLOCK_NOT_ALLOCATED, msg = "block is not allocated";
        }
        if (msg) {
            index = (int32_t)i;
            break;
        }
        d->pool.allocated[b] = 2;
        seen++;
    }
    for (i = 0; i < seen; i++) d->pool.allocated[blocks[i]] = 1;
    if (msg) FAIL(err, code, reason, index, msg);
    return SAC_OK;
}

int32_t sac_dev_export_kv(sac_device *d, sac_seq_t seq, const uint32_t *blocks, uint32_t n, sac_export_out *out, sac_err *err) {
    int32_t rc;
    const sac_seq *s;
    uint32_t *copy;
    sac_export_rec *r;
    sac_u128 bytes;
    if (!d || !out) FAIL_NULL(err);
    if ((rc = common_checks(d, err)) != SAC_OK) return rc;
    if (d->max_exports == 0) FAIL_NO_KV(err);
    if (!(s = sac_seq_find(d, seq))) FAIL(err, SAC_ERR_NOT_FOUND, SAC_REASON_UNKNOWN_SEQ, -1, "no such sequence");
    if ((rc = list_checks(d, n, err)) != SAC_OK) return rc;
    if (!blocks) FAIL_NULL(err);
    if ((rc = block_list_checks(d, blocks, n, err)) != SAC_OK) return rc;
    if (d->n_exports >= d->max_exports)
        FAIL(err, SAC_ERR_LIMIT_EXCEEDED, SAC_REASON_EXPORT_LIMIT, -1, "too many exports are open");
    if (d->export_blocks_open + n > d->max_export_blocks)
        FAIL(err, SAC_ERR_LIMIT_EXCEEDED, SAC_REASON_EXPORT_LIMIT, -1, "the open exports would hold too many blocks");
    /* everything is valid: reserve the memory, then nothing can fail */
    if (!tagkv_reserve(d, s->tag_id)) FAIL_OOM(err);
    if (d->n_exports == d->exports_cap) {
        uint32_t nc = d->exports_cap ? 2 * d->exports_cap : 16;
        sac_export_rec *ne = (sac_export_rec *)realloc(d->exports, (size_t)nc * sizeof *ne);
        if (!ne) FAIL_OOM(err);
        d->exports = ne;
        d->exports_cap = nc;
    }
    copy = (uint32_t *)malloc((size_t)n * sizeof(uint32_t));
    if (!copy) FAIL_OOM(err);
    memcpy(copy, blocks, (size_t)n * sizeof(uint32_t));
    r = &d->exports[d->n_exports++];
    memset(r, 0, sizeof *r);
    r->id = d->next_export++;
    r->epoch = d->epoch;
    r->seq = s->handle;
    r->mv = s->mv;
    r->lv = s->lv;
    r->kv_bpt = d->models[s->model_idx].spec.kv_bytes_per_token;
    bytes = (sac_u128)n * d->kv_block_bytes;
    r->bytes = bytes > 0xFFFFFFFFFFFFFFFFull ? 0xFFFFFFFFFFFFFFFFull : (uint64_t)bytes;
    r->tag_id = s->tag_id;
    r->n_blocks = n;
    r->blocks = copy;
    tagkv_of(d, s->tag_id)->export_blocks += n;
    d->export_blocks_open += n;
    d->exports_total++;
    export_out_of(d, r, out);
    out->exports_open = d->n_exports;
    return SAC_OK;
}

int32_t sac_dev_release_exports(sac_device *d, const uint64_t *ids, uint32_t n, uint32_t n_listed_ids,
                                uint32_t n_listed_handles, uint32_t *released, uint32_t *unknown, sac_err *err) {
    int32_t rc;
    uint32_t nr = 0, nu = 0;
    if (!d) FAIL_NULL(err);
    if ((rc = common_checks(d, err)) != SAC_OK) return rc;
    if (d->max_exports == 0) FAIL_NO_KV(err);
    if (n_listed_ids == 0 && n_listed_handles == 0)
        FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_BAD_COUNT, -1, "empty lists");
    if (n_listed_ids > d->max_list_items || n_listed_handles > d->max_list_items)
        FAIL(err, SAC_ERR_LIMIT_EXCEEDED, SAC_REASON_LIST_TOO_LONG, -1, "list too long");
    if (n && !ids) FAIL_NULL(err);
    for (uint32_t i = 0; i < n; i++) {
        int64_t k = export_find(d, ids[i]);
        if (k >= 0) {
            export_remove(d, (uint32_t)k);
            nr++;
        } else {
            nu++;
        }
    }
    if (released) *released = nr;
    if (unknown) *unknown = nu;
    return SAC_OK;
}

int32_t sac_dev_export_close(sac_device *d, uint64_t export_id) {
    int64_t k;
    if (!d) return 0;
    k = export_find(d, export_id);
    if (k < 0) return 0;
    export_remove(d, (uint32_t)k);
    return 1;
}

int32_t sac_dev_get_export(const sac_device *d, uint64_t export_id, sac_export_out *out, sac_err *err) {
    int64_t k;
    if (!d || !out) FAIL_NULL(err);
    k = export_find(d, export_id);
    if (k < 0) FAIL(err, SAC_ERR_NOT_FOUND, SAC_REASON_UNKNOWN_EXPORT, -1, "no such export");
    export_out_of(d, &d->exports[k], out);
    return SAC_OK;
}

int32_t sac_dev_list_exports(const sac_device *d, sac_export_out *out, uint32_t cap, uint32_t *n) {
    if (!d || (cap && !out)) return SAC_ERR_INVALID_ARGUMENT;
    for (uint32_t i = 0; i < d->n_exports && i < cap; i++) export_out_of(d, &d->exports[i], &out[i]);
    if (n) *n = d->n_exports;
    return SAC_OK;
}

int32_t sac_dev_export_blocks(const sac_device *d, uint64_t export_id, uint32_t *out, uint32_t cap, uint32_t *n, sac_err *err) {
    int64_t k;
    const sac_export_rec *r;
    if (!d || (cap && !out)) FAIL_NULL(err);
    k = export_find(d, export_id);
    if (k < 0) FAIL(err, SAC_ERR_NOT_FOUND, SAC_REASON_UNKNOWN_EXPORT, -1, "no such export");
    r = &d->exports[k];
    for (uint32_t i = 0; i < r->n_blocks && i < cap; i++) out[i] = r->blocks[i];
    if (n) *n = r->n_blocks;
    return SAC_OK;
}

int32_t sac_dev_export_read(const sac_device *d, uint64_t export_id, uint8_t *image, size_t cap, size_t *len, sac_err *err) {
    int64_t k;
    const sac_export_rec *r;
    size_t need;
    const uint32_t shift = d ? d->bt_shift : 0;
    if (!d) FAIL_NULL(err);
    k = export_find(d, export_id);
    if (k < 0) FAIL(err, SAC_ERR_NOT_FOUND, SAC_REASON_UNKNOWN_EXPORT, -1, "no such export");
    r = &d->exports[k];
    need = (size_t)r->n_blocks * d->bt * SAC_SLOT_IMAGE_BYTES;
    if (len) *len = need;
    if (!image || cap < need) FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_UNSPECIFIED, -1, "the image buffer is too small");
    for (uint32_t i = 0; i < r->n_blocks; i++) {
        size_t si0 = (size_t)r->blocks[i] << shift;
        uint8_t *p = image + (size_t)i * d->bt * SAC_SLOT_IMAGE_BYTES;
        for (uint32_t j = 0; j < d->bt; j++, p += SAC_SLOT_IMAGE_BYTES) {
            put_le64(p, d->pool.slots[si0 + j].lo);
            put_le64(p + 8, d->pool.slots[si0 + j].hi);
            p[16] = d->pool.us[si0 + j];
        }
    }
    if (d->op == SAC_OP_STEP && d->undo_n > 0) {
        /* The Step in flight has written slots that are not committed yet: put back what they held. The pre-images are in the order
         * of the writes, so the first one of a slot written twice is applied last. */
        uint32_t *where = (uint32_t *)malloc((size_t)d->pool.total * sizeof(uint32_t));
        if (!where) FAIL_OOM(err);
        memset(where, 0xFF, (size_t)d->pool.total * sizeof(uint32_t));
        for (uint32_t i = 0; i < r->n_blocks; i++) where[r->blocks[i]] = i;
        for (uint64_t u = d->undo_n; u > 0; u--) {
            const sac_undo *e = &d->undo[u - 1];
            uint32_t b = (uint32_t)(e->si >> shift), at = where[b];
            if (at != 0xFFFFFFFFu) {
                uint8_t *p = image + ((size_t)at * d->bt + (size_t)(e->si & (d->bt - 1u))) * SAC_SLOT_IMAGE_BYTES;
                put_le64(p, e->lo);
                put_le64(p + 8, e->hi);
                p[16] = (uint8_t)e->us;
            }
        }
        free(where);
    }
    return SAC_OK;
}

int32_t sac_dev_import_begin(sac_device *d, sac_seq_t seq, const sac_export_desc *desc, const uint32_t *blocks, uint32_t n,
                             sac_import_out *out, sac_err *err) {
    int32_t rc;
    const sac_seq *s;
    uint32_t *copy;
    sac_import_rec *r;
    if (!d || !desc || !out) FAIL_NULL(err);
    if (desc->struct_size < sizeof(sac_export_desc))
        FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_UNSPECIFIED, -1, "struct_size too small");
    if (d->state == SAC_STATE_FAULTED)
        FAIL(err, SAC_ERR_DEVICE_ERROR, SAC_REASON_FAULTED, -1, "the device is faulted; reset it");
    if (d->max_exports == 0) FAIL_NO_KV(err);
    if (!(s = sac_seq_find(d, seq))) FAIL(err, SAC_ERR_NOT_FOUND, SAC_REASON_UNKNOWN_SEQ, -1, "no such sequence");
    if (desc->verdict != SAC_EXPORT_OK && desc->verdict != SAC_EXPORT_UNKNOWN)
        FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_BAD_EXPORT, -1, "not a handle of this deployment");
    if (d->n_imports >= d->max_imports)
        FAIL(err, SAC_ERR_LIMIT_EXCEEDED, SAC_REASON_QUEUE_FULL, -1, "too many imports are in flight");
    if (desc->verdict == SAC_EXPORT_OK && d->import_blocks_in_flight + desc->n_blocks > d->max_import_blocks)
        FAIL(err, SAC_ERR_LIMIT_EXCEEDED, SAC_REASON_QUEUE_FULL, -1, "the imports in flight would hold too many blocks");
    if (desc->verdict == SAC_EXPORT_UNKNOWN)
        FAIL(err, SAC_ERR_NOT_FOUND, SAC_REASON_UNKNOWN_EXPORT, -1, "the export is not open");
    if (d->models[s->model_idx].spec.kv_bytes_per_token != desc->kv_bytes_per_token || d->bt != desc->block_tokens)
        FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_KV_MISMATCH, -1, "the KV of the export has another shape");
    if (n == 0 || n != desc->n_blocks)
        FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_BAD_COUNT, -1, n == 0 ? "empty list" : "not as many blocks as the export has");
    if (n > d->max_list_items) FAIL(err, SAC_ERR_LIMIT_EXCEEDED, SAC_REASON_LIST_TOO_LONG, -1, "list too long");
    if (!blocks) FAIL_NULL(err);
    if ((rc = block_list_checks(d, blocks, n, err)) != SAC_OK) return rc;
    if (!tagkv_reserve(d, s->tag_id)) FAIL_OOM(err);
    if (d->n_imports == d->imports_cap) {
        uint32_t nc = d->imports_cap ? 2 * d->imports_cap : 16;
        sac_import_rec *ni = (sac_import_rec *)realloc(d->imports, (size_t)nc * sizeof *ni);
        if (!ni) FAIL_OOM(err);
        d->imports = ni;
        d->imports_cap = nc;
    }
    copy = (uint32_t *)malloc((size_t)n * sizeof(uint32_t));
    if (!copy) FAIL_OOM(err);
    memcpy(copy, blocks, (size_t)n * sizeof(uint32_t));
    r = &d->imports[d->n_imports++];
    memset(r, 0, sizeof *r);
    r->id = d->next_import++;
    r->bytes = desc->bytes;
    r->tag_id = s->tag_id;
    r->n_blocks = n;
    r->blocks = copy;
    d->import_blocks_in_flight += n;
    memset(out, 0, sizeof *out);
    out->struct_size = (uint32_t)sizeof *out;
    out->tag_id = s->tag_id;
    out->import_id = r->id;
    out->epoch = d->epoch;
    out->bytes = desc->bytes;
    out->image_bytes = (uint64_t)n * d->bt * SAC_SLOT_IMAGE_BYTES;
    out->imports_in_flight = d->n_imports;
    return SAC_OK;
}

int32_t sac_dev_import_end(sac_device *d, uint64_t import_id, int32_t completed, const uint8_t *image, size_t image_len,
                           uint64_t t_xfer_ns, sac_err *err) {
    int64_t lo = 0, hi, k = -1;
    sac_import_rec *r;
    sac_tagkv *kv;
    if (!d) FAIL_NULL(err);
    hi = (int64_t)d->n_imports - 1;
    while (lo <= hi) { /* the ids of the imports in flight ascend */
        int64_t mid = lo + (hi - lo) / 2;
        if (d->imports[mid].id == import_id) {
            k = mid;
            break;
        }
        if (d->imports[mid].id < import_id) lo = mid + 1;
        else hi = mid - 1;
    }
    if (k < 0) FAIL(err, SAC_ERR_FAILED_PRECONDITION, SAC_REASON_UNSPECIFIED, -1, "no such import in flight");
    r = &d->imports[k];
    if (!completed) {
        free(r->blocks);
        d->import_blocks_in_flight -= r->n_blocks;
        memmove(r, r + 1, (d->n_imports - (uint32_t)k - 1) * sizeof *r);
        d->n_imports--;
        return SAC_OK;
    }
    if (d->op == SAC_OP_STEP) FAIL(err, SAC_ERR_BUSY, SAC_REASON_STEP_IN_FLIGHT, -1, "a step is in flight");
    if (d->op == SAC_OP_LOAD) FAIL(err, SAC_ERR_BUSY, SAC_REASON_LOAD_IN_FLIGHT, -1, "a load is in flight");
    if (!image || image_len != (size_t)r->n_blocks * d->bt * SAC_SLOT_IMAGE_BYTES)
        FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_UNSPECIFIED, -1, "the image is not as large as the blocks of the import");
    for (size_t o = 16; o < image_len; o += SAC_SLOT_IMAGE_BYTES)
        if (image[o] > SAC_U_INVALID) FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_UNSPECIFIED, -1, "a UTF-8 state of the image is not valid");
    for (uint32_t i = 0; i < r->n_blocks; i++) {
        uint32_t b = r->blocks[i];
        size_t si0 = (size_t)b << d->bt_shift;
        const uint8_t *p = image + (size_t)i * d->bt * SAC_SLOT_IMAGE_BYTES;
        sac_blockmeta *m = &d->pool.meta[b];
        for (uint32_t j = 0; j < d->bt; j++, p += SAC_SLOT_IMAGE_BYTES) {
            d->pool.slots[si0 + j].lo = get_le64(p);
            d->pool.slots[si0 + j].hi = get_le64(p + 8);
            d->pool.us[si0 + j] = p[16];
        }
        m->wver++; /* a new content version: no cached digest of the block is valid any more */
        m->dig_lbn1 = 0;
        if (b >= d->hi_block) d->hi_block = b + 1u;
    }
    kv = tagkv_of(d, r->tag_id); /* reserved by sac_dev_import_begin */
    kv->import_blocks += r->n_blocks;
    kv->import_bytes += r->bytes;
    kv->xfer_ns += t_xfer_ns;
    d->imports_total++;
    free(r->blocks);
    d->import_blocks_in_flight -= r->n_blocks;
    memmove(r, r + 1, (d->n_imports - (uint32_t)k - 1) * sizeof *r);
    d->n_imports--;
    return SAC_OK;
}

int32_t sac_dev_get_kv_stats(const sac_device *d, sac_kv_stats *out) {
    if (!d || !out) return SAC_ERR_INVALID_ARGUMENT;
    memset(out, 0, sizeof *out);
    out->struct_size = (uint32_t)sizeof *out;
    out->exports_open = d->n_exports;
    out->imports_in_flight = d->n_imports;
    out->max_exports = d->max_exports;
    out->max_imports = d->max_imports;
    out->max_export_blocks = d->max_export_blocks;
    out->max_import_blocks = d->max_import_blocks;
    out->exports_total = d->exports_total;
    out->imports_total = d->imports_total;
    out->export_blocks_open = d->export_blocks_open;
    out->import_blocks_in_flight = d->import_blocks_in_flight;
    return SAC_OK;
}

int32_t sac_dev_tag_kv_stats(const sac_device *d, uint32_t tag_id, sac_tag_kv_stats *out) {
    if (!d || !out) return SAC_ERR_INVALID_ARGUMENT;
    if (tag_id >= d->n_tags) return SAC_ERR_NOT_FOUND;
    memset(out, 0, sizeof *out);
    out->struct_size = (uint32_t)sizeof *out;
    out->tag_id = tag_id;
    if (d->tags[tag_id].kvi) {
        const sac_tagkv *kv = &d->kvtags[d->tags[tag_id].kvi - 1];
        out->kv_export_blocks = kv->export_blocks;
        out->kv_import_blocks = kv->import_blocks;
        out->kv_import_bytes = kv->import_bytes;
        out->kv_xfer_ns = kv->xfer_ns;
    }
    return SAC_OK;
}

/* ------------------------------------------------------------------------------------------- */
/* statistics                                                                                   */

int32_t sac_dev_get_stats(const sac_device *d, sac_dev_stats *out) {
    if (!d || !out) return SAC_ERR_INVALID_ARGUMENT;
    OUT_PREP(out, sac_dev_stats);
    out->state = d->state;
    out->step_in_flight = d->op == SAC_OP_STEP;
    out->kv_blocks_total = d->pool.total;
    out->kv_blocks_allocated = d->n_alloc;
    out->seqs_open = d->n_seqs;
    out->tags_total = d->n_tags;
    out->load_in_flight = d->op == SAC_OP_LOAD;
    out->epoch = d->epoch;
    out->steps_total = d->steps_total;
    out->prefill_tokens_total = d->prefill_total;
    out->decode_tokens_total = d->decode_total;
    out->tokens_produced_total = d->produced_total;
    out->device_ns_total = d->device_ns_total;
    out->device_ns_spec = d->device_ns_spec;
    out->device_ns_sys = d->device_ns_sys;
    out->resets_total = d->resets_total;
    out->device_errors_total = d->device_errors_total;
    out->busy_total = d->busy_total;
    return SAC_OK;
}

static void fill_tag_stats(const sac_device *d, uint32_t id, sac_tag_stats *out) {
    const sac_tagrec *t = &d->tags[id];
    out->known = 1;
    out->tag_id = id;
    out->tag_class = t->cls;
    out->prefill_tokens = t->prefill;
    out->decode_tokens = t->decode;
    out->tokens_produced = t->produced;
    out->device_ns = t->device_ns;
    out->steps = t->steps;
    out->seqs_open = t->seqs_open;
    out->table_blocks = t->table_blocks;
}

int32_t sac_dev_get_tag_stats(const sac_device *d, const char *tag, sac_tag_stats *out) {
    size_t len;
    if (!d || !out) return SAC_ERR_INVALID_ARGUMENT;
    OUT_PREP(out, sac_tag_stats);
    if (tag && tag_valid(tag, &len)) {
        int64_t id = tag_find(d, tag, len, tag_hash32(d, tag, len));
        if (id >= 0) fill_tag_stats(d, (uint32_t)id, out);
    }
    return SAC_OK;
}

uint32_t sac_dev_tag_count(const sac_device *d) { return d ? d->n_tags : 0; }

int32_t sac_dev_tag_at(const sac_device *d, uint32_t tag_id, char *name, size_t cap, sac_tag_stats *out) {
    if (!d) return SAC_ERR_INVALID_ARGUMENT;
    if (tag_id >= d->n_tags) return SAC_ERR_NOT_FOUND;
    if (name && cap) {
        const sac_tagrec *t = &d->tags[tag_id];
        size_t n = t->name_len < cap - 1 ? t->name_len : cap - 1;
        memcpy(name, d->names + t->name_off, n);
        name[n] = 0;
    }
    if (out) {
        OUT_PREP(out, sac_tag_stats);
        fill_tag_stats(d, tag_id, out);
    }
    return SAC_OK;
}
