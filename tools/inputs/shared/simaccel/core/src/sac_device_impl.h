/* sac_device_impl.h - the layout of a sac_device. Internal; shared by sac_device.c and sac_step.c. */
#ifndef SAC_DEVICE_IMPL_H
#define SAC_DEVICE_IMPL_H

#include "sac_internal.h"

enum { SAC_OP_NONE = 0, SAC_OP_STEP = 1, SAC_OP_LOAD = 2 };
enum { SAC_LOAD_NONE = 0, SAC_LOAD_MODEL = 1, SAC_LOAD_LORA = 2 }; /* what the load in flight (SAC_OP_LOAD) loads */

typedef struct sac_model_rec {
    sac_model_spec spec;
    sac_model_t handle;
    uint32_t max_blocks;       /* ceil(max_context / block_tokens) */
    uint64_t version_id;
    uint64_t t_step_max_ns;
} sac_model_rec;

/* One slot of KV memory: the chain value c(p); the UTF-8 state lives in a parallel byte array. */
typedef struct sac_slot {
    uint64_t lo, hi;
} sac_slot;

/* Per physical block: the write version (slot writes since the pool was derived, 64 bits) and the
 * digest cache entry (3.3): the digest XOR_{i < dig_cnt} H'(label of slot i, block_tokens * logical index + i)
 * of the first dig_cnt slots, valid for one logical index and one write version. dig_lbn1 = 0 means "no digest",
 * so a zeroed array is an empty cache. A write to slot dig_cnt of a block whose digest is valid extends the
 * digest (and keeps it valid); any other write only changes the write version, which drops it. */
typedef struct sac_blockmeta {
    uint64_t wver;
    uint64_t dig;
    uint64_t dig_wver;
    uint32_t dig_lbn1;
    uint32_t dig_cnt;
} sac_blockmeta;

typedef struct sac_pool {
    uint32_t total;          /* blocks */
    uint8_t *allocated;      /* [total] 0/1 */
    sac_slot *slots;         /* [total * block_tokens] */
    uint8_t *us;             /* [total * block_tokens] */
    sac_blockmeta *meta;     /* [total] */
} sac_pool;

/* A loaded adapter (5.1). Allocated on its own so that a sequence can point to it: the array of pointers moves, the records do not. */
typedef struct sac_lora_rec {
    sac_lora_spec spec;
    sac_lora_t handle;
    uint32_t seqs_open;      /* open sequences bound to the adapter */
    uint64_t version_id;     /* sac_version_id("lora", lora_id, version) */
    uint64_t stamp;          /* id of the step that counted this adapter last (lora_count) */
} sac_lora_rec;

typedef struct sac_seq {
    uint64_t handle;
    uint64_t seed;
    uint64_t mv, lv;
    sac_lora_rec *lora;      /* the adapter the sequence is bound to, NULL without one */
    uint64_t c0_lo, c0_hi;   /* c(-1) of 3.2 */
    uint64_t stamp;          /* duplicate detection inside one Step */
    float temperature, top_p;
    uint32_t tag_id;
    uint32_t model_idx;      /* index into the model array; stable while a sequence of the model is open */
    sac_model_t model;
    uint32_t k;              /* rank exponent index of 3.7; 0 for greedy */
    uint32_t *table;         /* block table */
    uint32_t tlen, tcap;
} sac_seq;

typedef struct sac_seqslot {
    uint64_t key;
    sac_seq *s;
} sac_seqslot;

typedef struct sac_tagrec {
    uint64_t prefill, decode, produced, device_ns, steps;
    uint64_t stamp;          /* id of the step that counted this tag last */
    uint32_t seqs_open, table_blocks;
    uint32_t name_off, h32;
    uint8_t name_len, cls;
    uint32_t kvi;            /* API 0.3: 1 + the index of the KV counters of the tag in sac_device.kvtags, 0 if it has none (in the padding) */
} sac_tagrec;

/* API 0.3: the KV counters of a tag that has exported or imported (allocated on use, so a device that never does costs nothing). */
typedef struct sac_tagkv {
    uint64_t export_blocks, import_blocks, import_bytes, xfer_ns;
} sac_tagkv;

/* An open export (7.1). The block list is the caller's, copied. */
typedef struct sac_export_rec {
    uint64_t id, epoch, seq;
    uint64_t mv, lv;
    uint64_t kv_bpt;         /* kv_bytes_per_token of the model of the sequence */
    uint64_t bytes;
    uint32_t tag_id, n_blocks;
    uint32_t *blocks;
} sac_export_rec;

/* An import between sac_dev_import_begin and sac_dev_import_end (7.1). */
typedef struct sac_import_rec {
    uint64_t id, bytes;
    uint32_t tag_id, n_blocks;
    uint32_t *blocks;
} sac_import_rec;

/* The content that a slot held before the Step in flight wrote it (7.1, the committed content of an export). */
typedef struct sac_undo {
    uint64_t si;             /* index of the slot in the pool */
    uint64_t lo, hi;
    uint64_t us;
} sac_undo;

struct sac_device {
    /* configuration */
    uint32_t device_index;
    uint64_t hbm_bytes;
    uint32_t bt, bt_shift;
    uint32_t max_batch, max_step_tokens, max_open_seqs, max_models, max_tags, max_list_items;
    uint32_t max_loras;
    uint32_t max_exports, max_imports;   /* API 0.3 */
    uint32_t max_export_blocks, max_import_blocks; /* the blocks of all open exports / of all imports in flight (never 0 here: the default) */
    double time_scale;
    const sac_vocab *vocab;
    uint32_t vocab_size, n_special;
    const uint8_t *vnext;
    sac_latency_fn latency;
    void *latency_user;
    uint64_t k0, k1, k2, k3;        /* salt key, H' keys (3.1) */
    uint64_t tag_k0, tag_k1;        /* key of the tag hash table (no output depends on it) */
    uint64_t seq0;

    /* state */
    int32_t state;
    uint64_t epoch;
    uint64_t steps_total, prefill_total, decode_total, produced_total;
    uint64_t device_ns_total, device_ns_spec, device_ns_sys;
    uint64_t resets_total, device_errors_total, busy_total;

    /* models and the pool */
    sac_model_rec *models;
    uint32_t n_models, models_cap;
    sac_model_t next_model;
    uint64_t weights_sum, kv_block_bytes;
    sac_lora_rec **loras;           /* the loaded adapters in load order */
    uint32_t n_loras, loras_cap;
    sac_lora_t next_lora;
    sac_pool pool;
    uint32_t next_fresh;            /* blocks >= next_fresh were never allocated since the stack was built */
    uint32_t *stack;                /* freed blocks, top at the end; above the fresh blocks */
    uint32_t stack_len, stack_cap;
    uint32_t hi_block;              /* blocks >= hi_block hold no slot or meta data */
    uint32_t n_alloc;

    /* KV export and import (7.1) */
    sac_export_rec *exports;        /* the open exports in creation order (ids ascend) */
    uint32_t n_exports, exports_cap;
    uint64_t next_export;
    sac_import_rec *imports;        /* the imports in flight (ids ascend) */
    uint32_t n_imports, imports_cap;
    uint64_t next_import;
    uint64_t exports_total, imports_total;
    uint64_t export_blocks_open;    /* the sum of n_blocks of the open exports */
    uint64_t import_blocks_in_flight; /* the sum of n_blocks of the imports in flight */
    sac_tagkv *kvtags;
    uint32_t n_kvtags, kvtags_cap;
    sac_undo *undo;                 /* the previous contents of the slots that the Step in flight wrote (only while an export is open) */
    uint64_t undo_n, undo_cap;
    int undo_on;                    /* the Step in flight records them */

    /* sequences */
    uint64_t next_seq;
    uint32_t n_seqs;
    sac_seqslot *sht;
    uint32_t sht_cap;

    /* tags */
    sac_tagrec *tags;
    uint32_t n_tags, tags_cap;
    char *names;
    size_t names_len, names_cap;
    uint32_t *tag_ht;
    uint32_t tag_ht_cap;

    /* the operation in flight */
    int op;
    uint64_t op_id;
    uint64_t step_counter, load_counter, stamp_counter;
    uint64_t load_t_ns;
    uint64_t load_tsm;              /* t_step_max_ns of the load in flight, computed by load_begin */
    int load_kind;                  /* SAC_LOAD_*: what the load in flight loads, when op is SAC_OP_LOAD */
    sac_model_spec load_spec;
    sac_lora_spec load_lora;
    sac_pool pending_pool;
    int has_pending;
    uint32_t infl_n, scratch_cap;
    uint64_t infl_t_step;
    /* arrays of scratch_cap items: per entry of the step in flight / being validated */
    uint32_t *infl_tag, *infl_flags, *infl_nin;
    uint64_t *infl_ns, *infl_share;
    sac_seq **infl_seq;
    const double **infl_cum;
};

void sac_dev_close_all(sac_device *d); /* the destructive part shared by Reset and a fault */
sac_seq *sac_seq_find(const sac_device *d, uint64_t handle);
void sac_pool_free(sac_pool *p);

#endif /* SAC_DEVICE_IMPL_H */
