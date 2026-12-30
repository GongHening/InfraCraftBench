/* sac_step.c - Step (section 8 of simaccel_core.h): validation, table update, the computation of
 * 3.2 - 3.7, the latency hook, and the accounting at the end of the step.
 *
 * The block digest cache (3.3) is an optimization: the aggregate A(pos - 1) is the XOR of H'(label,
 * position) over the positions 0 .. pos - 1 as they are read through the block table, and a full
 * block that was read before and has not been written since contributes its cached digest. */
#include <stdlib.h>
#include <string.h>

#include "sac_device_impl.h"

#define FAIL(err, code, reason, index, msg) \
    do { sac_set_err((err), (code), (reason), (index), (msg)); return (code); } while (0)
#define FAIL_NULL(err) FAIL((err), SAC_ERR_INVALID_ARGUMENT, SAC_REASON_UNSPECIFIED, -1, "null pointer")
#define FAIL_OOM(err) FAIL((err), SAC_ERR_INTERNAL, SAC_REASON_UNSPECIFIED, -1, "out of host memory")

typedef struct dig_stats {
    uint64_t hit, computed, slots;
} dig_stats;

/* A(count - 1): the aggregate over the positions 0 .. count - 1 through the table of s. The digest of a block
 * (or of the first rem slots of the block that is only partly covered) comes from the cache when it is valid for
 * the logical index, the write version and the number of slots, and is computed and cached otherwise. */
static uint64_t history_agg(const sac_device *d, const sac_seq *s, uint32_t count, dig_stats *ds) {
    const uint32_t shift = d->bt_shift, bt = d->bt;
    const uint32_t nfull = count >> shift, rem = count & (bt - 1u);
    const uint64_t k2 = d->k2, k3 = d->k3;
    const uint32_t *table = s->table;
    sac_blockmeta *meta = d->pool.meta;
    const sac_slot *slots = d->pool.slots;
    uint64_t a = 0, hit = 0, computed = 0, hashed = 0;
    for (uint32_t j = 0; j < nfull; j++) {
        uint32_t pb = table[j];
        sac_blockmeta *m = &meta[pb];
        if (j + 8 < nfull) __builtin_prefetch(&meta[table[j + 8]]);
        if (m->dig_lbn1 == j + 1u && m->dig_wver == m->wver && m->dig_cnt == bt) {
            a ^= m->dig;
            hit++;
        } else {
            const sac_slot *sl = slots + ((size_t)pb << shift);
            uint64_t x = 0, q0 = (uint64_t)j << shift;
            for (uint32_t i = 0; i < bt; i++) x ^= sac_wymix(sl[i].lo ^ k2, (q0 + i) ^ k3);
            m->dig = x;
            m->dig_wver = m->wver;
            m->dig_lbn1 = j + 1u;
            m->dig_cnt = bt;
            a ^= x;
            computed++;
            hashed += bt;
        }
    }
    if (rem) { /* the partly covered block: its first rem slots */
        const uint32_t pb = table[nfull];
        sac_blockmeta *m = &meta[pb];
        if (m->dig_lbn1 == nfull + 1u && m->dig_wver == m->wver && m->dig_cnt == rem) {
            a ^= m->dig;
            hit++;
        } else {
            const sac_slot *sl = slots + ((size_t)pb << shift);
            uint64_t x = 0, q0 = (uint64_t)nfull << shift;
            for (uint32_t i = 0; i < rem; i++) x ^= sac_wymix(sl[i].lo ^ k2, (q0 + i) ^ k3);
            m->dig = x;
            m->dig_wver = m->wver;
            m->dig_lbn1 = nfull + 1u;
            m->dig_cnt = rem;
            a ^= x;
            computed++;
            hashed += rem;
        }
    }
    ds->hit += hit;
    ds->computed += computed;
    ds->slots += hashed;
    return a;
}

/* One entry: writes the n slots at pos .. pos + n - 1 (3.2) and samples at the last one (3.5). */
static uint32_t entry_run(sac_device *d, sac_seq *s, uint32_t pos, uint32_t n, const uint32_t *toks, int sample,
                          const double *cum, dig_stats *ds) {
    const uint32_t shift = d->bt_shift, mask = d->bt - 1u;
    const uint64_t k0 = d->k0, k1 = d->k1, k2 = d->k2, k3 = d->k3, mv = s->mv, lv = s->lv;
    const uint8_t *vnext = d->vnext;
    sac_slot *slots = d->pool.slots;
    uint8_t *usarr = d->pool.us;
    sac_blockmeta *meta = d->pool.meta;
    const uint32_t *table = s->table;
    const int undo = d->undo_on; /* an export is open: keep what the slots held (7.1, the committed content) */
    uint64_t c_lo, c_hi, a;
    unsigned us;
    if (pos == 0) {
        c_lo = s->c0_lo;
        c_hi = s->c0_hi;
        us = SAC_U_BOUNDARY;
        a = 0;
    } else {
        size_t si = ((size_t)table[(pos - 1) >> shift] << shift) + ((pos - 1) & mask);
        c_lo = slots[si].lo;
        c_hi = slots[si].hi;
        us = usarr[si];
        a = history_agg(d, s, pos, ds);
    }
    for (uint32_t i = 0; i < n; i++) {
        uint32_t p = pos + i, tok = toks[i], pb = table[p >> shift];
        size_t si = ((size_t)pb << shift) + (p & mask);
        uint64_t lo, hi, hp;
        sac_sip13_128_w6(k0, k1, c_lo, c_hi, (uint64_t)tok | ((uint64_t)p << 32), mv, lv, a, &lo, &hi);
        us = vnext[(size_t)tok * SAC_U_COUNT + us];
        if (undo) {
            sac_undo *u = &d->undo[d->undo_n++]; /* the room was reserved by sac_dev_step_begin: one entry per input token */
            u->si = si;
            u->lo = slots[si].lo;
            u->hi = slots[si].hi;
            u->us = usarr[si];
        }
        slots[si].lo = lo;
        slots[si].hi = hi;
        usarr[si] = (uint8_t)us;
        hp = sac_wymix(lo ^ k2, (uint64_t)p ^ k3);
        {   /* the block digest (3.3): started at slot 0, extended by this slot when it covers exactly the slots before
             * it (the history read of this entry has just made it so, which is the usual case; the three conditions
             * are checked all the same), dropped by the new write version otherwise (a slot is rewritten) */
            sac_blockmeta *m = &meta[pb];
            const uint32_t o = p & mask, lbn1 = (p >> shift) + 1u;
            if (o == 0) {
                m->wver++;
                m->dig = hp;
                m->dig_lbn1 = lbn1;
                m->dig_cnt = 1u;
                m->dig_wver = m->wver;
            } else if (m->dig_wver == m->wver && m->dig_lbn1 == lbn1 && m->dig_cnt == o) {
                m->wver++;
                m->dig ^= hp;
                m->dig_cnt = o + 1u;
                m->dig_wver = m->wver;
            } else {
                m->wver++;
            }
        }
        a ^= hp; /* the value just computed, not read back */
        c_lo = lo;
        c_hi = hi;
    }
    if (!sample) return 0;
    return sac_next_token(d->vocab, cum, k0, k1, c_lo, c_hi, a, us, s->top_p, s->seed, pos + n - 1u);
}

static int scratch_reserve(sac_device *d, uint32_t n) {
    uint32_t cap;
    void *p;
    if (n <= d->scratch_cap) return 1;
    cap = d->scratch_cap ? d->scratch_cap : 256;
    while (cap < n) cap *= 2;
#define GROW(field, T)                                      \
    do {                                                    \
        p = realloc(d->field, (size_t)cap * sizeof(T));     \
        if (!p) return 0;                                   \
        d->field = (T *)p;                                  \
    } while (0)
    GROW(infl_tag, uint32_t);
    GROW(infl_flags, uint32_t);
    GROW(infl_nin, uint32_t);
    GROW(infl_ns, uint64_t);
    GROW(infl_share, uint64_t);
    GROW(infl_seq, sac_seq *);
    GROW(infl_cum, const double *);
#undef GROW
    d->scratch_cap = cap;
    return 1;
}

static int table_reserve(sac_seq *s, uint64_t need) {
    uint32_t *nt;
    uint32_t cap;
    if (need <= s->tcap) return 1;
    cap = s->tcap ? s->tcap : 8;
    while (cap < need) cap *= 2;
    nt = (uint32_t *)realloc(s->table, (size_t)cap * sizeof(uint32_t));
    if (!nt) return 0;
    s->table = nt;
    s->tcap = cap;
    return 1;
}

int32_t sac_dev_step_begin(sac_device *d, const sac_step_in *in, sac_step_out *out, sac_err *err) {
    uint32_t n, i;
    uint64_t sum_in = 0, sum_app = 0, tok_off = 0, app_off = 0, stamp;
    sac_step_shape sh;
    uint64_t t_step = 0, ns_sum = 0;
    dig_stats ds = {0, 0, 0};
    uint64_t tables_built = 0;
    sac_seq *first = NULL;
    const sac_model_rec *model;
    int32_t rc;

    if (!d || !in || !out) FAIL_NULL(err);
    if (in->struct_size < sizeof(sac_step_in))
        FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_UNSPECIFIED, -1, "struct_size too small");
    if (out->struct_size != 0 && out->struct_size < sizeof(sac_step_out))
        FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_UNSPECIFIED, -1, "output struct_size too small");
    if (!out->token) FAIL_NULL(err);

    /* 1. in flight, faulted */
    if (d->op != SAC_OP_NONE) {
        d->busy_total++;
        if (d->op == SAC_OP_STEP) FAIL(err, SAC_ERR_BUSY, SAC_REASON_STEP_IN_FLIGHT, -1, "a step is in flight");
        FAIL(err, SAC_ERR_BUSY, SAC_REASON_LOAD_IN_FLIGHT, -1, "a model load is in flight");
    }
    if (d->state == SAC_STATE_FAULTED)
        FAIL(err, SAC_ERR_DEVICE_ERROR, SAC_REASON_FAULTED, -1, "the device is faulted; reset it");
    /* 2. empty */
    n = in->n;
    if (n == 0) FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_BAD_COUNT, -1, "empty step");
    if (!in->seq || !in->flags || !in->pos || !in->n_in || !in->keep || !in->n_append) FAIL_NULL(err);
    /* 3. the lengths of the two concatenated columns, sums in 64 bits */
    for (i = 0; i < n; i++) {
        sum_in += in->n_in[i];
        sum_app += in->n_append[i];
    }
    if (sum_in != in->n_in_tokens)
        FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_COLUMN_LENGTH, 7, "in_tokens does not have sum(n_in) items");
    if (sum_app != in->n_append_blocks)
        FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_COLUMN_LENGTH, 8,
             "append_blocks does not have sum(n_append) items");
    /* 4. limits */
    if (n > d->max_batch) FAIL(err, SAC_ERR_LIMIT_EXCEEDED, SAC_REASON_BATCH_TOO_LARGE, -1, "too many entries");
    if (sum_in > d->max_step_tokens) FAIL(err, SAC_ERR_LIMIT_EXCEEDED, SAC_REASON_STEP_TOKENS, -1, "too many tokens");
    if ((sum_in && !in->in_tokens) || (sum_app && !in->append_blocks)) FAIL_NULL(err);
    if (!scratch_reserve(d, n)) FAIL_OOM(err);

    /* 5. per entry, in index order */
    stamp = ++d->stamp_counter;
    memset(&sh, 0, sizeof sh);
    for (i = 0; i < n; i++) {
        sac_seq *s = sac_seq_find(d, in->seq[i]);
        const sac_model_rec *m;
        uint32_t flags = in->flags[i], nin = in->n_in[i], keep = in->keep[i], napp = in->n_append[i];
        uint64_t pos = in->pos[i];
        uint32_t j;
        if (!s) FAIL(err, SAC_ERR_NOT_FOUND, SAC_REASON_UNKNOWN_SEQ, (int32_t)i, "no such sequence");
        if (s->stamp == stamp)
            FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_DUPLICATE_SEQ, (int32_t)i, "sequence listed twice");
        s->stamp = stamp;
        if (i == 0) first = s;
        else if (s->model != first->model)
            FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_MIXED_MODELS, (int32_t)i, "entries of different models");
        if (flags & ~(uint32_t)(SAC_STEP_PREFILL | SAC_STEP_NO_SAMPLE))
            FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_BAD_FLAGS, (int32_t)i, "unknown flag bits");
        if (nin == 0 || (!(flags & SAC_STEP_PREFILL) && nin != 1))
            FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_BAD_COUNT, (int32_t)i,
                 nin == 0 ? "n_in is 0" : "a DECODE entry needs n_in == 1");
        for (j = 0; j < nin; j++)
            if (in->in_tokens[tok_off + j] >= d->vocab_size)
                FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_BAD_TOKEN, (int32_t)(tok_off + j), "token id out of range");
        m = &d->models[s->model_idx];
        if (pos + nin > m->spec.max_context)
            FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_BAD_POSITION, (int32_t)i, "pos + n_in exceeds max_context");
        if (keep > s->tlen)
            FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_KEEP_TOO_LARGE, (int32_t)i, "keep exceeds the table");
        if ((uint64_t)keep + napp > m->max_blocks)
            FAIL(err, SAC_ERR_LIMIT_EXCEEDED, SAC_REASON_TABLE_TOO_LONG, (int32_t)i, "table longer than the context");
        for (j = 0; j < napp; j++) {
            uint32_t b = in->append_blocks[app_off + j];
            if (b >= d->pool.total)
                FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_BLOCK_OUT_OF_RANGE, (int32_t)(app_off + j),
                     "block out of range");
            if (!d->pool.allocated[b])
                FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_BLOCK_NOT_ALLOCATED, (int32_t)(app_off + j),
                     "block is not allocated");
        }
        if (((uint64_t)keep + napp) * d->bt < pos + nin)
            FAIL(err, SAC_ERR_INVALID_ARGUMENT, SAC_REASON_TABLE_TOO_SHORT, (int32_t)i,
                 "the table does not cover the last position");
        d->infl_seq[i] = s;
        d->infl_tag[i] = s->tag_id;
        d->infl_flags[i] = flags;
        d->infl_nin[i] = nin;
        if (s->lora && s->lora->stamp != stamp) { /* the distinct adapters of the Step (lora_count of the latency hook) */
            s->lora->stamp = stamp;
            sh.lora_count++;
        }
        if (flags & SAC_STEP_PREFILL) {
            sh.prefill_tokens += nin;
            sh.prefill_pairs += (uint64_t)nin * pos + ((uint64_t)nin * ((uint64_t)nin + 1)) / 2;
            sh.prefill_prefix += pos;
        } else {
            sh.decode_seqs++;
            sh.decode_ctx += pos + 1;
        }
        tok_off += nin;
        app_off += napp;
    }

    /* Everything is valid. Reserve what the step needs, then it cannot fail any more. */
    if (d->n_exports > 0 && sum_in > d->undo_cap) { /* the contents that the Step overwrites, for the committed view of the exports */
        uint64_t nc = d->undo_cap ? d->undo_cap : 1024;
        sac_undo *nu;
        while (nc < sum_in) nc <<= 1;
        nu = (sac_undo *)realloc(d->undo, (size_t)nc * sizeof *nu);
        if (!nu) FAIL_OOM(err);
        d->undo = nu;
        d->undo_cap = nc;
    }
    for (i = 0; i < n; i++) {
        sac_seq *s = d->infl_seq[i];
        if (!table_reserve(s, (uint64_t)in->keep[i] + in->n_append[i])) FAIL_OOM(err);
        d->infl_cum[i] = NULL;
        if (!(d->infl_flags[i] & SAC_STEP_NO_SAMPLE) && s->k) {
            int built = 0;
            d->infl_cum[i] = sac_vocab_cum(d->vocab, s->k, &built);
            if (!d->infl_cum[i]) FAIL_OOM(err);
            tables_built += (uint64_t)built;
        }
    }
    model = &d->models[first->model_idx];
    sh.n_entries = n;
    sh.n_in = in->n_in;
    sh.pos = in->pos;
    sh.flags = in->flags;
    sh.model = &model->spec;
    rc = d->latency(d->latency_user, &sh, &t_step, d->infl_ns);
    for (i = 0; rc == SAC_OK && i < n; i++) ns_sum += d->infl_ns[i];
    if (rc != SAC_OK || t_step == 0 || ns_sum != t_step)
        FAIL(err, SAC_ERR_INTERNAL, SAC_REASON_UNSPECIFIED, -1, "the latency hook failed or its shares do not add up");

    /* Block tables, then the entries in index order. */
    d->undo_n = 0;
    d->undo_on = d->n_exports > 0;
    app_off = 0;
    for (i = 0; i < n; i++) {
        sac_seq *s = d->infl_seq[i];
        uint32_t keep = in->keep[i], napp = in->n_append[i], old = s->tlen;
        for (uint32_t j = 0; j < napp; j++) {
            uint32_t b = in->append_blocks[app_off + j];
            s->table[keep + j] = b;
            if (b >= d->hi_block) d->hi_block = b + 1u;
        }
        s->tlen = keep + napp;
        d->tags[s->tag_id].table_blocks += s->tlen - old; /* modulo 2^32: the sum stays right */
        app_off += napp;
    }
    tok_off = 0;
    for (i = 0; i < n; i++) {
        uint32_t flags = d->infl_flags[i], nin = d->infl_nin[i];
        out->token[i] = entry_run(d, d->infl_seq[i], in->pos[i], nin, in->in_tokens + tok_off,
                                  !(flags & SAC_STEP_NO_SAMPLE), d->infl_cum[i], &ds);
        tok_off += nin;
    }

    d->infl_n = n;
    d->infl_t_step = t_step;
    d->op = SAC_OP_STEP;
    d->op_id = ++d->step_counter;
    out->step_id = d->op_id;
    out->t_step_ns = t_step;
    out->digest_blocks_hit = ds.hit;
    out->digest_blocks_computed = ds.computed;
    out->digest_slots_hashed = ds.slots;
    out->tables_built = tables_built;
    if (out->entry_ns) memcpy(out->entry_ns, d->infl_ns, (size_t)n * sizeof(uint64_t));
    if (out->entry_tag) memcpy(out->entry_tag, d->infl_tag, (size_t)n * sizeof(uint32_t));
    return SAC_OK;
}

int32_t sac_dev_step_end(sac_device *d, uint64_t step_id, int32_t completed, uint64_t charged_ns,
                         uint64_t *entry_charged_ns, sac_err *err) {
    uint32_t n, e;
    if (!d) FAIL_NULL(err);
    if (d->op != SAC_OP_STEP || d->op_id != step_id)
        FAIL(err, SAC_ERR_FAILED_PRECONDITION, SAC_REASON_UNSPECIFIED, -1, "no such step in flight");
    d->op = SAC_OP_NONE;
    d->undo_n = 0; /* the writes of the Step are the committed content now */
    d->undo_on = 0;
    if (!completed) return SAC_OK;
    n = d->infl_n;
    sac_charge_shares(charged_ns, d->infl_ns, n, d->infl_t_step, d->infl_share);
    for (e = 0; e < n; e++) {
        sac_tagrec *t = &d->tags[d->infl_tag[e]];
        uint32_t flags = d->infl_flags[e], nin = d->infl_nin[e];
        uint64_t share = d->infl_share[e];
        if (flags & SAC_STEP_PREFILL) {
            t->prefill += nin;
            d->prefill_total += nin;
        } else {
            t->decode++;
            d->decode_total++;
        }
        if (!(flags & SAC_STEP_NO_SAMPLE)) {
            t->produced++;
            d->produced_total++;
        }
        t->device_ns += share;
        if (t->stamp != step_id) { /* once per step and tag */
            t->stamp = step_id;
            t->steps++;
        }
        if (t->cls == SAC_TAG_SPEC) d->device_ns_spec += share;
        else if (t->cls == SAC_TAG_SYS) d->device_ns_sys += share;
    }
    d->device_ns_total += charged_ns;
    d->steps_total++;
    if (entry_charged_ns) memcpy(entry_charged_ns, d->infl_share, (size_t)n * sizeof(uint64_t));
    return SAC_OK;
}

int32_t sac_dev_step_entries(const sac_device *d, uint64_t step_id, sac_entry_info *out, uint32_t cap, uint32_t *n,
                             sac_err *err) {
    uint32_t i;
    if (!d || (cap && !out)) FAIL_NULL(err);
    if (d->op != SAC_OP_STEP || d->op_id != step_id)
        FAIL(err, SAC_ERR_FAILED_PRECONDITION, SAC_REASON_UNSPECIFIED, -1, "no such step in flight");
    for (i = 0; i < d->infl_n && i < cap; i++) {
        const sac_seq *s = d->infl_seq[i];
        memset(&out[i], 0, sizeof out[i]);
        out[i].seq = s->handle;
        out[i].seed = s->seed;
        out[i].model_version_id = s->mv;
        out[i].lora_version_id = s->lv;
        out[i].tag_id = s->tag_id;
        out[i].model = s->model;
        out[i].lora = s->lora ? s->lora->handle : 0;
        out[i].temperature = s->temperature;
        out[i].top_p = s->top_p;
    }
    if (n) *n = d->infl_n;
    return SAC_OK;
}

int32_t sac_dev_step(sac_device *d, const sac_step_in *in, sac_step_out *out, sac_err *err) {
    int32_t rc = sac_dev_step_begin(d, in, out, err);
    if (rc != SAC_OK) return rc;
    return sac_dev_step_end(d, out->step_id, 1, out->t_step_ns, NULL, err);
}
