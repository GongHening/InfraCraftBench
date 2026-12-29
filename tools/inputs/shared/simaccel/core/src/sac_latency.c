/* sac_latency.c - the T_step hook of section 5 (sac_latency_linear), the exact integer split of a
 * time over entries, the builtin model table and the name grammar. Binary64 operations are + - * /
 * and comparisons in the order written; no libm. */
#include <stddef.h>
#include <string.h>

#include "sac_internal.h"

uint64_t sac_mul_div(uint64_t a, uint64_t b, uint64_t c) {
    if (((a | b) >> 32) == 0) return a * b / c;
    return (uint64_t)(((sac_u128)a * b) / c);
}

/* out may be the same array as w. The weight sum is kept in 128 bits: it can reach 2^96 (2^32 weights of up to
 * 2^64), and total * w[i] stays below 2^128, so the split is exact for every input. */
void sac_split_exact(uint64_t total, const uint64_t *w, uint32_t n, uint64_t *out) {
    sac_u128 big_w = 0;
    uint64_t sum = 0;
    uint32_t i, best = 0;
    for (i = 0; i < n; i++) {
        big_w += w[i];
        if (w[i] > w[best]) best = i;
    }
    if (big_w == 0) { /* every weight is 0: all weights are taken as 1, the remainder goes to index 0 */
        for (i = 0; i < n; i++) {
            out[i] = total / n;
            sum += out[i];
        }
        out[0] += total - sum;
        return;
    }
    if ((big_w >> 64) == 0) { /* every real step: the weights add up to about T_step */
        uint64_t wsum = (uint64_t)big_w;
        for (i = 0; i < n; i++) {
            out[i] = sac_mul_div(total, w[i], wsum);
            sum += out[i];
        }
    } else { /* only for weights clamped near 2^62 (see sac_latency_linear): divide by the 128-bit sum */
        for (i = 0; i < n; i++) {
            out[i] = (uint64_t)(((sac_u128)total * w[i]) / big_w); /* w[i] <= big_w: the quotient is <= total */
            sum += out[i];
        }
    }
    out[best] += total - sum;
}

void sac_charge_shares(uint64_t charged_ns, const uint64_t *entry_ns, uint32_t n, uint64_t t_step_ns,
                       uint64_t *out) {
    uint64_t sum = 0;
    uint32_t i, best = 0;
    if (charged_ns == t_step_ns) { /* time scale 1, no slowdown (the daemon's usual case): floor(t e / t) = e, no division */
        for (i = 0; i < n; i++) {
            out[i] = entry_ns[i];
            sum += out[i];
            if (entry_ns[i] > entry_ns[best]) best = i;
        }
        out[best] += charged_ns - sum;
        return;
    }
    for (i = 0; i < n; i++) {
        out[i] = t_step_ns ? sac_mul_div(charged_ns, entry_ns[i], t_step_ns) : 0;
        sum += out[i];
        if (entry_ns[i] > entry_ns[best]) best = i;
    }
    out[best] += charged_ns - sum;
}

/* floor(y) for y >= 0, as a uint64 clamped to [0, 2^62]; NaN gives 0. The clamp (146 years) is out of reach for
 * a model that sac_dev_load_begin accepted, which keeps the worst-case T_step below 2^60; it only makes the
 * exported hook total for a hand-made shape and model (T_step and every weight saturate at 2^62). */
static uint64_t floor_u62(double y) {
    if (!(y >= 1.0)) return 0;
    if (y >= 4611686018427387904.0) return 4611686018427387904ull;
    return (uint64_t)y;
}

int32_t sac_latency_linear(void *user, const sac_step_shape *sh, uint64_t *t_step_ns, uint64_t *entry_ns) {
    const sac_latency_params *L;
    double t, fixed;
    uint64_t ts;
    uint32_t e;
    (void)user;
    if (!sh || !sh->model || !t_step_ns || !entry_ns || sh->n_entries < 1 || !sh->n_in || !sh->pos || !sh->flags)
        return SAC_ERR_INVALID_ARGUMENT;
    L = &sh->model->latency;
    t = L->c0_ns + L->c1_ns_per_token * (double)sh->prefill_tokens;
    t = t + L->c2_ns_per_pair * (double)sh->prefill_pairs;
    t = t + L->c3_ns_per_seq * (double)sh->decode_seqs;
    t = t + L->c4_ns_per_ctx * (double)(sh->decode_ctx + sh->prefill_prefix);
    t = t + L->c5_ns_per_lora * (double)sh->lora_count;
    ts = floor_u62(t + 0.5);
    if (ts < 1) ts = 1;
    *t_step_ns = ts;

    fixed = (L->c0_ns + L->c5_ns_per_lora * (double)sh->lora_count) / (double)sh->n_entries;
    for (e = 0; e < sh->n_entries; e++) {
        uint64_t n = sh->n_in[e], p = sh->pos[e];
        double v;
        if (sh->flags[e] & SAC_STEP_PREFILL) {
            uint64_t pairs = n * p + (n * (n + 1)) / 2;
            v = L->c1_ns_per_token * (double)n;
            v = v + L->c2_ns_per_pair * (double)pairs;
            v = v + L->c4_ns_per_ctx * (double)p;
        } else {
            v = L->c3_ns_per_seq + L->c4_ns_per_ctx * (double)(p + 1);
        }
        entry_ns[e] = floor_u62((v + fixed) + 0.5); /* the weight; split below */
    }
    sac_split_exact(ts, entry_ns, sh->n_entries, entry_ns);
    return SAC_OK;
}

int sac_name_ok(const char *s) {
    size_t n = 0;
    if (!s) return 0;
    for (; s[n]; n++) {
        char c = s[n];
        int alnum = (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z');
        if (n >= SAC_NAME_MAX - 1) return 0;
        if (!alnum && !(n > 0 && (c == '.' || c == '_' || c == '-'))) return 0;
    }
    return n >= 1;
}

/* The builtin model table, one row per family (there is no GPU key). The latency constants {c0 .. c5} in ns are the A100
 * values fitted to the public Vidur profiles (data/model-constants.yaml: tiers.<family>.gpus.a100); sim-1b is
 * extrapolated (its attention class from the Meta-Llama-3-8B profile, which has its KV size, its dense class scaled from the
 * three measured models), the other two are fitted. c1 = c3 in every row, as the card promises; c5 (LoRA) is not fitted
 * (Vidur has no LoRA data) and keeps its initial value. They are device parameters and not frozen: the self-test of
 * simaccel_core.h 3.10 has constants of its own (the initial values of sim-7b, in sac_selftest.c), so a row can change without
 * changing sac_core_fingerprint(). Another GPU is a variant: the six constants of a family are replaced when the
 * device is started (the daemon's --latency-params) or by a sac_model_spec of its own; the H100 values of the fit are
 * tiers.<family>.gpus.h100 in data/model-constants.yaml. The initial (RC1) values were {2.0e6, 13e3, 1.0, 13e3, 66.0, 0.2e6} for sim-1b,
 * {4.0e6, 30e3, 1.6, 30e3, 160.0, 0.3e6} for sim-3b and {8.5e6, 60e3, 2.6, 60e3, 260.0, 0.5e6} for sim-7b. */
static const struct {
    const char *family;
    uint64_t weights, kv;
    sac_latency_params lat;
} BUILTIN[3] = {
    {"sim-1b", 2684354560ull, 131072ull, {2.33e6, 12200, 3.6, 12200, 86.2, 0.2e6}},
    {"sim-3b", 6442450944ull, 327680ull, {4.44e6, 25500, 3.66, 25500, 262, 0.3e6}},
    {"sim-7b", 14495514624ull, 524288ull, {8.68e6, 57700, 4.25, 57700, 284, 0.5e6}},
};

int32_t sac_builtin_model(const char *model_id, const char *version, sac_model_spec *out) {
    if (!model_id || !version || !out) return SAC_ERR_INVALID_ARGUMENT;
    if (!sac_name_ok(model_id) || !sac_name_ok(version)) return SAC_ERR_INVALID_ARGUMENT;
    for (int i = 0; i < 3; i++) {
        if (strcmp(model_id, BUILTIN[i].family) != 0) continue;
        memset(out, 0, sizeof *out);
        out->struct_size = (uint32_t)sizeof *out;
        strcpy(out->model_id, model_id);
        strcpy(out->version, version);
        out->weights_bytes = BUILTIN[i].weights;
        out->kv_bytes_per_token = BUILTIN[i].kv;
        out->max_context = 8192;
        /* weights / (2 GiB/s) in ns: weights * 1e9 / 2^31, exact for the builtin sizes */
        out->load_time_ns = (uint64_t)(((sac_u128)BUILTIN[i].weights * 1000000000ull) >> 31);
        out->latency = BUILTIN[i].lat;
        return SAC_OK;
    }
    return SAC_ERR_NOT_FOUND;
}
