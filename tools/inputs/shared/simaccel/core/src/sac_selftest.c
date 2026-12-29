/* sac_selftest.c - the self-test run of 3.10: a fixed vocabulary, model, device and call list, driven
 * through the public API exactly as a daemon would, and the fingerprint of everything it returns.
 * sac_selftest() adds a few independent known answers. tests/refmodel.py (selftest_words) computes
 * the same 811 words independently. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "sac_internal.h"

/* Fingerprint of the release candidate of v0 (the value of the reference model; the vectors in
 * core/vectors carry it as well). */
#define SAC_FINGERPRINT_RC1 0x6fe65e9577a87efdull

#define SELFTEST_WORDS 811
#define NT_TOKENS 672u

static const uint8_t CHARS[6][4] = {{0xC3, 0xA9}, {0xE4, 0xB8, 0xAD}, {0xE6, 0x97, 0xA5},
                                    {0xF0, 0x9F, 0x98, 0x80}, {0xCE, 0xB1}, {0xE2, 0x82, 0xAC}};
static const unsigned CHAR_LEN[6] = {2, 3, 3, 4, 2, 3};

/* The vocabulary of 3.10: ids 16 .. 271 single bytes, ids 272 .. 671 generated. */
uint32_t sac_selftest_vocab(uint32_t *offsets, uint8_t *bytes) {
    sac_splitmix g = {0x5E1F7E57C0FFEE00ull};
    uint32_t n = 0, t = 0;
    for (unsigned b = 0; b < 256; b++) {
        offsets[t++] = n;
        bytes[n++] = (uint8_t)b;
    }
    for (int i = 0; i < 400; i++) {
        uint64_t a = sac_splitmix_next(&g) % 10;
        offsets[t++] = n;
        if (a < 5) {
            uint64_t b = sac_splitmix_next(&g);
            unsigned lead = (unsigned)(b & 1), len = 2 + (unsigned)((b >> 8) % 7);
            if (lead) bytes[n++] = 0x20;
            for (unsigned j = 0; j < len; j++) bytes[n++] = (uint8_t)('a' + sac_splitmix_next(&g) % 26);
        } else if (a < 8) {
            uint64_t b = sac_splitmix_next(&g);
            unsigned cnt = 1 + (unsigned)(b & 1);
            for (unsigned j = 0; j < cnt; j++) {
                unsigned c = (unsigned)(sac_splitmix_next(&g) % 6);
                memcpy(bytes + n, CHARS[c], CHAR_LEN[c]);
                n += CHAR_LEN[c];
            }
        } else {
            unsigned c = (unsigned)(sac_splitmix_next(&g) % 6);
            unsigned cut = 1 + (unsigned)(sac_splitmix_next(&g) % (CHAR_LEN[c] - 1));
            memcpy(bytes + n, CHARS[c], cut);
            n += cut;
        }
    }
    offsets[t] = n;
    return n;
}

typedef struct run {
    uint64_t words[SELFTEST_WORDS];
    size_t count;
    char why[160];
} run;

#define STEP_CHECK(call, what)                                                                     \
    do {                                                                                           \
        int32_t rc_ = (call);                                                                      \
        if (rc_ != SAC_OK) {                                                                       \
            snprintf(r->why, sizeof r->why, "%s failed: code %d reason %d (%s)", what, (int)rc_,   \
                     (int)err.reason, err.message);                                                \
            goto done;                                                                             \
        }                                                                                          \
    } while (0)

#define PUT(w)                                          \
    do {                                                \
        if (r->count < SELFTEST_WORDS) r->words[r->count] = (w); \
        r->count++;                                     \
    } while (0)

static int32_t do_run(run *r) {
    static const double TEMP[6] = {0.0, 0.7, 1.0, 0.015, 2.0, 0.01};
    static const double TOPP[6] = {1.0, 0.9, 1.0, 1.0, 0.5, 1.0};
    static const uint64_t SEED[6] = {0, 1234, 99, 7, 5, 3};
    static const uint32_t MIXLEN[3] = {40, 7, 1};
    uint32_t offsets[NT_TOKENS - 16 + 1];
    uint8_t *bytes = (uint8_t *)malloc(256 + 400 * 10);
    sac_vocab *vocab = NULL;
    sac_device *dev = NULL;
    sac_err err;
    sac_vocab_desc desc;
    sac_dev_config cfg;
    sac_model_spec spec;
    sac_model_t model = 0;
    int32_t ok = SAC_ERR_INTERNAL;
    memset(&err, 0, sizeof err);
    r->count = 0;
    r->why[0] = 0;
    if (!bytes) {
        snprintf(r->why, sizeof r->why, "out of memory");
        return SAC_ERR_INTERNAL;
    }
    sac_selftest_vocab(offsets, bytes);
    memset(&desc, 0, sizeof desc);
    desc.struct_size = sizeof desc;
    desc.n_tokens = NT_TOKENS;
    desc.n_special = 16;
    desc.eos_token = 2;
    desc.offsets = offsets;
    desc.bytes = bytes;
    STEP_CHECK(sac_vocab_create(&desc, &vocab, &err), "sac_vocab_create");

    sac_dev_config_init(&cfg);
    cfg.flags = SAC_DEV_FLAG_PUBLIC_SALT;
    cfg.vocab = vocab;
    STEP_CHECK(sac_dev_create(&cfg, &dev, &err), "sac_dev_create");

    memset(&spec, 0, sizeof spec);
    spec.struct_size = sizeof spec;
    strcpy(spec.model_id, "sim-7b");
    strcpy(spec.version, "v1");
    spec.weights_bytes = 14495514624ull;
    spec.kv_bytes_per_token = 524288ull;
    spec.max_context = 8192;
    spec.load_time_ns = 6750000000ull;
    spec.latency.c0_ns = 8.5e6;
    spec.latency.c1_ns_per_token = 60e3;
    spec.latency.c2_ns_per_pair = 2.6;
    spec.latency.c3_ns_per_seq = 60e3;
    spec.latency.c4_ns_per_ctx = 260.0;
    spec.latency.c5_ns_per_lora = 0.5e6;
    STEP_CHECK(sac_dev_load_model(dev, &spec, &model, NULL, &err), "sac_dev_load_model");

    for (unsigned i = 0; i < 6; i++) {
        char tag[32];
        uint32_t m = 50 + 7 * i, nb = (m + 39 + 15) / 16, blocks[16], prompt[128];
        sac_splitmix pg = {0xA11CE000ull + i};
        sac_seq_spec ss;
        sac_seq_t seq = 0;
        uint32_t tok = 0;
        for (uint32_t j = 0; j < m; j++) prompt[j] = 16 + (uint32_t)(sac_splitmix_next(&pg) % 656);
        snprintf(tag, sizeof tag, "selftest/%u", i);
        STEP_CHECK(sac_dev_alloc_blocks(dev, nb, blocks, &err), "AllocBlocks");
        memset(&ss, 0, sizeof ss);
        ss.request_tag = tag;
        ss.model = model;
        ss.temperature = (float)TEMP[i];
        ss.top_p = (float)TOPP[i];
        ss.seed = SEED[i];
        STEP_CHECK(sac_dev_open_seqs(dev, &ss, 1, &seq, &err), "OpenSeq");
        for (uint32_t step = 0; step < 41; step++) {
            sac_step_in in;
            sac_step_out out;
            uint32_t flags, pos, n_in, keep, n_app, intok[128], token_out = 0;
            const uint32_t *toks;
            if (step == 0) {
                flags = SAC_STEP_PREFILL | SAC_STEP_NO_SAMPLE; pos = 0; n_in = 16; keep = 0; n_app = nb; toks = prompt;
            } else if (step == 1) {
                flags = SAC_STEP_PREFILL; pos = 16; n_in = m - 16; keep = nb; n_app = 0; toks = prompt + 16;
            } else {
                flags = 0; pos = m + step - 2; n_in = 1; keep = nb; n_app = 0; intok[0] = tok; toks = intok;
            }
            memset(&in, 0, sizeof in);
            memset(&out, 0, sizeof out);
            in.struct_size = sizeof in;
            in.n = 1;
            in.seq = &seq;
            in.flags = &flags;
            in.pos = &pos;
            in.n_in = &n_in;
            in.keep = &keep;
            in.n_append = &n_app;
            in.in_tokens = toks;
            in.n_in_tokens = n_in;
            in.append_blocks = blocks;
            in.n_append_blocks = n_app;
            out.struct_size = sizeof out;
            out.token = &token_out;
            STEP_CHECK(sac_dev_step(dev, &in, &out, &err), "Step");
            PUT(token_out);
            PUT(out.t_step_ns);
            tok = token_out;
        }
        STEP_CHECK(sac_dev_close_seqs(dev, &seq, 1, NULL, NULL, &err), "CloseSeq");
        STEP_CHECK(sac_dev_free_blocks(dev, blocks, nb, 0, &err), "FreeBlocks");
    }

    { /* the mixed scenario */
        uint32_t five[5], prompts[48], nblk[3] = {3, 1, 1}, tokens[3], tokens2[3];
        uint64_t sh[3];
        uint32_t off = 0;
        sac_seq_spec ss[3];
        char tags[3][32];
        sac_seq_t seqs[3];
        sac_step_in in;
        sac_step_out out;
        uint32_t flags[3], pos[3], n_in[3], keep[3], n_app[3], intok[3];
        uint64_t entry_ns[3], step_id;
        for (unsigned q = 0; q < 3; q++) {
            sac_splitmix pg = {0xFEED0000ull + q};
            for (uint32_t j = 0; j < MIXLEN[q]; j++) prompts[off + j] = 16 + (uint32_t)(sac_splitmix_next(&pg) % 656);
            off += MIXLEN[q];
        }
        STEP_CHECK(sac_dev_alloc_blocks(dev, 5, five, &err), "AllocBlocks(5)");
        memset(ss, 0, sizeof ss);
        for (unsigned q = 0; q < 3; q++) {
            snprintf(tags[q], sizeof tags[q], "selftest/mix/%u", q);
            ss[q].request_tag = tags[q];
            ss[q].model = model;
            ss[q].temperature = 0.0f;
            ss[q].top_p = 1.0f;
        }
        STEP_CHECK(sac_dev_open_seqs(dev, ss, 3, seqs, &err), "OpenSeq(3)");
        for (unsigned q = 0; q < 3; q++) {
            flags[q] = SAC_STEP_PREFILL; pos[q] = 0; n_in[q] = MIXLEN[q]; keep[q] = 0; n_app[q] = nblk[q];
        }
        memset(&in, 0, sizeof in);
        memset(&out, 0, sizeof out);
        in.struct_size = sizeof in;
        in.n = 3;
        in.seq = seqs;
        in.flags = flags;
        in.pos = pos;
        in.n_in = n_in;
        in.keep = keep;
        in.n_append = n_app;
        in.in_tokens = prompts;
        in.n_in_tokens = 48;
        in.append_blocks = five;
        in.n_append_blocks = 5;
        out.struct_size = sizeof out;
        out.token = tokens;
        out.entry_ns = entry_ns;
        STEP_CHECK(sac_dev_step_begin(dev, &in, &out, &err), "Step M1");
        step_id = out.step_id;
        STEP_CHECK(sac_dev_step_end(dev, step_id, 1, out.t_step_ns, sh, &err), "Step M1 end");
        for (unsigned q = 0; q < 3; q++) PUT(tokens[q]);
        PUT(out.t_step_ns);
        for (unsigned q = 0; q < 3; q++) PUT(sh[q]);

        for (unsigned q = 0; q < 3; q++) {
            flags[q] = 0; pos[q] = MIXLEN[q]; n_in[q] = 1; keep[q] = nblk[q]; n_app[q] = 0; intok[q] = tokens[q];
        }
        in.in_tokens = intok;
        in.n_in_tokens = 3;
        in.append_blocks = five;
        in.n_append_blocks = 0;
        out.token = tokens2;
        STEP_CHECK(sac_dev_step_begin(dev, &in, &out, &err), "Step M2");
        step_id = out.step_id;
        STEP_CHECK(sac_dev_step_end(dev, step_id, 1, 3 * out.t_step_ns /* a SLOW(3) fault */, sh, &err),
                   "Step M2 end");
        for (unsigned q = 0; q < 3; q++) PUT(tokens2[q]);
        PUT(out.t_step_ns);
        for (unsigned q = 0; q < 3; q++) PUT(sh[q]);

        STEP_CHECK(sac_dev_close_seqs(dev, seqs, 3, NULL, NULL, &err), "CloseSeq(3)");
        STEP_CHECK(sac_dev_free_blocks(dev, five, 5, 0, &err), "FreeBlocks(5)");
    }
    {
        uint32_t four[4];
        STEP_CHECK(sac_dev_alloc_blocks(dev, 4, four, &err), "AllocBlocks(4)");
        for (unsigned j = 0; j < 4; j++) PUT(four[j]);
    }
    for (unsigned i = 0; i < 9; i++) {
        char tag[32];
        sac_tag_stats ts;
        if (i < 6) snprintf(tag, sizeof tag, "selftest/%u", i);
        else snprintf(tag, sizeof tag, "selftest/mix/%u", i - 6);
        memset(&ts, 0, sizeof ts);
        ts.struct_size = sizeof ts;
        STEP_CHECK(sac_dev_get_tag_stats(dev, tag, &ts), "GetTagStats");
        PUT(ts.prefill_tokens);
        PUT(ts.decode_tokens);
        PUT(ts.tokens_produced);
        PUT(ts.device_ns);
        PUT(ts.steps);
    }
    {
        sac_splitmix g = {0xB0B0B0B0ull};
        for (unsigned i = 0; i < 256; i++) {
            uint32_t x = 1 + (uint32_t)(sac_splitmix_next(&g) % 65536);
            uint32_t k = 1 + (uint32_t)(sac_splitmix_next(&g) % 200);
            double w = sac_pow_neg(x, 120.0 / (double)k);
            uint64_t bits;
            memcpy(&bits, &w, sizeof bits);
            PUT(bits);
        }
    }
    if (r->count != SELFTEST_WORDS) {
        snprintf(r->why, sizeof r->why, "the self-test produced %zu words, expected %d", r->count, SELFTEST_WORDS);
        goto done;
    }
    ok = SAC_OK;
done:
    sac_dev_destroy(dev);
    sac_vocab_destroy(vocab);
    free(bytes);
    return ok;
}

static uint64_t fingerprint_of(const uint64_t *words, size_t n) {
    static const uint8_t key[16] = {'s', 'i', 'm', 'a', 'c', 'c', 'e', 'l', '/', 'f', 'p', 'r', '/', 'v', '0', 0};
    uint64_t k0 = 0, k1 = 0;
    for (int i = 7; i >= 0; i--) {
        k0 = (k0 << 8) | key[i];
        k1 = (k1 << 8) | key[8 + i];
    }
    return sac_sip13_64(k0, k1, words, n);
}

uint64_t sac_selftest_words(uint64_t *out, size_t cap, size_t *count) {
    run *r = (run *)malloc(sizeof *r);
    uint64_t fp = 0;
    if (!r) return 0;
    if (do_run(r) == SAC_OK) {
        fp = fingerprint_of(r->words, r->count);
        if (out) memcpy(out, r->words, (cap < r->count ? cap : r->count) * sizeof(uint64_t));
        if (count) *count = r->count;
    }
    free(r);
    return fp;
}

uint64_t sac_core_fingerprint(void) { return sac_selftest_words(NULL, 0, NULL); }

int32_t sac_selftest(char *report, size_t report_cap) {
    run *r = (run *)malloc(sizeof *r);
    char msg[200] = "";
    int32_t rc = SAC_OK;
    uint64_t fp;
    if (!r) {
        snprintf(msg, sizeof msg, "out of memory");
        rc = SAC_ERR_INTERNAL;
        goto out;
    }
    /* independent known answers (hex values of the reference model) */
    if (sac_version_id("model", "sim-7b", "v1") != 0x646003eed643c70bull) {
        snprintf(msg, sizeof msg, "sac_version_id(model, sim-7b, v1) is wrong");
        rc = SAC_ERR_INTERNAL;
        goto out;
    }
    {
        uint8_t salt[16];
        uint64_t lo, hi;
        sac_dev_salt(salt);
        {
            uint64_t k0 = 0, k1 = 0;
            for (int i = 7; i >= 0; i--) {
                k0 = (k0 << 8) | salt[i];
                k1 = (k1 << 8) | salt[8 + i];
            }
            sac_kdf(k0, k1, 1, &lo, &hi);
        }
        if (lo != 0x9b8e52113ffad027ull || hi != 0x5a793fc546a9dde9ull) {
            snprintf(msg, sizeof msg, "kdf(1) of the public salt is wrong");
            rc = SAC_ERR_INTERNAL;
            goto out;
        }
    }
    {
        double w = sac_pow_neg(366, 120.0), z = sac_pow_neg(367, 120.0);
        uint64_t zb;
        memcpy(&zb, &z, 8);
        if (w != 2.411402754546164e-308) {
            snprintf(msg, sizeof msg, "sac_pow_neg(366, 120) is wrong");
            rc = SAC_ERR_INTERNAL;
            goto out;
        }
        if (zb != 0) {
            snprintf(msg, sizeof msg, "sac_pow_neg(367, 120) must be exactly 0");
            rc = SAC_ERR_INTERNAL;
            goto out;
        }
    }
    if (do_run(r) != SAC_OK) {
        snprintf(msg, sizeof msg, "%s", r->why);
        rc = SAC_ERR_INTERNAL;
        goto out;
    }
    fp = fingerprint_of(r->words, r->count);
    if (fp != SAC_FINGERPRINT_RC1) {
        snprintf(msg, sizeof msg, "core fingerprint %016llx, expected %016llx", (unsigned long long)fp,
                 (unsigned long long)SAC_FINGERPRINT_RC1);
        rc = SAC_ERR_INTERNAL;
    }
out:
    free(r);
    if (report && report_cap) {
        size_t n = strlen(msg);
        if (n > report_cap - 1) n = report_cap - 1;
        memcpy(report, msg, n);
        report[n] = 0;
    }
    return rc;
}
