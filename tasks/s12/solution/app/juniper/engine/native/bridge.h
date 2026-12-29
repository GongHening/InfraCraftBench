// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
/* Juniper engine bridge: the narrow C surface the Rust engine links against.
 *
 * All device work goes through libsimaccel (simaccel.h); tokenization through libsimtok (simtok.h).
 * Every function except jn_definite and jn_text must be called from the thread that owns the
 * engine handle: the bridge keeps one sa_error and one device-info buffer per engine. */
#ifndef JUNIPER_BRIDGE_H
#define JUNIPER_BRIDGE_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct jn_engine jn_engine;
typedef struct jn_seq jn_seq;

/* Device and model facts after start-up. Field order is mirrored by engine/src/device.rs. */
typedef struct jn_limits {
    uint32_t max_batch;
    uint32_t max_step_tokens;
    uint32_t max_context;
    uint32_t eos_token;
    uint32_t block_tokens;
    uint32_t max_loras;
    uint32_t n_available_loras;   /* adapter releases the daemon reported */
    uint32_t n_available_listed;  /* entries readable through jn_available_lora */
    double c0_ns;
    double c1_ns;
    double c2_ns;
    double c3_ns;
    double c4_ns;
    double c5_ns;
    uint64_t lora_load_time_ns;
    uint64_t hbm_bytes;
    uint64_t kv_block_bytes;
    uint32_t kv_blocks_total;
    uint32_t reserved;
} jn_limits;

typedef struct jn_entry {
    jn_seq *seq;
    const uint32_t *input;
    uint32_t n_input;
    uint32_t position;
    uint32_t flags;               /* SA_STEP_PREFILL | SA_STEP_NO_SAMPLE */
} jn_entry;

#define JN_RELEASE_MAX 64

jn_engine *jn_open(const char *socket, const char *model_dir, const char *model_version,
                   char *err, size_t err_cap);
void jn_close(jn_engine *e);
int jn_limits_get(jn_engine *e, jn_limits *out);
int jn_available_lora(jn_engine *e, uint32_t index, char *lora_id, char *version, size_t cap);
int jn_loaded_loras(jn_engine *e, uint32_t *handles, char *releases, uint32_t cap, uint32_t *n);
int jn_load_lora(jn_engine *e, const char *lora_id, const char *version, const char *path,
                 uint32_t *handle, int32_t *already, uint32_t *slots_free, int32_t *reason);
int jn_unload_lora(jn_engine *e, uint32_t handle, uint32_t *slots_free, int32_t *reason);
int jn_tokenize(jn_engine *e, const char *const *roles, const char *const *contents,
                const size_t *lengths, size_t n, uint32_t *out, size_t cap, size_t *len);
int jn_begin(jn_engine *e, const char *tag, uint32_t lora, uint32_t tokens, float temperature,
             float top_p, uint64_t seed, jn_seq **out, int32_t *reason);
/* Park retains the allocated block list and streaming text decoder. Resume needs a new
 * sequence handle in the same epoch, bound to the very same release as before. */
int jn_park(jn_engine *e, jn_seq *s);
int jn_resume(jn_engine *e, jn_seq *s, const char *tag, uint32_t lora, float temperature,
              float top_p, uint64_t seed);
int jn_step(jn_engine *e, const jn_entry *entries, uint32_t n, uint32_t *tokens,
            uint64_t *charged_ns, int32_t *reason);
size_t jn_text(jn_seq *s, uint32_t token, int finish, uint8_t *out, size_t cap);
void jn_end(jn_engine *e, jn_seq *s);
int jn_reset(jn_engine *e, uint64_t *epoch);
int jn_epoch(jn_engine *e, uint64_t *epoch, int32_t *state);
const char *jn_last_error(jn_engine *e);
int jn_definite(int status);

#ifdef __cplusplus
}
#endif

#endif /* JUNIPER_BRIDGE_H */
