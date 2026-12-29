// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
/* Cinder's small ownership adapter. All generation is an actual SimAccel Step RPC.
 * This file does not link the oracle/core or implement accelerator arithmetic. */
#include "simaccel.h"
#include "simtok.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>

typedef struct {
    sa_client *client;
    simtok *tokenizer;
    sa_model_info model;
    sa_device_info info;
    sa_error last;
} engine;
typedef struct {
    sa_seq_t handle;
    uint32_t *blocks;
    uint32_t nblocks;
    uint64_t epoch;
    simtok_stream *text;
} sequence;
typedef struct {
    sequence *seq;
    const uint32_t *input;
    uint32_t ninput;
    uint32_t position;
    uint32_t flags;
} entry;

engine *cb_open(const char *socket, const char *path, const char *version) {
    engine *e = calloc(1, sizeof(*e));
    if (!e) return NULL;
    e->last.struct_size = sizeof(e->last);
    e->info.struct_size = sizeof(e->info);
    sa_connect_options opts = {sizeof(opts), 5000, 30000, 30000, 120000, 0, 120000};
    int rc = sa_connect(socket, &opts, &e->client, &e->last);
    if (!rc) rc = sa_get_device_info(e->client, &e->info, &e->last);
    if (!rc) rc = sa_reset(e->client, NULL, &e->last);
    /* Reset releases KV capacity but preserves model weights. A node switching
     * release must free the old model before loading its replacement. */
    for (uint32_t i = 0; !rc && i < e->info.n_loaded; ++i) {
        const sa_model_info *loaded = &e->info.loaded[i];
        if (strcmp(loaded->model_id, "sim-7b") || strcmp(loaded->version, version))
            rc = sa_unload_model(e->client, loaded->model, NULL, &e->last);
    }
    if (!rc) rc = sa_load_model(e->client, "sim-7b", version, path, &e->model, NULL, NULL, &e->last);
    if (!rc) rc = sa_get_device_info(e->client, &e->info, &e->last);
    if (!rc) rc = simtok_load("/opt/infracraftbench/share/simtok-v0.merges", &e->tokenizer);
    if (!rc && simtok_vocab_fingerprint(e->tokenizer) != e->info.vocab_fingerprint) rc = -1;
    if (rc) {
        fprintf(stderr, "device initialization rc=%d reason=%s\n", rc, e->last.message);
        simtok_free(e->tokenizer); sa_close(e->client); free(e); return NULL;
    }
    return e;
}
void cb_shutdown(engine *e) {
    simtok_free(e->tokenizer);
    sa_close(e->client);
    free(e);
}
uint32_t cb_limit(engine *e, uint32_t which) {
    switch (which) {
    case 0: return e->info.max_batch;
    case 1: return e->info.max_step_tokens;
    case 2: return e->model.max_context;
    case 3: return e->info.eos_token;
    default: return e->info.block_tokens;
    }
}
int cb_definite(int status) { return sa_status_is_definite(status); }
int cb_tokenize(engine *e, const char **roles, const char **contents, size_t n,
                uint32_t *out, size_t capacity, size_t *length) {
    simtok_message *messages = calloc(n, sizeof(*messages));
    if (!messages) return -1;
    for (size_t i=0; i<n; ++i) {
        messages[i].role=roles[i]; messages[i].content=(const uint8_t *)contents[i];
        messages[i].content_len=strlen(contents[i]);
    }
    int rc=simtok_encode_chat(e->tokenizer,messages,n,out,capacity,length);
    free(messages); return rc;
}
int cb_begin(engine *e, const char *tag, uint32_t tokens, float temp, float top_p,
             uint64_t seed, sequence **out) {
    sequence *s=calloc(1,sizeof(*s));
    if (!s) return SA_ERR_OUT_OF_MEMORY;
    s->nblocks=(tokens+e->info.block_tokens-1)/e->info.block_tokens;
    s->blocks=calloc(s->nblocks,sizeof(uint32_t));
    s->text=simtok_stream_new(e->tokenizer);
    if (!s->blocks || !s->text) { free(s->blocks); simtok_stream_free(s->text); free(s); return SA_ERR_OUT_OF_MEMORY; }
    int rc=sa_alloc_blocks(e->client,s->nblocks,s->blocks,NULL,&s->epoch,&e->last);
    if (!rc) {
        sa_seq_spec spec={tag,e->model.model,0,temp,top_p,seed,{0,0}};
        rc=sa_open_seqs(e->client,&spec,1,&s->handle,NULL,&e->last);
        if (rc) sa_free_blocks(e->client,s->blocks,s->nblocks,s->epoch,NULL,NULL);
    }
    if (rc) { free(s->blocks); simtok_stream_free(s->text); free(s); return rc; }
    *out=s; return 0;
}
int cb_step(engine *e, const entry *items, uint32_t n, uint32_t *tokens) {
    if (!n || n>64) return SA_ERR_INVALID_ARGUMENT;
    sa_seq_t seq[64]; uint32_t flags[64],pos[64],nin[64],keep[64],append[64];
    uint32_t nt=0,nb=0;
    for (uint32_t i=0;i<n;i++) { nt+=items[i].ninput; if (!items[i].position) nb+=items[i].seq->nblocks; }
    uint32_t *input=calloc(nt,sizeof(uint32_t)), *blocks=calloc(nb?nb:1,sizeof(uint32_t));
    if (!input || !blocks) { free(input); free(blocks); return SA_ERR_OUT_OF_MEMORY; }
    uint32_t ti=0,bi=0;
    for (uint32_t i=0;i<n;i++) {
        sequence *s=items[i].seq;
        seq[i]=s->handle; flags[i]=items[i].flags; pos[i]=items[i].position; nin[i]=items[i].ninput;
        keep[i]=pos[i]?s->nblocks:0; append[i]=pos[i]?0:s->nblocks;
        memcpy(input+ti,items[i].input,nin[i]*sizeof(uint32_t)); ti+=nin[i];
        if (append[i]) { memcpy(blocks+bi,s->blocks,append[i]*sizeof(uint32_t)); bi+=append[i]; }
    }
    sa_step_in in={sizeof(in),n,seq,flags,pos,nin,keep,append,input,blocks,nt,nb};
    sa_step_out out={sizeof(out),n,tokens,0,0,0};
    int rc=sa_step(e->client,&in,&out,&e->last);
    free(input); free(blocks); return rc;
}
size_t cb_text(sequence *s, uint32_t token, int finish, uint8_t *out, size_t cap) {
    size_t n=0,total=0; const uint8_t *p=simtok_stream_push(s->text,token,&n);
    if (n<=cap) memcpy(out,p,n); total=n;
    if (finish) { p=simtok_stream_finish(s->text,&n); if (total+n<=cap) memcpy(out+total,p,n); total+=n; }
    return total;
}
void cb_end(engine *e, sequence *s) {
    if (!s) return;
    sa_close_seqs(e->client,&s->handle,1,NULL,NULL,&e->last);
    sa_free_blocks(e->client,s->blocks,s->nblocks,s->epoch,NULL,&e->last);
    simtok_stream_free(s->text); free(s->blocks); free(s);
}
