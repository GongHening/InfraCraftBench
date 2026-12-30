<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Distributed Python training contract and checkpoint format

Signatures are in `idtrain.pyi`. The platform can be implemented in any language;
the immutable Python workload imports participant `idtrain`. `init()` obtains the
accepted job from IDTRAIN_JOB_SPEC, joins the current attempt's rendezvous and
initializes a Gloo process group. It returns job_id, shared attempt_id, unique
rank r, fixed world_size W, grad_accum=8/W, seed and max_steps. W divides 8.
D3 has no skipped samples: skip_ranges=[] always. Configure a collective timeout
of at most 10 s. The script verifies actual Gloo rank/backend/size, not only the
returned Context. No optimization begins before all W group members initialize.

`data_loader("corpus-v1",128,4)` provides next_batch(), state_dict() and
load_state_dict(). `next_batch()` returns (sample_ids,x,y): four integer sample
IDs and CPU int64 tensors of shape [4,128]. The immutable CanonicalLoader helper
accepts corpus, seed, micro_batch=4, rank, world_size; it may be reused. Corpus
sample i is the disjoint 129-token range at 129*i; x predicts the next token y.

## Canonical sampling

Concatenate epoch permutations π_e of all N training sample IDs. PCG64 is XSL-RR
128/64 with multiplier 0x2360ED051FC65DA44385DF649FCCF645 and increment
0x5851F42D4C957F2D14057B7EF767814F; state arithmetic wraps at 128 bits. Seed x:
state=0, advance once, add x, advance again. Each output advances first; XOR high
and low 64 bits and rotate right by state>>122. For epoch e use (seed+e) mod 2^64.
Fisher–Yates visits i=N−1..1 and swaps i with bounded(i+1). bounded(s) repeatedly
multiplies raw64 by s, rejects low64 < (2^64−s)%s and returns high64. This Lemire
rejection rule is normative, rather than numpy Generator APIs. `sampling.py`
implements every operation. Epochs concatenate without padding or dropping tails.

Global step s consumes stream positions [32*s,32*(s+1)). Accumulation a of rank r
uses j=a*W+r and positions [32*s+4*j,32*s+4*j+4). Thus 8/W calls on each rank
consume one global step; no rank-local sample count substitutes for the global
cursor. `cursor` is always the start position of the current global step and
`microbatch_cursor` is the next local accumulation index. After 8/W calls, cursor
advances by 32 and microbatch_cursor becomes zero. State also records seed, rank,
world_size, micro_batch, train_samples, dataset_manifest_sha256 and skip_ranges.
load_state_dict validates every fixed field and allows nonnegative cursor
multiples of 32 with a valid accumulation cursor. The immutable loader probe
exercises restoration at arbitrary valid positions near epoch boundaries.

Dropout seed is low63 of the little-endian first eight bytes of SHA256(
ASCII "dropout" + NUL + u64le(seed) + u64le(step) + u64le(j)). The script sets
this before each micro-batch. It does not replace the independent stateful global
evaluation RNG, which only rank zero consumes every 50 updates and at completion.

## State and calls

`restore(state,step=None)` binds {model,optimizer,scheduler,loader,eval_rng}, restores
the latest valid committed distributed checkpoint, updates the existing Context's
resumed_from_step and returns c+1. With no checkpoint it returns 0/None. An explicit
step must be valid and committed; reject an invalid explicit step rather than
substituting one. Every rank restores the same c and its own local RNG/data state.
Global torch, Python random and numpy RNG streams must also be preserved. Never
inspect the training frame or reach into gradients to obtain extra state.

`checkpoint(step,state)` is called after every optimizer step, evaluation if due,
and log. Save when (step+1)%interval_steps==0 and at max_steps-1. At this boundary
all ranks have grad_accum_counter=0 and no partial gradient; next_step=step+1 and
cursor=(step+1)*32. Capture independent snapshots before permitting mutation.
Synchronous checkpointing is permitted. During ENOSPC retry no rank may advance.
The immutable script emits checkpoint_ready with a digest of each rank's full
local snapshot before calling checkpoint, and checkpoint_done after return.
A rank dying before publication invalidates the outstanding transaction; a fully
durable checkpoint published before the kill remains valid.

`state.capture` returns local (model,optim,extra). `combine_rank_snapshots` is a
pure serialization helper and does not gather, supervise, fence or publish:
it checks equal model/optimizer bytes and step, then creates distributed extra
with format=f3-distributed-state-v2, world_size, completed_step, next_step and
rank_states ordered 0..W−1. Each local extra has format=f3-rank-state-v2, rank,
world_size, global_batch=32, micro_batch=4, grad_accum_counter=0, optimizer structure,
scheduler state, torch_rng_hex, eval_rng_hex, Python/numpy RNG and loader state.
Restoration selects the rank_states member matching the live loader's rank.

Safe tensor format and tagged JSON are fixed by `state.py`. Optimizer tensors use
deterministic tensor_000000 keys. $dict preserves integer optimizer keys and order;
$tuple preserves tuples; $float64 contains eight little-endian IEEE bytes; $array
contains dtype/shape/raw hex. No pickle/object arrays or executable deserializers.
The evaluator hashes actual model, optimizer and full distributed extra bytes.
Parameter digests sort tensor names and hash canonical name/dtype/shape metadata
and contiguous bytes, prefixed by uint64 little-endian lengths, as in state.py.

`log` is called by every rank. Merge one row per (job,step), with the latest
completed attempt winning; expose loss_global from the canonical all-rank mean,
loss_rank from rank zero, LR and rank-zero evaluation. Do not let a delayed
nonzero-rank write delete the evaluation or replace rank-zero local loss.
`should_stop` coordinates cancellation; an unresponsive worker may be terminated.
`finish` participates on every rank; rank zero durably writes final.safetensors
and the controller reports success only once all requested updates are complete
and every rank exits. A cancelled partial job cannot become successful.

## Committed files and transaction boundary

`/shared/ckpt/<job>/<step>/` contains manifest.json, model.safetensors,
optim.safetensors and extra.json. The manifest has format=f3-checkpoint-v2, job_id,
attempt_id, step, world_size and exactly three {path,sha256,bytes} file entries.
A manifest is a publication record, and only rank zero writes it and final model
metadata. The combined extra preserves every rank's RNG state, not rank-zero copies.

Rank zero's training process on worker-0 performs the whole transaction:

1. It creates the staging directory
   `/shared/ckpt/<job>/.staging-<step>-<attempt_id>/`.
2. It writes model.safetensors, optim.safetensors, extra.json and then manifest.json
   there, one after another and each sequentially, and flushes each file. A tensor
   file may be written under a temporary name starting with `.tmp` in the staging
   directory and renamed; extra.json and manifest.json are written under their own
   names.
3. It publishes with one rename of the staging directory to `<step>` and then flushes
   the job directory from the same thread. The checkpoint is committed once this flush
   has completed.

A retry after a failed write uses the same staging directory or a new one of the same
form. final.safetensors is written to a temporary file ending in `.tmp` in the job
directory, flushed, and renamed, and the job directory is flushed from the same
thread. Names that start with `.staging-` or end in `.tmp` are incomplete artifacts.
How ranks acknowledge a snapshot and pass it to rank zero remains a design choice.

Every shard is durable before publication; the manifest and containing directory
updates are durably flushed before listing a commit. A publication that a crash
interrupted can be complete and visible although the flush of the job directory never
completed. Whichever process deals with it then completes the flush before the
checkpoint is read, listed or recorded as committed, or removes the checkpoint.
Temporary directories never look committed. API and CLI lists are ascending and
identical. A committed checkpoint of which any file has changed is quarantined and
excluded from the lists, also when its manifest can no longer be parsed; emit
checkpoint_corrupt. Recovery validates all files before consuming any state.
Every rank then deserializes the shards itself, directly from
`/shared/ckpt/<job>/<step>/` with the installed `safetensors` package, as
`state.read_snapshot` does, and deserializes no checkpoint other than the one it
restores. Readers pin their source until finished.

Remove older valid commits within 10 s of a new durable publication, except active
pins, also when a kill interrupted a cleanup that no later commit repeats. Remove
incomplete artifacts within 60 s of recovery. Cleanup cannot delete the last valid
source before a replacement is durable. Root-level final.safetensors is the actual
completed model, with the same tensors as model.safetensors after the last step. At
quiescence the job directory holds nothing but committed step directories,
final.safetensors, and any quarantined checkpoint; other platform files belong
elsewhere.
