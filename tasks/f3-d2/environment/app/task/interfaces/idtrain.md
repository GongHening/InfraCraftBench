<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Python training contract and checkpoint format

The exact signatures are in `idtrain.pyi`. `init` reads `IDTRAIN_JOB_SPEC` and
returns the job/attempt context. D2 is rank 0, world_size 1, grad_accum 8, with no
skipped sample ranges. `data_loader` returns an object with `next_batch`,
`state_dict`, and `load_state_dict`. You may use the immutable `CanonicalLoader`
and `Corpus` helpers directly. `next_batch()` returns `(sample_ids, x, y)` with four
samples of shape [4,128], torch int64 on CPU. The sample digest hashes sample IDs
as little-endian uint64 in processing order. Epochs concatenate canonical PCG64
Fisher–Yates permutations. `sampling.py` fixes every integer operation and the
dropout seed derivation; its algorithm, rather than a library RNG convenience
API, is normative.

`restore(state, step=None)` restores into the live model, optimizer, scheduler,
evaluation generator and loader, then returns the next zero-based step. It also
updates the existing Context's `resumed_from_step`. A fresh job returns 0 and
None. An explicit step may be used by a caller only if that step is committed and
valid; D2 automatic recovery uses the newest valid checkpoint. An invalid explicit
step raises a documented error, never silently substitutes another one. The
initial state mapping is exactly `{model, optimizer, scheduler, loader, eval_rng}`.
Saving a reference to this mapping is allowed; inspecting training frames is not.

`checkpoint(step,state)` is called after every completed optimizer update and any
evaluation due on that update. Save when `(step+1) % interval_steps == 0` and at
`max_steps-1`; other calls may do nothing. A checkpoint boundary always has
grad_accum_counter=0, no partial gradient, and next_step=step+1. Snapshot every
state object before allowing it to mutate. For D2, synchronous writes are allowed.
On retryable write failure this call must block advancement for the retry policy.
Do not suppress a failed checkpoint and let the script compute another step.

`log` upserts one record keyed by (job,step), ordered by actual attempt execution.
The last completed attempt wins; job restart must not append duplicates. `finish`
uses the state bound by restore/checkpoint: after all requested steps it durably
writes `final.safetensors` before success; after should_stop it participates in
cancellation and cannot turn an incomplete job into success. `should_stop` is true
for a cancellation request. A runner may terminate an unresponsive worker within
the cancellation deadline.

## Committed files

`$IDD_CKPT_ROOT/<job_id>/<step>/` contains exactly `manifest.json`,
`model.safetensors`, `optim.safetensors`, and `extra.json` when committed. Temporary
directories must not look committed or appear in any public checkpoint list.
`manifest.json` has format `f3-checkpoint-v1`, job_id, step, attempt_id, and files:
three `{path,sha256,bytes}` entries using those exact relative filenames. All
paths are local regular files; symlinks, path escapes, duplicate paths, and pickled
state are forbidden. The job's final file is `<job_id>/final.safetensors`, with the
same tensors as `model.safetensors` after the last step. At quiescence the job
directory holds nothing but committed step directories, `final.safetensors`, and any
quarantined checkpoint; other platform files belong elsewhere under `$IDD_DATA_DIR`.

The manifest is a durable publication record. It must become visible only after
every shard has been completely written and durably flushed. Publication and
directory changes must also be durable: after the operation that gives the manifest
its final path, flush the job directory, and also the checkpoint directory if the
manifest got its name inside it. The checkpoint is committed once these flushes have
completed.

A committed checkpoint of which any file has changed is quarantined and excluded from
the valid committed list; emit checkpoint_corrupt. That includes a manifest that can
no longer be parsed. Directory names alone are not commits. Every API and CLI listing
uses the same committed set.
Recovery validates the manifest and every shard before reading state into the model.
A partial or uncommitted path may be inspected for cleanup but must never be read as
a restore source. A publication that a crash interrupted can be complete and visible
although its last flush never happened: complete the flush before the checkpoint is
read, listed or recorded as committed, or remove it. The restoring worker
deserializes shards with the installed `safetensors` package, as
`state.read_snapshot` does, and deserializes no checkpoint other than the one it
restores. Readers holding a valid restore source pin it until their read completes.

After a successful new commit, cleanup completes within 10 s; at quiescence the
valid committed set is the newest min(keep_last,number_of_commits) steps, also when
a kill interrupted a cleanup that no later commit repeats. A restore pin may
temporarily delay deletion. Cleanup cannot destroy the last valid state before the
next commit is durable. Incomplete artifacts are excluded immediately and removed
within 60 s of runner recovery. These are liveness deadlines, not per-step
performance SLOs.

## Exact state representation

`state.py.capture` defines the checkpoint representation. It produces independent
CPU tensor copies and an `extra.json` object. Helpers do not publish or fsync.

* model.safetensors: every model state_dict tensor, with exact names/dtypes/shapes.
* optim.safetensors: AdamW moments and scalar step tensors, assigned deterministic
  `tensor_000000` keys in state_dict traversal order.
* extra.json: `format`, completed_step, next_step, world_size, global_batch,
  micro_batch, grad_accum_counter, optimizer structure/parameter groups, scheduler
  state, torch_rng_hex, eval_rng_hex, Python RNG, numpy global RNG, and loader state.

Nested state uses tagged JSON: `$tensor` references an optimizer tensor; `$dict`
stores ordered key/value pairs (integer optimizer keys retain their type);
`$tuple` preserves tuples; `$float64` is eight little-endian IEEE-754 bytes in hex;
`$array` stores dtype/shape/raw hex for nonobject numpy arrays. No pickle loader is
used. Global RNG states are saved even if the current algorithm rarely consumes
them. The independent stateful evaluation generator must be restored exactly.
The loader's cursor is the number of already-consumed global samples; after c it
is `(c+1)*32`, not `(c+1)*4`, a token count, or an epoch-local offset.

Parameter hashing is serialization-independent: sorted tensor names, canonical
JSON metadata `{name,dtype,shape}`, and exact contiguous bytes, with uint64 little-
endian byte lengths preceding each metadata/payload. `state.tensor_digest` defines
this encoding. The evaluator recomputes it from files; a supplied digest string
does not prove correct parameters.
