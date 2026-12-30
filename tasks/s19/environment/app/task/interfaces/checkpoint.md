<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Cross-stage checkpoints (heron-checkpoint-v2)

A Heron checkpoint is one consistent cut of all four stages after the same
completed optimizer step. It is committed by exactly one manifest file; nothing
else (per-stage pointers, controller rows, directory names) makes a checkpoint
valid or visible.

## Schedule and capture

For a job with `checkpoint.interval_steps = k` and `max_steps = N`, checkpoint
steps are every c with (c+1) mod k = 0 and c = N-1. On each stage the order after
step c is: optimizer update, evaluation when due (`pipeline.md`), then capture
with `heron_workload.state.capture_stage(stage_state, c)`. Every stage captures the
same c. A capture must be detached from live tensors before the stage mutates
its parameters again (the codec clones tensors).

## Layout

```
/shared/ckpt/<job_id>/
  manifests/<c:08d>.json                       commit point (only committed files)
  manifests/.tmp-<c:08d>-<attempt_id>           transient, never listed
  shards/<c:08d>/<attempt_id>/stage-<s>/        one directory per stage
      model.safetensors  optim.safetensors  extra.json
  meta/                                         optional participant metadata
```

`<job_id>` is the controller-generated job ID, never the user-supplied name.
`heron_workload.state.write_shard(directory, snapshot)` creates the stage
directory and writes the three files; it does not flush. Shards of a recomputed
step written by a later attempt use that attempt's directory, so an aborted
writer can never overwrite committed bytes.

## Publication protocol

1. Each stage writes its shard, then fsyncs every shard file, the stage
   directory, and every directory it created on the way (`shards/<c>/` and
   `shards/<c>/<attempt_id>/` and their parents when new).
2. Only after all four stage shards of step c are durable, exactly one writer
   (one of the attempt's four stage processes) writes the manifest to
   `manifests/.tmp-<c:08d>-<attempt_id>`, fsyncs it, renames it to
   `manifests/<c:08d>.json` and fsyncs `manifests/`.
3. The rename is the commit. If any stage's shard is not durable, the manifest is
   never written; the partial checkpoint is abandoned.

Stage processes perform these operations under `/shared/ckpt` through Python's `os`
functions (`os.fsync` or `os.fdatasync`, and `os.replace` or `os.rename`, directly
or through `pathlib`) with absolute paths. Flush `manifests/` with `os.fsync`.

A process of a fenced attempt must not perform step 2 for any checkpoint after
the fence. Every scheduled checkpoint of a successful job must be committed.
Measure publication latency from the last stage's completion of step c.

## Manifest

The manifest validates against `checkpoint-manifest.schema.json`. `shards` has
exactly four entries in stage order; each entry's `dir` is relative to
`/shared/ckpt/<job_id>/` and lists the three files with exact byte size and
lowercase SHA-256 of the bytes on disk. `step`, `next_step`, `micro_batches`,
`seq_len`, `seed` and `max_steps` must match the job and every shard's
`extra.json`.

## Restore

A restoring attempt selects the newest committed manifest, validates the schema,
the job identity and every listed file (regular file, size, SHA-256) before any
stage deserializes anything, and only then calls `read_shard` and
`restore_stage` on every stage. All four stages restore the same manifest and
resume at `next_step`. If validation fails, emit one `checkpoint_rejected` with
`details.step` and `details.reason` and continue with the next older
committed manifest; with none left, initialize from step 0 with
`build_stage(seed, s)`. Restore never mixes shards of different manifests.
The reason is the first of these that applies:

| Reason | The manifest |
|---|---|
| `schema` | is not JSON or does not validate against the schema |
| `identity_mismatch` | belongs to another job or step, or to other job parameters |
| `missing_file` | lists a file that is absent or not a regular file |
| `size_mismatch` | lists a file whose size differs |
| `checksum_mismatch` | lists a file of the right size with other content |

## Shard codec

`heron_workload.state` defines the shard bytes: `model.safetensors` (stage
parameters under global names), `optim.safetensors` (optimizer tensors) and
canonical JSON `extra.json` with format `heron-stage-state-v2`, stage, stages,
completed_step, next_step, seed, micro_batches, seq_len, global_batch, max_steps,
the packed optimizer and scheduler state, `data` (stages 0 and 3: feed state with
`cursor` = 32 x next_step; otherwise null), `eval_rng_hex` (stages 0 and 3:
evaluation generator state; otherwise null) and the dataset manifest digest.
Shards written by other means, missing streams or extra fields are invalid.

## Retention and cleanup

At quiescence keep exactly the newest `keep_last` committed manifests. After a
new commit, unlink superseded manifests and fsync `manifests/`. A shard directory
`shards/<c>/<attempt_id>/` is abandoned when no retained manifest references it
and either its attempt has ended or been fenced, or a manifest for a step >= c
is committed. Remove all abandoned directories and temporary manifests by
quiescence, including after failure and cancellation. Never delete the newest
committed manifest or the manifest selected by a restore in progress. The
evaluator records time from supersession to observed manifest and shard removal.

## Local rollback state

For the single split-update fault in recovery.md, the private, node-local cut
after t-1 is independent of the shared manifest schedule. Keep that cut until
all stages have acknowledged the next complete update. It is never listed,
published as an extra manifest, or used to restore a new whole attempt. The
ordinary manifest validation and retention rules still apply to this job.
