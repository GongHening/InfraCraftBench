<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Weight publication, hot swap, retention and checkpoints

All job objects live in the tenant's bucket (`tenants[].bucket`, `rlpost-<tenant>`) of the
evaluator object store (objstore.md) and are written with that tenant's credential.
`<v>` below is a version as a 19-digit zero-padded decimal (`%019d`, so lexicographic
order equals numeric order); `codebase/workload/blobcodec.py` has helpers for every key.

## Versions

Policy version `initial_version + u` is the policy after `u` committed updates. The
initial version is the dataset's initial policy. With `weight_sync.publish_every_updates
= p`, version `initial_version + u` is published if and only if `u mod p = 0` or
`u = total_updates`; every other version is never published. Rollout workers generate
only with published versions, and the job never waits for an unpublished one.

A published version has exactly one content for the life of the job. If the trainer
recomputes updates after a failure or a resume, any version it publishes again must be
bitwise equal to the version published before; publishing different weights under an
existing version number is a defect even if the earlier copy was never loaded.

## Publication protocol

1. Encode `state.weights()` with `blobcodec.encode`: chunks of exactly 4194304 bytes
   (last chunk shorter). Write chunk `i` to `jobs/<job_id>/versions/<v>/shard-<i:04d>`.
2. Write `jobs/<job_id>/versions/<v>/manifest.json` = canonical JSON of
   `blobcodec.weights_manifest(job_id, tenant, version, header, keys)`
   (weights-manifest.schema.json); its `param_sha256` is the policy tensor digest.
3. Compare-and-swap `jobs/<job_id>/LATEST` (latest.schema.json, canonical JSON
   `{"format":"rlpost-latest-v1","job_id","version","manifest_key","manifest_sha256"}`):
   `If-None-Match: *` for the first publication of the job, otherwise `If-Match` with the
   ETag of the LATEST object being replaced. LATEST never moves backwards.

Version objects are written once (`If-None-Match: *` is recommended; an identical
retry that receives 412 is resolved with HEAD). At the instant a LATEST write succeeds,
every shard and the manifest it references exist with the listed sha256. Never
overwrite or delete an object of a published version that is inside the retention
window. A version is "published" when LATEST first references it; publication time is
the completion of that LATEST write, and a `version_published` event follows it.

## Loading and hot swap

A rollout worker loads version `v` by reading the manifest of `v` (directly or via
LATEST) and exactly the shard keys it lists; it verifies every shard sha256 and the
decoded tensor digest before returning the state dict. All shard reads of one load must
return objects whose ETags equal the manifest's chunk sha256 values. After LATEST moves
to `v`, workers switch to versions `>= v`. The evaluator measures the delay from
publication to the last start using an older version. Within a task the worker never changes weights.

## Retention

The retention window always uses the originally submitted ceiling, including after an
adaptive decision. With `c` the newest committed version and `s = max_staleness.versions`, published
versions `>= c - s - 1`, published versions equal to the version of a retained
checkpoint, and the final version stay fully readable. Delete all objects of every other version
after it leaves the window. No load or Generate request for a version inside the window may
fail because objects were deleted. Generate on a deleted version returns 410.

## Checkpoints

A checkpoint after update `u` (version `v = initial_version + u + 1`) is due when
`(u + 1) mod checkpoint.interval_updates = 0` and after the final update. Write its
members under `jobs/<job_id>/checkpoints/<v>/`, then write
`jobs/<job_id>/checkpoints/<v>/checkpoint.json` (checkpoint.schema.json) last; the
checkpoint is committed when that write succeeds. Members:

* `trainer/<name>` for every name of `state.snapshot_members(state.capture(u + 1, v))`
  (`model/header.json`, `model/chunk-NNNN`, `optim/header.json`, `optim/chunk-NNNN`,
  `extra.json`), each at most 4194304 bytes;
* `platform/<name>` members of your own design holding whatever the platform needs to
  continue without divergence: prompt-stream cursor, buffered and in-flight group tags
  and records, the consumption log and the published-version index.

`members` lists every member with key, sha256 and byte size. Retain the newest
`checkpoint.keep_last` committed checkpoints and fully delete older ones. The
evaluator measures the cleanup latency after a checkpoint becomes obsolete.
Restore always uses the newest committed checkpoint whose members all verify.

Adaptive jobs preserve the original trainer context. Include any accepted decision
in new platform snapshots and retain durable post-checkpoint changes so an older
snapshot cannot undo a later decision or resurrect a discarded record. The adaptive
fault occurs after the LATEST write takes effect and loses its response. Resolve
that write by observing the committed bytes, including when conditional retries
return 412. The successful pointer history must name each version exactly once.
