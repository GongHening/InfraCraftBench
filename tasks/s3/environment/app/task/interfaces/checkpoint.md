<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Checkpoint/state contract, s3-sharded-v1

`idtrain.pyi` defines the Python calls. `init` creates a genuine four-process Gloo
group; Context agrees with the process group and job. `data_loader` uses the
immutable `sampling.CanonicalLoader`; world size is four and grad_accum is two.
`restore` returns zero for a new job or selected completed_step+1. The Context's
resumed_from_step is the actual restored step. No skips are allowed. `log` records
the canonical metrics; last write wins for a repeated step. `finish` drains all
pending writes and final model publication before workers exit.

At `checkpoint(c,state)` the completed optimizer/scheduler update and the loader
cursor `(c+1)*32` belong to the same step, with microbatch_cursor and accumulation
counter zero. `state` contains model, optimizer, scheduler, loader, eval_rng and
pad. Use the supplied safe-state representation; no pickle. Each rank's torch,
Python and numpy RNG and rank-zero evaluation RNG must survive. `capture` deeply
copies model/optimizer tensors; its returned extra state is pure owned metadata.
The pad tensor is immutable after allocation and can be shared until persistence
acknowledgement. Live model/optimizer storage is mutated by the very next step:
an asynchronous writer cannot retain such borrowed mutable views after the call
returns. Queue capacity and outstanding snapshots are bounded by the memory and
quota gates; dropping a due checkpoint does not satisfy the contract.

New checkpoints are directories `/shared/ckpt/<job>/<step>/`. `manifest.json`
uses `checkpoint.schema.json`. Four rank directories each contain
`model.safetensors`, `optim.safetensors`, `extra.json` in the immutable rank-state
codec, and `padding.bin`. Rank r owns pad offsets
`[r*402653184,(r+1)*402653184)`. Each padding byte at global offset i equals
`(i + 17*seed) % 251`. These are real stored bytes, not a recipe. Each rank
originates its own shard handoff; a single rank may coordinate manifest commit.
Rank zero is the only training-rank metadata authority, although a separate
coordinator/I/O daemon may perform the physical write on its behalf.

The manifest identifies job, step, attempt, W=4, pad byte count and exactly sixteen
files with rank, path, role, byte count and SHA-256; padding rows also carry offset.
All sixteen files and the identical manifest are durable in both local and remote
tiers before the checkpoint appears in the committed API/CLI list. The remote
keys are `<job>/<step>/<relative path>`. No file of a published generation may
change. A generation's numeric directory alone is not evidence of a commit.
Partial manifests, missing shards, wrong hashes, mixed attempt/step/rank states,
failed writes and incomplete BlobStore uploads are never valid commits. Publishing
or replacing a generation fences every writer from an obsolete attempt.

Default recovery uses the newest durable valid generation. If that generation
fails a full size/hash check, report the rejection in job events and choose the
newest older valid generation; if no valid generation exists, restart at step zero.
No partial or corrupt state is applied to training. Every rank restores the same
generation and reconstructs its full live pad from all four ranges. Retention and
cleanup preserve a generation until all readers of that generation finish.

The legacy whole-file format in the starter is deliberately inadequate for new
writes. No migration from externally supplied v0 checkpoints is required. The
new run's final state is `/shared/ckpt/<job>/final.safetensors`, also mirrored at
`<job>/final.safetensors`; it matches the independently replayed last step. A job
may report COMPLETED only after its last checkpoint and final model are durable,
all pending work has drained and all four training processes have exited.

An I/O failure with on_checkpoint_error=retry retains the detached step state,
retries after the fault clears and commits that exact state without overwriting
the last good generation. The `fail` policy stops all training processes
and reports FAILED. Cancellation also stops all workers and reports CANCELLED.
The grader measures elapsed time separately as specified in `measurements.md`.

## Ambiguous manifest publication

Use the following order for every generation. Persist all 16 shards in both
tiers, then sync the local manifest, its staging directory and parent before
the I/O process sends the manifest PUT. Keep the manifest at most 65536 bytes.
Its remote installation is the durability boundary when the entire two-tier
image is valid. This applies even if the local generation still has a staging
name. A successful catalog publication exposes the original durable files at
their numeric name. Recovering a complete image may rename its directory and
finish catalog metadata. Preserve the original author, local file inodes, bytes
and remote versions. A local manifest alone cannot establish durability.

The two receipt cases use retry policy and keep_last=2. Step numbers below
are zero based, with the single-host values in parentheses. Attempt A has
committed 39 (7). After receiving all bytes of A's manifest PUT for 79 (15),
the store withholds its reply. The driver kills rank zero and the I/O service.
The controller must retire the remaining ranks and launch a new cohort B
using a fresh write epoch. Use the same key and file layout across attempts.

* In `ack_before` the server is still holding A's upload before replacement.
  B must keep 39 (7), remove the incomplete generation, restore 39 (7) on
  all ranks and recompute from 40 (8). B must publish its own 79 (15) with
  new shard writes and its own manifest before the old PUT is released.
  The server then releases A's original upload for its actual epoch check.
  It must be rejected with 409, with no version change even momentarily.
  The driver kills B's rank zero after this decision. C must recover B's
  unchanged generation and continue at 80 (16).
* In `ack_after` the server already installed A's manifest. B must verify and
  adopt that exact two-tier generation without rewriting or deleting any
  file. It must start at 80 (16) directly. Replaying from 39 (7) fails.

In both cases each replacement's checkpoint catalog must list the retained
valid generations at restore time. The surviving cohort must finish the
entire job. No extra attempts, skipped checkpoints or extra publications are
permitted. All existing corruption, retention, replay and terminal gates apply.
