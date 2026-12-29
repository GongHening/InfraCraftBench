<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Training contract: idtrain, checkpoints and cross-region resume

`deploy.md` section 7.7 defines how graded runs start the ranks: the Kubernetes requests the job runner sends, the
bootstrap and the paths and variables of a rank.

## 1. Workload

`codebase/workload/` is the immutable benchmark workload: a 4-layer GPT (width 256, sequence 128, vocabulary
4096) trained over Gloo with deterministic sampling, dropout seeds and RNG state. It is byte-identical to the
evaluator's copy, which the evaluator mounts read-only at `/opt/idd/train/` on training workers. The job runner
starts `python3 /opt/idd/train/train.py --job JOB.json` on each rank with the environment of `environment.md`; the
script imports your `idtrain` module (signatures in `idtrain.pyi`). The job file is
`{"script":"/opt/idd/train/train.py","args":[],"world_size":2,"seed":S,"max_steps":N,"checkpoint":{"interval_steps":I,"keep_last":K}}`.
`codebase/idtrain.py` is an empty skeleton.

The corpus is fetched by your platform from the job's dataset prefix in the regional object store and presented
read-only at `/datasets/corpus-v1` on both ranks. Never read it from anywhere else.

## 2. idtrain semantics (summary)

`init()` returns the Context of the current attempt (job_id, attempt_id, seed, max_steps, rank, world_size = 2,
grad_accum = 4, resumed_from_step, skip_ranges = []) and initializes the Gloo process group of the attempt with a
300 s collective timeout. `data_loader("corpus-v1",128,4)` returns the canonical loader (the immutable
`sampling.CanonicalLoader` may be used). `restore(state)` restores the attempt's resume checkpoint into the live
objects and returns its step + 1 (0 when starting fresh). `checkpoint(step, state)` is called after every step;
when `(step+1) % interval_steps == 0` or `step == max_steps-1` it snapshots the state of every rank
(`state.capture`, `state.combine_rank_snapshots`) and publishes it. `log`, `should_stop` and `finish` as in the
F3 conventions: `finish` drains pending checkpoints and the final checkpoint must be committed before the job is
SUCCEEDED.

## 3. Checkpoint groups

A checkpoint is one commit group (`geo-api.md` section 3) of the job's tenant in namespace `checkpoints` with keys
`<job_id>/<generation>/model.safetensors`, `.../optim.safetensors`, `.../extra.json` and `.../manifest.json`.
`model.safetensors`, `optim.safetensors` and `extra.json` are written with the immutable `state.write_snapshot`
encoding of the combined distributed snapshot; `manifest.json` follows `checkpoint.schema.json` and lists the
other three members with SHA-256 and size. `generation` is an identifier you choose that is unique per job across
regions and epochs (for example `e<epoch>-<n>`); generations are ordered by `step`.

The commit group is published only by the job's current attempt, only while the region is the valid primary of the
attempt's epoch (fencing), and becomes visible in a region only when all four members are durable there
(`replication.md` section 4). `GET /api/v1/jobs/{id}/checkpoints` in a region lists exactly the complete groups
visible there. Retention keeps the newest `keep_last` complete generations of each region; the newest complete
generation of a region is never deleted before the job is SUCCEEDED, and a generation in use by a restore is kept
until the restore finished.

## 4. Moving a job between regions

A job belongs to the primary. On a planned switchover the old attempt checkpoints its last completed step, stops,
and the new primary starts a new attempt that restores exactly that generation. On a failover the new primary
starts a new attempt from the newest generation whose four members were all readable with their manifest SHA-256
in the new primary at promotion; if none exists it starts at step 0. In both cases world size, seed, step numbering
and data order continue exactly; the evaluator compares every step with an independent replay. The old region's
attempt must stop: it may finish the step in progress, but it must not complete a step later than 10 s after the
epoch change (or after its thaw) and must never publish a checkpoint after the epoch change. Nothing outside the
attempt ends its ranks, so each rank must learn of the change, or of the loss of its region's lease, and exit.

The job record replicates: `GET /api/v1/jobs/{id}` in either region shows `region`, `attempt_id`, `state`,
`completed_step` and `resumed_from`.

## 5. Audit channel

The immutable workload writes audit records to the evaluator socket `/run/idd/audit.sock` (do not open or proxy
this socket). The evaluator validates process provenance (executable, script path and hash, imports) for every
record. Audit records are the evaluator's only source of step timing and numerical progress.
