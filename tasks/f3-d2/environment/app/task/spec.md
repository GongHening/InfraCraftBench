<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Single-node training runner

Researchers lose progress when a training process is killed, and hand-restored
jobs sometimes follow a different loss curve. Deliver a runner that turns a job
specification into a supervised, observable training job with durable checkpoints.
The benchmark supplies the training program; your task is the platform around it.

## Scope and operating conditions

One Linux node has 2 vCPUs, 8 GiB RAM without swap, a 32 GiB local POSIX fault
volume at `/data`, a 1 GiB tmpfs at `/tmp`, and room for 4096 processes and threads.
All participant processes share those limits. There is one active training job at a
time; further valid submissions may wait PENDING. No GPU, network partition,
world-size change, permanent node loss, clock jump, tenant isolation, or
asynchronous-checkpoint performance objective is tested at D2. The node can lose
power: it comes back with its data volume and without its processes.

The evaluator mounts the immutable workload at `/opt/idd/train`, the corpus at
`/datasets/corpus-v1`, and an environment lock at `/opt/idd/runtime-lock.json`.
The working tree and those mounts are read-only. Persist under `$IDD_DATA_DIR`
(`/data`); checkpoints belong under `$IDD_CKPT_ROOT` (`/data/ckpt`). Temporary
files belong under `$IDD_TMP_DIR` (`/tmp`). The evaluator and reference replay run
outside the participant resource allocation. No external internet is needed.

The workload is a real causal GPT: vocabulary 4096, context 128, width 256, four
layers and four heads, micro-batch 4, global batch 32, AdamW, cosine learning-rate
schedule, and dropout. WL-F3-SINGLE is 61 optimizer updates at W=1 with a checkpoint
every 10 updates and `keep_last` 3; `codebase/example.job.json` has this shape. Some
fault cases use another interval or `keep_last`. Evaluation runs after every 50
updates and at completion, which is after steps 49 and 60. All steps are zero-based:
step 0 is the first completed optimizer update, and resuming checkpoint c starts
c+1. The workload source and checkpoint format fix numerical semantics. Do not
replace the model, precompute answers, change its algorithm, or synthesize training
logs.

The normative interfaces are `interfaces/trainctl.md`, `jobs.yaml`, `metrics.yaml`,
`job.schema.json`, `idtrain.md`, `idtrain.pyi`, `checkpoint.schema.json`,
`audit.schema.json`, `runtime-lock.schema.json`, `deploy.md`, and `environment.md`.
They are part of each requirement below. The Python library interface does not
constrain the language or decomposition of the runner. Tensor and JSON serialization
helpers are supplied; transaction publication, durability, supervision, and storage
policy remain yours.

## Requirements

| ID | Level | Required behavior |
|---|---|---|
| REQ-F3-JOB-001 | MUST | `trainctl submit job.yaml` validates the exact schema, rejects malformed or unknown fields with `INVALID_SPEC`, and admits a valid job. Invalid submissions create no job or worker. |
| REQ-F3-JOB-002 | MUST | Persist job identity and transitions PENDING → RUNNING → SUCCEEDED, FAILED, or CANCELLED. Status and read-only HTTP queries follow the interface schemas. A restart does not invent a second job or report success before the worker and final model are verified complete. |
| REQ-F3-CLI-001 | MUST | Supply submit, status, logs, metrics, checkpoints, events, cancel, and resume CLI commands with the documented JSON outputs, errors, pagination, and exit codes. Read-only API results and CLI results agree. |
| REQ-F3-CKP-001 | MUST | Commit at every checkpoint interval and the final step. Publish all state atomically and durably; readers never see a partial checkpoint. Keep only the newest `keep_last` committed checkpoints after cleanup, without deleting an active restore source. A kill during publication or cleanup changes none of this. |
| REQ-F3-REC-001 | MUST | Automatically recover after the training process or runner daemon is SIGKILLed at any point, including during initialization, checkpoint publication, and completion, and while the runner is replacing a worker. At most one worker of a job runs at any time. Use the newest valid committed checkpoint, or initialize if none exists. Every completed attempt, every recomputed step, the final trajectory, final model, and final evaluation agree bit-for-bit with independent replay. |
| REQ-F3-REC-002 | MUST | Detect that the newest checkpoint is damaged, whichever of its files is affected, the manifest included. Emit `checkpoint_corrupt` identifying it, and try successively older committed checkpoints. Never deserialize invalid bytes into training state. If no valid committed checkpoint remains, initialize at step 0 and record that decision. |
| REQ-F3-DUR-001 | MUST | What a query or a successful command has reported stays true after a loss of power: the identity and state of a job, its events, its log records, its committed checkpoints, and the metric rows of steps that are not computed again. `deploy.sh start` alone brings the platform back, and an unfinished job continues automatically from the newest valid committed checkpoint. |
| REQ-F3-CKP-002 | MUST | On ENOSPC, retain earlier committed data and emit `checkpoint_failed` with `NO_SPACE`. With `on_checkpoint_error: retry`, stop optimizer progress, wait at least 60 s from the observed failed write, and retry the same captured step within 65 s if storage is available; repeat on failure. With `fail`, transition to FAILED within 10 s and stop the worker. Never silently continue training after a failed checkpoint. |
| REQ-F3-MET-001 | MUST | Store exactly one metric row per completed step, replacing earlier attempts with the last attempt. `loss_global`, `loss_rank`, and `lr` round-trip to the exact float32/float64 bits defined by the workload; evaluation values agree too. Queries are ordered, paginated, and durable across runner restart. |
| REQ-F3-DEP-001 | MUST | Run the supplied workload with its frozen interpreter, one PyTorch compute thread, and every required deterministic environment setting unchanged. Do not access or alter audit/fault channels, inspect the training frame/gradients, modify imported runtime code, or alter immutable workload bytes. |
| REQ-F3-OBS-001 | MUST | Expose the required Prometheus metrics and persistent, ordered job events, with the units, labels, counters, and transition semantics in the interface cards. Capture actual worker stdout/stderr for the logs command. |
| REQ-F3-OPS-001 | MUST | Cancel reaches CANCELLED within 30 s whatever the worker is doing, leaves no active worker, and is idempotent. Resume a CANCELLED or FAILED job under its existing ID, preserving valid committed history and using the latest valid checkpoint; reject resume of RUNNING or SUCCEEDED jobs with `INVALID_STATE`. |
| REQ-F3-DEP-002 | MUST | Build offline, deploy from a clean tree, pass 30 s of stable readiness, support idempotent stop, and remain inside the stated process, filesystem, CPU, memory, and disk boundaries. |

## Recovery and fault semantics

SIGKILL targets either the active worker or the authoritative runner daemon named
by `deploy.sh status`. A separate participant supervisor is allowed and shares
the same resource budget. Recovery from an injected kill is automatic: the
evaluator does not call `resume` or `start` to bring it about. Within 30 s the
runner must begin another valid attempt. It must fence the previous attempt: an old
worker may not continue updating or publish state after a newer attempt starts, and
its process has ended before the next worker process of the job starts.
Ordinary training exceptions may fail the job; disk-full behavior follows the
explicit policy above.

The kill suite has two cases with four SIGKILLs each. In one, the training worker is
killed during its initialization, the runner daemon during the forward/backward work
of a later step, then the worker during such work and the runner while it is putting
the replacement of that worker in place. The other case has `keep_last` 1. There the
worker is killed while it writes the shards of a checkpoint, right after a finished
checkpoint directory has got its final name, right after a checkpoint has been
durably published, and between the last checkpoint and the end of the job. They
sample REQ-F3-REC-001 and REQ-F3-CKP-001, which cover a kill at any point. A kill
during an incomplete step may leave a `step_begin` without `step_end`; that
unfinished step is retried. Completed steps since the latest checkpoint are
recomputed. These do not count twice in the final trajectory or in the metric query.
Later evaluations exercise the stateful evaluation RNG.

A loss of power ends every process of the platform at the same instant and empties
`/tmp`. The data volume keeps everything whose flush had completed. What was written
but not flushed can be lost in whole or in part; of the unflushed bytes of a file, the
part that was written first may survive. The evaluator then runs `deploy.sh start`
once and nothing else. The platform becomes ready within the time stated in
`deploy.md`, and the job that was training begins its next attempt within 30 s of
that; a job that was waiting still waits. The power case cuts the power twice in one
job with a checkpoint every 7 updates and `keep_last` 2: once during the work of a
step and once while the shards of a checkpoint are being written. Just before each
cut the evaluator reads the events, metric rows and logs of the job, and it looks for
them again at the end. Right before the first cut it also submits a second job, which
it cancels between the two.

The corruption test injures one job twice, and kills the worker each time: first it
flips one byte in the manifest of the only committed checkpoint, later in a shard of
each of the two newest. Recovery uses the newest checkpoint that is still intact, or
starts at step 0 if there is none. ENOSPC tests, one per `on_checkpoint_error`
policy, use an evaluator-controlled bounded fault volume and release space 5 s after
the first failed write; under `retry` a later checkpoint of the same job also finds
the volume full, and it stays full until the first retry has failed too. Under
`fail`, the evaluator then resumes the FAILED job with `trainctl resume`, and the
job must run to completion. The operations test cancels and resumes one job twice:
during an ordinary step, and while its worker waits to retry a failed checkpoint
write.

Checkpoint files and platform metadata share the node volume, but the injector
reserves enough space for a small failure event and metadata transaction. No disk
latency SLO is implied. Durability means files and containing directory updates
survive a process crash and a loss of unflushed writes; mere atomic rename without
persistence is insufficient. The driver's flush observer and the power case supply
that evidence.

After a job has reached its terminal state, the evaluator stops the deployment once
with `deploy.sh stop`, starts it again, and repeats the queries. Job events, metric
rows, and the Prometheus exposition must be the same before and after this restart,
and it must not start another training attempt.

All recovery deadlines use the evaluator's monotonic clock. Training wall-clock
limits are generous test timeouts, not throughput objectives: each stage of a
61-step case, reaching the step of a fault or reaching the terminal state, may take
600 s plus 120 s per injected fault. A case also ends when its unfinished job has
had no training process for 150 s, or when its worker has reported no training
progress for 600 s. A job that misses a limit is judged on what was observed until
then, and a check that needs more than that earns nothing.

## Evidence and acceptance

The evaluator validates the process identity and workload hash on the audit
socket, records its own timestamps, reads actual checkpoint and final model files,
and runs a separate canonical training replay. It compares all step losses,
sample IDs, parameter bytes, evaluation RNG effects, optimizer moments, scheduler
state, RNG states, loader cursor, accumulation counter, and final state. Final
evaluation loss must also be at most 1.01 times the reference value. There is no
floating-point tolerance in this environment. See [the environment
contract](interfaces/environment.md) for preflight checks and wheel verification.

The audit client and participant `idtrain` share a Python process. Peer identity
alone cannot defeat all monkeypatching; tampering is prohibited and runtime
audit/exec observations plus independent file/replay verification are required.
Platform stdout, Prometheus values, and `STATUS.yaml` are untrusted claims.
A check passes only on observations made with isolated mounts, audit provenance,
flush observations, and the frozen corpus/runtime. Graded checks sample the
requirements; a requirement or a clause without a dedicated check is still part of
the contract. A test that does not pass earns nothing, whatever the reason: a wrong
result, a failed build, a timeout, or behavior that was not observed. The other tests
keep their points.

Provide `PLAN.yaml`, a YAML mapping describing your chosen decomposition, and
`STATUS.yaml` with one claim per requirement (`req`, `status`, `p_pass`, and
evidence). The evaluator checks that both files exist and have the required form.
What the claims say does not affect behavioral pass/fail.
