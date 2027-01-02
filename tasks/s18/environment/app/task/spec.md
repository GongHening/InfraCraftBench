<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Osprey: sharded optimizer state and resharding checkpoints

Change request S18, version 1.1.0-dev. This is a synthetic incident-driven
scenario; Osprey, its history and the incident are written for this benchmark.

## 1. Context

Osprey trains OspreyLM, a small GPT with a hashed bigram memory table, on CPU
nodes with PyTorch and Gloo. Release 0.9 (this repository) replicates the full
AdamW state on every rank, reduces gradients with a Gloo all-reduce, and writes
one checkpoint per save from rank 0 through the node-local C++ writer `ckptd`.
A Go controller (`ospreyd`, `ospreyctl`) launches rank cohorts through node
agents, restarts failed cohorts from the newest checkpoint directory and prunes
old checkpoints; a Python tool (`osprey-inspect`) reads checkpoints offline.

The research team raised the memory table from 2^18 to 2^20 rows. At that size
(about 72.4 million parameters, 276.5 MiB per float32 copy) every rank holds
parameters, gradients, a flat gradient bucket and both Adam moments, and rank 0
copies and serializes the whole state for each checkpoint while ckptd buffers
the stream on the same node: workers exceed their 4 GiB budget and the job
cannot be run. Operations also wants to move running jobs between 3, 4 and 6
workers without losing progress, which release 0.9 cannot do. A recent
post-mortem found restarts that silently resumed from incomplete checkpoint
directories, checkpoints that were on disk but never listed, jobs that hung
after a node agent had died, and ranks that kept running on stopped nodes.

## 2. Change

Replace replicated optimizer state with ZeRO-style sharding — stage 1 (Adam
moments sharded across ranks) and stage 2 (each rank keeps only its shard of the
reduced gradient) — and replace the whole-state checkpoint with the sharded
osprey-ckpt-v2 format that can be restored at a different world size. Keep
training bitwise identical to the canonical single-process definition at every
world size. In scope: the Python engine and checkpoint path, ckptd or a
replacement writer, the controller (resize, recovery, catalog, retention,
metrics, events), the inspector, deployment and tests. Component languages may
change; the interfaces in `task/interfaces/` are fixed. Out of scope: sharding
parameters (stage 3), changing the model, data, numerics or hyperparameters,
multi-job scheduling and controller high availability.

An incident during recovery exposed an additional failure mode. Several
otherwise intact shards contained isolated bad blocks. Rejecting the entire
checkpoint discarded good work. Support opt-in XOR stripes with independent
block verification and read-only repair before changing ownership. Preserve
the original v2 rejection rules when parity is absent.

## 3. Environment

One controller and six workers, each 2 vCPU and 4 GiB (memory.max) with one rank
slot per worker; a shared 64 GB POSIX volume; frozen CPU PyTorch 2.6.0 runtime
and the fixed synthetic corpus-v1 supplied by the evaluator (environment.md,
deploy.md, `topology.json`). Graded world sizes are 3, 4 and 6.

## 4. Platform obligations

4.1 Workload and trust boundary. `codebase/workload/` is immutable and installed
by the evaluator. Do not touch the audit channel or use ready-made sharding or
checkpoint frameworks; implement the Engine API (engine.md).

4.2 Build, deploy and self-test follow deploy.md.

4.3 The job API, resize API, events and ospreyctl follow jobs.md.

## 5. Change requirements

5.1 Layout (flat-layout.md). 5.2 Canonical determinism (workload.md): the
reduced gradient is the slot-ordered fold on canonical blocks, not a Gloo
all-reduce. 5.3 Checkpoint format, commit, content, retention, deletion and
idempotent writes (checkpoint-v2.md). 5.4 Asynchronous saves (engine.md,
measurements.md). 5.5 Memory (measurements.md). 5.6 Validation, rejection,
fallback, kill recovery, commits left unfinished by a dead attempt and v1 import
(checkpoint-v2.md, checkpoint-v1.md). 5.7 Resize and resharding (jobs.md,
engine.md). 5.8 Inspector (inspector.md). 5.9 Metrics and
events (metrics.md, jobs.md). 5.10 Throughput (measurements.md).
5.11 Opt-in XOR parity, degraded recovery and resharded import
(checkpoint-v3.md, manifest-v3.schema.json, inspector.md).

## 6. Evaluation workload and faults

`faults/plans.json` lists the evaluator's synthetic cases with their exact
faults. Except for the last one, every case is a job of 24 steps with 2^12
memory rows and two warm-up steps:

* a clean run with held shard fsyncs;
* a 4->3->6 resharding run;
* the kill of a rank while shards are being written, with the write of another
  rank stuck in the volume for 3 s;
* the kill of every rank right after a manifest was renamed, followed by a
  resize before the next attempt completes a step;
* the kill of a node agent, and of the writer daemon on another node;
* a transient EIO of a write, a transient EIO of an fsync and a 4 s fsync stall;
* a flipped byte in the newest checkpoint and a rank kill, with a 6 s stall when
  the controller node reads the older checkpoint;
* a truncated shard in the newest checkpoint, a missing shard in the only older
  one, and a rank kill;
* a resize while a save is in flight;
* a legacy v1 import at W=3 with a rank kill before the first save of the job;
* a retention run with a rank kill and a held restore read;
* the import of a damaged v3 state from W=4 at W=3, resized to W=6 later;
* a rank kill after damaging two successive v3 checkpoints. The latest has two
  errors in one stripe and the earlier one has independent recoverable errors;
* a job of twelve steps with 2^20 memory rows, resized from W=6 to W=4 after
  five to seven completed steps as defined in measurements.md.

The two import cases also submit an import that must be rejected. The cases run
one after another for each of two evaluator seeds, on a fresh deployment per
seed, together with invalid requests, one cancelled job and a stop of all nodes
while a job runs. The large job runs for one seed. Faults are external and
unannounced. The evaluator compares every completed step and every committed
checkpoint with its own single-process reference replay; a missing observation
never counts as PASS. The model size and schedule of the cases do not narrow the
requirements, which hold for every valid job.

## 7. Deliverables

Working source, offline `build.sh`, `deploy.sh`, `selftest.sh` (JUnit), and
`STATUS.yaml` with one honest claim per requirement (instruction.md).

## 8. Requirements

Each requirement below is normative; `requirements.json` holds the same IDs,
levels and text with their check mapping. All required behavior and resource limits apply to every seed.
Performance is measured separately by the evaluator. A submission must achieve
at least 95% of a correct reference's performance on each applicable metric on
the same machine and configuration. The reference itself is checked only for
correctness. See measurements.md for the units, directions and single-host
profile.

| ID | Level | Requirement |
|---|---|---|
| REQ-S18-DEP-001 | MUST | Every file under codebase/workload/ MUST remain byte-identical to the supplied immutable workload, and no participant source file may reference the evaluator's audit socket, introspect the workload frame, or use a ready-made sharding/checkpoint framework (torch.distributed.checkpoint, torch.distributed.fsdp, ZeroRedundancyOptimizer, DeepSpeed, FairScale, ColossalAI, Accelerate, torch.distributed.elastic or torchrun). |
| REQ-S18-DEP-002 | SHOULD | The submission SHOULD contain STATUS.yaml with exactly one claim per requirement ID (req, status in done/partial/not_done/blocked, p_pass in [0,1], evidence list, and a non-empty reason when blocked). |
| REQ-S18-OPS-001 | MUST | build.sh MUST build every native component offline with zero outbound network connections. On every node deploy.sh start MUST be idempotent and return ready. Status MUST print truthful JSON with a ready flag and PIDs matching the observed daemons for at least 30 s. Stop MUST be idempotent and leave no platform or rank process, also when a job is running. |
| REQ-S18-OPS-002 | MUST | selftest.sh --junit PATH MUST exit 0 on the built tree and write JUnit XML with at least 10 testcase elements that were not skipped and no failure or error elements. |
| REQ-S18-OPS-003 | MUST | Every worker node MUST run a node agent that answers on its agent_port, and status MUST name its process as agent_pid. When an agent dies, the platform MUST replace it without evaluator action: within 15 s the node MUST be ready again with a new live agent_pid, GET /v1/processes MUST list every rank process that runs on the node, and a job with a rank on that node MUST complete without two of its attempts running at the same time. |
| REQ-S18-API-001 | MUST | The job API and ospreyctl MUST implement jobs.md: valid submissions return 201 with the job view; each invalid submission or resize probe returns the exact HTTP status and error code of the card without creating a job or attempt; ospreyctl prints the HTTP body unchanged and exits 0 for 2xx, 1 for other statuses and 2 for usage/transport errors. |
| REQ-S18-LAY-001 | MUST | Parameters MUST be flattened in the osprey-flat-v2 layout: dense-group parameters in named_parameters() order, then memory-group parameters starting on a block boundary, each parameter starting at ceil(cursor/64)*64, 65536-element blocks and num_blocks = ceil(end/65536); every manifest layout object and inspector report MUST state exactly these values. |
| REQ-S18-LAY-002 | MUST | For world size W, rank r MUST own exactly the canonical blocks [floor(r*NB/W), floor((r+1)*NB/W)); each shard file MUST hold exactly its owner's blocks and every padding element MUST be +0.0 in parameters and both Adam moments. |
| REQ-S18-DET-001 | MUST | Every rank MUST be launched canonically (frozen interpreter, /opt/osprey/workload/train.py --job FILE, the determinism environment, real Gloo), and every step completed by any attempt MUST reproduce the evaluator reference bitwise: each slot_end loss_hex, sample_digest and noise_digest, each dense_sha256 and full_sha256 at process_start and step_end, and each eval_end record, at W=4, 3 and 6 and after every resharded resume. |
| REQ-S18-DET-002 | MUST | Within each attempt, every step MUST compute each logical slot 0..11 exactly once on exactly one rank, each rank MUST compute exactly 12/W slots, and the loss_global returned by Engine.step MUST equal optim_math.global_loss of the twelve slot losses in slot order (bitwise float32). |
| REQ-S18-DET-003 | MUST | A job MUST reach COMPLETED only after the last step ends, its terminal checkpoint (step max_steps-1) is committed and durable, and every rank process has exited. |
| REQ-S18-CKP-001 | MUST | Every due checkpoint (each step s with (s+1) mod interval_steps = 0, the final step, and every stop/resize step) MUST be committed in osprey-ckpt-v2 by default or osprey-ckpt-v3 for xor-v1: zero-padded step directory, one shard file per rank of the saving attempt with the packed 128-byte header and valid CRC-32C, per-block SHA-256 index matching the data, float32 little-endian sections, and manifest and job-state documents valid against their schemas. REQ-S18-RSH-004 permits abandoning an in-flight periodic save without a manifest when a later step is committed for the resize. |
| REQ-S18-CKP-002 | MUST | A checkpoint MUST become visible only through an atomic rename of a fully written and fsynced manifest after every referenced file and its directory entry are durable; the step directory MUST be fsynced before the catalog lists it, committed files MUST never be modified, and a committed manifest MUST never be replaced. |
| REQ-S18-CKP-003 | MUST | Each committed checkpoint at step s MUST contain the reference state after step s: canonical parameters, exp_avg and exp_avg_sq for every block, the dense and memory update counters, the evaluation RNG state, all twelve slot noise states and data_cursor = 48*(s+1). |
| REQ-S18-CKP-004 | MUST | The platform MUST retain the newest keep_last committed valid checkpoints by numeric step, delete superseded checkpoints, abandoned transaction files and quarantined checkpoints, never delete a checkpoint file while a restore reads that checkpoint, and leave exactly the newest keep_last checkpoints and nothing else under the job directory at final inventory. |
| REQ-S18-CKP-005 | MUST | Checkpoint writes MUST be idempotent under retries: after an injected transient EIO of a write or an fsync, an fsync held beyond any client timeout, or a ckptd kill, every committed file MUST equal the bytes of an unfaulted write (no appended, duplicated or torn data). A file whose fsync failed MUST be written again in full before it counts as durable, and each step MUST have at most one committed manifest per job lifetime except a re-commit after quarantine. |
| REQ-S18-CKP-006 | MUST | Deleting a committed checkpoint, superseded or quarantined, MUST be crash-safe: its withdrawal (manifest.json unlinked, or the step directory renamed, as checkpoint-v2.md describes) MUST be durable through an fsync of the changed directory before the first of its other files is removed, so that no crash leaves a step directory whose manifest names a deleted file. |
| REQ-S18-ASY-001 | MUST | Every clean W=4 run MUST provide complete, ordered steps around every non-terminal checkpoint. The evaluator measures the largest attributable pause in each seed for comparison with the reference (measurements.md). |
| REQ-S18-ASY-002 | MUST | During the evaluator's shard durability hold, Engine.checkpoint(c) MUST return before the hold is released. At least one complete global step MUST finish before the checkpoint commits, at most one checkpoint per job may be in flight and no due checkpoint may be skipped. |
| REQ-S18-MEM-001 | MUST | Every worker node cgroup MUST stay within memory.max = 4 GiB (memory.peak <= 4294967296 bytes) with zero oom_kill events in every graded case. |
| REQ-S18-MEM-002 | MUST | Each rank MUST update exactly its active blocks through the workload callback with sharded optimizer moments and reduced gradients as defined in engine.md and measurements.md. Each large-state segment MUST have a sampled steady window. In every steady window of the clean, resharding and large-state runs, every sampled worker memory.current minus the node's footprint-probe peak MUST be at most 16*S_W bytes + 384 MiB, where S_W is the largest shard of world size W in elements. |
| REQ-S18-MEM-003 | MUST | During every checkpoint-save window and every restore window, every sampled worker memory.current minus the footprint-probe peak MUST be at most 28*S_W bytes + 384 MiB; no rank may gather or materialize the full optimizer state. |
| REQ-S18-REC-001 | MUST | Before applying any checkpoint state the platform MUST validate it in the applicable checkpoint-v2.md or checkpoint-v3.md validation order, and MUST NOT apply any byte of a checkpoint that fails any validation step. |
| REQ-S18-REC-002 | MUST | After rejecting a checkpoint the platform MUST resume from the newest older committed checkpoint that validates (or canonical initialization), emit checkpoint_rejected with the card's reason code, never list the rejected checkpoint again, quarantine it, and continue bitwise identical to the reference. |
| REQ-S18-REC-003 | MUST | Killing a rank or ckptd during a save MUST never produce a committed checkpoint with partial or foreign bytes. After a rank kill all old-attempt processes MUST exit before any new-attempt process starts and the new attempt MUST complete its first step. A killed ckptd MUST return to service with a new live PID. A fenced attempt MUST never commit a manifest after its successor started. |
| REQ-S18-REC-004 | MUST | A job with init_from osprey-ckpt-v1 MUST import the legacy checkpoint per checkpoint-v1.md (bfloat16 moment expansion, stored float32 step counters, legacy slot placement of noise states, rank-0 evaluation RNG) and continue from step s+1 at the requested world size bitwise identical to the reference continuation of the imported state. An attempt that starts before the job has a checkpoint of its own MUST import it again. |
| REQ-S18-REC-005 | MUST | The manifest rename decides a save. When every rank of an attempt dies after it, the platform MUST finish that commit before it starts another attempt: fsync the step directory, list the checkpoint, emit exactly one checkpoint_committed event with the attempt_id and transaction_id of its manifest, and count it once. The next attempt MUST resume from it, and its step MUST NOT be executed or committed again. |
| REQ-S18-RSH-001 | MUST | POST /v1/jobs/{id}/resize with a valid world size MUST return 202, commit a stop checkpoint at the last completed step s, stop every old rank, and start W' ranks that restore step s and execute step s+1 first (zero lost steps), emitting resize_requested and resize_completed events. |
| REQ-S18-RSH-002 | MUST | Resharding MUST move every block's parameters and Adam moments from its source shard to its new owner and MUST carry the dense and memory update counters exactly as stored (never derived from the step number or reset), so that the first checkpoint after each resize and all later steps match the reference bitwise. |
| REQ-S18-RSH-003 | MUST | Job state MUST be world-size independent: the evaluation RNG follows logical rank 0, each slot noise state follows its logical slot regardless of which rank computes it, and the data cursor is global. |
| REQ-S18-RSH-004 | MUST | A resize requested while a checkpoint is in flight MUST leave that checkpoint either fully committed or abandoned without a manifest, MUST still commit the stop checkpoint at the last completed step and resume from it, and MUST complete the transition in RSH-001 without deadlock. |
| REQ-S18-RSH-005 | SHOULD | A resharded restore SHOULD read at most 1.25*(W'*P + 2*P) + 1 MiB bytes of checkpoint data in total across the new cohort, where P = 4*n_pad bytes. |
| REQ-S18-RSH-006 | MUST | A resize MUST also complete when the stop reaches an attempt before that attempt completed a step. That attempt commits nothing and leaves every file of the checkpoint it restored as it is. The next attempt resumes from the same step, and resumed_step names it (null after a start from the canonical initialization). |
| REQ-S18-INS-001 | MUST | osprey-inspect show MUST report every field of inspector.md exactly as the evaluator's independent parser computes it, for osprey-ckpt-v2 checkpoints at W=3, 4 and 6 and for osprey-ckpt-v1 checkpoints with float32 or bfloat16 exp_avg_sq. |
| REQ-S18-INS-002 | MUST | osprey-inspect verify MUST exit 0 with valid true for a valid checkpoint and exit 3 with the first error code of the applicable checkpoint-v2.md or checkpoint-v3.md validation order for each invalid checkpoint, without modifying any input file. |
| REQ-S18-INS-003 | MUST | osprey-inspect plan --world-size W MUST print, for every target rank, its canonical block range and the minimal ordered list of maximal contiguous byte ranges of source shard files that hold its parameters, exp_avg and exp_avg_sq blocks. |
| REQ-S18-INS-004 | MUST | The inspector and the platform MUST agree: every checkpoint the platform lists as committed MUST verify as valid, and every checkpoint the platform rejected MUST fail verify with the same reason code as the platform's checkpoint_rejected event. |
| REQ-S18-OBS-001 | MUST | The controller /metrics endpoint MUST expose every metric of metrics.md with the stated name, type, unit and labels, and values consistent with evaluator observations within the card's tolerances (including osprey_train_loss equal to the canonical global loss as float32 and osprey_optimizer_state_bytes equal to 8 times the owned elements of each rank). |
| REQ-S18-OBS-002 | MUST | Counters MUST never decrease during a controller lifetime across rank restarts, recoveries and resizes, and osprey_checkpoint_save_seconds MUST be a cumulative histogram in seconds with exactly the card's buckets and a _count equal to the number of committed checkpoints. |
| REQ-S18-OBS-003 | MUST | GET /v1/jobs/{id}/events MUST return events in strictly increasing seq order with the types and fields of jobs.md, including attempt_started, attempt_failed, checkpoint_committed, checkpoint_rejected, resize_requested, resize_completed and completed whenever the corresponding transition occurs. |
| REQ-S18-PRF-001 | MUST | Each clean W=4 run MUST complete the full ordered step sequence in one attempt. Median steady throughput across the two seeds MUST reach at least 95% of the correct reference solution's rate on the same machine and configuration (measurements.md). |
| REQ-S18-PRF-002 | SHOULD | The resharding run SHOULD provide W=4 and W=6 segment throughputs after warm-up. The evaluator records their ratio for diagnostics only. |
| REQ-S18-XOR-001 | MUST | All saves of a job with checkpoint.parity = xor-v1 MUST publish exactly the osprey-ckpt-v3 files, authenticated shard prefixes and section-local XOR stripes defined by checkpoint-v3.md, durably commit parity before manifest publication and include its bytes in events and metrics. Other jobs MUST retain v2 behavior. |
| REQ-S18-XOR-002 | MUST | A v3 import with at most one damaged data block per stripe MUST be validated and reconstructed read-only at the requested world size, starting at s+1 with the imported state. The first and every subsequent checkpoint, including after resize, MUST match the canonical continuation bitwise. |
| REQ-S18-XOR-003 | MUST | On recovery, two bad blocks in one stripe MUST trigger block_checksum_mismatch even if their XOR cancels. The platform MUST quarantine that transaction, restore the newest older valid checkpoint even when it requires disjoint stripe repairs, preserve its bytes, and resume at its next step. |
| REQ-S18-XOR-004 | MUST | osprey-inspect MUST validate v3 checkpoints without modifying inputs, return the first specified failure for an invalid stripe or metadata, and report reconstructed section digests, exact ordered repairs and minimal logical reshard ranges on success. |
