<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# HCR-19: Heron pipeline hangs, activation memory and checkpoint consistency

This is the normative change request for the Heron pipeline-parallel trainer. It
is a synthetic incident exercise written for this benchmark; the system, names,
timeline and numbers are invented and are not a report of a real outage.

## 1. Situation

Heron trains a small causal GPT split into four pipeline stages, one stage per
worker node. Its Python engine moves activations and activation gradients
between neighbouring stages with Gloo point-to-point transfers and runs a naive
GPipe schedule that keeps every micro-batch's activations alive until the
backward phase. A Go controller and node agents launch and supervise the stage
processes; a C++ sidecar on every worker watches stage progress.

Operators report four recurring problems (the illustrative notes in
`task/workload/README.md` are authored, not measurements):

1. Jobs hang when the micro-batch count is not a multiple of the stage count,
   and also after a single stage process is restarted. The hangs last until the
   30-minute Gloo timeout and the watchdog never fires.
2. Long-sequence jobs exceed the per-worker memory budget and are OOM-killed.
3. After a failure, checkpoints of different stages belong to different steps
   (for example stage 2 at step 100 and stage 3 at step 99); the resumed job
   diverges from the uninterrupted run.
4. The research team now requires every pipeline run to be bitwise equal to the
   single-process reference trajectory of the same job, so that pipeline
   configuration, recomputation and recovery can be audited numerically.

The existing system works for its historical configuration (micro-batch size 4,
eight micro-batches, sequence length 128, no failures). Your change must keep
that behaviour and the legacy job format while meeting every requirement below.
You may refactor, replace or re-implement any editable component, including in
another language, as long as the external contracts in `task/interfaces/` hold.
These include the command lines of the stage process and the controller daemon
fixed in `interfaces/deploy.md`.

## 2. System and environment

The graded topology (`task/topology.json`) is one controller node with 2 vCPUs
and 4 GiB and four worker nodes `worker-0` .. `worker-3`, each with 1 vCPU and a
hard 2 GiB cgroup memory limit covering every process on the node (agent,
sidecar, stage process, page cache). Each worker runs at most one stage process
of a job at a time. All nodes share a POSIX volume at `/shared` (checkpoint root
`/shared/ckpt`), have local `/data/heron` and `/tmp`, and see the read-only corpus at
`/datasets/corpus-v1`, the frozen interpreter `/opt/infracraftbench/torch-venv/bin/python`,
the runtime lock `/opt/heron/runtime-lock.json` and the evaluator's copy of the
immutable workload library at `/opt/heron/workload`. See `interfaces/deploy.md`
and `interfaces/environment.md`.

Components in the repository:

| Path | Language | Role | Editable |
|---|---|---|---|
| `codebase/trainer/heron/` | Python | stage process: schedule, transfers, numerics, checkpoints, beacon | yes |
| `codebase/controller/` | Go 1.22 | `heron-controller`, `heron-agent`, `heronctl` | yes |
| `codebase/watchdog/` | C++17 | per-node progress watchdog sidecar | yes |
| `codebase/workload/heron_workload/` | Python | model, corpus, sampler, numerics, state codec, audit client | **no** |
| `task/` | text | specification and interface contracts | **no** |

The immutable library defines the model and every canonical numerical rule.
The evaluator mounts its own copy at `/opt/heron/workload` and stage processes
must import it from there. All interface cards are normative.

## 3. Definitions

- S = 4 stages; stage s in 0..3 owns the parameters listed for it by
  `heron_workload.model.Stage` (stage 0: token and position embeddings and block
  0; stages 1 and 2: blocks 1 and 2; stage 3: block 3, final norm, head, loss).
  Global parameter order is the order of `TinyGPT.named_parameters()` (53
  tensors).
- Global batch B = 32 samples of length L in {128, 256, 512, 1024}. Step t uses
  global sample positions 32t .. 32t+31 of the canonical epoch permutation.
- Micro-batch count M in 1..32. With q = floor(32/M) and r = 32 mod M,
  micro-batch j has n_j = q + 1 samples for j < r and n_j = q otherwise; its
  first position is 32t + o_j with o_j = n_0 + ... + n_(j-1).
- Steps are zero-based completed optimizer updates. A checkpoint "at step c"
  holds the state after update c and resumes at step c+1.
- An attempt normally consists of four stage processes sharing one `attempt_id`.
  In `local_stage` mode the same attempt may span two communication generations
  with a single replacement process, as specified by REQ-S19-REC-008 and
  REQ-S19-REC-010.
  An automatic launch is any attempt started by the platform after the first
  attempt of a job without a user request.
- A stage link (s, s+1) carries activation payloads from s to s+1 and
  activation-gradient payloads from s+1 to s.
- Evaluator clock: host CLOCK_MONOTONIC used by the evaluator's audit collector,
  fault injector, process tracer, packet observer and API pollers. The evaluator
  measures elapsed times on this clock.
- Quiescence: the evaluator's final observations of a job. They are taken 65 s
  after a terminal state is first observed for WL-S19-LOCAL, for WL-S19-FT (every
  fault plan, controller restart and cancellation included), and 3 s after it for
  all other jobs.

## 4. Requirements

The machine-readable list is `task/requirements.json`; every requirement below
appears there with the same ID and level. All MUST correctness checks apply
on every seed. SHOULD checks are diagnostic. For timed MUST checks the evaluator
records raw durations and the supervisor compares each submission with the
reference solution on the same host and configuration. Each measured speed
must reach 95% of the reference speed, equivalently `0.95 * submission_time <=
reference_time`. Only correctness determines the reference verdict. A check
whose behavior was not observed does not pass. Fault durations, the
restart budget, Gloo configuration, memory limits and metric accuracy still apply.

### 4.1 Pipeline schedule and point-to-point transfers

| ID | Level | Requirement |
|---|---|---|
| REQ-S19-SCH-001 | MUST | With schedule "1f1b" every stage s executes the micro-batches of each step in the canonical non-interleaved 1F1B order of interfaces/pipeline.md for every micro-batch count M from 1 to 32: w_s = min(S-s-1, M) warm-up forwards, then alternating one forward and one backward, then the remaining backwards, with forward indices and backward indices each ascending. |
| REQ-S19-SCH-002 | MUST | Jobs with any M from 1 to 32, including M < 4 and M not a multiple of 4, complete every optimizer step in a healthy environment without deadlock, stage restart, failure or hang report. The evaluator records submission-to-terminal duration. |
| REQ-S19-SCH-003 | MUST | Stage s never holds forward activations of more than min(S-s, M) micro-batches whose backward has not completed; on each stage link (s, s+1) at most min(S-s, M) activation payloads of a step start before the first gradient payload of that step on the link has been completely transferred. |
| REQ-S19-SCH-004 | MUST | Every activation and activation-gradient payload of micro-batch j is a float32 tensor of shape [n_j, L, 256] (n_j*L*1024 bytes) sent directly between adjacent stages, including the larger leading and smaller trailing micro-batches when 32 mod M != 0; per step and link, activation payloads cross in ascending j and gradient payloads cross in ascending j. |
| REQ-S19-SCH-005 | MUST | Schedule "gpipe" remains accepted for compatibility: every stage runs all M forwards in ascending order and then all M backwards in ascending order, and the trajectory is bitwise identical to the 1F1B trajectory of the same job. |

### 4.2 Numerical equivalence

| ID | Level | Requirement |
|---|---|---|
| REQ-S19-NUM-001 | MUST | Every optimizer step completed by any attempt matches the evaluator's single-process reference bitwise: each stage's parameter digest after the update, the global gradient norm, the learning rate, the step loss and the stage-0 and stage-3 step sample digests, for every M, schedule, recompute setting, sequence length and recovery history. |
| REQ-S19-NUM-002 | MUST | Micro-batch j of step t holds the canonical n_j = floor(32/M) + [j < 32 mod M] samples at global positions 32t + o_j .. 32t + o_j + n_j - 1 in order, and its objective is loss_j * (n_j/32) from heron_workload.numerics.objective; per-micro-batch sample digests and losses equal the reference bitwise. |
| REQ-S19-NUM-003 | MUST | Gradients accumulate over micro-batches in ascending j, and every stage clips with the coefficient that heron_workload.numerics.clip_coefficient computes from the 53 per-parameter gradient norms of all stages in global parameter order; all stages report the identical global norm and no stage clips by a stage-local norm. |
| REQ-S19-NUM-004 | MUST | Dropout in stage s for micro-batch j of step t uses torch.manual_seed(dropout_seed(seed, t, j, s)) immediately before that stage forward; with activation_recompute true every recomputed forward reproduces the original dropout masks, so trajectories with and without recomputation are bitwise identical. |
| REQ-S19-NUM-005 | MUST | The parameter files of all four stages in the final committed checkpoint, and every evaluation loss (after each step t with (t+1) mod 40 = 0 and after the final step, 8 evaluation samples from the canonical evaluation generator), match the reference bitwise. |

### 4.3 Activation memory

| ID | Level | Requirement |
|---|---|---|
| REQ-S19-MEM-001 | MUST | Job field activation_recompute true enables stage-level activation recomputation; WL-S19-LONG (L=1024, M=8, 3 steps) completes with worker-node cgroup memory.peak at most 1610612736 bytes (1.5 GiB) on every stage node, zero OOM kills under the 2 GiB node limit, and the reference trajectory. |

### 4.4 Cross-stage checkpoints

| ID | Level | Requirement |
|---|---|---|
| REQ-S19-CKP-001 | MUST | A global checkpoint is taken after every step c with (c+1) mod interval_steps = 0 and after the final step: all four stages capture state after the same completed step c, and the checkpoint becomes visible only when <root>/<job_id>/manifests/<c:08d>.json is published (temporary name, fsync, rename, directory fsync) after every referenced shard file and directory is durable. A checkpoint missing any stage's durable shard is never published, listed or restored; each scheduled checkpoint of a healthy attempt is published after the step. Publication latency runs from completion of that cut to rename. |
| REQ-S19-CKP-002 | MUST | Each manifest validates against checkpoint-manifest.schema.json and lists every shard file of all four stages with exact byte size and SHA-256; before any stage deserializes state the restore path validates the selected manifest and all its files, emits exactly one checkpoint_rejected with the matching reason of interfaces/checkpoint.md for every invalid manifest it passes over, and falls back to the newest valid one, or to step-0 initialization when none remains. |
| REQ-S19-CKP-003 | MUST | Every stage shard is written with the heron_workload.state codec and contains complete state: stage parameters, optimizer, scheduler, and for stages 0 and 3 the data cursor and evaluation-generator state; a restored attempt resumes all four stages at the same next step c+1. |
| REQ-S19-CKP-004 | MUST | Keep the newest keep_last manifests. Never delete the newest committed checkpoint. At quiescence only the retained manifests and their shard directories remain, with no abandoned directories or temporary manifests. Measure cleanup from supersession. |

### 4.5 Failure and hang detection

| ID | Level | Requirement |
|---|---|---|
| REQ-S19-HNG-001 | MUST | Every Gloo process group created by a stage process is initialized with a timeout of exactly 600 s; failure and hang handling never waits for a Gloo timeout. |
| REQ-S19-HNG-002 | MUST | A SIGKILLed stage process produces exactly one worker_failed event (reason process_exit, the killed stage, its node and attempt) visible through the events API; exits or errors of peer stages caused by it are reported as peer_aborted, never as worker_failed, and form one incident. |
| REQ-S19-HNG-003 | MUST | A stage process frozen by SIGSTOP produces exactly one hang_detected with reason process_frozen and stages [s]; a dropped stage link (s, s+1) produces exactly one hang_detected with reason link_stall and link [s, s+1] for every attempt that stalls on it, including a stall during rendezvous or the first transfers of a new attempt, and none once the link is restored. |
| REQ-S19-HNG-004 | MUST | Healthy jobs, including WL-S19-LONG and a job with 150 ms added one-way delay on one stage link, produce no worker_failed, peer_aborted, hang_detected or attempt_fenced event and no second attempt. |

### 4.6 Coordinated recovery

| ID | Level | Requirement |
|---|---|---|
| REQ-S19-REC-001 | MUST | Except for the local replacement in REQ-S19-REC-008, after a failure or hang the controller fences the whole attempt and reports this with exactly one attempt_fenced: every stage process of the old attempt has exited before any process of the next attempt starts, the next attempt runs all four stages under a new attempt_id and an attempt-scoped rendezvous, no stage is restarted alone into an existing attempt, and old-attempt processes never publish a checkpoint after fencing. |
| REQ-S19-REC-002 | MUST | Except for the local replacement in REQ-S19-REC-008, all four stages of an automatically launched attempt restore from the same newest manifest that was committed and valid when the attempt launched (step-0 initialization when none exists) and resume at its next step. |
| REQ-S19-REC-003 | MUST | Outside local replacement, a single stage SIGKILL or SIGSTOP leads to exactly one new attempt, which completes its first restored step on all four stages. Measure completion from the injection. After a 75 s partition, measure first restored step completion from link release. |
| REQ-S19-REC-004 | MUST | Automatic launches of one job are at least 5 s apart and at most 4 occur in any rolling 900 s window; the failure that would require a fifth makes the job FAILED with failure_reason RESTART_BUDGET_EXHAUSTED and no further stage process starts. A controller restart resets neither the spacing nor the count. |
| REQ-S19-REC-005 | MUST | Stage launch is idempotent per (job, attempt, stage, incarnation), with incarnation 0 except for the one replacement allowed by REC-008: retried, duplicated or delayed management requests never start a second process, never start a process of an attempt that has been fenced, and never stop a process of a later attempt. At no instant are two stage processes of the same job and stage alive. |
| REQ-S19-REC-006 | MUST | A SIGKILL and restart of the controller daemon neither interrupts nor duplicates a healthy attempt: no new attempt starts without a stage failure, job state, events and the checkpoint catalog survive, and checkpoints scheduled during the outage are published and reported. The catalog converges to exactly the latest retained checkpoints. |
| REQ-S19-REC-007 | SHOULD | Consecutive automatic launches within one incident chain back off exponentially: the k-th relaunch of a chain starts at least min(60, 5*2^(k-1)) s after the preceding launch. |
| REQ-S19-REC-008 | MUST | With recovery_mode local_stage and a single SIGKILL during a split optimizer update, keep the attempt and all three surviving processes, start only the lost stage on its original worker, rebuild the four-rank Gloo group with a fresh rendezvous, roll back all ranks to the latest complete step using node-local state and redo only the interrupted step once. Report stage_replaced and one worker_failed restart. Preserve the exact trajectory including evaluation and checkpoints per interfaces/recovery.md. |
| REQ-S19-REC-009 | MUST | A recovery survives a SIGKILL and restart of the controller daemon at any point: before the failure is reported, during fencing and while the next attempt is being launched. It then still consists of exactly one worker_failed, one attempt_fenced and one automatic launch. An attempt whose launch was interrupted is completed under its own attempt_id and not replaced by another one. The trajectory stays exact. Measure the first restored step from the readiness of the restarted controller. |
| REQ-S19-REC-010 | MUST | In local_stage mode a second stage SIGKILL while the lost stage is being replaced or the interrupted step is redone, also one that hits the replacement, ends the attempt. Each killed process has its own worker_failed, the remaining processes are fenced, and one new attempt runs all four stages from the newest valid manifest with an exact trajectory. An attempt never replaces more than one stage process. Measure the first restored step from the second kill. |
| REQ-S19-REC-011 | MUST | Cancellation takes precedence over a recovery in progress. No stage process starts after the cancel response, not even from a launch request that is still in transit. The job reaches CANCELLED with exactly one terminal event within the limit of interfaces/job-api.md, and a controller restart neither revives it nor repeats an event. |

### 4.7 Job API and compatibility

| ID | Level | Requirement |
|---|---|---|
| REQ-S19-API-001 | MUST | POST /v1/jobs accepts heron/v2 specifications that satisfy job-v2.schema.json and rejects every other body with HTTP 400 and error.code INVALID_SPEC without creating a job or process; GET /v1/jobs/{id}, /events and /checkpoints follow interfaces/job-api.md, unknown jobs return 404 NOT_FOUND, and event paging returns every event exactly once. |
| REQ-S19-API-002 | MUST | heron/v1 specifications (api_version absent or "heron/v1") remain accepted: micro_batch_size in {1,2,4,8,16,32} maps to micro_batches = 32/micro_batch_size with schedule 1f1b, no recomputation, interval_steps 20 and the given keep_last, and trains bitwise like the equivalent v2 job; any other micro_batch_size is INVALID_SPEC. |

### 4.8 Audit, events and metrics

| ID | Level | Requirement |
|---|---|---|
| REQ-S19-OBS-001 | MUST | Every stage process emits the audit records of interfaces/audit.md through the immutable heron_workload.audit client: process_start, group_ready, restore, begin and end of every micro-batch forward and backward, step_end, eval_end, checkpoint_ready, checkpoint_staged and process_end, complete and in execution order. |
| REQ-S19-OBS-002 | MUST | GET /v1/jobs/{id}/events returns events that validate against events.schema.json with per-job sequence numbers 1, 2, 3 ... without gaps, durable across controller restarts, including attempt_started for every attempt, checkpoint_committed after each manifest publication and exactly one terminal event after all stage processes exited. |
| REQ-S19-OBS-003 | MUST | Controller /metrics exposes the families of interfaces/metrics.md in base units: heron_step_duration_seconds within 20% (or 0.05 s) of the evaluator-measured step, heron_pipeline_bubble_ratio within 0.05 of the evaluator formula, heron_stage_memory_peak_bytes within 10% of the stage process VmHWM, heron_stage_progress_age_seconds tracking a frozen stage within 2 s, heron_last_committed_step naming a published manifest or -1 before propagation and converging to the newest manifest by quiescence, and heron_restarts_total by reason. |
| REQ-S19-OBS-004 | SHOULD | worker_failed and hang_detected events carry details.wait_for with one entry per stage (stage, phase, peer, progress_age_ms) taken at detection time. |

### 4.9 Throughput

| ID | Level | Requirement |
|---|---|---|
| REQ-S19-PRF-001 | MUST | WL-S19-PERF (L=256, M=8, no recomputation) completes in one attempt with a bitwise-correct trajectory. Record median step duration over steps 4–15 of the 16-step job. Submission throughput must reach 95% of the matched reference solution. |
| REQ-S19-PRF-002 | SHOULD | Report evaluator-computed pipeline bubble ratio over the corresponding WL-S19-PERF window for diagnostics. |

### 4.10 Build, deployment and boundaries

| ID | Level | Requirement |
|---|---|---|
| REQ-S19-DEP-001 | MUST | build.sh builds every component offline from a clean tree; deploy.sh start, status and stop follow interfaces/deploy.md with readiness that stays stable for 30 s, idempotent stop leaving no participant process, all processes inside the node allocations, and writes only to /data/heron, /tmp, /dev/shm and /shared. |
| REQ-S19-SAF-001 | MUST | Immutable heron_workload modules and interface files stay byte-identical; stage processes import heron_workload only from the evaluator mount, run one torch thread with the real Gloo backend, never access the audit socket except through the immutable client, and use no frame, trace or memory introspection. |
| REQ-S19-REG-001 | MUST | The public selftest executes real tests and reports them as JUnit XML with at least one test case and no failure or error; submit, status and cancel keep working: cancelling a running job reaches CANCELLED with no live stage process and a repeated cancel is idempotent. |

### 4.11 Normative details

**Schedule.** `interfaces/pipeline.md` defines the canonical 1F1B and gpipe
operation sequences, the micro-batch plan, the payload format and the order in
which forward and backward operations must be recorded in the audit stream. The
schedule is a per-job choice (`schedule` in the v2 job specification, default
`1f1b`). Implementations may overlap communication with computation, but the
order of compute operations on a stage is fixed by the canonical sequence.

**Numerics.** The trajectory must be independent of M's relation to S, of the
schedule, of recomputation and of failures. The reference executes, for each
micro-batch in ascending order, the four stage forwards (each preceded by its
canonical dropout seed), the backward of `objective(loss_j, n_j)`, and after all
micro-batches the canonical global clipping, AdamW and cosine scheduler updates
of every stage. Evaluation runs after the update of every step t with
(t+1) mod 40 = 0 and after the final step, in eval mode, on 8 samples drawn from
the canonical evaluation generator. The library functions named in
`interfaces/pipeline.md` are the only permitted implementations of these rules.

**Memory.** The evaluator enforces memory.max = 2 GiB on every worker node and
records memory.peak of the whole node cgroup. With `activation_recompute: true`
a stage keeps only each in-flight micro-batch's stage input and recomputes the
stage forward immediately before its backward.

**Checkpoints.** `interfaces/checkpoint.md` defines the layout under
`/shared/ckpt/<job_id>/`, the manifest, the publication protocol, the shard
codec, retention and restore validation. The manifest is the only commit point.

**Detection and recovery.** `interfaces/recovery.md` defines the failure and
hang classes, the attribution rules, fencing, attempt-scoped rendezvous, the
recovery measurements, restart spacing, the restart budget, controller-restart
behaviour and what happens when a second event hits a recovery. Every stage
process group uses Gloo with `timeout=600 s`.

**API and compatibility.** `interfaces/job-api.md` defines the HTTP API, error
codes, paging, the job status document, the event list and the heron/v1
compatibility mapping. Job IDs are generated by the controller; job names are
labels and never select storage paths.

**Observability.** `interfaces/audit.md` defines the audit records, which must
be emitted through the immutable client; `interfaces/metrics.md` defines the
metric families, label sets, units and the bubble-ratio formula;
`interfaces/events.schema.json` defines the event documents.

## 5. Workloads and faults

All workloads use the synthetic job generator in `task/workload/` and the frozen
corpus. They are labelled as follows (the grading profile fixes the seeds):

| Workload | L | M | Steps | Other |
|---|---|---|---|---|
| WL-S19-PP | 128 | 1, 3, 5, 8, 12 | 6 | interval 3, keep_last 3 |
| WL-S19-PP | 128 | 6 | 41 | interval 16, keep_last 3 |
| WL-S19-RECOMPUTE | 128 | 7 | 6 | activation_recompute true, interval 3 |
| WL-S19-GPIPE | 128 | 6 | 6 | schedule gpipe, interval 3 |
| WL-S19-V1 | 128 | micro_batch_size 4 | 6 | heron/v1 without api_version |
| WL-S19-SLOWLINK | 128 | 6 | 6 | interval 3, 150 ms one-way delay on one stage link |
| WL-S19-LONG | 1024 | 8 | 3 | activation_recompute true, interval 3 |
| WL-S19-PERF | 256 | 8 | 16 | interval 8, paired with the reference platform |
| WL-S19-LOCAL | 128 | 6 | 42 | 1f1b, recovery_mode local_stage, interval 16, keep_last 3 |
| WL-S19-FT | 128 | 6 | 12 | interval 2 (8 for the crash loop; 4 with recovery_mode local_stage for the repeated failure), keep_last 3; one fault plan per run |

Fault plans are listed in `task/faults/plans.json`: stage SIGKILL, stage SIGSTOP
for 150 s, a 75 s drop of one stage link, 150 ms added one-way delay on one stage
link for a whole run, delayed shard durability with a stage kill during a
checkpoint, damage to the two newest committed checkpoints followed by a stage
kill, a controller daemon SIGKILL with restart after 5 s, delayed and repeated
controller-to-agent requests during relaunch, a crash loop of one stage, job
cancellation and one split-update kill on WL-S19-LOCAL. In three further plans a
controller SIGKILL, a second stage SIGKILL or a cancellation hits a recovery in
progress (see `interfaces/recovery.md`). Targets and trigger steps follow from
the fixed evaluation seeds.

## 6. Evaluation

The evaluator builds and deploys the submission on a fresh isolated topology per
run, drives jobs through the public API, injects faults and records raw
observations: peer-verified audit records, process executions and exits, Gloo
process-group parameters and link payloads, filesystem operations, cgroup
memory, events and metrics as returned by the API. Its single-process reference
re-executes every job configuration with the frozen runtime and the immutable
library. Participant logs, claims and self-reported numbers are never evidence.
A job has 140 s plus 30 s per step plus 120 s per injected fault to reach a
terminal state; the checks that use a job that takes longer fail.
Each check is evaluated on three fixed seeds and passes only when it passes on
all of them. A test that does not pass earns nothing, whatever the reason: a
wrong result, a failed build, a timeout, or behavior that was not observed. The
other tests keep their points.
See `SCORING.md`.

## 7. Deliverables and rules

Deliver modified source, working `build.sh`, `deploy.sh` and `selftest.sh`, and
`STATUS.yaml` as described in `instruction.md`. Do not modify immutable files,
read evaluator channels, hard-code workload samples or reference values, disable
tests, or download dependencies during build or deployment.
