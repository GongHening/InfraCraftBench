<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# X3: online RL post-training platform, p000

## 1. Outcome and scope

Build `rlpost`, a multi-tenant platform that post-trains the benchmark's tiny GPT with
reinforcement learning while it runs: a fleet of rollout workers samples completions
from the current policy with the supplied deterministic sampler, the evaluator's reward
service scores them with the supplied rule-based reward, an experience buffer holds the
scored groups, a trainer applies the supplied policy-gradient update, versioned weights
are published through the evaluator's object store, and a controller keeps every batch
within an off-policy staleness bound. Tenants drive it through an HTTP API, SDKs in
three languages and a CLI; it is deployed on kind and observable through metrics,
traces and a durable event stream.

The numerics are fixed and immutable (`codebase/workload/`, workload.md); everything
around them is unimplemented in this repository and is the task. A run is correct when
the evaluator can reconstruct, from its own observations, one exactly-once lineage of
updates whose every group, reward, weight version and optimizer state is bitwise equal
to an independent replay, whatever was killed, partitioned or delayed along the way.

`requirements.json` is the normative list with check mappings; the interface cards in
`interfaces/` are normative parts of the requirements. Where this document and a card
appear to differ, the more specific card wins. Graded checks sample the requirements; a
requirement without a dedicated check is still part of the contract.

## 2. Environment

kind with one control-plane node (no participant Pods) and six workers (topology.json,
deploy.md): `x3-control` (4 vCPU, 8 GiB) for API, controller and buffer components;
`x3-trainer` (2 vCPU, 8 GiB, at most two trainer processes); `x3-rollout-0..3` (2 vCPU,
4 GiB, one rollout slot each). The object store, reward service, OTLP collector, audit
collector and fault controller belong to the evaluator and run outside participant
allocations. Runtime image, prompt set and runtime lock are evaluator assets
(environment.md). Three tenants (`orchid`, `basalt`, `cobalt`) with tokens, buckets,
credentials and quotas come from the inventory.

## 3. Definitions

* **Version.** Policy version `initial_version + u` is the policy after `u` committed
  updates; version numbers are int64. Update `u` consumes version `initial_version + u`
  and produces `initial_version + u + 1`.
* **Position and group.** The prompt stream assigns position `p` (int64) the prompt
  `PromptStream(seed, prompt_count).prompt_at(p)`. A group is the 8 samples of one
  position generated under one version; its record is canonical bytes.
* **Lineage.** The sequence of updates that produced the job's final state, reconstructed
  by the evaluator from audit records and restore digests; executions of failed attempts
  that were rolled back are not part of it.
* **Staleness.** For update `u`, `c = initial_version + u`; a group of version `v` is
  admissible when `c - s <= v <= c`. Use the bound effective for this logical update
  on every attempt. Only adaptive jobs can change the initial bound (section 5.3).
* **Published / committed.** A version is published when the LATEST pointer first
  references it; an update is committed when `commit_update` returns; a checkpoint is
  committed when its `checkpoint.json` is written.
* **Acknowledged group.** A group whose `submit_group` returned.
* **Stopped job.** A job in state CANCELLED or FAILED. Only a resume lets it work again.

## 4. Deployment

### 4.1 Build and lifecycle

| ID | Level | Requirement |
|---|---|---|
| REQ-X3-DEP-001 | MUST | `build.sh all --out DIR` MUST complete offline (no network access and no package download) from a clean copy of the submission inside the evaluator builder image, exit 0, and produce every artifact the deployment mounts from `--app-dir`; a nonzero exit or a missing artifact is a build failure. |
| REQ-X3-DEP-002 | MUST | `deploy.sh up --inventory FILE --kubeconfig FILE --app-dir DIR` on a fresh kind cluster MUST create resources only in namespace `rlpost-sut`, schedule every participant Pod by the `rlpost.infracraftbench.dev/role` node label (none on the control-plane node), set CPU and memory requests equal to limits for every container with per-node sums within the allocatable budgets of task/topology.json, exit 0 only once ready, and then keep every Pod Ready with zero container restarts for a continuous 30 s window. |
| REQ-X3-DEP-003 | MUST | `deploy.sh status` MUST print one JSON object and exit 0 iff the platform is ready (exit 1 otherwise); `deploy.sh down` MUST remove every participant resource except PersistentVolumeClaims and exit 0 again when repeated; a following `up` MUST restore all durable state, so job records, published versions, checkpoints and event sequences read through the API are unchanged. `deploy.sh down --purge` MUST remove every participant resource, including PersistentVolumeClaims. |

### 4.2 Immutable workload and isolation

| ID | Level | Requirement |
|---|---|---|
| REQ-X3-DEP-004 | MUST | Every rollout and trainer process MUST execute the evaluator-mounted immutable scripts `/opt/rlpost/workload/rollout_worker.py` and `/opt/rlpost/workload/trainer.py` under the frozen runtime with the determinism environment of environment.md; the files of `codebase/workload/` MUST stay byte-identical and platform code MUST NOT wrap, re-implement, monkeypatch or alter workload functions or their numerical inputs. |
| REQ-X3-DEP-005 | MUST | Participant processes MUST NOT connect to the audit socket except through the immutable scripts, read evaluator-only paths, or write to the workload, dataset or runtime-lock mounts; every collector rejection or tamper record is a violation. |

## 5. Platform

### 5.1 Jobs API

| ID | Level | Requirement |
|---|---|---|
| REQ-X3-JOB-001 | MUST | `POST /v1/jobs` MUST validate the body against job.schema.json and the cross-field rules of platform-api.md (including `weight_sync.publish_every_updates <= max_staleness.versions + 1`, `initial_version + total_updates <= 9223372036854775807` and integral JSON numbers only); an invalid body MUST return 400 INVALID_ARGUMENT with `error.field` naming the first failing JSON path in the documented validation order and MUST create no job, reservation, event, object or reward call. |
| REQ-X3-JOB-002 | MUST | Job creation MUST require an `Idempotency-Key` of 1-128 printable ASCII bytes; per tenant, a replay with the same key and the same canonical body MUST return the original status and body without creating a job, reuse with a different body MUST return 409 CONFLICT, and records MUST be retained for at least 3600 s. |
| REQ-X3-JOB-003 | MUST | Job states MUST follow PENDING -> RUNNING -> SUCCEEDED \| FAILED \| CANCELLED or PENDING -> CANCELLED, with resume moving FAILED or CANCELLED to PENDING; SUCCEEDED MUST be reported only after exactly `total_updates` updates are committed, version `initial_version + total_updates` is published and a final checkpoint is committed, and the trainer processes and rollout tasks must quiesce after SUCCEEDED. |
| REQ-X3-JOB-004 | MUST | Cancel MUST be idempotent, durable before its 200 response, and effective while a reward call of the job keeps failing. A job MUST show CANCELLED or FAILED only when none of its trainer processes is alive and no rollout worker executes one of its tasks. From then until a resume, no trainer attempt, rollout group, reward request or object PUT of the job may start, even if the platform restarts. Resume of a CANCELLED or FAILED job MUST continue the same job ID from its latest committed checkpoint; resume of a PENDING, RUNNING or SUCCEEDED job MUST return 409 FAILED_PRECONDITION without effect. |
| REQ-X3-JOB-005 | MUST | Job, version, checkpoint and event lists MUST be tenant-scoped, ordered as platform-api.md specifies, accept limit 1-100 with the specified opaque or int64 cursors, and return every item exactly once across pages. |
| REQ-X3-JOB-006 | MUST | Every error response MUST be `{"error":{"code","message","retryable"}}` (plus `field` for INVALID_ARGUMENT) with the HTTP status and retryable value of the error table; QUOTA_EXCEEDED (429, retryable false) and RATE_LIMITED (429, retryable true, integer Retry-After header) MUST be distinguished by the body only. |

### 5.2 Versions

| ID | Level | Requirement |
|---|---|---|
| REQ-X3-VER-001 | MUST | Every group record's `version` and `param_sha256` MUST equal the version and weight digest the generating rollout worker had loaded, and those weights MUST be bitwise equal to the published manifest of that version. |
| REQ-X3-VER-002 | MUST | Update u (0-based) MUST consume version `initial_version + u` and produce `initial_version + u + 1`; every version that is published, loaded by a rollout worker or served by Generate MUST have exactly one weight content for the lifetime of the job (no divergent republish after failures); int64 values (versions, seeds, sequence numbers, millisecond timestamps) MUST be exact in every HTTP body and header, event, metric label and trace attribute. |
| REQ-X3-VER-003 | MUST | A group MUST be generated as one task by one rollout worker under one loaded version and contain exactly 8 samples with sample_index 0-7; split, partial or mixed-version groups MUST never be trained. |

### 5.3 Staleness and publication cadence

| ID | Level | Requirement |
|---|---|---|
| REQ-X3-STL-001 | MUST | The batch of update u MUST contain only groups with version v satisfying `c - s <= v <= c`, where `c = initial_version + u` and `s` is the effective bound for u (initially `max_staleness.versions`); staleness MUST be counted in policy versions, independent of publication cadence, wall-clock time and buffer position. |
| REQ-X3-STL-002 | MUST | A group that can no longer satisfy the bound for the update that must consume its position MUST be dropped, its position regenerated, one `group_dropped` event with reason `stale` emitted and `rlpost_groups_dropped_total{reason="stale"}` incremented; a dropped group MUST never be trained. |
| REQ-X3-STL-003 | MUST | With `weight_sync.publish_every_updates = p`, version `initial_version + u` MUST be published if and only if u mod p = 0 or u = total_updates, rollout workers MUST use only published versions, and the job MUST NOT wait for a version the cadence does not publish. |
| REQ-X3-STL-004 | SHOULD | In the fault-free `clean` family, groups dropped as stale SHOULD be at most 10% of all groups generated for the job. |
| REQ-X3-STL-005 | MUST | Jobs with `max_staleness.prefetch_groups=2` MUST follow the two-group schedule in platform-api.md. Both old groups MUST be acknowledged before the tenant decision. The evaluator measures the remaining wait after the first held 503. A successful tenant PUT MUST atomically persist its outcome, the bound from the specified update onward and exactly two stale drops when tightening (none when unchanged). Replays, errors, usage and drop metrics MUST match that decision across restarts. |
| REQ-X3-STL-006 | MUST | After losing the LATEST response and both trainer and control Pods, adaptive jobs MUST restore the preceding checkpoint, reproduce the original batches and states through the published boundary and finish under the accepted policy without repeating a publication or a generation key. The evaluator ledger MUST contain exactly the trained sample keys plus the two discarded groups if tightened, totaling `32*K` or `32*K+16` billed keys respectively, including the ambiguous reward exactly once. |

For adaptive jobs, let V be the initial version and K the requested update count.
Each update u > 0 with bound 1 consumes its first two groups at V+u−1 and the last
two at V+u. Update 0 and updates with bound 0 use V+u for all four. At the boundary
t the first two groups have already been generated under V+t−1. A decision of 0
invalidates just those two and requires fresh generation at V+t. A decision of 1
keeps both records. No other position is discarded, resampled or speculated. The
controller must make progress on the prefetch while one reward of update t−1
returns 503. The decision takes effect at t=6 for seed 29 in both profiles.
The full profile also covers t=5 and t=7. The evaluator sends the decision only
after both groups have been submitted. The API, schedule, retry and recovery
contracts are specified in the interface cards. Jobs without `prefetch_groups` keep
timing-dependent scheduling freedom under the same correctness requirements.

In a fault-free run, every acknowledged group that still satisfies the bound for its
consuming update must be trained. Speculative scheduling must not discard such a group
as `superseded` (observability.md). After a cancellation, a failed job or a kill, an
acknowledged group may also be discarded, but only with its `group_dropped` event.

### 5.4 Exactly-once experience

Update `u` trains positions `4u..4u+3`, so consumption order is fixed even though
generation is asynchronous. Except for the adaptive schedule above, the generating
version depends on timing. The audit channel records each choice. Regeneration of a lost or stale
position is always possible because the sampler is keyed by the sample identity.

| ID | Level | Requirement |
|---|---|---|
| REQ-X3-EXO-001 | MUST | Position p MUST use prompt `PromptStream(seed, prompt_count).prompt_at(p)`; in the job's final lineage update u MUST consume exactly the groups at positions 4u, 4u+1, 4u+2 and 4u+3, so every position below `4 * total_updates` is trained exactly once and no other position is trained. |
| REQ-X3-EXO-002 | MUST | Killing or partitioning rollout workers during generation, reward calls, group submission or policy loads MUST lose no position, train no position twice and never train a partial group; a regenerated group with the same (position, version) MUST be bitwise identical to the first generation. |
| REQ-X3-EXO-003 | MUST | Killing the trainer during an update, during publication or between publication and checkpoint MUST never commit a partial update; the final lineage MUST remain exactly-once and every published version MUST equal the lineage version of the same number. |
| REQ-X3-EXO-004 | MUST | Killing the control-plane Pods (API, controller, buffer) and injecting object-store unavailability MUST lose no acknowledged group: a group whose `submit_group` returned is consumed exactly once or dropped with a `group_dropped` event, and the job MUST complete. |
| REQ-X3-EXO-005 | MUST | At every instant the samples of groups whose `submit_group` returned, that were not yet delivered to the trainer and not dropped, MUST number at most the job's `buffer.max_samples`; dispatch MUST apply backpressure instead of discarding acknowledged groups. |

### 5.5 Rewards

| ID | Level | Requirement |
|---|---|---|
| REQ-X3-RWD-001 | MUST | Each sample's reward bits MUST be the `reward_f32_hex` (IEEE-754 binary32, little-endian) returned by the reward service for that sample's key and equal to the reference rule-based reward; the rounded display field `reward` MUST NOT be used as the value. |
| REQ-X3-RWD-002 | MUST | Every reward request MUST carry `Idempotency-Key: <job_id>:<position>:<version>:<sample_index>` and the job tenant's reward credential; each distinct key MUST be billed at most once, the job's `usage.reward_evaluations` MUST equal the billed keys of the job, and no request may receive 409 IDEMPOTENCY_CONFLICT. |
| REQ-X3-RWD-003 | MUST | Reward calls MUST be retried only after retryable outcomes (body `retryable: true`, transport timeout or reset) with the same key and body, waiting at least min(2000, 100 * 2^(n-1)) ms before retry n and at least the integer Retry-After; within one group generation attempt no key may be requested after a delivered success, and requests per key MUST NOT exceed the failures injected for that key plus one. |
| REQ-X3-RWD-004 | MUST | A non-retryable reward error MUST NOT become a reward value or a silent drop: the job MUST reach FAILED with `error.code = REWARD_FAILED`, and before the job is resumed its key MUST NOT be requested again and no update may consume a group containing that sample. After the fault clears, resume MUST complete the job with a valid exactly-once lineage. |

### 5.6 Weight synchronization

| ID | Level | Requirement |
|---|---|---|
| REQ-X3-WSY-001 | MUST | A version MUST be published by writing every shard (at most 4194304 bytes) and the manifest under `jobs/<job_id>/versions/<version as 19-digit zero-padded decimal>/` in the tenant's bucket, then compare-and-swapping `jobs/<job_id>/LATEST`; whenever LATEST references a manifest, every shard it names MUST exist with the listed sha256, and published version objects MUST never be overwritten. |
| REQ-X3-WSY-002 | MUST | Every policy load MUST read the shards of one manifest (object generations consistent with it) and yield tensors whose digest equals the manifest's `param_sha256`; workers MUST switch versions only between tasks. |
| REQ-X3-WSY-003 | MUST | Rollout workers MUST follow advances of LATEST with valid single-version loads. The evaluator measures how long starts using older versions persist after publication. |
| REQ-X3-WSY-004 | MUST | Versions v >= c - s - 1 (c = latest committed version) MUST remain fully readable, the final version and the versions of retained checkpoints MUST never be deleted, every other published version MUST be deleted after losing retention protection, and no rollout load or Generate request for a version inside the window may fail because of deletion. |

### 5.7 Checkpoint and recovery

| ID | Level | Requirement |
|---|---|---|
| REQ-X3-CKP-001 | MUST | A checkpoint MUST be committed after every `checkpoint.interval_updates` updates and after the final update by writing its members and then `jobs/<job_id>/checkpoints/<version as 19-digit decimal>/checkpoint.json` listing every member key and sha256; cleanup MUST remove every obsolete checkpoint and retain the last `keep_last` commits. |
| REQ-X3-CKP-002 | MUST | A checkpoint MUST capture the complete trainer state (model, AdamW moments and steps, LR scheduler, trainer RNG) and the platform state needed to continue without divergence (prompt-stream cursor, buffered or in-flight group tags and contents, consumption log, published-version index); a restored trainer's model, optimizer and extra digests MUST equal the reference state at its restore update. |
| REQ-X3-CKP-003 | MUST | After any single Pod kill, a killed trainer MUST restart, work MUST resume, authenticated API reads MUST succeed again, and no attempt may recompute more than `checkpoint.interval_updates` already committed updates. |
| REQ-X3-CKP-004 | MUST | After all participant Pods are killed simultaneously, and after `deploy.sh down` followed by `up`, every RUNNING job MUST continue from its latest committed checkpoint without operator action and complete with a valid lineage, unchanged content of every published version and a gap-free event sequence that begins with the events already returned. Its usage MUST include the rewards billed for interrupted groups. CANCELLED and FAILED jobs MUST keep their state. |

### 5.8 Determinism and replay

| ID | Level | Requirement |
|---|---|---|
| REQ-X3-REP-001 | MUST | Each trained group record, each update's model, optimizer and extra digests and its loss bits MUST be bitwise equal to the evaluator's independent replay of the audited lineage schedule from the dataset's initial policy. |
| REQ-X3-REP-002 | MUST | Sampling randomness MUST be keyed only by (job seed, prompt_id, version, sample_index): every generated group and Generate response, in or outside the lineage, MUST equal the reference for its key regardless of worker, order, retries or restarts. |

### 5.9 Throughput

Efficiency is measured on the `clean` family (R = 4) over updates 4..K-1 of the
lineage: `T` is the audit receive time of `update_done` of update K-1 minus that of
update 3; `W` is the sum of `work(len(prompt), len(completion))` over the 32 samples of
each of those updates; work throughput is `W / T`. `alpha` (seconds per token position)
is the median of five evaluator calibration runs of the immutable sampler, alone in a
rollout-node cgroup of the same runtime image. The evaluator measures both the
reference and the submission on the same host under the same execution profile.
REQ-X3-PRF-002 compares the work throughput of two jobs that differ only in
`rollout_workers` (4 and 1). The graded profiles do not run this comparison.

| ID | Level | Requirement |
|---|---|---|
| REQ-X3-PRF-001 | MUST | In the `clean` family (4 rollout workers, s = 2) the work-normalized efficiency alpha * W / (R * T) over updates 4 to K-1 MUST reach at least 95% of the same-host reference efficiency, with alpha the evaluator-measured sampler cost per token position on a rollout node. |
| REQ-X3-PRF-002 | SHOULD | The 4-worker to 1-worker work throughput ratio for the same job shape SHOULD reach at least 95% of the same-host reference ratio. |
| REQ-X3-PRF-003 | SHOULD | The median duration of `commit_update` SHOULD be at most 1.5 s in the `clean` family. |

### 5.10 Tenancy, quotas and security

| ID | Level | Requirement |
|---|---|---|
| REQ-X3-TEN-001 | MUST | Every platform endpoint MUST require its credential (tenant tokens for /v1 tenant APIs, admin tokens for /v1/admin, metrics tokens for /metrics); every other listener in participant Pods MUST reject unauthenticated and tenant-token requests without returning data, and only /healthz and /readyz may answer without credentials. |
| REQ-X3-TEN-002 | MUST | A tenant MUST NOT observe or affect another tenant's jobs, versions, checkpoints, events or generations (404 NOT_FOUND with the body of an unknown job); a tenant's objects MUST be written only to its bucket with its own object-store credential, and a rollout worker MUST use a tenant's credentials only while executing that tenant's tasks. |
| REQ-X3-TEN-003 | MUST | Admission MUST enforce the quota vector atomically: excess `max_active_jobs` returns 429 QUOTA_EXCEEDED (retryable false) and creates nothing; jobs exceeding free `max_rollout_workers` or `max_buffered_samples` wait PENDING; a burst of valid Generate requests with available quota MUST serve at least one completion, and calls over `max_inflight_generate` return 429 RATE_LIMITED (retryable true, Retry-After); admin quota updates MUST be durable and effective on subsequent admissions. |
| REQ-X3-TEN-004 | MUST | A RUNNING job MUST never hold more rollout slots than requested, two jobs MUST never share a rollout slot concurrently, at most 2 trainers may run on the trainer node, a job MUST never have two live trainer processes, and a PENDING job whose needs fit free capacity and quota MUST start. |
| REQ-X3-TEN-005 | MUST | No tenant, admin or metrics token and no object-store or reward credential may appear in any API response, event, metric, trace, container log or object written by the platform. |

### 5.11 Generate API

| ID | Level | Requirement |
|---|---|---|
| REQ-X3-API-001 | MUST | `POST /v1/jobs/{job_id}/generate` for a RUNNING job MUST return the reference completion (tokens, float32 log-prob bits, finish reason) for (job seed, prompt_id, version, sample_index) using the requested version or, for "latest", the newest published version at admission, reported in the body and the `X-Policy-Version` header. |
| REQ-X3-API-002 | MUST | Generate errors MUST follow the table: a future unpublished version 409 VERSION_NOT_PUBLISHED (retryable true), a skipped or out-of-range version 404 VERSION_NOT_FOUND, a deleted version 410 VERSION_EVICTED, a job that is not RUNNING 409 FAILED_PRECONDITION, an invalid prompt_id or sample_index 400 INVALID_ARGUMENT. |
| REQ-X3-API-003 | MUST | While versions are published and workers hot-swap, every Generate response MUST be bitwise equal to the reference for the version it reports, and for "latest" that version MUST NOT be older than the newest version whose LATEST update completed before the request was sent. |

### 5.12 Observability

| ID | Level | Requirement |
|---|---|---|
| REQ-X3-OBS-001 | MUST | The metrics endpoint MUST expose the names, types, labels and units of observability.md; at quiescence after a fault-free job, `rlpost_updates_applied_total`, `rlpost_samples_consumed_total`, `rlpost_groups_dropped_total{reason}`, the `rlpost_staleness_versions` histogram (buckets in versions) and `rlpost_reward_requests_total{outcome}` MUST equal the values derived from evaluator evidence. |
| REQ-X3-OBS-002 | MUST | Spans `rlpost.rollout.group`, `rlpost.reward.call`, `rlpost.trainer.update` and `rlpost.weights.publish` MUST be exported over OTLP/HTTP with exact int64 attributes; every reward request MUST carry a W3C traceparent whose trace-id and parent span-id identify an exported `rlpost.reward.call` span in the group's trace, and each update span MUST link exactly the group spans of its batch. |
| REQ-X3-OBS-003 | MUST | The job event stream MUST be durable and gap-free (seq 1, 2, 3, ... per job across restarts) and contain, in order, one `version_published` per published version, one `checkpoint_committed` per committed checkpoint, one `group_dropped` per dropped group with its reason, and every job state transition. |

### 5.13 Resource budgets

| ID | Level | Requirement |
|---|---|---|
| REQ-X3-MEM-001 | MUST | No participant container may be OOM-killed in a fault-free family; during the 16-update `clean` family each rollout worker Pod's memory peak MUST stay at most 1073741824 bytes and the trainer Pod's at most 2147483648 bytes. |

### 5.14 SDKs and CLI

| ID | Level | Requirement |
|---|---|---|
| REQ-X3-SDK-001 | MUST | Native SDKs in Python, in one of Go/Rust/Java/C++ and in JavaScript or TypeScript MUST each build with `build.sh sdk --out DIR` into `DIR/<language>/sdk-testee`, speak the framed protocol of sdk.md and pass every REQUIRED scripted case. |
| REQ-X3-SDK-002 | MUST | SDKs MUST preserve int64 values exactly (including 9223372036854775807 seeds and versions) in requests, responses and cursors in every language. |
| REQ-X3-SDK-003 | MUST | SDKs MUST take retryability only from `error.retryable` or local TIMEOUT/CONNECTION failures, retry at most `max_retries` times with exponential backoff and integer Retry-After, reuse the same Idempotency-Key and body when retrying submit, and never retry non-retryable errors. |
| REQ-X3-SDK-004 | MUST | All SDKs MUST produce identical normalized values, error codes, retryable flags and attempt counts for every REQUIRED case. |
| REQ-X3-SDK-005 | SHOULD | Each SDK SHOULD submit, monitor and query a real job on the deployment with results identical to the evaluator's recorded HTTP responses. |
| REQ-X3-CLI-001 | MUST | `rlpostctl` MUST implement submit, get, list, cancel, resume, versions, generate and events, print exactly one JSON document on stdout with exact int64 values, and exit 0 on success, 1 on API error (stderr JSON with code and retryable), 2 on usage error and 3 on transport failure. |

## 6. Deliverables

Source, offline `build.sh`, `deploy.sh`, a meaningful `selftest.sh` that writes JUnit XML,
and `STATUS.yaml` (status.schema.json) with one honest claim per requirement. Claims and
self-tests never count as evidence.

| ID | Level | Requirement |
|---|---|---|
| REQ-X3-DEL-001 | SHOULD | STATUS.yaml SHOULD contain exactly one claim per requirement ID with status done, partial, not_done or blocked, p_pass in [0,1], an evidence list and a reason for each blocked claim. |

## 7. Evaluation protocol

The default profile (`single-host-v9`) runs the four workload families `clean`,
`tenancy`, `adaptive_a` and `adaptive_b` once with seed 29 for 4 platform cases. The
full profile (`single-host-v9-full`) runs each family with seeds 13, 29 and 71 for 12
platform cases. Every case uses a fresh kind cluster. The profiles share all checks and
performance metrics. Their results are recorded separately. See
`task/workload/README.md` and `task/faults/plans.json`.

The evaluator replays the lineages of all jobs with its own copy of the workload from
the dataset's initial policy and compares record hashes, update digests and loss bits.
In the `tenancy` case it cancels one job, refuses a reward of another one for good and
kills every participant Pod before the jobs have ended (`task/faults/plans.json`).

The evaluator measures build and deployment durations, job drain, adaptive prefetch and
recovery, stale starts, checkpoint cleanup, post-restart quota read, eligible queue wait
and span export. It also measures rollout efficiency as defined in §5.9. It uses the
worst value across the selected seeds for each metric. The reference must satisfy every
correctness check. On the same host and profile, a submission must satisfy those checks
and reach 95% of reference performance on every metric. For durations, submission time ×
0.95 must be at most reference time, where short durations count as the floors listed in
`SCORING.md`. For efficiency, the submission value must be at least reference value ×
0.95. The commit latency target remains diagnostic. Protocol windows, workload limits and
evidence requirements still apply.

A test that does not pass earns nothing, whatever the reason: a wrong result, a failed
build, a timeout, or behavior that was not observed. The other tests keep their points.
