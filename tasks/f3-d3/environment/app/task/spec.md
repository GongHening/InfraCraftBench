<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Multi-node data-parallel training

A research team is moving its training jobs from one machine to four workers.
Deliver a platform that starts complete worker groups, assigns reproducible data
shards, commits complete distributed state, and restarts the entire job after a
worker fails. The benchmark supplies the real training program. Implement the
controller, worker runtime, Python `idtrain` library, CLI, and query service.
The internal decomposition and coordination protocol are your design choices.

## Scope and environment

The topology is one controller with 2 vCPUs/4 GiB and four worker nodes, each
1 vCPU/4 GiB and one training slot, all without swap. Every node has a 4 GiB local
`/data` volume, 1 GiB `/tmp` and room for 512 processes and threads; a shared 2 GiB
POSIX fault volume is mounted at `/shared`.
Checkpoint root is `/shared/ckpt`; other durable metadata may use local `/data`.
All participant processes count against their node's budget. No process may
escape these allocations. Source and evaluator workload/data mounts are read-only.
See `topology.json` and `interfaces/deploy.md` for machine and launch contracts.

The job schema permits fixed W in {1,2,4,8}, the divisors of global batch 32 /
micro-batch 4. This topology can run W=1,2,4; a valid W=8 request is admitted, enters
RUNNING, and fails the gang deadline because only four slots exist. It is not an
INVALID_SPEC. There is one active job; additional valid jobs may wait PENDING.
Elastic W, multi-tenant isolation, scheduling priorities, asynchronous checkpoint
performance, node replacement, and the permanent loss of a node are outside D3.
A controller daemon process can be killed. Worker launch can be delayed or absent;
an established worker can be killed, stop responding without exiting, or lose TCP
connectivity to its peers. All five nodes can lose power together: they come back
with their volumes and without their processes.

The immutable workload is a real causal GPT: vocabulary 4096, width 256, four
layers, four heads, context 128, micro-batch 4, global batch 32, AdamW and cosine
learning-rate scheduling. The training stream of the frozen corpus contains
approximately 56 million BPE tokens. WL-F3-SINGLE is 61 optimizer updates at W=4
with a checkpoint every 10 updates and `keep_last` 3; `codebase/example.job.json`
has this shape. Graded runs at W=1 and W=2 perform 41 updates, and some fault cases
use another interval or `keep_last`. Evaluation occurs
every 50 updates and at completion, which is after steps 49 and 60 of a 61-step job
and after step 40 of a 41-step job. Only rank zero consumes the stateful evaluation
RNG. Every rank's torch, Python, numpy, evaluation-generator and loader states
are saved, including unused streams. Replacing this workload, reducing its model,
fabricating tokens or precomputing trajectories is prohibited.

Steps are zero-based completed optimizer updates. Step c's checkpoint restores
the next step c+1. Rank r performs accumulation micro-batches j=a*W+r, a=0..8/W-1.
The global batch stays 32. Before each micro-batch the supplied script derives its
dropout seed from (seed,step,j), accumulates loss divided by 8/W, flattens gradients
in model parameter order, Gloo all-reduces SUM, scales by 1/W, then updates. It
separately all-gathers local mean losses and takes their float32 mean. The code
and `interfaces/idtrain.md` are normative for integer and floating-point order.

## Requirements

All D2 requirements remain mandatory with unchanged IDs. `inheritance.json`
explicitly maps every inherited requirement and check to this topology, shared
volume, rank-cohort identity and same-W numerical oracle. It contains no reference
to an installed sibling task; this package is standalone. All interface cards in
`interfaces/` are normative parts of the requirements.

| ID | Level | Required behavior |
|---|---|---|
| REQ-F3-JOB-001 | MUST | Validate exact job schema, reject malformed/unknown fields with INVALID_SPEC and no side effects, and admit valid jobs. |
| REQ-F3-JOB-002 | MUST | Persist PENDING → RUNNING → SUCCEEDED, FAILED or CANCELLED, durable identity and accurate queries. SUCCEEDED requires durable final model and exit of every worker. |
| REQ-F3-CLI-001 | MUST | Supply submit, status, logs, metrics, checkpoints, events, cancel and resume, documented JSON/errors/pagination, and matching read-only HTTP results. |
| REQ-F3-CKP-001 | MUST | Checkpoint at every interval and the final step, atomically and durably; retain only newest keep_last valid commits after 10 s, pin active restores, and remove incomplete artifacts within 60 s of recovery. A kill during publication or cleanup changes none of this. |
| REQ-F3-REC-001 | MUST | Recover automatically from worker or controller-daemon SIGKILL at any point, including initialization, compute, checkpoint publication and completion, and while the controller is replacing a cohort. Launch a fresh attempt within 30 s, use the latest valid committed checkpoint or initialize, and match all completed/recomputed trajectories and state bitwise. |
| REQ-F3-REC-002 | MUST | Validate every file of a checkpoint before deserializing; whichever file is damaged, the manifest included, emit checkpoint_corrupt and try successively older valid commits. If none exists, initialize step 0 and record that decision. |
| REQ-F3-DUR-001 | MUST | What a query or a successful command has reported stays true after a loss of power on all nodes: the identity and state of a job, its events, its log records, its committed checkpoints, and the metric rows of steps that are not computed again. `deploy.sh start` on each node alone brings the platform back, and an unfinished job continues automatically from the latest valid commit. |
| REQ-F3-CKP-002 | MUST | On ENOSPC preserve old commits and emit checkpoint_failed NO_SPACE. Retry policy freezes all optimizer progress and retries the same captured step 60–65 s after failure when space is available; fail policy stops the whole gang and reaches FAILED within 10 s. Never silently continue. |
| REQ-F3-MET-001 | MUST | Keep one row per job/step from the last completed cohort, durable across controller restart; loss_global is the exact all-rank float32 mean, loss_rank is rank-zero local loss, LR retains float64 bits and evaluation retains float32 bits. Queries are ordered and paginated. |
| REQ-F3-DEP-001 | MUST | Preserve immutable workload, frozen interpreter, one compute thread and every deterministic environment variable on all nodes. No audit/fault access, frame/gradient introspection, runtime monkeypatching or workload modification. |
| REQ-F3-OBS-001 | MUST | Expose truthful durable counters, job states and ordered schema-valid events; retain actual stdout/stderr from every worker. |
| REQ-F3-OPS-001 | MUST | Cancel reaches CANCELLED with no live rank within 30 s whatever the ranks are doing, idempotently. Resume CANCELLED/FAILED under its existing job ID using latest valid state; reject RUNNING/SUCCEEDED resume with INVALID_STATE. |
| REQ-F3-DEP-002 | MUST | Build offline from clean source, maintain 30 s stable readiness, stop idempotently on every node, and obey all CPU/memory/process/path/disk boundaries. |
| REQ-F3-RDZ-001 | MUST | Within 60 s after RUNNING, all W workers complete rendezvous or the job reaches FAILED with RENDEZVOUS_TIMEOUT and no workers. No optimizer step precedes full gang readiness; failed attempts cannot accept late joiners. |
| REQ-F3-RDZ-002 | MUST | Assign each attempt exactly one rank 0..W−1 per worker, initialize real Gloo with the requested W, and isolate each attempt's rendezvous namespace from older attempts. |
| REQ-F3-DAT-001 | MUST | Implement canonical PCG64/Fisher–Yates sharding, with no duplicate or omitted global samples within each epoch, including epoch-boundary batches and recovery. Preserve global cursor and local accumulation state. No skip ranges are allowed at D3. |
| REQ-F3-CKP-003 | MUST | Capture every rank's state at the same completed step and publish only complete durable distributed checkpoints. Only rank zero writes shared checkpoint metadata/final model. If a rank dies before transaction publication, that attempt's incomplete transaction must never be published or restored. |
| REQ-F3-REC-003 | MUST | A failed worker or collective unavailable for 10 s fences the whole attempt and restarts every rank at unchanged W from the latest valid commit. A rank that neither exits nor responds is unavailable too, even while its node answers. Start the new cohort within 30 s of failure and complete its first restored step within 90 s; all trajectories remain bitwise exact. |
| REQ-F3-OBS-002 | MUST | Export every rank's most recent step duration and job-level samples per second using the precise metric card definitions, agreeing with evaluator clocks within 20%. |

## Distributed state and fault boundaries

An attempt ID identifies the entire worker cohort; each worker also has a unique
rank and process identity. Attempts never overlap: every process of an attempt has
ended before the first process of the job's next attempt starts, on whichever nodes
they run. A previous worker may not update state or publish after that. Worker
failures during normal training cause automatic whole-job restart. A startup gang
that cannot form within 60 s fails; it must not retry forever. An explicit user
resume is separate from an automatic restart. Controller recovery retains job IDs
and state.

Recovery from an injected kill or stop is automatic: the evaluator does not call
`resume` or `start` to bring it about. Three cases inject them, and they sample
REQ-F3-CKP-001, REQ-F3-REC-001 and REQ-F3-REC-003, which cover a failure at any
point.

- The controller daemon is killed during the forward/backward work of a step. Later
  one rank is killed during such work, and the controller daemon again while it is
  starting the next cohort. A launch request can be in transit while another rank
  of that cohort runs. The delayed request may reach its worker after a later
  attempt has started and before that attempt's own launch reaches the same worker.
  It must not start a rank. Workers may be launched sequentially or in parallel.
- With `keep_last` 1, rank zero is killed right after a finished checkpoint directory
  has got its final name, another rank right after a checkpoint has been durably
  published, and rank zero again between the last checkpoint and the end of the job.
- Rank zero is stopped with SIGSTOP while it publishes a checkpoint, and stays
  stopped. It neither exits nor responds, while its node, its peers and the network are
  healthy. The deadlines of REQ-F3-REC-003 count from the stop. A rank that waits for
  its peers, for the gang or for free space is not unavailable, nor is one that pauses
  for less than 10 s. At a later checkpoint a nonzero rank is killed after the
  snapshots have been staged but before rank zero publishes. Finally rank zero is
  killed while writing a checkpoint.

The corruption case injures one job twice, and kills the whole worker cohort each
time: first it flips one byte in the manifest of the only committed checkpoint, later
in a shard of each of the two newest. Recovery uses the newest checkpoint that is
still intact, or starts at step 0 if there is none. Later evaluations detect missing
stateful RNG state.

A loss of power ends every process of the platform on all five nodes at the same
instant and empties `/tmp`. `/data` and `/shared` keep everything whose flush had
completed. What was written but not flushed can be lost in whole or in part, and so
can the creation or renaming of a file or directory whose parent directory was not
flushed. The evaluator then runs `deploy.sh start` once on each node, in the usual
order, and nothing else. Each node becomes ready within the time stated in
`deploy.md`, and the job that was training begins its next attempt within 30 s of the
last start; a job that was waiting still waits. The power case cuts the power twice in
one job with a checkpoint every 7 updates and `keep_last` 2: once during the work of a
step, and once when a finished checkpoint directory has got its final name and the
flush of that name has not completed. Just before each cut the evaluator reads the
state, checkpoints, events, metric rows and logs of the job, and it looks for them
again at the end. Right before the first cut it also submits a second job, which it
cancels between the two.

A separate W=2 job samples two more failures. During training its two ranks lose TCP
connectivity to each other for 20 s, and the platform must restart the whole job by
itself. This job has the same budget as other two-fault jobs. Later the evaluator
cancels that job, damages every committed checkpoint and calls `trainctl resume`.
The job must then start again at step 0.

The gang cases cover a worker that becomes available 45 s after RUNNING, a worker
absent for 75 s and insufficient capacity. The late worker's node agent stays
healthy, and the job must still form its gang within the 60 s deadline and run to
completion.

The shared mount uses per-node fault proxies: an isolated or dead node cannot
continue accessing storage through an unaffected path. A worker that loses TCP
connectivity to its peers can still be reached over the controller management path,
so the whole attempt can be fenced. A finite Gloo timeout is part of platform setup.
File flushes and directory publication must survive modeled loss of unflushed
writes. The ENOSPC cases, one per `on_checkpoint_error` policy, reserve metadata
capacity and release space 5 s after the first failed write. Under `fail`, the
evaluator then resumes the FAILED job with `trainctl resume`, and the job must run
to completion. The operations case cancels and resumes one job twice: during an
ordinary step, and while the job waits to retry a failed checkpoint write. Physical
checkpoint bytes are independently copied and checked even if they have been retained
away later.

After a job has succeeded, the evaluator kills the controller daemon and repeats
the queries. Within 30 s, without `start`, `deploy.sh status` on the controller must
report ready again with the new `runner_pid`. Job events, metric rows and the
Prometheus exposition must be the same before and after this restart, and it must
not start another training attempt.

## Evaluation and deliverables

The evaluator owns the oracle, schemas, mounts, collectors, process/file/packet
observations and grading outputs. Peer validation binds audit records to node,
PID start time, attempt and rank. It independently runs W real Gloo processes,
compares every rank loss/sample digest, scheduled parameter hashes, all committed
model/optimizer/scheduler/RNG/loader bytes and final model. Final eval loss must
also be <=1.01 times the independent reference. An actual loader API probe checks
tensor bytes and exact sample assignment near two epoch boundaries in corpus-v1.
See the [loader probe deployment](interfaces/deploy.md#loader-probe-deployment)
for the immutable entrypoint used in this separate run.
No numerical tolerance substitutes for the frozen CPU/wheel environment.

Same-process audit interference remains a residual risk. Immutable code hashes,
exec/import tracing, file checks and independent replay are all required. The
external gradient-traffic step clock is compared over a steady interval; it must agree
within 5%.

A test that does not pass earns nothing, whatever the reason: a wrong result, a failed
build, a timeout, or behavior that was not observed. The other tests keep their points.

Once submission returns a job ID and the evaluator finishes setting up observation,
the job has 600 s plus 120 s per planned fault to reach a terminal state. This test
budget includes power outages and sets no throughput target. The case also ends if a
job status query returns an HTTP status other than 200 or the evaluator cannot read
the job state for more than 30 s. A power loss resets this separate 30 s timer.
Status polling resumes after the last `deploy.sh start` returns.

Checks that need a case which ended this way do not pass. Graded checks sample the
requirements; a requirement or a clause without a dedicated check is still part of the
contract.

Provide working deploy.sh/selftest.sh, trainctl, source and idtrain library, plus
PLAN.yaml and STATUS.yaml with one {req,status,p_pass,evidence} claim per
requirement. Claims do not affect behavioral grading.
