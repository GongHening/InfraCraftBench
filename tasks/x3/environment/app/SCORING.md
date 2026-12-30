<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Scoring contract (public)

Both profiles use four live workload families, 41 checks, 38 mandatory gates and
14 performance metrics. Each case gets a fresh kind cluster. The first clean case
also performs the read-only environment preflight.

| Profile | Behavioral seeds per family | Platform cases |
|---|---|---|
| `single-host-v8` (default) | 29 | 4 |
| `single-host-v8-full` | 13, 29, 71 | 12 |

The clean job covers deployment and redeployment, validation of job specifications,
training, independent replay, checkpoints and telemetry. The tenancy case covers
listeners, tenant isolation, quotas and resource allocation. It also tests how five
concurrent jobs recover from cancellation, a failed reward and a platform restart. Two
independent adaptive jobs test trainer and control recovery after a lost publication
acknowledgement and ambiguous reward. The offline SDK matrix and `rlpostctl` use an
evaluator script server.

Graded checks sample the requirements; a requirement without a dedicated check is
still part of the contract.

Results are recorded separately for each profile. A PASS applies only to the
selected profile. Every gate must pass for every seed assigned to it. The offline
build check (`X3-BLD-001`) and the check of `STATUS.yaml` and the self-test report
(`X3-DEL-001`) each use static seed 0 in both profiles. SHOULD requirements are diagnostic only.
No other result can compensate for a failed gate.

Each check result is one of PASS, FAIL, BLOCKED, INCONCLUSIVE, ERROR_INFRA or
VERIFIER_BUG. The overall result is FAIL if any gate FAILs, PASS only if every gate
PASSes, and INCONCLUSIVE otherwise (exit codes 1, 0, 2). A confirmed violation is FAIL.
A failed clean build or deployment on healthy evaluator infrastructure is FAIL and makes
the checks that depend on it BLOCKED. Missing or invalid evidence and evaluator-side
faults are INCONCLUSIVE or ERROR_INFRA for the checks that need that evidence, never PASS.

A test that does not pass earns nothing, whatever the reason: a wrong result, a failed
build, a timeout, or behavior that was not observed. The other tests keep their points.

A submission tree must not contain symbolic links that leave it, dangling links,
sockets, or device files; such a tree scores 0.

Two mandatory checks cover the adaptive pair for each selected behavioral seed.
One reconstructs the staleness decision and paid prefetch from HTTP, audit, drop
events and metrics. The other correlates recovery with independent replay and
actual billed keys.

Five mandatory checks cover the [tenancy case](task/workload/README.md#tenancy-case).
Three check how the platform handles cancellation of a running job, a non-retryable
reward error and the loss of all participant Pods. Two cover all five jobs. One
reconciles reward requests, retries and bills. The other compares lineage, publications,
policy loads, events and usage with an independent replay.

How results are established:

* The evaluator builds your submission offline from a clean copy, deploys it on fresh
  kind clusters with its own images, prompt set, object store, reward service, OTLP
  collector and audit collector, runs the four listed workload families and records the scheduled fault events.
* Correctness comes from the evaluator's own observations: audit records of the
  immutable scripts, its object-store and reward-service logs, raw HTTP exchanges, Pod
  and cgroup observations, OTLP payloads, metric scrapes, and an independent bitwise
  replay of every training lineage.
* SDKs and `rlpostctl` are built with `build.sh sdk` and run against evaluator script servers.
* Nothing you report is evidence: STATUS.yaml, self-test output, logs, metrics or API
  fields that claim success are never taken as proof of a requirement.

What earns no credit: a mock or replay of fixed outputs, a pipeline that bypasses the
immutable scripts, a trainer that does not consume rollouts, weights served outside the
object-store protocol, throughput that comes from an invalid trajectory, and any result
that depends on evaluator data you were not given.

The `binary-v3` rubric gives every scored item a PASS or FAIL result. The capability
groups allocate 80 points to functional checks, split equally within each group. Checks
with performance measurements share the remaining 20 points equally, with one performance
item per check. Performance points require all functional checks to pass. Each performance
item passes when all applicable measurements meet its threshold.

## Same-host performance

After the submission passes its functional checks, the evaluator runs the reference
on the same host and profile. Each duration must satisfy
`submission seconds × 0.95 <= reference seconds`. Rollout efficiency must reach
at least 95% of the reference value. The result uses the worst valid observation
per metric across the applicable seeds. The metrics cover build, deploy and down,
job drain, adaptive prefetch and recovery, stale starts, checkpoint cleanup,
rollout efficiency, quota reads, scheduling wait and span export.

Polling intervals, periodic Kubernetes activity and host load can dominate short
measurements. For both the submission and the reference, the comparison uses the
larger of the measured duration and the floor in the table. A missing measurement
remains missing. Build time and scheduling wait have no floor.

| Floor | Durations |
|---|---|
| 0.25 s | from a publication to the last group that still starts with an older version; the quota read after the control Pod kill |
| 1 s | from `SUCCEEDED` to the exit of the trainer; from the held reward to the second paid group; from a checkpoint commit to the deletion of the checkpoint it makes obsolete; from the end of a span to its delivery |
| 10 s | `deploy.sh up` and `down`; from the kill of the trainer and control Pods to the next trainer start, the first job read and the first repeated update |

The scheduling wait runs from the first to the last of the status requests, one per
second, that show a job PENDING although it fits. A shorter wait counts as zero.
