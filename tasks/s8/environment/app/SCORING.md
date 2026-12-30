<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Evaluation contract

The evaluator copies your repository without build products, builds it offline,
launches its own deployments and judges what it observes: replies of the two
testees timed on its own clock, raw chunk-volume contents, KV data-directory growth,
`/metrics` scrapes compared with independent observations, fsck output compared
with faults it planted, and signed observations from privileged topology runs.
Source-code searches, `STATUS.yaml`, your logs and your own test results earn no
credit. `S8-REG-001` does require that `STATUS.yaml` claims every requirement of
`task/requirements.json` exactly once with valid values.

A submission tree must not contain symbolic links that leave it, dangling links, sockets, or device files; such a tree scores 0.

## Results

A test that does not pass earns nothing, whatever the reason: a wrong result, a failed build, a timeout, or behavior that was not observed. The other tests keep their points.

The `binary-v3` rubric gives every scored item a PASS or FAIL result.
The capability groups allocate 80 points to functional checks, split equally
within each group. Checks with performance measurements share the remaining 20
points equally, with one performance item per check. Performance points require
all functional checks to pass. Each performance item passes when all applicable
measurements meet its threshold.

* The native grader evaluates correctness and observation coverage for every
  required check. A failed build blocks all subsequent checks. All services must
  actually become ready.
* The supervisor compares submission metrics to the same-host reference. A fully
  successful submission passes every required correctness check and meets every
  relative performance requirement.
  SHOULD checks only supply diagnostics.
* A required check whose evidence is missing or undecided (for example a history
  the checker could not decide within its budget) does not pass.
* A v2 API that is missing (`ENOSYS`) is a failure of the requirements that need it.

## Seeds and repetitions

Every graded check runs once with one fixed seed, and its result is the result of
that run. The grader starts a fresh deployment for each workload.
Behavioral, safety and history checks require complete observations. Comparable
measurements come from the retained run. A missing value stays missing.
The graded baseline measures 90 seconds after a 30-second warmup at 2,000
scheduled operations per second. Failover at the 45-second mark retains a
full minute of post-fault sampling at the same rate. The representative
distributed scenarios exercise leader partition, interrupted clients and
abandoned stages. Each retains the 180-second quiescence and independent
reconciliation of the full namespace and raw volumes. Local checks
exercise chunk-server, metadata and collector faults. Namespace histories are
also recorded during the power-loss and clock-skew plans and during a
chunk-server outage. The development
workloads in `task/workload/` use the same vocabulary.

## Incremental checkpoint gates

Both local gates run on their own clean deployments.
`S8-CLONE-001` checks both client interfaces, errors, competing clones,
sparse writes, publication and restart. `S8-CLONE-002` combines two
divergent stages, metadata and client death, a paused collector and an
open-unlinked original. It checks complete reads, independently hashed raw
replicas, inode identities, deep fsck, accounting and completed reclamation
at the points in `task/spec.md` §6.13. Equal content tags alone cannot
identify the patched versions.

## Performance and resources

The reference is judged on correctness. Its recorded measurements supply the
baseline for submissions on the same host and configuration. For each
duration the submission must satisfy `0.95 * submission <= reference`.
For success fractions it must satisfy `submission >= 0.95 * reference`.
Errors and timeouts reduce the measured success fraction. See
`task/spec.md` §§5.4–5.5 and 6.10 for the complete metric list.
A reference with missing performance data retains its correctness verdict.
Unobserved measurements cannot establish a successful comparison.

The configured SDK timeout and lease semantics, workload coverage,
replica counts and physical storage bounds remain correctness requirements.
A check whose watchdog expires without enough observations cannot pass.

## What earns no credit

Claims, design notes and test reports without matching behavior; behavior that only
appears when a specific seed, name, token or timing is recognized; a passing local
smoke run on its own; metrics that do not agree with independent observation; and an
fsck that reports "clean" without detecting planted corruption.
