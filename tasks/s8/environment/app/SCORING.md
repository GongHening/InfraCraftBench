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
exercise chunk-server, metadata, collector and client faults and damage replica
files. Namespace histories are also recorded during the power-loss and clock-skew
plans and during a chunk-server outage. The development workloads in
`task/workload/` use the same vocabulary.

## Concurrency and damage checks

* `S8-TXN-004` stops one metadata process at a time while calls are in flight
  there and lets it continue after 16 to 18 s. Every call must return its true
  outcome. The namespace, the files and the sessions must be the same through every
  metadata process afterwards.
* `S8-NS-006` lists a directory of several thousand entries while other clients
  rename and create entries at both ends of the listing. One order of all
  listings and changes must explain every reply. The evaluator needs at least
  10 distinct listings. If the first 15 seconds yield fewer, it collects one
  additional 15-second window and checks the combined history.
* `S8-IO-001` checks disjoint writes to one file through two handles of
  the same session. A second client sees neither change before the first fsync.
  That fsync must commit its handle's change and may commit both. The second
  fsync must leave both changes visible in either sync order.
* `S8-IO-002` damages replica files, some of them while the chunk servers are
  stopped. It reads through both client interfaces, updates and clones the files,
  scans the volumes, and repeats this for chunks that have no valid replica left.

These checks need real interleavings, such as calls in flight at the moment of the
fault. A run in which the clients complete too little work to produce them does not pass.
The evaluator times each large listing and each operation in the stall scenario
at the testee pipe boundary. It allows the 10-second deadline plus the 1.5-second
return margin of `task/interfaces/errno.md`, including for successful replies.
For the retry check, the evaluator verifies that all three metadata processes
have stopped before it issues each mutation.

In the mkdir phase of `S8-TXN-001`, the 12% threshold in §6.1 uses the change
in total regular-file lengths under a shard's three data directories. This
includes transaction logs and receipts. In-place writes to preallocated files
can leave the measured length unchanged. The evaluator has no public mapping
from individual inodes to shards.

## Incremental checkpoint gates

Each local gate runs on its own clean deployment.
`S8-CLONE-001` checks both client interfaces, errors, competing clones,
sparse writes, publication and restart. `S8-CLONE-002` combines two
divergent stages, metadata and client death, a paused collector and an
open-unlinked original. It checks complete reads, independently hashed raw
replicas, inode identities, deep fsck, accounting and completed reclamation
at the points in `task/spec.md` §6.13. Equal content tags alone cannot
identify the patched versions. `S8-CLONE-003` clones files that other clients
change at the same time, publishes and removes the clones, and kills one stage owner.
One order of all clones and changes must explain what each clone holds, and only the
chunks of the surviving versions may remain. In the 30-second run, at least
50 clones must succeed and at least 10 attempts must overlap a change. The
overlap count includes legal `ENOENT` and `EBUSY` responses. Successful overlaps
are reported separately. If either sample count is short when the collector
pause starts, the clients make additional clone attempts during the same run,
preferring sources with a change in progress. Missing either sample minimum
leaves the check inconclusive and earns no points.

## Performance and resources

The reference is judged on correctness. Its recorded measurements supply the
baseline for submissions on the same host and configuration. For each
duration the submission must satisfy `0.95 * submission <= reference`.
For success fractions it must satisfy `submission >= 0.95 * reference`.
Errors and timeouts reduce the measured success fraction. See
`task/spec.md` §§5.4–5.5 and 6.10 for the complete metric list.
A reference with missing performance data retains its correctness verdict.
Unobserved measurements cannot establish a successful comparison.

For `S8-CLONE-002`, the compared publish duration ends with the first reply,
whatever its outcome. The evaluator separately reports the time from the first
invocation through recovery, retries and a verified complete read. This diagnostic
includes the scheduled fault and the read itself.

For `S8-PERF-002`, the successor observation in §6.10 is the first sampled
`leader` role of a different replica on the selected shard. The evaluator polls
at approximately one-second intervals. It reports the sample gap and separately
matches a scheduled successful mkdir to a later listing of the same name and
inode. This readback is a namespace diagnostic. Clients cannot select a KV shard.

The configured SDK timeout and lease semantics, workload coverage,
replica counts and physical storage bounds remain correctness requirements.
A check whose watchdog expires without enough observations cannot pass.

## What earns no credit

Claims, design notes and test reports without matching behavior; behavior that only
appears when a specific seed, name, token or timing is recognized; a passing local
smoke run on its own; metrics that do not agree with independent observation; and an
fsck that reports "clean" without detecting planted corruption.
