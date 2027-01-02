<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Scoring contract

The task succeeds only if every gate check and every performance item passes. The two SHOULD
requirements (median retrieve latency, trace IDs in error bodies) are diagnostic. Graded checks
sample the requirements; a requirement without a dedicated check is still part of the contract.

The `binary-v3` rubric gives every scored item a PASS or FAIL result. The capability groups
allocate 80 points to functional checks, split equally within each group. Checks with performance
measurements share the remaining 20 points equally, with one performance item per check.
Performance points require all functional checks to pass. Each performance item passes when all
applicable measurements meet its threshold.

## How results are produced

- The evaluator copies your repository, builds it offline, checks that the immutable files are
  unchanged, and runs the SDK testees against its own scripted HTTP server. A submission tree must
  not contain symbolic links that leave it, dangling links, sockets, or device files; such a tree
  scores 0.
- A trusted driver starts a fresh set of containers for fixed seed 5.
  It uses the build and service interface in `task/interfaces/deploy.md` §8, the workloads
  of `task/workload/profiles.json` (3 s warmup and three 8 s windows for service levels) and
  the faults of `task/faults/plans.json`. It records ingress exchanges, SimAccel device
  logs, BlobStore access, container placement, OTLP exports, and metrics.
- The grader reduces that evidence independently: exact neighbors with the reference `hng`
  library, the reference chunker, prompt reconstruction and the SimAccel oracle under the run's
  salt, an independent billing model, visibility classes on the evaluator's clock, and
  percentile and ratio statistics with stated minimum sample sizes.

## Ordinary answer evidence

X2-GEN-002 checks the full list before the prompt budget is applied. For the sample
definition see [index.md section 6](task/interfaces/index.md#6-retrieval-quality-and-result-rules)
and for the thresholds see [REQ-X2-GEN-002](task/spec.md#11-requirements).
An answer returning only three chunks when eight qualify for k = 8 fails even if only three
fit the prompt. A full eight with those same three citations can pass.

The two recall bounds serve different purposes. With 12 questions at k = 1, one miss
changes the mean by 1/12, so applying the standalone 0.95 cutoff at each k would demand
12 perfect first hits. The per-k floor allows up to three misses at k = 1 and requires at
least 9 × k hits out of 12 × k at each k. The group bound separately limits the average
loss across 96 questions to 10%. Equal question weights prevent longer result lists from
outweighing shorter ones. These are acceptance criteria on a fixed synthetic sample.
They do not estimate the recall of a production deployment.

The public examples in `tests/test_workload.py` cover successful completion,
exact counts and both recall boundaries. The evaluator also checks prompt construction,
both templates and 12 cross-gateway replays. Four workers send the requests. Each
selected first answer is immediately followed by its replay on the same worker,
within the key retention period of [api.md section 7](task/interfaces/api.md#7-idempotency).
Each replay must return the same JSON or SSE events with the replay header and
open no additional device sequence.

## Historical evidence gates

WL-X2-VIEWS spans the online rebuild. X2-VIEW-001 checks historical membership,
immediate session removal and invalid tokens. X2-VIEW-002 compares two independent
views with live traffic after rebuild and compaction, and asks both again after the upgrade and
rollback. X2-VIEW-003 opens views while other clients write (WL-X2-VIEW-RACE), checks that each is
a consistent cut, and reads them again after the purge. SDK checks exercise explicit view
propagation.

The object store bucket is inspected as `task/interfaces/deletion.md` section 4 defines. The
inspection for removed versions takes place once their 600 s have passed.

## Results

Every graded check runs once with one fixed seed, and its result is the result of that run.
A test that does not pass earns nothing, whatever the reason: a wrong result, a failed build, a
timeout, or behavior that was not observed. The other tests keep their points. The overall result
is PASS if every scored item passes and FAIL otherwise.

## Same-host performance

The reference qualifies on correctness and complete evidence. For a submission the supervisor
also requires at least 95% of the reference performance on the same host. For every measured
duration, `submission × 0.95 <= reference`. The evaluator times the build, deployment, selftest,
teardown, redeployment, invalid configuration rejection, rebuild, compaction, upgrade and
rollback. It records retrieval p99 under load, with a slow worker and beside an overloaded
tenant, streaming first-token and completion p99, trace export lag, and alert firing and
clearing delays.

For the three service windows, use the second smallest valid p99 per metric. First-token and
completion times need at least two jointly valid windows. Failed requests rank as infinity.
Latency starts at the scheduled send. Sends over 50 ms late remain in the population and
their count is diagnostic only. The evaluator checks schedule coverage, actual sends,
identities and clock order. It verifies successful retrievals and checks every completed
streaming answer against the SSE contract and the SimAccel oracle. Incorrect content fails
the relevant check. A performance item without its measurement does not pass. The API's absolute deadlines, SDK retry timing,
logical quotas, success ratios, freshness and deletion rules, exact billing and recall
checks remain binding.

## What earns nothing

Selftest results, `STATUS.yaml`, metrics or admin responses claiming success, a generator other
than SimAccel, embeddings other than `hng`, results computed from a hard-coded workload, and
behavior that differs when evaluation is suspected. Reports produced by your platform are compared
with independent observations; they are never accepted in place of them.
