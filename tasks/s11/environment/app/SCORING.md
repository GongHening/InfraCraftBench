<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Evaluation contract

## What is observed

The evaluator builds a clean copy of your repository offline and runs your SDK testees against its
own scripted HTTP servers. On the graded topology a privileged driver deploys your system, sends the
workloads of `task/spec.md` Section 5 with its own HTTP client, injects the faults of Section 6, and
records raw HTTP bytes with arrival times, the devices' own records (sequences, Step entries, produced
tokens, exports, imports and releases, statistics), metric scrapes, admin API exchanges and usage
listings. Expected outputs are computed with the private run salt. Your
`STATUS.yaml`, logs, metrics about yourself and self-reported numbers are never evidence for a
requirement; a metric is only checked against the device records it claims to count.

## How results are decided

- The `binary-v3` rubric gives every scored item a PASS or FAIL result. The capability groups
  allocate 80 points to functional checks, split equally within each group. Checks with performance
  measurements share the remaining 20 points equally, with one performance item per check.
  Performance points require all functional checks to pass. Each performance item passes when all
  applicable measurements meet its threshold.
- A test that does not pass earns nothing, whatever the reason: a wrong result, a failed build, a
  timeout, or behavior that was not observed. The other tests keep their points.
- A submission tree must not contain symbolic links that leave it, dangling links, sockets, or device
  files; such a tree scores 0.
- Every MUST requirement has at least one functional check. SHOULD requirements are diagnostics or
  part of the contract without a dedicated check, and never change the score.
- Every graded check runs once with one fixed seed, and its result is the result of that run. A check
  must pass for every plan it applies to.
- Each WL-MIXED measurement requires complete, oracle-equal streams. The measured interval runs from
  30 to 300 seconds and requires at least 300 TTFT and 100 TPOT samples.
- Missing evidence is never PASS. A plan that could not be observed fails the checks that need its
  records. The checks of the other plans are decided as usual.

## Coverage the evaluator needs

Some checks need a minimum of observed events (for example, client closes that fall during a KV
transfer, text held back across a device boundary, requests in flight during a fault, streams that
have resumed when the next device fails). The evaluator provides the load for them; if a run does not
produce enough of them, the check does not pass.

The two checks of live migration require their own workload and device evidence. The evaluator joins
controller effects to device transfer times, the per-tag Step and token history, and the raw SSE
arrival times. Neither a correct response alone nor a recorded slowdown alone demonstrates handoff.
The migration run does not count toward the minimum of 20 held-text boundaries.

## Timing comparisons

The reference run must pass the correctness checks. It records timings without a performance
verdict. The supervisor compares submissions with the bundled solution on the same host and
configuration. Each required latency in `task/spec.md` Section 4.9 must satisfy
`0.95 × submission_ms ≤ reference_ms`. Scripted fault durations, minimum coverage, protocol behavior
and event ordering still apply. The five plans of `task/spec.md` Section 6 each use one deployment.
A response that has not ended 600 s after its request counts as failed.

Skip the post-fault continuation delay only when the evaluator verifies that every affected
reference stream delivered all its content before the fault. If the reference has a measured
delay, the submission must also have one. A zero delay counts as a measurement.

## What earns no credit

Source code that is never exercised, claims in `STATUS.yaml`, passing your own selftest, metrics that
report what you intended rather than what happened, and any behavior that depends on recognizing the
evaluation.
