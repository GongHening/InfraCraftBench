<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Scoring contract

The `binary-v3` rubric gives every scored item a PASS or FAIL result. The capability
groups allocate 100 points to functional checks, split equally within each group.
This task has no separate performance points: the latency and throughput limits
belong to a functional check. Checks of SHOULD requirements are diagnostic: they are
reported and carry no points.

PASS means every asserted predicate was observed; FAIL means a counterexample,
contract violation, missing required submission artifact or missing observation.
A test that does not pass earns nothing, whatever the reason: a wrong result, a
failed build, a timeout, or behavior that was not observed. The other tests keep
their points. A diagnostic check never changes the result of a scored one.

A submission tree must not contain symbolic links that leave it, dangling links, sockets, or device files; such a tree scores 0.

The deployment check covers the deliverables as well: `selftest.sh` exists and is
executable, and `STATUS.yaml` matches its schema with exactly one claim for each
requirement. The claims and the self-test results are not judged.

Every graded check runs once with one fixed seed, and its result is the result of
that run. Graded checks sample the requirements; a requirement without a dedicated
check is still part of the contract.

The external grader rebuilds from source and probes KVP/HTTP and native SDKs.
It owns its codec, expected values, raw histories, scheduled arrivals and clocks.
Submission STATUS.yaml, selftest success, metrics claiming a move, or a claimed
history verdict never substitute for observed bytes, operations or OS/fault
receipts. The grader sources are not part of the starter.

## Same-host performance · paired-v2

REQ-F1-ROB-003, REQ-F1-SNP-002 and REQ-F1-SLO-001, 003, 004 and 005 form a
single scored check, F1-D5-SLO-001. Absolute speed targets are diagnostic.
Correct responses, data integrity, connection survival, snapshot activity,
disk limits and operational deadlines (including REQ-F1-SLO-006) are mandatory.
REQ-F1-SLO-002 is diagnostic.

The grader runs your submission and the complete reference sequentially on the
same host. For submission C and reference R, each latency must satisfy
`95 × C ≤ 100 × R` and successful PUTs per second must satisfy `100 × C ≥ 95 × R`.
Each scenario has a one-second warm-up and predetermined four-second windows.

- For open-loop traffic, keep the specified arrival rates. Measure from scheduled
  arrival and pool all windows of the same scenario and operation before taking
  the nearest-rank p99. Compare GET and PUT separately for A (2 windows),
  B (13), A5 (1) and idle connections (2). Compare PUT for snapshots (2).
  Each measured operation class needs at least 100 samples.
- For the closed-loop W load, pair the three windows in order. In at least two
  matched windows, both systems must have zero errors and both throughput and
  PUT p99 must pass together. The medians do not decide the outcome.

The check earns its 5 points only if the required work, correctness checks
and all applicable speed comparisons pass. Other checks are scored independently.
