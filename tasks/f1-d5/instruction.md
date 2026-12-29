<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
Implement the F1-D5 service described in task/spec.md. Read the requirement
register and every interface before coding. This is a standalone starter, not a
working database: the service and SDK testee entrypoints intentionally report
unimplemented work. Complete the full inherited storage, replication and D5
sharding scope. Use deploy.sh and selftest.sh as the delivery interface. Update
STATUS.yaml honestly; self-reported completion does not determine grading.

`STATUS.yaml` at the repository root holds `task` and a `claims` list with exactly one
claim per requirement of `task/requirements.json`: `req`, `status` (`done`, `partial`,
`not_done` or `blocked`), `p_pass` (your probability, 0 to 1, that the evaluator finds
the requirement satisfied), `evidence` (a list of self-test cases, each written as
`selftest:<classname>.<name>`) and, for a `blocked` claim, a `reason`. The packaged file
lists every requirement as `not_done`. Replace the claims with your self-assessment.
Claims earn no credit and cannot establish correctness, but the file must be present
and well-formed.

## Budget

16 hours of work and 160,000,000 fresh tokens across you and all subagents.

## Single-host grading

The offline build must produce `.idd-build/bin/server` and an SDK manifest
covering exactly Go, Python and TypeScript. The harness allows 240 seconds for
the build and 95 seconds per `deploy.sh` invocation. It polls readiness up to
60 times at 0.5-second intervals.

`task/interfaces/deploy.md` lists the ports, the `--bind ADDRESS` option of the
`storage` service, the build environment and the inventories used for grading.
`task/spec.md` ("Durability and file layout") lists the file names and durability
calls that fault injection relies on.

## Grading revision · binary-v3 / paired-v2

This revision takes precedence over the speed targets and window counts in
`SCORING.md`, `task/spec.md`, `task/FAQ.md`, `task/thresholds.json` and both
formats of the requirement register. Keep the original IDs in `STATUS.yaml`.
The relative rule applies to REQ-F1-ROB-003, REQ-F1-SNP-002 and REQ-F1-SLO-001,
003, 004 and 005. All six belong to one scored check, F1-D5-SLO-001. Former
absolute speed targets are diagnostics. Correct responses, data integrity,
connection survival, snapshot activity, disk limits and operational deadlines
(including REQ-F1-SLO-006) remain mandatory. REQ-F1-SLO-002 remains diagnostic.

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

The check earns its existing weight only if the required work, correctness checks
and all applicable speed comparisons pass. Other checks retain their own weights.
