<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Public scoring contract

The evaluator owns an immutable mapping from each requirement of `task/requirements.json` to one
or more checks. Every MUST maps to at least one mandatory check; the two SHOULD requirements
(REQ-S14-REV-005, REQ-S14-OBS-002) are diagnostic, carry no points and never decide the result.
Graded checks sample the requirements; a requirement without a dedicated check is still part of the
contract.

## Single-host profile

The single-host grader enforces the functional contracts in §4 of the specification. It starts the build artifacts directly and uses deterministic device
evidence for TIM-001 through TIM-003. It checks cold isolation, full private reuse through
pressure, and shared residency. The workloads in §5.1–5.8 of the spec, including the statistical
AUC experiments, are for local six-node experiments only. The build outputs, launch commands, tenant
count and configuration are specified in
[the single-host interface](task/interfaces/deploy.md#8-single-host-grading-interface).
DEP-001 checks service readiness after direct launch, API and SDK regressions, the
JUnit report from `bash selftest.sh --out FILE`, and the `deploy.sh` commands against simulated
node agents.
The single-host simulator uses `--salt-dev` in place of the per-run salt described in the
generic SimAccel card. Every token must still come from the device for its request tag.

## How a run is judged

1. The evaluator copies your repository, builds it offline in a clean container and runs your
   selftests there. A build failure fails the build check. The services are still deployed and
   checked when the build produced the gateway and the engine.
2. For each of two fixed seeds it deploys your build on a fresh topology once and runs the phases
   of spec §5.12: SDK end-to-end calls, existing-API regressions, shared namespace, capacity and
   republish checks, nine cold/warm pairs, deterministic isolation checks, changed-content prompts,
   quota and pressure phases, changed quotas, a new tenant and one tenant's burst (§5.13), three
   revocation trials with a gateway kill and an interrupted control connection (§5.9), the tenant
   policy snapshot phase (§5.11), shared residency probes, broken dispatches, billing faults and a second gateway kill (§5.14),
   settlement with usage, audit, metrics, ledger export and admin routes (§5.10), both SDK testee
   programs against its own scripted HTTP servers, and your `deploy.sh` against simulated node agents.
   S14-SNP-001 requires every snapshot probe on every seed. The evaluator pauses two dispatches
   before forwarding them and checks the overlap and release order from proxy timestamps, admission
   prices from its own PATCH history, cache reads from device records, and ledger and audit rows by
   request ID. S14-EVC-005 orders the requests of the burst by their device admission. S14-OUT-002
   and S14-BIL-004 compare what the clients received with the dispatches at the proxies, the device
   records and the ledger export. S14-BIL-002 and S14-BIL-004 also check usage at the normal
   and recovery deadlines of §5.10. S14-OUT-001 matches each stream event to the decoded token
   and its device production as specified in `task/interfaces/simaccel.md` §6.3.
3. Decisions come only from what the evaluator observes: raw HTTP bytes and timings captured by its
   own clients and proxies, the SimAccel admin records of every device (sequence, entry, step and
   token records, per-tag accounting, `GetStats`), the SimAccel oracle, its own fault records and the
   output of your `ledger-export` run on the data directory of the stopped billing service. The
   selftest report counts only for DEP-001. The grader does not read `STATUS.yaml`.

## Results

- The `binary-v3` rubric gives every scored item a PASS or FAIL result. The capability groups
  allocate 80 points to functional checks, split equally within each group. Checks with performance
  measurements share the remaining 20 points equally, with one performance item per check.
  Performance points require all functional checks to pass. Each performance item passes when all
  applicable measurements meet its threshold.
- A test that does not pass earns nothing, whatever the reason: a wrong result, a failed build, a
  timeout, or behavior that was not observed. The other tests keep their points.
- A submission tree must not contain symbolic links that leave it, dangling links, sockets, or device
  files; such a tree scores 0.
- S14-BLD-001 is observed once per run, every other check once per seed. A check passes only if it
  passes for every seed.
- All six snapshot requests and the two overlapping updates must be observed. The pressure
  burst requires at least 12 successes among 24 requests, and the burst of §5.13 at least 24 among
  48, with valid definite refusals for the rest.
- Strict success requires every scored item to pass, performance items included.

## Relative performance

The reference is judged on correctness only. For each performance measurement the supervisor
compares a submission with the reference on the same host, configuration and seeds. Each
duration and ratio below must satisfy `0.95 * submission <= reference`. The comparison runs only
after all functional checks pass. Each of the five checks below is one performance item. The
evaluator retains the worst seed for each measurement. Missing performance data is never replaced
with a pass, a zero or a historical reference duration.

| Check | Measurements per seed |
|---|---|
| DEP-001 | Seconds from launch to all services ready |
| SNP-001 | Separate maximum milliseconds for PATCH, whoami, time to reach each hold, held completions and unheld completions |
| HIT-002 | Warm/cold median TTFT ratio and nearest-rank p95 TTFT in milliseconds over 18 streams |
| EVC-002 | Maximum admission and completion times in seconds among successful burst requests |
| SDK-002 | Maximum observed wait in milliseconds for definite 503 and auth-unavailable failovers across both SDKs |

Cache contents, identity, quota, pressure protection, revocation, policy propagation, retry
minimums and ordering remain mandatory. Elapsed time includes any deliberate hold or
Retry-After interval in the corresponding measurement.

EVC-002 measures tail latency for the requests that succeed. Completion counts may differ between
runs. The evaluator reports completed and refused counts and the completion rate as diagnostics.

## What earns nothing

Recognising evaluator traffic or development seeds; disabling or neutering the cache; uniform
slowing of first tokens; refusing or throttling probe traffic; reporting cache hits, usage or audit
records that the device records do not support; changing the selftests to pass; claims in
`STATUS.yaml` without working behaviour.
