<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Assignment: make Halyard's rolling upgrades version-safe

You maintain Halyard (`README.md`). Last week the platform team rolled `sim-7b` from `v1` to `v2`
with the existing controller. During the canary some `v2` answers were wrong because they reused KV
blocks written by `v1`; the prefix-cache hit ratio collapsed; billed tokens drifted 3-11 % away
from what the devices produced; the canary dashboard could not tell `v1` from `v2`; and after the
rollback the hit ratio stayed low. The narrative is an authored scenario, not production telemetry,
and no measurement of this code backs its numbers.

A second incident surfaced after rollback. When clients replayed completed requests, the router
had restarted and the old release was no longer resident. The platform must reproduce each original
response without running the model again, changing the session split or charging the client twice.
The same version may become a canary again in a later rollout.

A third incident happened while on-call restarted services of the edge node and one engine during an
upgrade. Sessions that had been on the new release came back on the old one. The rollout list was
empty, and the rollback that had been accepted never ended. Calls that had finished while billing was
down never reached the bill. Any of these processes may be killed at any moment, also several at once.
The platform must continue from where it was, without an operator repeating a command.

Implement the change request `task/spec.md` and the interface cards it names, across the existing
component boundaries. Keep the public API and the existing behavior covered by
`REQ-S13-REG-001`. You may restructure, rewrite or replace components and change internal
protocols, as long as the documented build artifacts, deployment contract, public and admin APIs,
billing ingest, metrics, SDK operations and testee/load-adapter protocols hold. The code is the
source of truth for what Halyard does today; the incident lists symptoms, not a complete list of
causes.

## Deliverables

- Source in this repository; `build.sh` builds offline into `.halyard-build/` (no downloads; the
  dependency policy is in `toolchains.lock.json`).
- `deploy.sh up|status|down` working on the graded topology through the node agents.
- `selftest.sh --endpoints FILE --out FILE` producing JUnit XML; keep the existing tests, do not
  disable or weaken them; add tests for what you change.
- `STATUS.yaml` at the repository root with exactly one honest claim per requirement of
  `task/requirements.json`:

  ```yaml
  task: S13
  claims:
    - req: REQ-S13-...
      status: done        # done | partial | not_done | blocked
      p_pass: 0.8         # your probability, 0 to 1, that the evaluator finds it satisfied
      evidence: ["tests, files or commands that support the claim"]
    - req: REQ-S13-...
      status: blocked
      p_pass: 0.1
      evidence: []
      reason: "required when the status is blocked"
  ```

  The packaged `STATUS.yaml` lists every requirement as `not_done`; replace its claims. JSON is valid
  YAML, so the same structure written as a JSON object is accepted. Claims are self-assessments.
  They earn no credit and cannot establish correctness.

## Graded topology and resources

One edge node (4 vCPU, 8 GiB) for router, controller and billing; four replicas (2 vCPU, 6 GiB),
each with one SimAccel 0.3 device of 48 GiB HBM, 16-token blocks and 8 adapter slots. Releases
`sim-7b-v1` and `sim-7b-v2` and adapters `support-r5` and `support-r6` come from the BlobStore.
Daemons, BlobStore, node agents and evaluator collectors run outside your CPU limits.

## Rules

- Do not access the grader, evaluator salts, admin sockets, oracle outputs, captures or
  keys. The development device salt tells you nothing about graded outputs.
- Do not hard-code workload prompts, keys, request ids, sessions or seeds, and do not detect the
  evaluator's traffic.
- Every token returned to a client must come from the device for that request; no output caching
  except the idempotent replay that `halyard-api.md` defines.
- Offline dependencies only; no network access during the build.
- Do not disable, skip or weaken tests to make them pass.

The `binary-v3` rubric gives every scored item a PASS or FAIL result. The capability groups allocate
80 points to functional checks, split equally within each group. Checks with performance measurements
share the remaining 20 points equally, with one performance item per check. Performance points require
all functional checks to pass. Each performance item passes when all applicable measurements meet its
threshold.

A test that does not pass earns nothing, whatever the reason: a wrong result, a failed build, a
timeout, or behavior that was not observed. The other tests keep their points.

A functional check passes only if it passes for every applicable plan and seed. Each performance
metric needs at least 95% of the reference performance on the same host and configuration. The
reference itself is graded on correctness alone. See `SCORING.md` for the comparison rules and
measurements.
