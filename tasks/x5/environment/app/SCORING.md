<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Scoring contract (public)

A submission passes only if it passes all functional gates and the same-machine performance comparison.
There are 73 requirements (69 MUST, 4 SHOULD). Every MUST is covered by a gate. SHOULD requirements are
diagnostic only.

The `binary-v3` rubric gives every scored item a PASS or FAIL result. The capability groups allocate 80 points to functional checks, split equally
within each group. Checks with performance measurements share the remaining 20 points equally, with one performance item
per check. Performance points require all functional checks to pass. Each performance item passes when all applicable
measurements meet its threshold.

A test that does not pass earns nothing, whatever the reason: a wrong result, a failed build, a timeout, or behavior
that was not observed. The other tests keep their points. A submission tree must not contain symbolic links that leave
it, dangling links, sockets, or device files; such a tree scores 0.

## How checks run

- **Local checks** run on a clean offline copy of your repository: `build.sh --clients-only` (stopped after 1200 s),
  the immutable workload digest, both SDK testees against evaluator script servers that simulate two regions
  (`task/interfaces/sdk.md` section 6), `drctl` against scripted admin APIs, and the validity of your runbooks.
- **Script checks** run `selftest.sh`, the full `build.sh` and the `deploy.sh` commands once on a simulated operator host
  (`task/interfaces/deploy.md` section 7.8). `selftest.sh` and the form of `STATUS.yaml` count towards the client build
  check, `build.sh` and `deploy.sh up`, `status` and `down` towards the lifecycle check, the deployed Pods and claims
  towards the placement check, and `deploy.sh upgrade` towards the upgrade check. Each of these checks also has the
  deployment evidence below and passes only if both hold.
- **Deployment checks** run on fresh regional containers (`task/interfaces/deploy.md` section 7) in six case families
  (`steady`, `switchover`, `regionloss`, `partition`, `upgrade`, `recovery`, see `task/faults/plans.json`). The
  evaluator builds the platform image from `deploy/Platform.Dockerfile` and starts, stops, kills, restarts and
  reconfigures the containers itself. Every graded check runs once with one fixed seed, and its result is the result of
  that run. The seed is **11**. The recovery case varies kill offsets, names and request bodies. One kill
  occurs while the device result service holds the last Step reply (see `task/spec.md` section 11).
  Each family uses a fresh deployment, and a check passes only if it passes in every assigned case. The upgrade
  replaces the configuration of west between 60 and 75 seconds after the start of the case and is followed by at least
  180 seconds of observation.
- Evidence is collected by evaluator infrastructure: raw HTTP exchanges at the evaluator's clients, the witness's
  grant log, SimAccel device records, audit records of the immutable workload, WAN proxy connection records,
  container and training placement records, metrics scrapes and OTLP exports, all timed on the evaluator's clock. Responses are
  recomputed with the SimAccel oracle and the run's private salt; training is replayed independently from the seed
  and the original corpus.

## Three-state results

Each check is **PASS** (every predicate holds with its nonempty coverage), **FAIL** (a predicate is violated:
for example a lost acknowledged mutation, an acknowledgment after the epoch changed, a dangling pointer, a wrong
token, a double charge, a lease violation) or **INCONCLUSIVE** (evidence or an evaluator facility is missing).
A failed clean build blocks the checks that depend on it. A gate that is INCONCLUSIVE or blocked earns no credit.

## What earns no credit

- `STATUS.yaml`, logs, metrics or traces you produce as claims, self-test output, or a field such as `"ok": true`
  in any response. The evaluator observes behaviour itself.
- A component that works only in one region, only without faults, or only when the evaluator's timing is gentle.
- Liveness without safety (for example fast failover that acknowledges writes in both regions), or safety without
  progress (for example refusing every write, or never promoting). Checks require observed progress and coverage.
- Behaviour keyed to development seeds, keys, prompts or credentials.

## Same-machine performance

The reference run is judged on correctness. The evaluator records measurements from its own clocks and raw
responses. For each metric it uses the worst value across the applicable cases. A submission must meet both the functional gates and each applicable comparison against the reference on the same machine.

- For duration in seconds, `submission × 0.95 ≤ reference`.
- For a success fraction, `submission ≥ reference × 0.95`.

Timed operations cover client build, SDK retry wait, startup, marker replication and catch-up, write gaps, planned transfers
and drills, automatic promotion, resumed training steps, trace exports, negotiation and recovery from rejected
batches. Inference success is measured separately during WAN partition, switchover, regional and device faults,
and upgrade. In each window at least 80% of the requests must succeed, and the sampling must be complete. Forwarding
overhead and bulk transfer alias delay are diagnostic.

Lease safety, the declared recovery point, accounting, request semantics, route and alert states, and sampling
windows remain functional requirements. A check whose observation is cut short by a watchdog
(`task/interfaces/deploy.md` section 7.5) is inconclusive. Missing performance measurements cannot be replaced with
zero.
