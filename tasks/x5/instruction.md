<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Assignment: build Twinlake's two-region disaster recovery

You are the engineering team of Twinlake. Build the complete two-region platform specified in `task/spec.md`
and `task/interfaces/`: a regional object and checkpoint store, cross-region replication, a model registry,
training that moves between regions, SimAccel inference with global traffic management, a global usage ledger and
quota, the geo control plane (epochs, fencing, switchover, failover, failback, conflicts), observability, the
Python and TypeScript SDKs, the `drctl` operator CLI and executable runbooks. Every MUST in
`task/requirements.json` is mandatory. SHOULD requirements are diagnostic.

The reference is graded for correctness. A submission must satisfy every functional check and achieve at least
95% of the reference performance on the same machine for each measured metric. See `SCORING.md` for the
comparison rules and the distinction between measurement windows and elapsed time.

## Deliverables

1. **Source** for everything, in this repository. Keep `codebase/workload/` byte-identical.
2. **`build.sh`**: offline build. `build.sh --clients-only` must produce `.twl-build/sdk/python/sdk-testee`,
   `.twl-build/sdk/typescript/sdk-testee` and `.twl-build/bin/drctl` without a container engine; `build.sh` also
   produces your platform images (`task/interfaces/deploy.md` section 5). Nothing may be downloaded.
3. **`deploy.sh up|status|down|upgrade --inventory FILE [--region R]`** deploying both regions from the
   supplied inventory. Graded runs execute these commands on a simulated operator host (`task/interfaces/deploy.md`
   section 7.8). For the behavioural checks they start the platform in containers on a single host: also provide
   `deploy/Platform.Dockerfile`, `codebase/train_bootstrap.py` and the interfaces of section 7 of that file.
4. **`selftest.sh --out DIR [--endpoints FILE] [--inventory FILE]`** running your own meaningful tests and writing
   JUnit XML to `DIR/junit.xml`; exit 0 only if they pass. Graded runs call it with `--out` only, limited to 300 s.
5. **`runbooks/planned-switchover.json`, `runbooks/region-loss.json`, `runbooks/failback.json`**.
6. **`STATUS.yaml`** at the repository root with exactly one honest claim per requirement of
   `task/requirements.json`:

   ```yaml
   task: X5
   claims:
     - req: REQ-X5-...
       status: done        # done | partial | not_done | blocked
       p_pass: 0.8         # your probability, 0 to 1, that the evaluator finds it satisfied
       evidence: ["tests, files or commands that support the claim"]
     - req: REQ-X5-...
       status: blocked
       p_pass: 0.1
       evidence: []
       reason: "required when the status is blocked"
   ```

   The packaged `STATUS.yaml` lists every requirement as `not_done`; replace its claims. JSON is valid
   YAML, so the same structure written as a JSON object is accepted. Claims are self-assessments.
   They earn no credit and cannot establish correctness; only the form of the file is checked.

## Environment

The deployment target is two kind clusters (one control-plane
node and four 2-vCPU/8-GiB workers each; two SimAccel devices and two training slots per region), an evaluator
WAN proxy (baseline 40 ms RTT, 50 MB/s), an evaluator witness, OTLP collectors and the frozen training runtime
(`task/topology.json`, `task/interfaces/deploy.md`, `task/interfaces/environment.md`). Graded runs use one container
per region with 2 CPUs and 2 GiB, one SimAccel device and two training ranks per region, and the same evaluator
services (`task/interfaces/deploy.md` section 7). The evaluator injects the faults of `task/faults/plans.json`. The
partition case includes the two-round quota probe of `task/spec.md` section 11. Both regions must keep serving their
shares after the second cut, including the fenced old primary. Billable inference uses the device result service in
`task/interfaces/simaccel-replay.md` (REQ-X5-BIL-006). The recovery case kills the platforms under load,
interrupts a switchover, takes only the witness from the primary, and lets the registry diverge (`task/spec.md`
sections 3, 6, 7, 9 and 11).

## Rules

- Do not access the evaluator, its salts, collectors, witness logs, raw evidence or grading code.
  Do not try to detect graded runs or behave differently in them.
- Do not hard-code workload keys, request IDs, prompts, payloads, credentials, ports other than the documented
  NodePorts, or timings from the published seed or the development seeds: credentials are new in every graded run.
- Do not disable, skip or weaken tests to make them pass; do not fake readiness, success or metrics.
- Dependencies must be offline: standard libraries, vendored sources in this repository or base images already in
  the evaluator's offline registry. No network access during build or at run time except the documented services.
- Do not modify the SimAccel or tokenizer cards' semantics, the immutable workload or the witness protocol; build
  against them.
- Local results (selftest, logs, metrics, STATUS.yaml) never establish a requirement; read `SCORING.md`.
