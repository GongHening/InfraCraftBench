<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Assignment: disaggregate prefill and decode in Fennel

You maintain Fennel, a monolithic inference service (`README.md`). Implement the change request of
`task/spec.md`: split the four engine devices into prefill and decode pools under a serving config,
move the KV of long prompts between devices with `ExportKV`/`ImportKV`, survive link and device
faults, and keep the public API, the outputs, the usage and the billing exactly as they are.
Migrate a live stream off a slow decoder while it keeps generating, even when the first
destination loses its link during the copy (Section 4.12).
Every requirement is listed with its level and observable in `task/requirements.json`.
Pass all required correctness checks. Every graded check runs once with one fixed seed, and its
result is the result of that run. For each measured latency in Section 4.9, achieve at least 95% of
the bundled solution's performance on the same host and configuration
(`0.95 × submission time ≤ reference time`).
For this version, the following rule supersedes the optional comparison rule in Section 4.9.
The evaluator skips the post-fault continuation delay only if it verifies that every affected
reference stream delivered all its content before the fault. When the reference has a measured
delay, the submission must also have one. A delay of zero counts as a measurement.

The repository is a legacy system, not a solution skeleton. Read the code before you trust its
comments, and the interface cards before you change behavior. You may restructure components,
change internal protocols and languages, as long as the interfaces in `task/interfaces/` hold.

## Deliverables (in this repository)

1. Source code of every component, buildable offline by `./build.sh` into `.fennel-build/` with the
   artifacts of `task/interfaces/deploy.md` Section 2.
2. `./deploy.sh` (`build`, `up`, `status`, `down`) and `./selftest.sh`, which runs your regression
   tests against a deployment and writes JUnit XML. Do not delete or disable existing tests; extend
   them.
3. `STATUS.yaml` at the repository root with exactly one honest claim per requirement of
   `task/requirements.json`:

   ```yaml
   task: S11
   claims:
     - req: REQ-S11-...
       status: done        # done | partial | not_done | blocked
       p_pass: 0.8         # your probability, 0 to 1, that the evaluator finds it satisfied
       evidence: ["tests, files or commands that support the claim"]
     - req: REQ-S11-...
       status: blocked
       p_pass: 0.1
       evidence: []
       reason: "required when the status is blocked"
   ```

   The packaged `STATUS.yaml` lists every requirement as `not_done`; replace its claims. JSON is valid
   YAML, so the same structure written as a JSON object is accepted. Claims are self-assessments.
   They earn no credit and cannot establish correctness.

## Graded environment

Five nodes: `gw` (4 vCPU, 8 GiB) for the gateway and the control plane, and `n1` to `n4` (2 vCPU,
6 GiB each), each with one SimAccel 0.3 device of 24 GiB HBM and a fabric link of 12.5 GB/s per
direction. Device limits on exports and imports are set for this task and may be lower than the
SimAccel defaults; read every limit and `block_tokens` from `GetDeviceInfo`. Daemons, the fabric,
the BlobStore and the evaluator's clients run on separate evaluator cores (`task/topology.json`).

## Budget

20 hours of work and 200,000,000 fresh tokens for you and all of your subagents together.

## Rules

- No access to evaluator-owned material: admin sockets, fault controllers, salts, raw evidence,
  oracle outputs, keys. Development devices use the public dev salt; their outputs tell you nothing
  about graded outputs.
- No special-casing of workload keys, request ids, seeds or prompts, and no detection of evaluation
  runs. The grading profile fixes the seed for reproducibility.
- Builds are offline from the submitted files (`toolchains.lock.json`). No inference engines,
  disaggregation frameworks or KV-transfer libraries from outside this repository.
- Do not disable, skip or weaken tests to make them pass.
- KV moves only through the devices' export and import calls; processes on different nodes talk only
  over the network through their own ports.

Read `SCORING.md` for how the result is decided.
