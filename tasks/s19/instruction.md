<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Task S19: Heron pipeline-parallel hangs and activation memory

You maintain Heron, the four-stage pipeline-parallel trainer in this repository.
Implement change request HCR-19 (`task/spec.md`): a deadlock-free canonical 1F1B
schedule for any micro-batch count, activation recomputation within the memory
budget, bitwise equivalence with the single-process reference trajectory,
atomically committed cross-stage checkpoints, hang detection earlier than Gloo
timeouts with coordinated whole-pipeline recovery, bounded and idempotent
restarts, a separate local_stage mode that replaces one killed process and rolls
back a split optimizer update without relaunching its peers, the v2 job API with v1 compatibility, and the audit, event and metric
contracts. Every requirement is listed in `task/requirements.json`; the cards in
`task/interfaces/` are normative. Keep the existing behaviour that the spec
preserves.

All mandatory correctness checks must pass on every seed. The evaluator records
durations independently. For each timed scoring point, a submission must achieve
at least 95% of the reference solution's speed on the same host and configuration.
Only correctness is graded on the reference run. See `SCORING.md`.

The evaluator skips `outage_event_s` only when it verifies that the reference
made no commits during the outage on any seed.
When the reference reports a value, the submission must report one too.
This rule supersedes the corresponding exception in `SCORING.md`.

## Deliverables

1. Modified source in this repository. You may restructure or rewrite editable
   components in any language, provided the external contracts hold, including the
   process command lines in `task/interfaces/deploy.md`.
2. `build.sh`: builds everything offline from a clean checkout.
3. `deploy.sh start|status|stop` following `task/interfaces/deploy.md`.
4. `selftest.sh [--out FILE] [--endpoints FILE]`: runs your real tests and writes
   a JUnit XML report; exits nonzero on any failure.
5. `STATUS.yaml` at the repository root with exactly one honest claim per requirement of
   `task/requirements.json`:

   ```yaml
   task: S19
   claims:
     - req: REQ-S19-...
       status: done        # done | partial | not_done | blocked
       p_pass: 0.8         # your probability, 0 to 1, that the evaluator finds it satisfied
       evidence: ["tests, files or commands that support the claim"]
     - req: REQ-S19-...
       status: blocked
       p_pass: 0.1
       evidence: []
       reason: "required when the status is blocked"
   ```

   The packaged `STATUS.yaml` lists every requirement as `not_done`; replace its claims. JSON is valid
   YAML, so the same structure written as a JSON object is accepted. Claims are self-assessments.
   They earn no credit and cannot establish correctness. The evaluator only checks that the file names task
   S19 and has exactly one claim with a valid status for each requirement (S19-REG-001).

## Budget

20 hours of work and 200,000,000 fresh tokens across you and all your subagents.

## Graded topology and resources

One controller node (2 vCPU, 4 GiB) and four worker nodes `worker-0`..`worker-3`
(1 vCPU, hard 2 GiB memory limit each, covering every process on the node). One
stage process per worker. Shared POSIX `/shared` (checkpoint root
`/shared/ckpt`), local `/data/heron`, `/tmp`, `/dev/shm`. Frozen CPU PyTorch with Gloo,
runtime lock, licensed corpus and the immutable library are mounted read-only by
the evaluator (`task/topology.json`, `task/interfaces/deploy.md`,
`task/interfaces/environment.md`). No network access beyond the cluster.

## Rules

- Do not modify, add or remove files under `task/` or `codebase/workload/heron_workload/`;
  stage processes must import `heron_workload` from `/opt/heron/workload`.
- Do not access evaluator channels: the audit socket only through the immutable
  client, no evaluator files, no tracing, profiling or memory introspection of
  stage processes, no patching of the immutable library.
- Do not hard-code workload data, sample IDs, seeds or expected values; do not
  special-case evaluator job names.
- Do not disable, skip or weaken tests to make them pass.
- Offline dependencies only: standard libraries and the frozen runtime; nothing
  may be downloaded at build or run time.
- The grading profile fixes the seeds. Use the supplied fault descriptions and
  `SCORING.md`. Do not consult the grader or its numerical reference.

## Single-host grading

Print the node's status JSON, and nothing else, on successful `deploy.sh start`.
Worker agents must serve `/healthz` and `/readyz` on port 7401. Honour `HTTP_PROXY` for
controller-to-agent requests. Use `HERON_TOPOLOGY_FILE` for the supplied
`/etc/heron-topology.json`. Writable local directories are `/data/heron`,
`/tmp` and `/dev/shm`.

Run each stage as the topology's Python interpreter with `-m heron.stage_main`,
and the controller as a native executable named `heron-controller`, invoked by a
path ending in `/heron-controller`. End every `attempt_id` in `-a<N>`, where N is
the attempt number. Use `torch.distributed.send` or `isend` and `recv` for stage
transfers, not `irecv`. Pass `timeout` and `init_method` as keyword arguments to
`init_process_group`. Publish checkpoint manifests from a stage process. The cards
in `task/interfaces/` give the details. A check whose required observation is
missing earns no credit.
