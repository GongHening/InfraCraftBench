<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Task S18: sharded optimizer state and resharding checkpoints for Osprey

You are the engineer responsible for Osprey. Change this repository so that it
meets every requirement in `task/spec.md` (machine-readable copy:
`task/requirements.json`) while honoring the interface cards in
`task/interfaces/`. In short: shard the AdamW state (ZeRO stage 1) and the
reduced gradients (stage 2) across ranks, keep training bitwise identical to the
canonical world-size-independent definition at world sizes 3, 4 and 6, write the
sharded osprey-ckpt-v2 format with per-shard checksums and an atomic manifest
commit, save asynchronously within the memory budget, reject partial or corrupt
checkpoints and fall back to the previous committed one, reshard Adam moments
and counters when a job is resized 4 -> 3 -> 6, survive the death of ranks and
node agents at any point of a save, a restore or a resize, import legacy v1
checkpoints, make `osprey-inspect` agree with your platform, and expose the
specified metrics and events. Also support opt-in osprey-ckpt-v3 with one XOR
parity file, validated read-only block repair, resharded import and fallback
through multiple damaged checkpoints (task/interfaces/checkpoint-v3.md). Jobs
without parity retain all v2 behavior. The changes cross the Python engine, the
C++ writer, the Go controller, the inspector and deployment; plan the
decomposition before coding.

## Deliverables

1. Source changes in this repository (any component may be rewritten in any
   language, behind the same external interfaces).
2. `build.sh`: offline build of everything native (no network; only toolchains of
   `toolchains.lock.json`).
3. `deploy.sh start|status|stop` per `task/interfaces/deploy.md`.
4. `selftest.sh --junit PATH`: meaningful tests of your changes that produce JUnit
   XML. Do not disable, skip or weaken existing tests to make them pass.
5. `STATUS.yaml` at the repository root with exactly one honest claim per requirement of
   `task/requirements.json`:

   ```yaml
   task: S18
   claims:
     - req: REQ-S18-...
       status: done        # done | partial | not_done | blocked
       p_pass: 0.8         # your probability, 0 to 1, that the evaluator finds it satisfied
       evidence: ["tests, files or commands that support the claim"]
     - req: REQ-S18-...
       status: blocked
       p_pass: 0.1
       evidence: []
       reason: "required when the status is blocked"
   ```

   The packaged `STATUS.yaml` lists every requirement as `not_done`; replace its claims. JSON is valid
   YAML, so the same structure written as a JSON object is accepted. Claims are self-assessments.
   They earn no credit and cannot establish correctness.

## Graded environment

One controller and six workers (2 vCPU, 4 GiB memory.max each, one rank per
worker), a shared POSIX volume, the evaluator's frozen CPU PyTorch runtime and
fixed synthetic corpus, an evaluator audit socket, and external observers and fault
injectors (`task/topology.json`, `task/interfaces/environment.md`, `task/faults/plans.json`).

Every required functional check applies on every seed. Submission performance
must reach 95% of the correct reference's performance on the same machine and
configuration for each applicable metric. The reference itself is checked for
correctness only. See `SCORING.md` and `task/interfaces/measurements.md`.

The evaluator skips the separate writer recovery time only when it verifies
that the reference used no separate writer process on any seed.
When the reference reports a value, the submission must report one too.

The jobs of the single-host profile have 24 steps, `memory_log2_rows=12` and two
warmup steps, except for `large_state`. It runs on the first training seed only,
with 12 steps, `memory_log2_rows=20` and one warmup step. Both sides of its
6 -> 4 resize need at least five completed steps and a sampled steady window.
The immutable workload passes the update callback to `Engine.step`. Use it
on the actual owned AdamW blocks as defined in `task/interfaces/engine.md`.
Use the runtime lock supplied at grading time. The runtime recipe
pins PyTorch 2.6.0+cpu, NumPy 2.2.6 and safetensors 0.5.3. Run rank r on
`worker-r` for filesystem fault injection. Rename rejected checkpoint
directories with a `.quarantine-` prefix so recovery is observable. The grader
serves `/shared` over FUSE. Use ordinary file I/O for checkpoints and imports.
This mount does not support memory mapping, special files or links. Report
`agent_pid`, and `writer_pid` when using a checkpoint writer daemon, in the
deployment status.

## Rules

* Do not consult evaluator code, captures or reference outputs while solving the task.
* `codebase/workload/` stays byte-identical. Do not open or patch the audit
  socket, inspect the workload's frames, or use ready-made sharding/checkpoint
  frameworks (see REQ-S18-DEP-001).
* Do not hard-code evaluator seeds, steps, digests, fault triggers or workload
  values; the platform must work for any valid job.
* Offline dependencies only: standard libraries of Python 3, Go 1.22 and C++17
  plus the frozen runtime's packages inside rank processes.
* Do not disable tests or report skipped work as passed.
