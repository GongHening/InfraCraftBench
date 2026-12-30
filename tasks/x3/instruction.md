<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Task X3: build an online RL post-training platform

Implement `rlpost` as specified in [task/spec.md](task/spec.md) and the interface cards in
`task/interfaces/`: a multi-tenant platform that runs the supplied rollout and trainer
scripts as an online RL loop on kind, with a rollout fleet, an experience buffer with
exactly-once consumption, a staleness-bounded controller, atomic weight publication and
hot swap through the evaluator object store, idempotent reward calls, checkpoint and
resume, quotas, metrics, traces, events, SDKs in three languages and a CLI. You choose
languages and internal decomposition; the public interfaces are fixed.

Support the adaptive two-group prefetch mode in task/spec.md section 5.3 and the
tenant PUT in task/interfaces/platform-api.md. Two paired jobs share a paid
prefetch, then either retain it or tighten the bound to zero. A committed publication
loses its acknowledgment before the trainer and control Pods die. Carry the decision
through restoration, replay the prefix and account for all paid samples in both arms.

In the [tenancy case](task/workload/README.md#tenancy-case), several tenants share
the cluster. The evaluator cancels one job, injects a non-retryable reward error into
another and kills all participant Pods during the run. Stopped jobs must wait for
explicit resumption. Running jobs must recover automatically. Account for every billed
sample and preserve a single lineage per job that an independent replay can reproduce
bit for bit.

## Evaluation

Every mandatory correctness check applies to the reference and the submission.
On the same machine and profile, each measured submission duration multiplied by
0.95 must be no greater than the reference duration. Rollout efficiency must reach
at least 95% of the reference value. See [SCORING.md](SCORING.md#same-host-performance)
for the duration floors, metrics and seed aggregation.

## Deliverables

* The complete source in this repository, buildable offline.
* `build.sh` (`sdk` and `all` modes), `deploy.sh` (`up`, `status`, `down`) and
  `selftest.sh --out DIR [--endpoints FILE]`, which runs your own meaningful tests and
  writes JUnit XML to `DIR/junit.xml`, per task/interfaces/deploy.md.
* `STATUS.yaml` at the repository root (task/interfaces/status.schema.json) with exactly one honest
  claim per requirement of `task/requirements.json`:

  ```yaml
  task: X3
  claims:
    - req: REQ-X3-...
      status: done        # done | partial | not_done | blocked
      p_pass: 0.8         # your probability, 0 to 1, that the evaluator finds it satisfied
      evidence: ["tests, files or commands that support the claim"]
    - req: REQ-X3-...
      status: blocked
      p_pass: 0.1
      evidence: []
      reason: "required when the status is blocked"
  ```

  The packaged `STATUS.yaml` lists every requirement as `not_done`; replace its claims. JSON is valid
  YAML, so the same structure written as a JSON object is accepted. Claims are self-assessments.
  They earn no credit and cannot establish correctness.

## Graded topology

The graded system has the topology of task/topology.json: kind with one
control-plane node and six workers (one 4 vCPU / 8 GiB control node, one 2 vCPU / 8 GiB
trainer node with two trainer slots, four 2 vCPU / 4 GiB rollout nodes with one rollout
slot each), plus evaluator-owned object store, reward service, OTLP collector and audit
collector outside your allocations.

## Rules

* Keep `codebase/workload/` byte-identical. Do not wrap, patch, re-implement or bypass
  its functions, change their inputs, batch samples, or touch the audit socket from
  your own code. The evaluator runs its own copy of these files.
* Do not access the grader, replay, evidence or credentials
  beyond what the inventory hands to `deploy.sh`. Do not hard-code workload keys, job
  IDs, versions, tokens, prompt contents or expected outputs.
* Do not disable, skip or weaken tests to make them pass; do not report self-tests or
  STATUS claims as evidence.
* Offline dependencies only: vendor anything you need; nothing is downloaded during build
  or run.
* SDKs must implement HTTP natively in each language (no subprocess bridges).
* Read SCORING.md before relying on a local result: a green self-test is not a pass.
