<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Make Bramble survive a fleet-wide rollout

You maintain Bramble, the system in this repository that distributes model
weights from an origin store to 24 inference nodes. Read the incident report and
change request in [task/spec.md](task/spec.md), the interface cards in
`task/interfaces/`, and [SCORING.md](SCORING.md). Then change the system so that
every MUST requirement in `task/requirements.json` holds, while existing clients,
operators and engines keep working. In particular, two models can pin the
same content under different labels while their canary decisions diverge.
Preserve each model's identity and rollback history across daemon restarts,
and reuse the verified bytes on each node.

All functional gates must pass. On each timed operation, reach at least
95% of reference performance under the same configuration, as defined in
[SCORING.md](SCORING.md).

The evaluator skips the resumed-request delay only when the reference had
already published the required revision at every restart readiness probe.
When the reference reports a value, the submission must report one too.
This rule supersedes the corresponding exception in `SCORING.md`.

This is a legacy codebase, not a solution skeleton. You may restructure it,
replace components or change implementation languages, provided the public
interfaces in the cards, the launch contract and the regression behavior hold.

## Deliverables

* Source code for every component, with an offline `build.sh` (no network; any
  new dependency vendored with its license).
* `deploy.sh` supporting both launch modes of `task/interfaces/deploy.md`, and `stop.sh`.
* `selftest.sh` that runs your tests and writes JUnit XML (`--out FILE`).
* `STATUS.yaml` at the repository root with exactly one honest claim per requirement of
  `task/requirements.json`:

  ```yaml
  task: S9
  claims:
    - req: REQ-S9-...
      status: done        # done | partial | not_done | blocked
      p_pass: 0.8         # your probability, 0 to 1, that the evaluator finds it satisfied
      evidence: ["tests, files or commands that support the claim"]
    - req: REQ-S9-...
      status: blocked
      p_pass: 0.1
      evidence: []
      reason: "required when the status is blocked"
  ```

  The packaged `STATUS.yaml` lists every requirement as `not_done`; replace its claims. JSON is valid
  YAML, so the same structure written as a JSON object is accepted. Claims are self-assessments.
  They earn no credit and cannot establish correctness.

## Budget and environment

The budget is **16 working hours** and **160,000,000 fresh model tokens** across
you and any subagents. The graded topology has one origin and one controller
(2 vCPU, 3 GiB each) and 24 inference nodes (1 vCPU, 1.5 GiB and a 1 GiB cache
volume each) whose links are shaped to 125,000,000 bytes/s per direction;
`task/topology.json` gives the details. For development, use the local launch
mode and the synthetic releases in `task/workload/`.

## Single-host grading

The topology trial runs every role in its own container on one host, and each
node's cache volume is a tmpfs. Its release is about 268 MB (65 blocks). The
node listen address `0.0.0.0:7000` is local to each node. The relays support
node-to-origin, node-to-node, node-to-controller and controller-to-origin
connections. Nodes must initiate contact with `controller_url` to receive announcements. The
controller cannot initiate a connection to a node's listen address in this trial.

## Rules

* Do not access, probe or modify evaluator infrastructure: its proxies, node
  agents, engine probe, keys, evidence or results.
* Do not hard-code release digests, roots, workload bytes, node identities or
  timing of the evaluator's plans; the implementation must handle arbitrary releases.
* Do not delete, skip or weaken existing tests; extend them.
* Offline dependencies only. Standard libraries of Go, Rust, C and Python are
  available; anything else must be vendored in the repository.
* Leave nothing running in the workspace that a clean evaluation would need; the
  evaluator rebuilds and redeploys from a clean copy of your repository.
