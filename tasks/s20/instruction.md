<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Assignment: keep Wren exact across failures and live corpus updates

You maintain Wren, the training data service in this repository. Deliver change
request WREN-CR-31 (`task/spec.md`): after restarts, rescales and data-node
trouble, samples were duplicated or skipped, the source mixture drifted, sample
order was not reproducible, the Python fallback tokenized differently from the
workers, and slow data nodes stalled training. Implement every MUST requirement
of `task/requirements.json` while keeping the existing operational behavior.
A corpus update may take away an old document's keeper status without changing
any bytes in its original shard. Publish B during training, switch sources
independently at epoch boundaries and keep version A readable. A publication has
to stay atomic when proposals compete and when the coordinator dies in the middle
of it. A stale response can have the right sample IDs and valid CRCs. Your loader
must recover across the cut at a different world size, even when the coordinator
is down and all workers are frozen (`task/interfaces/revision.md`). A worker can
look healthy and still hold every trainer up, and a checkpoint that was committed
correctly can be damaged later. The interface cards in `task/interfaces/` are
normative; read all of them before changing code.

## Deliverables

1. Modified source. You may restructure or rewrite any component and change its
   language, provided every external contract holds and builds stay offline.
2. `build.sh`: offline build from a clean checkout (no network, no downloads;
   Rust and Go standard libraries only; Python standard library plus the
   evaluator-provided torch/numpy/safetensors).
3. `deploy.sh` implementing every subcommand of `task/interfaces/deploy.md`, and
   `bin/wren-trainer` honoring the trainer launch contract.
4. `selftest.sh [--endpoints FILE] [--junit PATH]` that runs your tests, including
   live tests against a deployment with `--endpoints`, and writes JUnit XML
   (contract in `task/interfaces/deploy.md`); tests must exercise real behavior.
   Do not skip or weaken existing tests. A test may only be removed together with
   the component that it tests.
5. `STATUS.yaml` at the repository root with exactly one honest claim per requirement of
   `task/requirements.json`:

   ```yaml
   task: S20
   claims:
     - req: REQ-S20-...
       status: done        # done | partial | not_done | blocked
       p_pass: 0.8         # your probability, 0 to 1, that the evaluator finds it satisfied
       evidence: ["tests, files or commands that support the claim"]
     - req: REQ-S20-...
       status: blocked
       p_pass: 0.1
       evidence: []
       reason: "required when the status is blocked"
   ```

   The packaged `STATUS.yaml` lists every requirement as `not_done`; replace its claims. JSON is valid
   YAML, so the same structure written as a JSON object is accepted. Claims are self-assessments.
   They earn no credit and cannot establish correctness.

## Graded environment

One coordinator node (2 vCPU, 4 GiB), four data nodes (1 vCPU, 2 GiB each) and
four trainer nodes (1 vCPU, 4 GiB each), each with local `/data` and `/tmp`, a
shared `/shared` volume, the frozen base dataset read-only at
`/datasets/wren-corpus-v1`, a read-only corpus update that can appear later under
`/run/wren/revision`, and your built tree read-only at `/opt/app`. The
evaluator starts trainer ranks with W in {1, 2, 4} through `bin/wren-trainer`
and injects the fault classes of `task/faults/plans.json`. See
`task/topology.json` and `task/interfaces/deploy.md`.

## Rules

* Keep every file in `task/immutable.json` byte-identical (the trainer, model,
  checkpoint codec, audit client, probes and the task contract).
* Never open, proxy or imitate the audit socket, inspect trainer frames or
  globals, patch modules the trainer uses, or install interpreter start-up hooks
  (`sitecustomize.py`, `.pth` files). Source files you own are scanned
  statically: do not reference the audit socket path or frame/tracing
  introspection APIs in them at all, not even in comments.
* Do not access the grader, its tests or evaluation data while solving the task. Do
  not hard-code dataset-specific values (sample ids, keeper lists, plan ids, shard
  counts or tokens of any particular dataset); everything must be derived from
  the dataset the service is started with.
* Offline dependencies only; no disabled, skipped or weakened tests.
* Pass every functional gate. For each measured performance cost in
  `task/interfaces/measurements.md`, reach at least 95% of the reference
  performance on the same machine and configuration. The evaluator requires
  `0.95 * candidate <= reference` per cost. The reference itself is judged
  on correctness.
