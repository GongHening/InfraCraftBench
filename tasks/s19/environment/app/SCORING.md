<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Scoring

The `binary-v3` rubric gives every scored item a PASS or FAIL result.
The capability groups allocate 80 points to functional checks, split equally
within each group. Checks with performance measurements share the remaining 20
points equally, with one performance item per check. Performance points require
all functional checks to pass. Each performance item passes when all applicable
measurements meet its threshold.

A test that does not pass earns nothing, whatever the reason: a wrong result, a
failed build, a timeout, or behavior that was not observed. The other tests keep
their points.

A submission tree must not contain symbolic links, sockets, or device files
(`task/interfaces/deploy.md`); such a tree scores 0.

Each MUST check must pass on every applicable evaluation seed to earn its
points. SHOULD checks are reported as diagnostics.

## How results are decided

- The evaluator builds your repository offline, deploys it on a fresh isolated
  topology for every run, submits jobs through the public API and injects the
  fault classes of `task/faults/plans.json`. Three fixed seeds select training
  seeds, fault targets and trigger steps; every check is evaluated on each seed
  and a failure on any seed fails the check.
- Evidence is collected by the evaluator: audit records received from the
  immutable client, process and Gloo process-group observations, reconstructed
  stage-link payloads, filesystem operations on the checkpoint volume, cgroup
  memory, events, status, checkpoint lists and metrics as returned by your API.
- Numerical results are compared bitwise with the evaluator's single-process
  reference, which runs the immutable library with the frozen runtime. Committed
  shard bytes and the final model are decoded and compared independently.
- Each check ends PASS or FAIL. INCONCLUSIVE in a report means that a behavior
  was not observed, and it counts as FAIL. A failed build leaves nothing to
  observe, so every check fails. A job that misses its time limit fails the
  checks that use this job.
- Graded checks sample the requirements. A requirement without a dedicated check
  is still part of the contract.

- The split-update gate checks the observed AdamW calls, independent kill
  receipt, stage lifetimes, group identities, paired messages, audit records,
  event order, shared storage and final counters against recovery.md. A job
  that restarts all ranks or replays from its latest manifest in that mode
  fails even if its final model is correct.
- The jobs in which a second event hits a recovery are judged as a whole: a
  recovery that ends with the right model but with an additional attempt, a
  repeated event or a late process fails.

## Performance and correctness

Every mandatory functional requirement applies independently of speed. The
reference run is graded on correctness alone. A timed scoring point passes when a submission achieves at
least 95% of the reference solution's speed for each applicable measurement on the
same machine and configuration. For durations this means
`0.95 * submission_time <= reference_time`. For example, a reference duration of
9.5 seconds allows 10 seconds, while 10.1 seconds misses the performance target.
A wrong fault attribution fails at any speed.

The evaluator reports median observed seconds for startup, cancellation, healthy
jobs, checkpoint publication and cleanup, fault detection and recovery, recovery
after a controller loss and after a second stage loss, budget exhaustion, catalog
propagation, local replacement and redo, event and gauge visibility, and the
steady-state median step. Both runs must have comparable evidence. The supervisor
performs the comparison. The paired training control still checks the complete
trajectory. Bubble ratio is diagnostic.

The evaluator observes by polling and does not reward what it cannot resolve.
Cancellation, crash detection, budget exhaustion, stage replacement and the
visibility of events count as at least 0.5 s, and checkpoint cleanup, catalog
propagation and gauge visibility as at least 1 s, in both runs.

`outage_event_s`, the time until a checkpoint of a controller outage is reported,
is skipped only when the evaluator verifies that the reference committed no
checkpoint during the outage on any seed. When the reference reports a value, the
submission must report one too.

Resource and protocol checks still enforce the 1.5 GiB long-job memory limit,
Gloo configuration, restart spacing, rolling budget, readiness stability, and the
accuracy of published metrics.

## What earns no credit

- `STATUS.yaml`, logs, self-reported metrics, selftest output or success
  messages as proof of behaviour.
- Partial numerical agreement: one differing bit in a parameter digest, loss,
  norm or evaluation fails the trajectory requirements.
- Behaviour that only works for the evaluator's job names, specific seeds or
  micro-batch counts, or that relies on longer Gloo timeouts.
- Shortcuts that bypass the contracts, such as relaying payloads through files,
  restarting a single stage outside the local_stage contract, publishing checkpoints without the manifest
  protocol, or modifying immutable files.
