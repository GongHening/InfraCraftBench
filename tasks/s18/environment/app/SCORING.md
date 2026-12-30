<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Public evaluation contract

The `binary-v3` rubric gives every scored item a PASS or FAIL result. The
capability groups allocate 80 points to functional checks, split equally within
each group. Checks with performance measurements share the remaining 20 points
equally, with one performance item per check. Performance points require all
functional checks to pass. Each performance item passes when all applicable
measurements meet their thresholds. If the reference proves that no metric
applies to an item, the remaining items share the 20 points equally.

A test that does not pass earns nothing, whatever the reason: a wrong result, a
failed build, a timeout, or behavior that was not observed. The other tests keep
their points. A submission tree must not contain symbolic links that leave it,
dangling links, sockets, or device files; such a tree scores 0.

The functional checks are the gate checks. Strict success requires every scored
item to pass. Each MUST requirement maps to at least one gate check; the checks
sample the requirements, and a detail without a dedicated check is still part of
the contract. SHOULD requirements are reported as diagnostics and earn no points.

* **Evidence.** The evaluator builds your submission once, deploys it on a fresh
  topology per seed, runs the public plan (`task/faults/plans.json`) with three
  evaluator-chosen seeds, and records process, audit, cgroup memory, file-system,
  API, CLI, event and metric observations itself. It replays the canonical
  training trajectory in an independent single process, parses committed
  checkpoints with its own parser, runs `osprey-inspect` in a sandbox against
  evaluator-generated checkpoints (valid and corrupted), and compares. Logs,
  `STATUS.yaml`, PASS strings and self-reported numbers are never evidence.
* **Bitwise.** Training records and checkpoint contents are compared bitwise;
  there is no numerical tolerance.
* **Results.** A check passes only if all its planned observations were made and
  every one of them passes; a single failed observation fails the check, and so
  does a missing one. A submission that does not build fails every check.
* **Seeds.** All functional obligations apply on every seed, including for the
  reference. Preserve the stated memory budgets, fault injections and causal
  overlap checks.
* **Performance.** The supervisor compares each applicable metric against a
  correct reference run on the same machine and configuration. Submissions
  must reach at least 95% of reference performance. For rates this requires
  `candidate >= reference * 0.95` and for durations `candidate * 0.95 <= reference`.
  The reference is evaluated for correctness only. Skip separate writer
  recovery time only if the evaluator verifies that the reference used
  no separate writer process on any seed. A measured reference time
  requires a submission measurement. See `task/interfaces/measurements.md`
  for the definitions and diagnostic measurements.
* **No credit** for: a faster or leaner platform that diverges from the
  canonical trajectory; checkpoints that are not durable before they are listed;
  restoring from unvalidated checkpoints even if the run happens to finish;
  inspector output that is correct only for your own checkpoints; tests that are
  skipped or weakened.
* **Failures.** The evaluator kills ranks, whole attempts, node agents and writer
  daemons, delays and fails storage requests and damages committed checkpoints.
  It judges a recovery by process, storage and training records, not by the final
  state alone.
* **Parity.** The XOR-001 through XOR-004 gates cover the opt-in v3 path. The
  evaluator independently checks parity bytes and commit ordering, imports a
  damaged read-only state with a separate canonical continuation, combines a
  double erasure with damage to the fallback, and checks all inspector commands
  on independently generated inputs.

`task/faults/plans.json` documents the schedule of every case of the single-host
profile.
