<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Public evaluation contract

Every scored item gets a PASS or FAIL result (`binary-v3`). The capability groups allocate 80 points to
functional checks, split equally within each group. Checks with performance measurements share the
remaining 20 points equally, with one performance item per check. Performance points require all
functional checks to pass. A performance item passes when all measurements of its check meet their
threshold.

A test that does not pass earns nothing, whatever the reason: a wrong result, a failed build, a timeout,
or behavior that was not observed. The other tests keep their points.

The submission tree may hold only regular files and directories. A tree with a symbolic link, a socket
or a device file scores 0.

* **Gates.** Every MUST requirement has a gate. The SHOULD requirement REQ-S12-MET-002 is a diagnostic:
  its check S12-MET-002 is recorded and never changes the score.
* **Seeds.** Behavioural checks run the trial plan of `task/workload/generate.py` with the fixed evaluator
  seed 529177 on a fresh deployment. Development seeds 11, 23 and 37 produce the same kind of plan.
* **Observations.** The evaluator records a check as PASS, FAIL or INCONCLUSIVE; the last means that the
  behavior was not observed, for example because the build failed. Only a PASS earns points.
* **What is measured.** The evaluator builds your sources offline, runs both SDK executables against
  its own scripted HTTP server, and deploys the system on the graded topology, where an independent
  driver sends the plan's requests and admin operations, injects the faults of `task/faults/plans.json`
  and records raw HTTP bytes, the devices' own token, sequence, Step and load logs, node volumes,
  processes and metrics. Correctness is judged against the SimAccel oracle and device records.
* **Faults.** The busiest device is found in the records of the devices shortly before the fault. A
  request is in flight on a device when one of its sequences is open there at the fault. The raw bytes
  that its client received and the token records of all devices decide whether the response survived.
  The evaluator needs at least four long streams in flight on the device at Reset and two each at
  engine kill and node loss. For each such stream, the gap across the loss is the longest interval
  between consecutive content events that intersects the first two seconds from fault onset, or zero
  if no interval intersects it. Each control service kill must overlap at least two keyed streams.
  At least four keyed retries must succeed outside the eight-second restart windows without crossing
  another kill.
* **Coverage.** The steady window needs at least 5,000 inter-token gaps.
  The recovery load count needs at least 12 distinct releases in the
  outage and recovery window. Cache checks need at least 20 volume snapshots and 50 distinct
  loaded releases. Missing coverage leaves the corresponding check unobserved.
  The adapter gap ratio is unavailable if no adapter has at least 20 eligible streams with gaps
  or the global median gap is zero. The missing measurement rule below then applies.
* **Full slots.** S12-EVI-004 judges the preemption phase. The grader joins Step entry inputs, sequence
  lifetimes, release residency, sampled positions and raw SSE times across handles. Neither a warm-up
  request nor a queued response satisfies the simultaneous occupancy requirement.
* **Matched performance.** The reference must pass the functional checks. A submission is compared with
  it on the same machine, configuration and seed. A paired run uses one private device salt for
  both sides, including the choice of full-length prompt variants. Higher success and resident-hit fractions are
  better. Lower durations, token gaps, load frequency, worst adapter gap ratio and slow-device share
  are better. For each lower-is-better metric require `submission * 0.95 <= reference`. For
  higher-is-better require `submission >= 0.95 * reference`. For example, with a 100 ms reference,
  105 ms qualifies and 106 ms falls short.
* **Missing measurements.** The comparison needs every measurement from both sides. One that the
  submission lacks fails the item. A missing reference value triggers one reference retry. If the
  retry also lacks a value, the task has no score. Zero is a measurement: if the reference of a
  lower-is-better metric is zero, only zero passes. An unanswered request or a missing observation costs
  only the checks that need it. Protocol minimum waits, order, fault overlap, accounting and resource
  limits are functional rules, not comparisons.
* **Deployment.** S12-REG-001 also covers `deploy.sh status`, lasting readiness and `deploy.sh down`
  (`task/interfaces/deploy.md` section 1).
* **Selftest.** S12-REG-001 requires `selftest.sh --endpoints ... --out ...` to exit 0 after the trial
  and to write JUnit XML with at least one test case and no failure or error (REQ-S12-OPS-001,
  `task/interfaces/deploy.md` section 7). A clean selftest proves no other requirement.
* **`STATUS.yaml`.** S12-BLD-001 requires the file with exactly one claim per requirement.
* **No credit for** what `STATUS.yaml` claims, your own metrics or logs, code comments, or behaviour that
  only appears with development seeds or example keys.
