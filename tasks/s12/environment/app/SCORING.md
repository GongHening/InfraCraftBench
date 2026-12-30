<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Public evaluation contract

The `binary-v3` rubric gives every scored item a PASS or FAIL result.
The capability groups allocate 80 points to functional checks, split equally
within each group. Checks with performance measurements share the remaining 20
points equally, with one performance item per check. Performance points require
all functional checks to pass. Each performance item passes when all applicable
measurements meet its threshold.

A test that does not pass earns nothing, whatever the reason: a wrong result, a failed build, a timeout,
or behavior that was not observed. The other tests keep their points.

The submission tree may hold only regular files and directories. A submission tree must not contain
symbolic links, dangling or not, sockets, or device files; such a tree scores 0.

* **Gates.** Every MUST requirement has a gate. Functional correctness and coverage are mandatory.
  SHOULD checks (S12-DEL-002, S12-MET-002) are diagnostics. Performance is compared separately.
* **Seeds.** Behavioural checks run the trial plan of `task/workload/generate.py` with the fixed evaluator
  seed 529177 on a fresh deployment. Development seeds 11, 23 and 37 produce the same kind of plan.
* **Observations.** The evaluator records a check as PASS, FAIL or INCONCLUSIVE; the last means that the
  behavior was not observed, for example because the build failed. Only a PASS earns points. An overall
  functional PASS requires every gate to pass.
* **What is measured.** The evaluator builds your sources offline, runs both SDK executables against
  its own scripted HTTP server, and deploys the system on the graded topology, where an independent
  driver sends the plan's requests and admin operations, injects the faults of `task/faults/plans.json`
  and records raw HTTP bytes, the devices' own token, sequence, Step and load logs, node volumes,
  processes and metrics. Correctness is judged against the SimAccel oracle and device records.
* **Full slots.** EVI-004 is a separate gate. In the preemption phase, the driver
  selects full-length prompts with the deployment oracle before the trial. The grader joins Step entry
  inputs, sequence lifetimes, release residency, sampled positions and raw SSE times across handles.
  Neither a warm-up request nor a queued response satisfies the simultaneous occupancy requirement.
* **Matched performance.** The reference is judged for correctness only. When comparing a submission,
  use the same machine, configuration and seed. Higher success and resident-hit fractions are
  better. Lower durations, token gaps, load frequency, worst adapter gap ratio and slow-device share
  are better. Each metric comes from the specified trial. For each lower-is-better metric
  require `submission * 0.95 <= reference`. For higher-is-better require
  `submission >= 0.95 * reference`. For example, with a 100 ms reference, 105 ms qualifies and
  106 ms falls short.
* **Evidence.** The evaluator may omit a comparison only with evidence from the reference run.
  A reference measurement requires a submission measurement. Zero counts as a measurement.
  Missing measurements never become zero or change the reference's correctness result.

  * Volume-warm TTFT p95 requires at least 30 eligible requests. A smaller reference population
    qualifies for an exemption only with complete snapshot coverage.
  * The adapter gap ratio is exempt when no reference adapter has at least 20 eligible streams
    with token gaps in the steady window.
  * Post-Reset delay is exempt when all affected reference streams delivered every token before Reset.

  Dispatch lag is
  reported separately. An unanswered request or a missing observation costs only the checks that need it.
  Protocol minimum waits, order, fault overlap, accounting and resource limits remain mandatory.
* **Deployment.** S12-REG-001 also covers `deploy.sh status`, lasting readiness and `deploy.sh down`
  (`task/interfaces/deploy.md` section 1).
* **Selftest.** S12-REG-001 requires `selftest.sh --endpoints ... --out ...` to exit 0 after the trial
  and to write JUnit XML with at least one test case and no failure or error (REQ-S12-OPS-001,
  `task/interfaces/deploy.md` section 7). A clean selftest proves no other requirement.
* **`STATUS.yaml`.** S12-BLD-001 requires the file with exactly one claim per requirement.
* **No credit for** what `STATUS.yaml` claims, your own metrics or logs, code comments, or behaviour that
  only appears with development seeds or example keys.
* Local checks cover individual behaviors. The supervisor determines the score from the complete
  trial and the applicable same-host comparisons.
