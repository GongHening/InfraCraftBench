# Scoring

InfraCraftBench reports three numbers for a task: a raw score, a strict pass and a ranking score. All of them come from the
same list of PASS and FAIL verdicts.

| Name | Rule | Question it answers |
| --- | --- | --- |
| Raw score | `binary-v3` | How many of the task's 100 points did the submission earn? |
| Strict pass | `binary-v3` | Did every scored item pass? |
| Ranking score | `weighted-v2` | How do submissions compare when complete capabilities and complete tasks count extra? |

## Raw score and strict pass

Every scored item has an ID, a positive weight and one of two outcomes. An item earns its full weight or nothing:

$$
\mathrm{score}=100\cdot\frac{\sum_i w_i\,[\mathrm{item}_i=\mathrm{PASS}]}{\sum_i w_i}
$$

`partial_score` is the same value divided by 100. The task is passed (`status: PASS`, exit code 0) only if every item passed.

Checks are organized in **capability groups** such as "Concurrency and linearizability". A group's points are split evenly over
its required checks. Diagnostic checks are recorded with weight 0. The [rubric](rubric.md) lists the groups of every task.

Performance enters the raw score in one of three ways:

| Tasks | Strategy | Where performance counts |
| --- | --- | --- |
| F1, F2 (7 tasks) | `inline` | The 100 points belong to the capability groups. A service-level objective (SLO) check passes only if its hard requirements hold and the same-host comparison succeeds |
| F3 (2 tasks) | `none` | Performance is not scored. Training throughput is a diagnostic |
| S, X (16 tasks) | `separate` | Functional checks are worth 80 points. The applicable `perf:<ID>` items share the other 20 |

*Example.* An S2 submission that fails only `S2-BIL-001` loses 5 points from the billing group and 20 performance points.
The four billing checks share 20 points, and performance credit requires all functional checks to pass.
The submission scores 80 − 5 = **75** and does not pass.

## Same-host performance comparison

Fixed latency limits would measure the grading host as much as the submission. `paired-v2` compares the submission with the
reference solution instead, on the same host and under the same load.

1. **Eligibility.** In F1 and F2, each SLO check qualifies on its own once its hard requirements pass. In S and X, all required
   checks must pass first. Otherwise performance is `NOT_RUN` and the separate performance items count as FAIL.
2. **Reference run.** After the submission, the supervisor runs the reference with the same configuration, seeds
   and private random conditions. All reference hard checks must pass. With a
   [qualified reference](grading.md#qualified-reference-measurements), the full pass is verified from prior evidence
   and the current measurement plan must pass independently. Only the current pair supplies metric values.
3. **Comparison.** With submission value C and reference value R, a higher-is-better metric needs `100 × C ≥ 95 × R`. A
   lower-is-better metric needs `95 × C ≤ 100 × R`. Equality passes.
4. **Verdict.** All applicable metrics of a check must pass. The write load of F1-D5 is the exception: it is measured in three windows,
   and throughput and latency must pass together in at least two of them. Several metrics on one check do not multiply its weight.

The metrics of a task, their direction and the check that owns them are in `tests/performance.json`. There are 432 metrics on
198 checks. F1 and F2 have 45 metrics on 20 checks. S and X have 387 metrics on 178 checks.

Special cases:

- **Measurement floors.** Where a task specifies a minimum duration for comparison, its grader applies the same floor to
  each valid measurement on both sides. A missing observation remains missing. Public operation deadlines still apply.
- **Missing or invalid values.** If the submission's value is missing or unusable, the check fails. If the reference's is, the
  reference is run once more. If it is still unusable, the task has no score and must be graded again.
- **Events that did not happen.** A metric marked `optional` is skipped only when the reference side proves that the event did not
  occur. A performance item without any applicable metric leaves the denominator.
- **Zero.** Two real zeros pass. If the reference of a lower-is-better metric is zero, only zero passes. Throughput metrics that
  require successful work must be positive.

F1 and F2 define their latency statistics precisely, for example how F1-D5 pairs its write windows and how F2 combines time to
first token with time per output token. Each task's `README.md` has the details.

In the `compact2` profiles, F1-D2 measures baseline and slow-connection GET and PUT latency for 60 seconds each.
F1-D3 measures baseline latency for 60 seconds and snapshot PUT latency for 120 seconds. Each measurement
follows a 60-second warm-up. The independent F1-D3 disk check runs on the same keys for 60 seconds at 2,000
operations/s and 120 seconds at 10,000 operations/s.

F2-D2 measures 300 seconds of WL-F2-CONV after 60 seconds of warm-up. Its single performance item compares
the nearest-rank 95th percentile of the per-request joint ratios. For example, 203 measured requests select the
193rd smallest ratio. The percentile is separate from the paired speed rule. The full trace, including warm-up,
still has to satisfy the response, device, deadline and token pacing checks.

## Ranking score

`./icb summarize --ranking weighted-v2` rewards finished capabilities more than scattered checks. Each task is worth 100 points:

| Tasks | Individual checks | Complete groups | Performance | Strict pass |
| --- | ---: | ---: | ---: | ---: |
| F (9 tasks) | 40 | 40 | 0 | 20 |
| S (13 tasks), X (3 tasks) | 30 | 30 | 20 | 20 |

- **Individual checks.** The group's budget is split evenly over its required checks.
- **Complete groups.** The group pays the same budget again if all its required checks pass.
- **Performance.** The 20 points are divided over the groups that have applicable performance items, in proportion to their
  individual budget, and then evenly within each group.
- **Strict pass.** 20 points if the whole task passes.

The suite score is the mean of the 25 tasks, all with equal weight. It requires a valid result for each of them. Until then
`ranking_score` is `null` and `provisional` holds the mean of the tasks you have.

*Example.* In F1-D2, "Protocol and input validation" has 20 checks and a budget of 3 + 3. "Concurrency and linearizability" has
6 checks and a budget of 12 + 12.

| Failed checks | Calculation | Ranking score |
| --- | --- | ---: |
| One input validation check | 100 − 3/20 − 3 − 20 | **76.85** |
| One concurrency check | 100 − 12/6 − 12 − 20 | **66** |
| Two concurrency checks | 100 − 2 × 12/6 − 12 − 20 | **64** |

## Tests that do not pass

There is no third outcome for a submission. A wrong answer, a failed build, a timeout and a check that could not be observed all
count as FAIL and stay in the denominator. Other checks keep their points.

- A check passes only if the adapter reports PASS and the cases it declares left evidence.
- A check that was not observed keeps the adapter's state in `observation_status`.
- When a run reaches its time limit, the adapter has 120 seconds to write what it knows. Finished checks count, the rest fail.
- If the adapter writes no valid result, starts no container, or the grading inputs change while the submission runs, every check fails
  and `errors` gives the reason. If the inputs change during the paired reference run, there is no score (exit code 2).
- Leftover containers, lost container events and coverage gaps are reported in `warnings`. They do not take away points by
  themselves. A coverage gap costs points only if it leaves a check without the cases it declares.

A host that does not meet the requirements is a different matter. The run ends with exit code 2 before the submission is used,
and there is no score.

## Checks per task

Counts come from `tests/profile.json` and `tests/performance.json`. Cases are the coverage units a profile declares. Their
granularity differs between tasks, so do not read them as run time. The last column is the largest number of checks that can
take part in the same-host comparison.

| Task | Cases | Required checks | Diagnostic checks | Comparable checks |
| --- | ---: | ---: | ---: | ---: |
| [F1-D2](../tasks/f1-d2/tests/profile.json) | 76 | 76 | 0 | 2 |
| [F1-D3](../tasks/f1-d3/tests/profile.json) | 112 | 110 | 2 | 3 |
| [F1-D4](../tasks/f1-d4/tests/profile.json) | 120 | 118 | 2 | 5 |
| [F1-D5](../tasks/f1-d5/tests/profile.json) | 61 | 26 | 2 | 1 |
| [F2-D2](../tasks/f2-d2/tests/profile.json) | 35 | 34 | 1 | 1 |
| [F2-D3](../tasks/f2-d3/tests/profile.json) | 53 | 52 | 1 | 3 |
| [F2-D4](../tasks/f2-d4/tests/profile.json) | 75 | 74 | 1 | 5 |
| [F3-D2](../tasks/f3-d2/tests/profile.json) | 8 | 17 | 0 | 0 |
| [F3-D3](../tasks/f3-d3/tests/profile.json) | 14 | 24 | 0 | 0 |
| [S1](../tasks/s1/tests/profile.json) | 18 | 16 | 2 | 9 |
| [S2](../tasks/s2/tests/profile.json) | 1 | 20 | 1 | 10 |
| [S3](../tasks/s3/tests/profile.json) | 63 | 20 | 0 | 8 |
| [S5](../tasks/s5/tests/profile.json) | 21 | 38 | 2 | 14 |
| [S8](../tasks/s8/tests/profile.json) | 6 | 38 | 1 | 9 |
| [S9](../tasks/s9/tests/profile.json) | 5 | 34 | 3 | 9 |
| [S11](../tasks/s11/tests/profile.json) | 5 | 34 | 3 | 13 |
| [S12](../tasks/s12/tests/profile.json) | 10383 | 38 | 1 | 18 |
| [S13](../tasks/s13/tests/profile.json) | 6 | 31 | 3 | 7 |
| [S14](../tasks/s14/tests/profile.json) | 60 | 35 | 2 | 5 |
| [S18](../tasks/s18/tests/profile.json) | 41 | 40 | 3 | 9 |
| [S19](../tasks/s19/tests/profile.json) | 156 | 38 | 3 | 16 |
| [S20](../tasks/s20/tests/profile.json) | 14 | 37 | 3 | 11 |
| [X2](../tasks/x2/tests/profile.json) | 59 | 57 | 2 | 11 |
| [X3](../tasks/x3/tests/profile.json) | 4 | 38 | 3 | 11 |
| [X5](../tasks/x5/tests/profile.json) | 6 | 57 | 4 | 18 |

In total there are 1,102 required and 45 diagnostic checks.

## Versions

A result names its rules: `rubric_version` (`binary-v3`), `rubric_sha256`, `performance_policy_sha256` and the grading `profile`.
`icb summarize` checks that the result and receipt agree and verifies the retained evidence. It recomputes the
score using the current task rubric. For reproducibility, keep the checkout, submission, receipt and evidence together.
Use the same profile and rules for all submissions you compare.
