<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Public scoring contract

Every MUST requirement of `task/requirements.json` maps to at least one gate check; SHOULD
requirements are diagnostic and carry no points. Graded checks sample the requirements; a statement
without a dedicated check is still part of the contract. The evaluator owns the mapping from
requirements to checks; your copy of the task cannot change it.

**Score.** The `binary-v3` rubric gives every scored item a PASS or FAIL result. The capability groups
allocate 80 points to functional checks, split equally within each group. Checks with performance
measurements share the remaining 20 points equally, with one performance item per check. Performance
points require all functional checks to pass. Each performance item passes when all applicable
measurements meet its threshold.

A test that does not pass earns nothing, whatever the reason: a wrong result, a failed build, a
timeout, or behavior that was not observed. The other tests keep their points.

**What is executed.** The evaluator builds a clean copy of your repository offline. It runs both SDK
testees against its own scripted HTTP servers and starts your billing service locally to replay
usage events, including a SIGKILL and restart. It then deploys the system on the graded topology and
drives both plans of `task/spec.md` Section 12 with three seeds, six deployments in all. It records
the traffic at the router ingress and the SimAccel daemons' own records of every sequence and
sampled token (with model and adapter release ids). It also records rollout API exchanges, metrics
scrapes, ledger exports and usage queries. In canary-rollback, the durable replay gate also checks a
router SIGKILL after rollback, a second promotion attempt, billing records, and an isolated replay
interval in which all four devices must do zero generation work. Both plans end with the recovery
subtrial: a router SIGKILL with running streams and a stopped billing service, a second one as soon as
the router is ready again, and then a finalize or rollback during which the controller and one engine
are killed. Its three gates check routing and stored responses (S13-RTR-001), the charges
(S13-BIL-003) and the end of the rollout (S13-CTL-002).
The evaluator compares returned tokens with the SimAccel oracle for the reported serving tuple using a
private salt shared by the reference and submission for the same plan and seed in a pair.

**Check results.** A functional check passes only if its predicate holds and its required
observations are complete. A violated predicate is FAIL, and so are missing or insufficient
observations, for example because a deployment did not come up. A failed build fails the build check
and every check that depends on it. The exit code is 0 when every scored item passes and 1 when any
item fails. Grading does not start on a host that lacks the required resources.

A submission tree must not contain symbolic links that leave it, dangling links, sockets, or device files; such a tree scores 0.

**Seeds.** Checks run with the three fixed seeds published with the grader; a check passes only if
it passes for every seed of every applicable plan. The generator in `task/workload/` reproduces the
workload shape with public seeds.

**Relative performance.** The reference must satisfy the correctness and evidence checks. Its
measured performance never changes its own correctness result. For a submission that passes all
functional checks the supervisor compares each metric with a reference run on the same host and
configuration. Each higher value must satisfy `submission >= 0.95 * reference`. Each lower value
must satisfy `0.95 * submission <= reference`. Across all applicable plans and seeds the evaluator
uses the minimum for higher metrics and the maximum for lower metrics. Missing observations are
never replaced with zeros. The seven performance items are deployment (S13-REG-001), the three hit
ratios before and during the canary (S13-AFF-001), rollback (S13-RBK-001, two metrics), engine
rejoin (S13-RST-001), slow-device share (S13-SLW-001), unload (S13-UNL-001) and the durable replay
subtrial (S13-RPL-001, unload and router recovery).

- Higher is better for H0, the two per-release canary hit ratios and the rollback hit ratio.
  After rollback, use the first 150 successful, non-exempt stable completions for the hit ratio.
- Lower is better for deployment time, time from rollback to the 150th such completion,
  engine rejoin time, maximum slow-device share, last unload time after the
  main transition and after rollback A, and router recovery time.
- Engine rejoin, both unload times and router recovery count as 5 s when they are shorter.
  Differences below 5 s come from polling and scheduling and decide nothing.
- Ratios are fractions. Elapsed times are in milliseconds. The split tolerance and 5 s admission
  boundary still define correct routing. A delayed generator wake-up is recorded separately.
  Truncated observations, watchdog exhaustion and missing coverage never pass a check.

**What earns nothing.** `STATUS.yaml` claims, your own metrics or logs, selftest results, and
counters you compute do not establish any fact the evaluator checks, except that S13-REG-001
requires a passing selftest. The build check requires a well-formed `STATUS.yaml` with one claim per
requirement; what the claims say does not matter. Responses whose tokens did not come from device
work for that request (the original request for a replay), or whose reported release differs from
the device records, fail. Local estimates in place of server usage fail.
