<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Scoring contract

The `binary-v3` rubric gives every scored item a PASS or FAIL result.
The capability groups allocate 80 points to functional checks, split equally
within each group. Checks with performance measurements share the remaining 20
points equally, with one performance item per check. Performance points require
all functional checks to pass. Each performance item passes when all applicable
measurements meet its threshold. A test that does not pass earns nothing,
whatever the reason: a wrong result, a failed build, a timeout, or behavior that
was not observed. The other tests keep their points. A submission tree must not
contain symbolic links, sockets, or device files; such a tree scores 0.

The reference must pass correctness. Performance thresholds are based on
95% of the reference performance measured on the same machine and configuration.
Each metric is compared separately. For a higher-is-better metric require
`candidate >= 0.95 * reference`. For a lower-is-better metric require
`candidate * 0.95 <= reference`. There is no weighted compensation.

All 20 mandatory checks keep their functional and coverage requirements for one
authored scenario with seed 82021, combining slowdown and an in-flight billing
restart. The thirteen subtrials run on that deployment after the incident. Every
graded check runs once with one fixed seed, and its result is the result of that
run. A subtrial whose behavior was not observed costs only the checks that
depend on it. The larger burst and gray link are diagnostic plans outside the
automatic acquisition.

The evaluator builds offline, drives real SDKs against its own HTTP server,
then checks signed captures from the topology. It independently verifies
request identity, deadlines, retry budgets, output, actual device work,
stream positions and settlement. Each live handoff must reach a real cut
with a single active original owner. Rejection or failure to produce the
required stream is a functional failure.
The configured workload, request timeouts, protocol retry floors, fault
schedule and observation windows still apply. Driver and observer scheduling
lag is diagnostic.

## Measurements

Times are milliseconds. Rates count useful completions per second. Useful
calls return correct output within the original request budget. Fractions
are unscaled. The following table lists the quantities in each check.

| Check | Higher is better | Lower is better |
| --- | --- | --- |
| S2-REG-001 | | Deployment readiness time |
| S2-SDK-001 | | Mean observed retry wait, maximum deadline-probe reply time |
| S2-GW-001 | | Maximum overload rejection latency |
| S2-GW-002 | | Maximum share routed to the slow device across 10 s windows |
| S2-DL-001 | | Late token fractions with and without live handoff, maximum closure lag after expiry |
| S2-REC-001 | Healthy success fraction, baseline rate, best paired short and long rates | Observed time to recovery within the search window |
| S2-GP-001 | Useful fraction of admissions, interactive and batch rates | p99 first-token latency, token gap and rejection latency |
| S2-LIM-001 | | Maximum delay beyond Retry-After |
| S2-RES-001 | | Maximum time to resumed content, total operation duration |
| S2-FENCE-001 | | Time to prefix, old-owner sampling duration after isolation, first fresh content delay, total operation duration |

First-token latency starts with the request that was admitted, and rejection
latency with the last request of a refused call. The wait before a retry is part
of neither.

Smaller values of the following quantities are raised to these floors, for the
reference and the submission alike. Most floors stand for the resolution of the
measurement. Those of first-token latency and token gap are higher, because both
grow with the number of calls that an engine runs at once. Up to these floors, a
platform does not lose by serving more of the burst than the reference.

| Floor | Quantities |
| --- | --- |
| 50 ms | Deadline-probe reply time, p99 rejection latency, delay beyond Retry-After |
| 100 ms | Overload rejection latency, closure lag, old-owner sampling duration after isolation, p99 token gap |
| 500 ms | p99 first-token latency |
| 1000 ms | Observed time to recovery |
| 0.001 | Late token fractions |

See `task/spec.md` for the paired recovery search. When recovery is unobserved,
the duration is censored at the end of the measured search and the raw record
explicitly reports that outcome. Take the worst observed value across applicable probes.
Rejection p99 exists only if the burst had rejections. The comparison skips it
only if the reference admitted all 4,320 calls of its burst. If the reference
reports a value, the submission must report one too. Missing
measurements cannot establish a performance pass. The native verdict covers
correctness. The supervisor performs the same-machine comparison.
