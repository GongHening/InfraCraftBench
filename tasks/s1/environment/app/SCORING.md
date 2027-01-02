<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Evaluation contract

The `binary-v3` rubric gives every scored item a PASS or FAIL result. The
capability groups allocate 80 points to functional checks, split equally within
each group. Checks with performance measurements share the remaining 20 points
equally, with one performance item per check. Performance points require all
functional checks to pass. Each performance item passes when all applicable
measurements meet its threshold.

A test that does not pass earns nothing, whatever the reason: a wrong result, a failed
build, a timeout, or behavior that was not observed. The other tests keep their points.
A submission tree must not contain symbolic links that leave it, dangling links,
sockets, or device files; such a tree scores 0. The build check also covers the
structure of `STATUS.yaml` given in the instructions.

The evaluator builds from source and owns the workload, virtual disks, witness,
control probes and stopped-volume audits. Every MUST check requires all applicable
seeds. This includes the three load plans and the separate relay, control and interrupt
plans. Malformed responses, lost receipts, unsafe placement or a violated repair budget
fail functional checks, regardless of performance. SHOULD results are diagnostic.

The reference run is judged on correctness alone. The supervisor compares
submissions with a reference run on the same host and profile. For each
lower-is-better metric, `submission * 0.95 <= reference`. For each higher-is-better
metric, `submission >= reference * 0.95`. These conditions include equality.
The adapter emits raw measurements under `performance_metrics`. An unavailable
measurement is omitted and cannot establish a successful comparison. It does
not change the reference's correctness result.

The single-host profile uses the median across all three seeds separately for
each plan and measure. Readiness is timed once in the regression deployment.
The three load plans use a scheduled 200 operations/s and measure the following.

* Lower is better for detection, safe placement and alert firing from incident
  onset, the longest controller disagreement, webhook retry and resolution
  delays, repair duration, recovery time, normalized device read amplification,
  and GET p99 in the baseline, incident and terminal windows.
* Higher is better for successful GETs per second and success fraction in those
  windows, plus the fraction of all healthy operations that succeed.
* Split the final 36 s of the incident into consecutive windows of 6 s and
  30 s. Each window on each seed must have a successful GET, grouped by
  scheduled time. A window of explicit refusals fails even if earlier requests
  succeeded, and so does a window of client timeouts.
  For each measure use the worse of the two observations. Recovery is the
  first successful GET completion on an affected shard for a request scheduled
  after converged isolation and the in-flight drain interval.
* Normalized device read amplification divides device reads per scheduled GET
  during the incident by the baseline rate per scheduled GET. The virtual disk
  counts table reads inside RocksDB lookups of scheduled GET keys. A write
  that looks up the same key can contribute to that count. The per-window
  counts and reads per successful GET are diagnostic.
* GET latency includes all scheduled requests including failures, measured from
  scheduled time through completion. The load client waits at most 1.5 s for each
  response and then records TIMEOUT. Goodput divides successes by window length
  extended through the last completion if necessary. Send lag, canary drift and
  the application-reported read ratio are recorded for diagnosis.

Relay compares foreground request p99, mean write time during the quorum gap,
total synchronous repair and readmission time, and the slower of the two
incidents for detection and safe placement. All are lower-is-better. The control and
interrupt plans have no performance measurements.

The SDK's configured total deadlines are tested as API behavior. The sliding
repair budget limits shared resources. Neither depends on reference speed.
For schedule details see `interfaces/deploy.md`. The development trace is synthetic.
