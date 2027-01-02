<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Measurement card (normative)

All times come from the evaluator: audit records are timestamped by the audit
collector, faults and scrapes by the evaluator driver, all on the same host
monotonic clock. Nothing your processes report is used as a clock.

## Data wait and step time

For rank `r`, step `s`, accumulation `a` of one attempt:
`w(s,r,a) = t(batch) - t(batch_request)` (including batch
processing by the immutable trainer before the batch audit).

* Step data wait `D_s = max_r sum_a w(s,r,a)`.
* Step time `T_s = max_r t(step_end(s,r)) - max_r t(step_end(s-1,r))`, defined only
  when steps `s-1` and `s` were completed by the same attempt (the first step of
  every attempt has no `T_s`).
* Overhead over a step set `S`: `sum_{s in S} D_s / sum_{s in S} T_s`.
* Fault windows select the steps whose `t(step_begin)` (max over ranks) lies in
  the window. Steady-state windows select step numbers.
* p99 is nearest-rank: the value at index `ceil(0.99 n) - 1` of the sorted list.

## Performance comparison

All costs below are lower-is-better. Every scenario runs once with one
fixed seed. For each metric use the maximum over repeated faults or attempts.
A submission must satisfy `0.95 * candidate <= reference` per cost under the
same host configuration. For example, a reference of 95 s permits 100 s,
while 101 s fails that comparison. A functional violation fails independently
of speed. Only correctness determines whether the reference passes.

| Situation | Observation | Costs |
|---|---|---|
| Clean offline build | build operation | elapsed seconds |
| Deployment | conformance `up` through endpoint publication | elapsed seconds |
| Mismatched tokenizer | from worker start to first observed rejection before removal | elapsed seconds |
| Healthy W=4 run | steps [20, 300) | overhead and p99 `D_s` divided by median `T_s` |
| One worker killed | 120 s from each kill | overhead and maximum `D_s` in seconds |
| One worker at 5% CPU | throttle window | overhead and maximum `D_s` in seconds |
| Coordinator killed, down 5 s or 20 s | kill through 60 s after restart | maximum `D_s` in seconds |
| All workers frozen 120 s | freeze through 60 s after thaw | maximum `D_s` in seconds |
| Thaw | from thaw to completion of the first valid fetch started after thaw | elapsed seconds |
| Transport faults | impairment window | maximum `D_s` in seconds |
| Revision | first publication, cold W=2 recovery, all complete steps across attempts | publication seconds, cold recovery seconds and maximum `D_s` in seconds |

For the combined online update case see `revision.md`. Worker detection and
reassignment costs are defined below. Windows specify which events and steps
to observe. Sampling jitter and the optional client histogram discrepancy
are reported only for diagnosis.

Differences below the resolution of the measurement do not count. A cost below
its floor is raised to the floor, for the reference and the submission alike:

| Floor | Costs |
|---|---|
| 0.02 | every overhead |
| 0.05 | p99 `D_s` divided by median `T_s` |
| 0.25 s | every maximum `D_s` |
| 2 s | publication of the revision |
| 5 s | rejection of a mismatched tokenizer, first valid fetch after the thaw |
| 10 s | detection of a killed worker, reassignment after its loss, reassignment of a throttled worker |
| 20 s | deployment |
| 30 s | cold W=2 recovery |
| 120 s | clean offline build |

## Time limits

The evaluator stops waiting after these limits. A check that depends on an
operation that exceeded its limit does not pass; the other checks keep their
results. An expired build limit counts as a failed build.

| Operation | Limit |
|---|---|
| `build.sh` | 3600 s |
| each `deploy.sh` subcommand | 900 s |
| readiness after a restart: `/readyz` and `/v1/plan` return 200, and every running worker answers `/healthz` and a one-sample fetch with 200 | 900 s |
| `/healthz`, `/metrics`, `/v1/workers` and `/v1/tokenize` requests | 10 s |
| `/v1/fetch`, `/v1/plan?include=keepers` and `/v1/samples/{sid}/documents` requests | 30 s |
| `/v1/resolve` requests | 60 s |
| requests that publish or query a revision | 900 s |
| publication scenario: each publication after the competing ones | 60 s plus ten times the duration of the accepted one |
| publication scenario: `/v1/plan` 200 after `start-coord`, then each query about the publication | 120 s, 60 s |
| publication scenario: a waiting loader delivers everything before the boundary | 180 s |
| outage of the coordinator and all workers in the revision job | ends after 240 s at the latest |
| `/healthz` 200 of a worker that was started while the coordinator is down | 60 s |
| first `/v1/plan` answer after a `start-coord` without a durable plan | 70 s |
| one `wrenctl` command / `wren-coord validate` | 30 s / 120 s |
| `selftest.sh` | 1800 s |
| one loader or tokenizer probe | 600 s |
| training without a new step completed by every rank (each scripted fault restarts the count) | 300 s |
| one training scenario | 10800 s |
| all scenarios together | 36000 s |

## Prefetch bound

For each trainer process: `F(t)` = number of sample records received in complete,
validated `200` fetch responses up to `t` (each record counts once per response,
retries included; a response that the relay dropped because the trainer had closed
the connection is not received), `C(t)` = 4 x number of `batch` audit records up to
`t`. Grading checks `F(t) - C(t) <= 512` at every observed event. A local
fallback batch increases `C(t)` by 4. Discarding a validated response leaves
`F(t)` unchanged. Either can make this cumulative difference diverge from the
number of samples still queued. The relay cannot observe discards. The loader
must also bound the number it holds as specified in REQ-S20-BKP-002.

During a 60 s CPU throttle of all trainer nodes (5% CPU), each trainer
process's RSS may grow by at most 256 MiB over
its value at throttle start. Each worker cgroup's `memory.peak` stays <= 1 GiB in
that case (<= 1.5 GiB anywhere, `deploy.md` budgets elsewhere).

## Origin of consumed samples

A consumed sample is *unfetched* when its `batch` audit record precedes every
complete, valid `200` response with that sample id to the same trainer process.
The healthy run has no unfetched sample. In the run with all workers frozen, the
increase of `wren_fallback_samples_total` over the whole run is at least the
number of unfetched samples of all ranks and attempts. To demonstrate progress
through fallback, complete a step on all ranks during the freeze, with all of
its batches consumed in that interval. At least one sample in such a step
must be unfetched. The performance window still extends through 60 seconds
after thaw. In the revision job the counter's
increase from before the outage until the training has ended is at least the
number of unfetched samples of the W=2 attempt.

## Worker fault observations

* The evaluator compares the per-worker `shards` counts in `/v1/workers`
  before and during a loss or throttle. Show the affected worker as `lost`
  with its shards reassigned or `slow` with shards taken over by peers.
  The total must be preserved. Across a coordinator restart recover the
  counts and account for any moves in the reassignment counters.
* During each killed worker's outage, observe `wren_worker_up` reach 0 for
  that worker and a `worker_lost` reassignment. Measure seconds from the
  kill to each first observation. Count only that outage, up to the worker's
  restart, the next kill or the end of capture.
* During a worker throttle, observe a `worker_slow` reassignment. Measure
  seconds from throttle start to the first counter increase. Healthy runs
  must record zero such reassignments.
* In the trainer starvation run the evaluator reads `/v1/workers` once per
  second. From the start of the CPU throttle to the start of the slow path every
  answer shows all workers `up`. The slow path lasts from the end of step 80 to
  the end of step 180. An answer must show the affected worker `slow` before any
  rank completes step 160, and a `worker_slow` reassignment must be observed while
  the slow path lasts. Of the sample records received (as in `F(t)`) in fetches
  that start later than 5 s after this first `slow` answer and before the end of
  the slow path, at most 10% come from the affected worker. After the slow path it
  is reported `up` and serves a complete fetch again before the job ends. From the
  start of the throttle to the end of the job the affected worker is reported only
  as `up` or `slow` and every other worker only as `up`.

## Mixture windows

For every final trajectory and every phase, every window of 1,024 consecutive
global positions lying inside the phase: `|count_i - 1024 w_i / sum w| <= 2`
for every source `i`.
