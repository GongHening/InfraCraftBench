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
retries included), `C(t)` = 4 x number of `batch` audit records up to `t`. At every
observed event `F(t) - C(t) <= 512`. During a 60 s CPU throttle of all trainer
nodes (5% CPU), each trainer process's RSS may grow by at most 256 MiB over its
value at throttle start. Each worker cgroup's `memory.peak` stays <= 1 GiB in that
case (<= 1.5 GiB anywhere, `deploy.md` budgets elsewhere).

## Worker fault observations

* During each killed worker's outage, observe `wren_worker_up` reach 0 for
  that worker and a `worker_lost` reassignment. Measure seconds from the
  kill to each first observation. Count only that outage, up to the worker's
  restart, the next kill or the end of capture.
* During a worker throttle, observe a `worker_slow` reassignment. Measure
  seconds from throttle start to the first counter increase. Healthy runs
  must record zero such reassignments.

## Mixture windows

For every final trajectory and every phase, every window of 1,024 consecutive
global positions lying inside the phase: `|count_i - 1024 w_i / sum w| <= 2`
for every source `i`.
