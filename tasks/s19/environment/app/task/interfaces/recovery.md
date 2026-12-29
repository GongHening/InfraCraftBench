<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Failure detection and coordinated recovery (heron-recovery-v2)

All times are evaluator-clock times (`spec.md` section 3). Event visibility is the
first time the evaluator's poller (period at most 100 ms) sees the event through
`GET /v1/jobs/{id}/events`.

## Process groups

Each communication generation of an attempt forms one Gloo process group of world size 4 (rank = stage) for
point-to-point transfers and the end-of-step norm exchange, initialized with
`timeout=datetime.timedelta(seconds=600)`. Additional groups, if any, use the same
timeout. Detection must not rely on this timeout firing. Rendezvous is attempt
scoped: a process of attempt a can never complete initialization with processes
of another attempt. Pass `init_method` and `timeout` to
`torch.distributed.init_process_group` as keyword arguments. The `init_method` URL
is the rendezvous identity the evaluator records: it is the same on the four ranks
of a group and differs between attempts and generations (for example by its port).

## Incident classes

| Fault | Event | Attribution |
|---|---|---|
| stage process killed (any signal exit) | `worker_failed`, reason `process_exit` | the dead stage, its node and attempt, exactly one event |
| stage process frozen (SIGSTOP or cgroup freeze) | `hang_detected`, reason `process_frozen` | `stages` = [frozen stage], `link` null |
| stage link (s, s+1) drops all packets | `hang_detected`, reason `link_stall` | `link` = [s, s+1], `stages` = [s, s+1] |

Measure detection from fault injection to the first observation of the event.

Peer stages that fail as a consequence of an incident (Gloo errors, closed
connections, controlled shutdown) are reported as `peer_aborted` with
`cause_stage`, never as `worker_failed`, and do not form additional incidents.
When a killed stage ends an attempt, each of its three peer stages gets exactly
one `peer_aborted` event of that attempt.
A stall during process-group initialization or the first transfers of an attempt
over a dropped link is a `link_stall` of that link. A slow but working link (added
latency up to 150 ms each way) and long healthy steps (WL-S19-LONG) are not
incidents. Detection must use the stage's real progress (the definition in
`metrics.md`), not a heartbeat thread that keeps running while the stage's main
work is blocked or frozen. `details.wait_for` (SHOULD) lists, for each stage, the
phase it was in, the peer stage it was waiting for and its progress age in
milliseconds at detection time.

## Fencing and relaunch

Except for the split-update incident below, the controller fences the attempt: it emits `attempt_fenced`,
ensures every stage process of the attempt has exited (SIGKILL is acceptable,
including for stopped processes), and only then starts the next attempt. No stage
is ever restarted alone into a running attempt. The next attempt receives a new
`attempt_id` ending in its attempt number (`job-api.md`), runs all four stages, uses a fresh attempt-scoped rendezvous and
restores every stage from the same newest valid committed manifest available at
launch (step-0 initialization when none exists). Processes of a fenced attempt
never publish or delete manifests. With four worker nodes each stage of the next
attempt runs on a worker node; any placement that keeps one stage process per
node is acceptable.

After SIGKILL or SIGSTOP, start a new attempt and complete its first restored
step on all ranks. Both times are measured from injection. After a 75 s link
drop, the first restored step must complete on all ranks once connectivity
returns. Measure its completion from release. The supervisor compares elapsed
times to the matched reference solution.

"First restored step completed" is the latest of the four stages' `step_end`
audit receipts for step `next_step` of the restored manifest in the new attempt.

## Launch idempotency, spacing and budget

Launch requests carry an identity (job, attempt, stage, incarnation) with incarnation zero for the original process; duplicates and retries of
a request already executed must return the existing process rather than start a
second one. At no instant may two stage processes of the same job and stage be
alive, across attempts as well as within one.

Automatic launches of one job are at least 5 s apart; at most 4 automatic
launches may start in any rolling 900 s window. When an incident occurs and a
further automatic launch would exceed the budget, the job becomes FAILED with
`failure_reason` RESTART_BUDGET_EXHAUSTED after the incident, emits
`job_failed`, and no further stage process starts. An incident chain is a
sequence of automatic launches in which no attempt completed 20 consecutive
steps; within a chain the k-th relaunch SHOULD wait at least min(60, 5 x 2^(k-1))
seconds after the previous launch.

## Controller restart

The evaluator may SIGKILL the controller daemon (the `heron-controller` process of
`deploy.md`, reported as `daemon_pid` on the controller node) and run `deploy.sh start` on that node
5 s later. A healthy attempt must continue without a new attempt: stage processes
keep training, the controller adopts the running attempt from durable state and
its agents, job state, events (same `seq` values) and the checkpoint catalog
survive. Checkpoints whose steps completed during the outage must be committed
and reported. The catalog must converge to the retained generations after
restart. Stage processes must keep training during the controller outage.

## Local replacement during a split optimizer update (REQ-S19-REC-008)

This is a separate v2 mode. Whole-attempt fencing, manifest selection and the
usual recovery rules apply to every other incident. In `local_stage` mode
the tested failure is a single process SIGKILL, with a healthy controller,
agents, links and local disks. There is no requirement to interrupt a blocked
collective in place. A job may lose any rank, including the rendezvous host.

1. At each step finish all point-to-point work and the global norm exchange
   before entering AdamW. The evaluator may hold all four calls to AdamW.step
   at an interior step t, release two ranks through their step_end calls, and
   kill one of those two before either call returns. The other two have yet
   to apply the update at the kill. The evaluator then releases the survivors.
   They finish their original local update and emit its normal step_end if
   still pending. These four local results are speculative. Between entering
   AdamW and confirming that all four ranks returned from step_end, use no
   Gloo operation. Do not advance to evaluation, shared checkpoint publication
   for t, or the next step until that confirmation. A worker that failed to
   return cannot count as a confirmation. Use an interruptible control path.
2. One worker_failed for the original rank, node and attempt must be visible
   after the kill. After the original exits start only that rank, once,
   on its original worker (incarnation 1). Keep the same job, attempt_id and
   attempt number, and keep each other process alive with its address space,
   audit connection and PID unchanged. No exec, standby processes or duplicate
   launches. Start the replacement and expose exactly
   one stage_replaced after worker_failed with the same attempt_id and details
   {stage, source_step: t-1, next_step: t}. Emit no peer_aborted, hang_detected,
   attempt_fenced, restart_scheduled or second attempt_started. This counts
   once in heron_restarts_total{reason="worker_failed"} and zero times in
   automatic_launches, which counts whole attempts.
3. Retire the old group on the three survivors. Synchronize re-entry outside
   Gloo, then initialize one new world-size-4 Gloo group with a distinct
   attempt- and generation-scoped init_method URL and timeout 600 s. Use the
   normal torch.distributed init_process_group with keyword arguments
   init_method and timeout, destroy_process_group for teardown, send/isend
   and recv for observed payloads and the unmodified AdamW.step entrypoint.
   No rank may continue on the old group. Emit group_ready and restore(t-1,t)
   on every rank in the new generation, in that order before resuming compute.
4. Use only on-node state (memory or /data/heron) for the complete cut after
   update t-1 and its evaluation. Include optimizer moments, scheduler, feed
   and evaluation generator. Discard partial gradients. Redo the entire
   interrupted step t exactly once on all ranks after the kill. Measure redo
   time through the last new step_end receipt. Do not recompute earlier steps,
   skip the repeated payloads, restore a shared shard, or change any checkpoint
   interval. Each update, including the discarded one, must match the
   single-process reference bitwise. Finish normally with one final evaluation
   and one final checkpoint.
5. WL-S19-LOCAL crosses evaluation at step 39, loses one rank during step 40,
   and evaluates again at the final step 41. The most recent scheduled
   manifest at injection is 31. Never expose a hot snapshot as a checkpoint.
   Outside scheduled shard files limit all additional files on /shared,
   including manifests and coordination metadata, to 1 MiB in aggregate at
   any time for this job. No alternate remote storage of recovery state.
