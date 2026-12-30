<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Metrics (heron-metrics-v2)

`GET /metrics` on the controller returns Prometheus text exposition 0.0.4 with a
`# TYPE` line for every family below. Values use base units: seconds and bytes.
Label values are exact: `job_id` is the controller job ID, `stage` is "0".."3",
`state` is a job state name and `reason` a lower-case reason token. Families are
required for the RUNNING job and for every job that has run since the controller
started; other families may be added.

| Family | Type | Labels | Meaning |
|---|---|---|---|
| heron_job_state | gauge | job_id, state | 1 for the job's current state (0 or absent otherwise) |
| heron_attempt | gauge | job_id | current attempt number (1 for the first attempt) |
| heron_restarts_total | counter | job_id, reason | whole-attempt launches and local replacements by cause: `worker_failed` or `hang_detected` |
| heron_hang_detections_total | counter | job_id, reason | hang_detected events by reason `process_frozen` / `link_stall` |
| heron_checkpoint_commits_total | counter | job_id | manifests committed |
| heron_last_committed_step | gauge | job_id | step of the newest committed manifest, -1 if none |
| heron_last_step | gauge | job_id, stage | last step the stage completed in the current attempt, -1 before the first |
| heron_step_duration_seconds | gauge | job_id, stage | duration of that last step on that stage (see below) |
| heron_pipeline_bubble_ratio | gauge | job_id | bubble estimate over the last 10 completed steps |
| heron_stage_memory_peak_bytes | gauge | job_id, stage | peak resident set (VmHWM) of the current stage process, bytes |
| heron_stage_progress_age_seconds | gauge | job_id, stage | seconds since the stage last made progress |

Definitions:

- A stage's step duration for step t is the time from the end of its step t-1
  (its `step_end` call) to the end of step t; for the first step of an attempt it
  is measured from the stage's first compute operation of that step.
- Progress means completing a compute operation, a payload transfer, a process
  group initialization or an optimizer step. A heartbeat from a thread that is
  not blocked with the stage's main work is not progress.
- The bubble estimate uses `pipeline.md`'s formula over the window of the last
  10 steps completed by all stages, using any monotonic clock of the platform:
  busy time per stage is the sum of its forward/backward compute intervals, and
  wall time runs from the end of the step before the window to the end of the last
  step in the window, where a step ends when the last of the four stages ends it.
- Attempt numbers and counters cover the whole life of a job. A controller restart
  does not reset them.
- VmHWM is read from the stage process's `/proc/<pid>/status` and converted from
  kB to bytes (x 1024).

## Evaluator comparison (tolerances)

The evaluator scrapes `/metrics` at least once per second and compares each
scrape with its own observations of the same moment:

| Family | Evaluator value | Tolerance |
|---|---|---|
| heron_step_duration_seconds | audit-clock duration of the stage's step `heron_last_step` | 20% or 0.05 s, whichever is larger |
| heron_pipeline_bubble_ratio | pipeline.md formula for the 10 steps ending at stage 0's `heron_last_step` | 0.05 absolute |
| heron_stage_memory_peak_bytes | VmHWM sampled by the evaluator for the same process | 10% |
| heron_stage_progress_age_seconds | for a SIGSTOP-frozen stage: time since the freeze | value >= elapsed - 2 s while frozen |
| heron_last_committed_step | a published step or -1 before propagation | latest step by quiescence, no regression except during corruption recovery |
| heron_restarts_total | `attempt_started` events after the first and `stage_replaced` events, by cause, at final quiescence | exact |
| heron_job_state, heron_attempt | terminal state and number of attempts at final quiescence | exact |
| heron_hang_detections_total | `hang_detected` events by reason at final quiescence | exact |
| heron_checkpoint_commits_total | `checkpoint_committed` events at final quiescence | exact |

The evaluator compares running attempts after 15 s of stabilization, checks
frozen-stage age during the fault and reads counters and the final committed step
at quiescence. Time from publication to gauge visibility is measured separately.

A stage_replaced event adds one worker_failed restart and leaves heron_attempt
unchanged. Count only accepted updates in the completed-step window. A
discarded split update does not advance the committed step.
