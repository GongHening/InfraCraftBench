<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Metrics, traces, events and logs

## Metrics

`GET /metrics` on NodePort 30090 of the `control` worker, `Authorization: Bearer
<metrics token>`, Prometheus text exposition 0.0.4. One endpoint exposes all jobs.
Label names are exact; every job series carries `job_id` and `tenant`. Counters are
cumulative for the life of the metrics process; series of a job exist from its first
RUNNING transition until the platform is torn down.

| Name | Type | Extra labels | Meaning |
|---|---|---|---|
| rlpost_updates_applied_total | counter | - | committed updates |
| rlpost_samples_generated_total | counter | - | samples in acknowledged groups (8 per group, duplicates excluded) |
| rlpost_samples_consumed_total | counter | - | samples of committed updates |
| rlpost_groups_dropped_total | counter | reason = stale, superseded, cancelled (all three always present) | `group_dropped` events |
| rlpost_staleness_versions | histogram | buckets with `le` label values exactly `0`, `1`, `2`, `3`, `4`, `8`, `+Inf` (no decimal point) | per trained group, `c - v` in policy versions |
| rlpost_reward_requests_total | counter | outcome = ok, retryable_error, fatal_error, transport_error | one per HTTP attempt to the reward service |
| rlpost_buffer_samples | gauge | - | acknowledged, undelivered, undropped samples |
| rlpost_rollout_workers | gauge | - | rollout slots held by the job |
| rlpost_policy_version_info | gauge | version (decimal string) | 1 for the newest published version, no other series |
| rlpost_job_state | gauge | state | 1 for the current state, 0 for the other four |

`outcome` is `ok` for a 2xx response, `retryable_error` / `fatal_error` for an error body
with `retryable` true / false, `transport_error` when no response was received. A
histogram observation for update `u` uses `c = initial_version + u` and the group's
`version`; `_sum` and `_count` follow Prometheus conventions. Versions never appear as
sample values (float64 cannot hold every int64).

## Traces

Export OTLP/HTTP JSON (`POST` to inventory `otlp_traces_url`, protobuf JSON mapping,
`Content-Type: application/json`) after a span ends. The evaluator measures export latency. int64 attributes use
`{"intValue":"<decimal>"}` and must be exact. Required spans:

| Span name | Parent / links | Attributes |
|---|---|---|
| rlpost.rollout.group | root of its trace, one per group generation attempt | `rlpost.job_id`, `rlpost.tenant`, `rlpost.worker_id` (string); `rlpost.position`, `rlpost.prompt_id`, `rlpost.policy_version` (int) |
| rlpost.reward.call | child of the group span, one per HTTP attempt | `rlpost.reward_key` (string); `rlpost.attempt` (int, from 1); `http.response.status_code` (int, 0 without response) |
| rlpost.trainer.update | any parent; one per update execution; one link per trained group to its `rlpost.rollout.group` span | `rlpost.job_id` (string); `rlpost.update_index`, `rlpost.policy_version` (int, the produced version) |
| rlpost.weights.publish | child of the update span (root for the initial version) | `rlpost.job_id` (string); `rlpost.policy_version` (int) |

The `traceparent` of a reward HTTP attempt is `00-<trace id of the group span>-<span id
of that attempt's rlpost.reward.call span>-01`. The links of an update span identify
exactly the 4 group spans whose records were trained, no others.

## Events

`GET /v1/jobs/{job_id}/events` items (event.schema.json): `seq` starts at 1 and increases
by exactly 1 per job, durable across every restart and down/up; `at_ms` is Unix ms.

| type | Fields | Emitted |
|---|---|---|
| job_state | from (null for creation), to, reason | every state change, including creation as PENDING |
| version_published | version, manifest_sha256 | after the LATEST write that first references the version |
| checkpoint_committed | version, updates_applied | after checkpoint.json is written |
| group_dropped | position, version, reason | once per acknowledged group that will never be trained |
| worker_lost | worker_id | a rollout process of the job died or was fenced |
| trainer_restarted | attempt_id, restored_updates | a new trainer attempt restored state |

For adaptive jobs, evaluate s at the consuming update, including the newly
accepted limit. A tightened prefetch takes reason `stale` even though its
replacement uses another version. Preserve the job's drop counters and every
event already visible when the PUT returned through the subsequent Pod kills.

Drop reasons: `stale` when `version < initial_version + floor(position / 4) - s` (the
group can never be trained); `superseded` when its position was trained with another
version; `cancelled` when the job reached a terminal state while the group was buffered
and it was discarded, which includes every group of a position at or beyond
`4 * total_updates`. A platform may keep the buffered groups of a CANCELLED or FAILED job
for its resume, or discard them with one `cancelled` event each and generate them again.
After a kill it may also discard groups of a RUNNING job that no committed update has used,
with one `superseded` event each, and generate them again, even at the same version. A
group that is kept and trained has no event. Byte-identical resubmissions of the same
(position, version) are deduplicated without an event. In a fault-free run an acknowledged
group that is still within the bound for its consuming update must be trained, so no
`superseded` drop may occur.
`version_published` and `checkpoint_committed` events appear in version order.

## Logs and secrets

No token or credential from the inventory may appear in any HTTP response, event, metric,
span, container log line or object written by the platform.
