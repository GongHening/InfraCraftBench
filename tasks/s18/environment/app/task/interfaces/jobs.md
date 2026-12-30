<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Job API, events and ospreyctl

The controller serves HTTP/1.1 JSON on `controller:8080`. Errors are
`{"error": CODE, "detail": TEXT}` with the status and CODE below. Unknown
routes return 404 `not_found`. Every request is answered within 5 s, whatever the
platform is doing: launching or stopping ranks, validating, recovering or
deleting checkpoints, or waiting for a slow volume.

## Jobs

`POST /v1/jobs` accepts `job.schema.json` (unknown fields are rejected).
The optional checkpoint.parity field accepts only "xor-v1". Import format
"osprey-ckpt-v3" requires that field. Either an unknown scheme or a v3 import
without parity is an invalid_job (400). Selection persists across attempts and
resizes. See checkpoint-v3.md for validation and rejection.
Success: 201 with the job view. A rejected submission creates no job and starts
no process.

| condition | status | error |
|---|---:|---|
| malformed JSON, schema violation, unknown field | 400 | `invalid_job` |
| `world_size` not in {1,2,3,4,6,12} | 400 | `invalid_world_size` |
| `world_size` larger than the healthy workers | 409 | `insufficient_workers` |
| `init_from.path` not below `/shared/osprey/import/` | 400 | `invalid_init_from` |

Job view (`GET /v1/jobs/{id}`, also the 201 body):
`{"id", "state": QUEUED|RUNNING|COMPLETED|FAILED|CANCELLED, "spec",
"world_size" (current attempt, or target during a resize), "attempt": {"id",
"world_size", "resume_step", "nodes", "started_unix_ms"} | null,
"last_completed_step", "last_committed_step", "restarts", "created_unix_ms"}`.
`attempt.nodes` holds one distinct worker id per rank, in rank order.
`resume_step` is the step of the checkpoint or import that the attempt was
launched from, null for canonical initialization. The `id`, `world_size`,
`resume_step` and `nodes` of an attempt never change once returned. A job stays
RUNNING while a failed attempt is replaced. When the view first shows a terminal
state, the checkpoint list, the events and `/metrics` already show the job's
final state.
`GET /v1/jobs` returns `{"jobs": [view, ...]}`. Unknown id: 404 `job_not_found`.

`POST /v1/jobs/{id}/cancel` returns 200 `{"accepted": true|false, "state"}`
(false when already terminal). Ranks stop and the job becomes
CANCELLED within 60 s.

## Resize

`POST /v1/jobs/{id}/resize` with `{"world_size": W}` returns 202
`{"accepted": true, "from": W_old, "to": W}` and performs engine.md's stop,
a stop checkpoint at the last completed step, and a resharded restart at W. It is
accepted at any time while the job is RUNNING. If the current attempt has not
completed a step yet, there is nothing to save: the new attempt restores the
checkpoint that the stopped one restored.

| condition | status | error |
|---|---:|---|
| unknown job | 404 | `job_not_found` |
| W not in {1,2,3,4,6,12} or body invalid | 400 | `invalid_world_size` |
| job not RUNNING | 409 | `job_not_running` |
| W equals the current world size | 409 | `same_world_size` |
| W larger than the healthy workers | 409 | `insufficient_workers` |
| another resize not yet completed | 409 | `resize_in_progress` |

A rejected resize changes nothing and emits no resize event.

## Checkpoints

`GET /v1/jobs/{id}/checkpoints` returns `{"checkpoints": [{"step", "world_size",
"format": "osprey-ckpt-v2" | "osprey-ckpt-v3", "path", "transaction_id", "committed_unix_ms"}, ...]}`
in ascending numeric step order: exactly the committed, retained, not rejected
checkpoints (checkpoint-v2.md rule 4).

## Events

`GET /v1/jobs/{id}/events?after=SEQ` returns `{"events": [...]}` with `seq`
strictly increasing (job-local or global), `type`, integer `at_unix_ms`, a
`detail` object (always present) and `attempt_id`, which is required on
attempt_started and checkpoint_committed and optional elsewhere. The first event
of a job is submitted and the last event of a completed job is completed:

| type | detail |
|---|---|
| submitted | world_size |
| attempt_started | world_size, resume_step (int or null), nodes |
| attempt_failed | reason, rank (int or null) |
| checkpoint_committed | step, world_size, transaction_id, bytes (shards + job-state + v3 parity when present); `attempt_id` and world_size are those of the manifest, also when that attempt has already ended |
| checkpoint_rejected | step, reason (v2/v3 validation code), transaction_id (null only if the manifest yields none) |
| resize_requested | from, to |
| resize_completed | from, to, resumed_step (the step that the new attempt restores, null for canonical initialization) |
| import_rejected | reason |
| completed | final_step |
| failed / cancelled | reason |

## ospreyctl

`bin/ospreyctl [-api URL] submit FILE | list | status ID | cancel ID |
resize ID W | checkpoints ID | events ID` prints the HTTP response body
unchanged on stdout and exits 0 for 2xx, 1 for any other HTTP status and 2 for
usage or transport errors. Without `-api` it uses `http://controller:8080`.
