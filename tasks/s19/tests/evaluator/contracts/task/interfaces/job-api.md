<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Job API (heron-api-v2)

The controller serves HTTP/1.1 JSON on port 7400 of the controller node
(`controller_api` in the topology file). Request and response bodies are UTF-8
JSON objects. Integers are JSON integers (seeds up to 2^63-1 must round-trip
exactly). Times are Unix milliseconds in `*_unix_ms` fields; they are
informational and never used as evaluator clocks. Every request is answered within
3 s.

## Errors

Every non-2xx response has the body `{"error": {"code": CODE, "message": TEXT}}`.

| HTTP | code | When |
|---|---|---|
| 400 | INVALID_SPEC | POST /v1/jobs body is not a valid v1 or v2 specification (including malformed JSON, unknown fields, wrong types, out-of-range values) |
| 400 | INVALID_ARGUMENT | invalid query parameter (for example `limit=0`) |
| 404 | NOT_FOUND | unknown job ID or path |
| 409 | INVALID_STATE | cancel of a SUCCEEDED or FAILED job |
| 413 | INVALID_SPEC | request body larger than 1 MiB |
| 503 | UNAVAILABLE | controller not ready |

A rejected submission creates no job, event, directory or process.

## Endpoints

| Method and path | Success | Body |
|---|---|---|
| POST /v1/jobs | 201 | `{"job_id": "j-<12 hex>", "state": "PENDING"}` |
| GET /v1/jobs | 200 | `{"jobs": [status, ...]}` in creation order |
| GET /v1/jobs/{id} | 200 | status document (`job-status.schema.json`) |
| GET /v1/jobs/{id}/events?after=N&limit=K | 200 | `{"events": [...], "next_after": N' or null}` |
| GET /v1/jobs/{id}/checkpoints | 200 | `{"checkpoints": [{"step", "attempt_id", "manifest", "committed_unix_ms"}, ...]}` |
| POST /v1/jobs/{id}/cancel | 200 | `{"job_id", "state"}` |
| GET /healthz, GET /readyz | 200 | `{"ok": true}` (readyz 503 until ready) |
| GET /metrics | 200 | Prometheus text format 0.0.4 (`metrics.md`) |

Events are returned in ascending `seq` starting after `after` (default 0), at most
`limit` (1..500, default 100) per page; `next_after` is the last returned `seq`
when more events exist and null otherwise. Following `next_after` until null
returns every event exactly once. The checkpoints list contains exactly the
committed, retained manifests in ascending step order; `manifest` is the path
relative to `/shared/ckpt/<job_id>/`.

Jobs run one at a time in submission order; later jobs stay PENDING. States are
PENDING, RUNNING, SUCCEEDED, FAILED and CANCELLED. SUCCEEDED requires the final
checkpoint to be committed and every stage process to have exited. FAILED carries
`failure_reason` (`RESTART_BUDGET_EXHAUSTED` or `INTERNAL`). Cancelling a PENDING
or RUNNING job reaches CANCELLED with no live stage process, at most 2 s after the
cancel response, and starts no further stage process. This also holds while the
job recovers from a failure (`recovery.md`). An answered cancel request survives a
controller restart, and the 2 s then count from the end of `deploy.sh start`.
Cancelling a CANCELLED job returns 200 with unchanged state; cancelling SUCCEEDED
or FAILED returns 409 INVALID_STATE.

`attempt` counts the attempts of a job from 1 (0 before the first), and
`automatic_launches` counts those after the first. The
`attempt_id` of attempt N ends in `-a<N>`, with N in decimal without leading zeros,
and matches `^[A-Za-z0-9._-]{1,64}$`, for example `j-0123456789ab-a1` and then
`j-0123456789ab-a2`. The same value appears in the status document, events,
checkpoints, audit records and `HERON_ATTEMPT_ID`.

## Job specification v2

`job-v2.schema.json` is normative. Example:

```json
{"api_version": "heron/v2", "name": "pp-demo", "seed": 1234, "max_steps": 48,
 "stages": 4, "global_batch": 32, "micro_batches": 6, "seq_len": 128,
 "schedule": "1f1b", "activation_recompute": false,
 "checkpoint": {"interval_steps": 16, "keep_last": 3}}
```

`schedule` defaults to `1f1b` and `activation_recompute` to false. The status
document's `spec` is the normalized v2 form with every default filled in.

The optional v2 field `recovery_mode` accepts `"pipeline"` (whole-attempt
relaunch) or `"local_stage"` (see recovery.md). Omission selects pipeline.
Echo the field in the normalized status spec exactly when supplied. The
local mode requires schedule 1f1b, including the default. Reject local_stage
with gpipe, null, unknown modes and use of recovery_mode in v1 with
INVALID_SPEC. A local replacement leaves attempt, attempt_id and
automatic_launches unchanged. Its stage_replaced event uses events.schema.json.

## Job specification v1 (compatibility)

Legacy submissions validate against `job-v1.schema.json`; `api_version` is either
absent or `"heron/v1"`. They are normalized as follows and then behave exactly
like the resulting v2 job (`api_version` in the status document stays
`heron/v1`):

| v1 field | v2 field |
|---|---|
| name, seed, max_steps, seq_len | unchanged |
| micro_batch_size in {1,2,4,8,16,32} | micro_batches = 32 / micro_batch_size |
| (none) | stages 4, global_batch 32, schedule `1f1b`, activation_recompute false |
| checkpoint_every_seconds (1..86400) | accepted and ignored; checkpoint.interval_steps = 20 |
| keep_last (1..16) | checkpoint.keep_last |

Any other `micro_batch_size`, or a body mixing v1 and v2 fields, is INVALID_SPEC.

## CLI

`codebase/controller/cmd/heronctl` (built to `build/bin/heronctl`) wraps the API:
`heronctl [--api URL] submit FILE | status JOB | events JOB | checkpoints JOB |
cancel JOB`, printing the response JSON. `HERON_API_URL` sets the default URL.
Exit status 0 on 2xx, 2 for 400/413, 3 for 404, 4 for 409 and 1 otherwise.
