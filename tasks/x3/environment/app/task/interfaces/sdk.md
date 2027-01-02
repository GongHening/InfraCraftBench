<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# SDKs, sdk-testee protocol and rlpostctl

## Languages and build

Provide native SDKs (each implementing HTTP itself, no subprocess bridge to another
language) in Python, in one of Go, Rust, Java or C++, and in JavaScript or TypeScript.
`build.sh sdk --out DIR` builds them offline with the toolchains of toolchains.lock.json
into `DIR/<language>/sdk-testee` (language names `python`, `go`, `rust`, `java`, `cpp`,
`javascript`, `typescript`) and builds `DIR/cli/rlpostctl`. Every built SDK is graded.
`DIR/<language>` must be self-contained: its `sdk-testee` runs from a read-only mount of
that directory alone, at a different path, with only `/tmp` writable.
The starters in `codebase/sdk/` were written against the v0 API draft (before int64
versions and the v1 error table) and are not conformant to this card.

## Frames

`sdk-testee` takes no arguments and reads frames on stdin: a 4-byte big-endian length
(1..4194304) followed by that many bytes of UTF-8 JSON. Frames may arrive split across
reads or several per read. It writes exactly one response frame per request frame on
stdout and nothing else.

| Request frame | Response |
|---|---|
| `{"cmd":"hello"}` | `{"lang":"<language>","sdk_version":"1.0.0-dev"}` |
| `{"cmd":"connect","config":{...}}` | `{"result":"ok"}` or a connect error frame |
| `{"cmd":"op","id":N,"op":NAME,"args":{...}}` | result or error frame |
| `{"cmd":"close"}` | `{"result":"ok"}`; later ops are INVALID_STATE until connect |
| `{"cmd":"bye"}` | `{"result":"ok"}`, then exit 0 |

Config keys: `base_url`, `token` (strings, required), `timeout_ms` (default 5000, > 0),
`max_retries` (default 3, at most 10), `backoff_base_ms` (default 100),
`backoff_max_ms` (default 2000), all JSON integers. Unknown keys or invalid values give
`{"result":"error","code":"INVALID_ARGUMENT","retryable":false,"attempts":0,"http_status":0}`.

Inside `args` every integer is a decimal string (including nested job specs and quota
vectors); booleans stay booleans. On HTTP the SDK sends JSON integer literals with all
64 bits. This includes `max_staleness.prefetch_groups` when submitting an adaptive job.
A result frame is `{"id":N,"result":"ok","value":V,"attempts":A,"http_status":S}`
where `V` is the response body with every JSON integer replaced by its exact decimal
string. An error frame is `{"id":N,"result":"error","code":C,"retryable":B,"attempts":A,"http_status":S}`.

| op | args | HTTP |
|---|---|---|
| submit | job, idempotency_key? | POST /v1/jobs |
| get_job | job_id | GET /v1/jobs/{job_id} |
| list_jobs | cursor?, limit?, all_pages? | GET /v1/jobs |
| cancel, resume | job_id | POST /v1/jobs/{job_id}/cancel or /resume, body `{}` |
| versions | job_id, after?, limit?, all_pages? | GET /v1/jobs/{job_id}/versions |
| checkpoints | job_id, after?, limit?, all_pages? | GET /v1/jobs/{job_id}/checkpoints |
| events | job_id, after_seq?, limit?, all_pages? | GET /v1/jobs/{job_id}/events |
| generate | job_id, version ("latest" or integer), prompt_id, sample_index | POST /v1/jobs/{job_id}/generate |
| quota_get | tenant | GET /v1/admin/tenants/{tenant}/quota |
| quota_set | tenant, quota | PUT /v1/admin/tenants/{tenant}/quota |

Path segments and query values are percent-encoded independently (opaque cursors may
contain `+`, `/`, `=`). `all_pages` (default false) follows each returned cursor until it
is null and returns `{"items":[all items],"<cursor field>":null}`; a repeated cursor is
PROTOCOL. Every request carries `Authorization: Bearer <token>`; the token is never
written to stdout or stderr.

## Errors and retries

HTTP errors keep the server's `error.code` and `retryable` exactly and set `http_status`.
Local failures: TIMEOUT and CONNECTION (retryable true, `http_status` 0), PROTOCOL
(retryable false: body not JSON, error body without string `code` and boolean
`retryable`, repeated cursor), INVALID_ARGUMENT (unknown op, unknown or missing argument;
`attempts` 0), INVALID_STATE (op before connect or after close; `attempts` 0).

Retryability comes only from the body's `retryable` (or TIMEOUT/CONNECTION). All ops are
retry-safe. Retry at most `max_retries` times; before attempt n+1 wait at least
`min(backoff_max_ms, backoff_base_ms * 2^(n-1))` ms and at least an integer `Retry-After`
header in seconds. `attempts` counts every HTTP attempt of the logical call, all pages
included. `submit` sends `Idempotency-Key` (the given `idempotency_key`, else an
SDK-generated printable ASCII key of at most 128 bytes) and reuses the same key and the
same body bytes for every retry of the call. Non-retryable errors are never retried.

The evaluator's REQUIRED scripted cases cover split and merged frames, int64 values up to
9223372036854775807 in requests, responses and cursors, every op, all four pagination
routes, 400/404/409/410 classification, 429 QUOTA_EXCEEDED (not retried) versus 429
RATE_LIMITED (retried after Retry-After), 500 with `retryable` true and false, 503
exhaustion, submit key reuse, timeout, malformed JSON, unknown op or argument and op
before connect. Each case runs `sdk-testee` once; it must exit within 60 s. Every SDK must
give identical frames for every case. Each SDK should also be able to submit and follow a
real job on the deployment, which the graded profiles do not check.

## rlpostctl

`rlpostctl --endpoint URL --token-file FILE COMMAND`:

| Command | Output on success |
|---|---|
| `submit SPEC.json [--idempotency-key K]` | Job |
| `get JOB_ID` | Job |
| `list [--limit N] [--cursor C] [--all]` | one page, or all items with `next_cursor` null |
| `cancel JOB_ID`, `resume JOB_ID` | Job |
| `versions JOB_ID [--after V] [--limit N] [--all]` | one page or all items |
| `events JOB_ID [--after-seq S] [--limit N] [--all]` | one page or all items |
| `generate JOB_ID --version V\|latest --prompt-id P --sample-index I` | probe body |

On success stdout holds exactly one JSON document, the response body (integers as exact
JSON integers), and the exit code is 0. An API error exits 1 with stdout empty and one
JSON object `{"code","retryable","http_status"}` on stderr. A usage error exits 2. A
transport failure after the default retry policy exits 3 with
`{"code":"CONNECTION" or "TIMEOUT","retryable":true,"http_status":0}` on stderr.
Every command must exit within 60 s. The whole DIR of `build.sh sdk` is mounted read-only
at a different path when the evaluator runs `DIR/cli/rlpostctl`; only `/tmp` is writable.
