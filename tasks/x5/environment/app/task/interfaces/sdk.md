<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Twinlake SDKs (Python and TypeScript)

Both SDKs implement one client algorithm (section 4) on top of `geo-api.md`. Their language-level API is yours;
the **testee protocol** of section 6 is fixed, because the evaluator drives both SDKs only through it. The SDKs use
only the standard library of their language (Python >= 3.11; Node >= 22 with the global `fetch`).

## 1. Configuration

| Field | Meaning |
|---|---|
| `seeds` | list of api base URLs used for the first route document and as a last resort |
| `api_key` | tenant credential |
| `timeout_ms` | deadline of one logical call, including all attempts and waits |
| `max_retries` | additional attempts allowed for one logical call (0-10) |
| `backoff_base_ms`, `backoff_max_ms` | exponential backoff bounds |
| `jitter_seed` | seed of the SDK's pseudo-random generator for jitter and weighted choice |

## 2. Identity of a logical call

A logical call is one SDK method invocation. Before its first attempt the SDK fixes, and then sends unchanged on
every attempt in every region: `Idempotency-Key` (the caller's, else a fresh UUIDv4) for mutations and inference;
`X-IDD-Request-Id` (the caller's, else a fresh value) for inference; `traceparent` when the caller supplied one;
the identical body bytes and `X-Content-SHA256`. A retry never creates a new key.

## 3. Route documents

`GET /geo/v1/routes` (`routes.schema.json`). Epochs are decimal strings; compare them as exact unsigned 64-bit
integers (in TypeScript use `bigint`; never `Number`). `ttl_ms` is milliseconds.

- **Bootstrap.** Query the seeds in order; the first valid document is cached at local monotonic time t with expiry
  t + `ttl_ms`.
- **Refresh.** A call that starts at or after the expiry refreshes first: query the cached primary's api URL, then
  the other region's, then the seeds. Adopt the first valid document whose epoch is >= the cached epoch (an equal
  epoch replaces the document and restarts the expiry). A document with a lower epoch is ignored. If no document is
  adopted, keep the cached one; the next refresh attempt happens no earlier than `ttl_ms`/2 later.
- **Rate.** Without invalidation, the SDK refreshes at most once per `ttl_ms`/2.
- **Invalidation.** After 421 REGION_NOT_PRIMARY, 503 REGION_FENCED, 503 NOT_SERVING, 404 VERSION_NOT_IN_REGION,
  or a transport failure towards a region, the cache is invalid and the next attempt refreshes immediately. The
  `primary` and `epoch` members of a 421 body may be used as a hint only if that epoch is higher than the cached one.

## 4. Client algorithm

**Mutations** go to `regions[primary].api[0]` of the current document.

| Outcome of an attempt | Action |
|---|---|
| 2xx | return the value |
| 421 REGION_NOT_PRIMARY, 503 REGION_FENCED | invalidate, refresh, exactly one more attempt in the new primary; if the new primary is the region that just refused, return the error |
| 503 SWITCHOVER_IN_PROGRESS, 429 OVERLOADED | wait max(backoff, `Retry-After-Ms`), then retry in the current primary |
| connection refused (nothing sent) | invalidate, refresh, retry |
| transport failure after the request was sent, 503 UNAVAILABLE, 504 TIMEOUT | wait backoff, retry with the same key in the current primary |
| any other definite error | return the error, no retry |

**Inference and reads** choose a region among those whose entry is serving: for an alias, `aliases[alias][region]`
with `serving: true`; for a pinned ref or any other read, regions with `healthy: true`. The choice is weighted by
`weight` (uniform when all weights are 0) with the SDK's seeded generator.

| Outcome of an attempt | Action |
|---|---|
| 2xx with a complete body | return the value |
| transport failure before any response byte | retry once in the other serving region (no wait) |
| headers or part of the body received, then failure | retry in the same region with the same key (a replay) |
| 503 NOT_SERVING, 404 VERSION_NOT_IN_REGION | invalidate, retry once in the other serving region |
| 503 UNAVAILABLE, 504 TIMEOUT, 429 OVERLOADED | wait (backoff or `Retry-After-Ms`), retry in the same region |
| any other definite error | return the error |

**Budget.** At most `max_retries` attempts after the first; a cross-region failover attempt counts. Backoff before
retry k (k >= 1) is min(`backoff_max_ms`, `backoff_base_ms` x 2^(k-1)) x u with u uniform in [0.5, 1.0) from the
seeded generator; with `Retry-After-Ms` the wait is the larger of both. If the wait would end after the call's
deadline, return the last error immediately. Every attempt's HTTP timeout is the remaining time to the deadline.
The evaluator measures the wait from a SWITCHOVER_IN_PROGRESS response to the next PUT for both SDKs.
The minimum delay requested by the server and the caller's deadline remain mandatory.

## 5. Errors

Errors returned by the SDK carry `code`, `definite`, `retryable`, `http_status` (null for transport errors),
`region` (the region of the last attempt) and `epoch` (from the error body, else the response's `X-Geo-Epoch`,
else null, as a decimal string). Server errors keep the `code` of `geo-api.md` section 2. Local codes:

| `code` | definite | retryable | when |
|---|---|---|---|
| CONNECTION_REFUSED | true | true | no byte of the request was sent |
| CONNECTION_LOST | false | true | the connection failed after the request was sent |
| DEADLINE_EXCEEDED | false | true | the call's deadline passed during an attempt |
| UNEXPECTED_RESPONSE | false | false | a response that is not valid JSON or has an unknown error code |
| NO_ROUTE | true | true | no route document could be obtained |

## 6. Testee protocol (normative)

`build.sh --clients-only` produces `.twl-build/sdk/python/sdk-testee` and `.twl-build/sdk/typescript/sdk-testee`,
executables that read request frames on stdin and write one response frame per request on stdout. A frame is a
4-byte big-endian length followed by that many bytes of UTF-8 JSON (at most 1 MiB). Diagnostics go to stderr.
One testee process holds exactly one client instance created by `configure`.

| Request | Response |
|---|---|
| `{"cmd":"hello"}` | `{"lang":"python"|"typescript","protocol":"twl-sdk-testee-v1","sdk_version"}` |
| `{"cmd":"configure","config":{...section 1...}}` | `{"result":"ok"}` |
| `{"cmd":"op","id":N,"op":OP,"args":{...}}` | `{"id":N,"result":"ok","value":{...},"attempts":[...]}` or `{"id":N,"result":"error","error":{...},"attempts":[...]}` |
| `{"cmd":"close"}` | `{"result":"ok"}`, then exit 0 |

Operations and values (every 64-bit integer as a decimal string):

| OP | args | value |
|---|---|---|
| `put_object` | `namespace`, `key`, `data_b64`, optional `idempotency_key`, `traceparent` | `version_id`, `sha256`, `bytes`, `region`, `epoch` |
| `get_object` | `namespace`, `key` | `data_b64`, `version_id`, `sha256`, `region` |
| `chat` | `model`, `messages`, `max_tokens`, `seed` (decimal string), optional `temperature`, `request_id`, `idempotency_key`, `traceparent` | `text`, `finish_reason`, `usage` {`prompt_tokens`,`completion_tokens`,`total_tokens`}, `served_region`, `served_version`, `request_id`, `idempotency_key` |
| `usage` | none | `requests`, `prompt_tokens`, `completion_tokens`, `cost_nanos` |
| `balance` | none | `initial_nanos`, `cost_nanos`, `balance_nanos` |
| `routes` | none | `epoch`, `primary`, `ttl_ms`, `issued_by` (refreshing first if expired) |

`attempts` lists every HTTP attempt of the call except route-document requests, in order:
`{"region","status":int|null,"transport":null|"refused"|"lost"|"partial"|"timeout"}`. `error` is the object of
section 5. A testee never prints anything else on stdout and never exits before `close` unless stdin ends.
