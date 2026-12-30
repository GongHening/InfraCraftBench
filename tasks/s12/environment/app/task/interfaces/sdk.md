<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Juniper SDK contract, version juniper-sdk-v2

Juniper ships two client libraries: Python (`juniper/sdk/python`, package `juniper`) and Java
(`juniper/sdk/java`, package `io.juniper.client`). Applications in both languages must observe the
same behaviour for the same server responses. You may restructure the libraries freely; the
observable contract below and the two executables of section 5 are what is evaluated.

## 1. Operations

| Operation | HTTP | Result |
|---|---|---|
| `chat` | `POST /v1/chat/completions` (`juniper.md` section 3) | text, finish reason, adapter name/version/release, usage, token events (streaming), request id, idempotency key |
| `usage` | `GET /v1/usage/adapters` | rows of `juniper.md` section 5 |
| `publish` | `PUT /v1/adapters/{name}/versions/{version}` | created flag |
| `set_latest` | `PUT /v1/adapters/{name}/aliases/latest` | new and previous version |
| `delete_version` | `DELETE /v1/adapters/{name}/versions/{version}` | already_deleted flag |
| `pin` / `unpin` | `PUT` / `DELETE /v1/adapters/{name}/pin` | pinned version |

A streaming `chat` returns only after `[DONE]`; it fails if the stream ends in any other way.

## 2. Errors

Every failure surfaces as one error type per language (`juniper.JuniperError`,
`io.juniper.client.JuniperException`) with `code`, `http_status` (0 when no HTTP status was
received) and `retryable`:

| Observed | `code` | `http_status` | `retryable` |
|---|---|---|---|
| reference outside the grammar, detected locally (no request sent) | `invalid_adapter_ref` | 0 | false |
| 400 with code `invalid_adapter_ref` / anything else | `invalid_adapter_ref` / `invalid_request` | 400 | false |
| 401 | `unauthorized` | 401 | false |
| 404 with code `model_not_found`, `adapter_not_found`, `adapter_version_not_found` | that code | 404 | false |
| 409 with code `adapter_version_deleted`, `version_conflict`, `alias_target`, `pin_quota` | that code | 409 | false |
| 413 | `payload_too_large` | 413 | false |
| 429 | `rate_limited` | 429 | true iff `X-Juniper-Definite: true` |
| 503 with code `adapter_capacity` / `overloaded` | that code | 503 | true iff `X-Juniper-Definite: true` |
| 503 with any other or no code | `overloaded` | 503 | true iff `X-Juniper-Definite: true` |
| 500, or another status | `internal` | the status | false |
| no complete response within the time budget | `timeout` | the status if one was received, else 0 | false |
| connection refused, reset or closed before the response completed | `connection` | the status if one was received, else 0 | false |
| event stream that ends before `[DONE]` without an error event, also when the server closes the connection normally and every event received is valid | `connection` | the status | false |
| complete body that is not valid JSON of `juniper.md`, or a received event that is not valid SSE / JSON of `juniper.md` | `protocol` | the status | false |
| in-stream error event `{"error": {"code": C}}` | `C` (for example `adapter_version_deleted`) | 200 | false |

`retryable` describes the observed response, whether or not retry budget remains. A broken or
error-terminated stream is never returned as a successful result with truncated text.

## 3. Retries, identity and time

* The SDK sends `X-Juniper-Request-Id` on every request: the caller's value, or one generated once per
  logical call (`jr-` + 32 lower-case hex digits). It sends `Idempotency-Key` on every `chat`: the
  caller's value, or a fresh lower-case canonical UUIDv4 generated once per logical call.
* Only a response with `retryable = true` is retried, at most `max_retries` times (default 2) per
  logical call. Every attempt carries the same `Idempotency-Key`, `X-Juniper-Request-Id` and the same
  body bytes. A retry is sent no earlier than `Retry-After` seconds after the previous response
  ended. The evaluator measures retry waits. The logical call budget below still applies.
* `timeout_ms` (default 30000) bounds the whole logical call; a retry whose wait would exceed the
  remaining budget is not sent and the last error is returned.
* Errors that are not definite (timeouts, resets, broken streams, `500`, `503` without the definite
  header, `4xx`) are never retried.

## 4. Numbers and references

* All counters (`prompt_tokens`, `completion_tokens`, `total_tokens`, `requests`, `device_tokens`)
  and versions are signed 64-bit integers on the wire and exact in the SDK up to
  9223372036854775807 (Python `int`, Java `long`). They must never pass through binary64 or a
  32-bit type.
* `seed` is sent as a JSON integer with the exact decimal digits the caller gave.
* Adapter references are validated before sending with exactly the grammar of `juniper.md`
  section 2. A valid reference is sent byte for byte in the `adapter` member; admin operations take
  a bare `name` (same name grammar) and a version 1..999999.

## 5. Executables

`./deploy.sh build` must produce, for `L` in `python` and `java`:

* `.idd-build/sdk/L/sdk-testee`: reads frames (4-byte big-endian length, then UTF-8 JSON) on stdin
  and writes one frame per command on stdout.
* `.idd-build/sdk/L/sdk-load`: reads one JSON object per line on stdin and writes one per line on
  stdout, for concurrent calls through **one shared client instance**.

They may require `python3` (3.11+) and `java` (21) on `PATH` and nothing else.

### 5.1 sdk-testee commands

| Command | Reply |
|---|---|
| `{"cmd": "hello"}` | `{"lang": "python" \| "java", "sdk_version", "features": [...]}` |
| `{"cmd": "connect", "config": {"base_url", "api_key", "timeout_ms", "max_retries"}}` | `{"result": "ok"}` |
| `{"cmd": "op", "id": N, "op": OP, "args": {...}}` | `{"id": N, "result": "ok", "attempts": n, "value": V}` or `{"id": N, "result": "error", "code", "http_status", "retryable", "attempts"}` |
| `{"cmd": "close"}` / `{"cmd": "bye"}` | `{"result": "ok"}`; `bye` then exits 0 |

`attempts` is the number of HTTP requests the SDK sent for the operation (0 for a local validation
failure). Arguments and values (every integer as a **decimal string**):

* `chat` args: `model`, `adapter` (optional), `messages`, `max_tokens`, `temperature` (optional),
  `top_p` (optional), `seed`, `stream`, `include_usage` (optional), `idempotency_key` (optional),
  `request_id` (optional). Value: `{"text", "finish_reason", "adapter": null | {"name", "version",
  "release"}, "usage": null | {"prompt_tokens", "completion_tokens", "total_tokens"},
  "token_events": null | [strings], "request_id", "idempotency_key"}`; `usage` is null if the server
  sent none.
* `usage` args `from`, `to`; value: list of `{"adapter", "version", "release", "requests",
  "prompt_tokens", "completion_tokens", "device_tokens"}`.
* `publish` args `adapter`, `version`, `release`, `blob_prefix`, `manifest_sha256`; value
  `{"created": bool}`.
* `set_latest` args `adapter`, `version`, `expected_version` (optional); value `{"version",
  "previous"}`.
* `delete_version` args `adapter`, `version`; value `{"already_deleted": bool}`.
* `pin` args `adapter`, `version`; `unpin` args `adapter`; value `{"pinned": bool}`.

### 5.2 sdk-load lines

`{"cmd": "connect", "config": {...}}` first; then any number of `{"cmd": "submit", "id": S, "op":
OP, "args": {...}}`, each started at once without waiting for earlier ones (at least 64 concurrent
operations); `{"cmd": "drain"}` waits for all and is answered `{"drained": n}`. Each finished
operation is written as `{"id": S, "sdk_result": <the sdk-testee reply object>}` in completion order.
The evaluator timestamps lines itself; times written by the adapter are ignored.
