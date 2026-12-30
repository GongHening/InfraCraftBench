<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# SDKs and the SDK testee protocol, version quarry-sdk-v1

Quarry ships SDKs for Python (3.11+), TypeScript on Node.js (22+) and Go (1.22+). `clients/`
contains thin raw HTTP clients without retries, sessions or 64-bit handling; the SDKs are yours
to build on them (or replace them). The three SDKs must behave identically on the wire and in
their results. The evaluator drives each SDK through a testee executable against its own
scripted HTTP server; no SDK source is inspected.

## 1. Client configuration

`base_url`, `api_key`, `timeout_ms` (default 10000), `max_retries` (default 2), `backoff_base_ms`
(default 100), `backoff_max_ms` (default 2000), `jitter_seed` (unsigned 32-bit, nonzero; default
random), `session` (default true).

## 2. Operations

| Operation | HTTP | Idempotency-Key |
| --- | --- | --- |
| `ingest(collection, doc_id, text, labels, idempotency_key?)` | PUT document | yes |
| `delete(collection, doc_id, idempotency_key?)` | DELETE document | yes |
| `get(collection, doc_id)` | GET document | no |
| `retrieve(query, k?, filter?, idempotency_key?, view?)` | POST /v1/retrieve | yes |
| `answer(question, k?, filter?, template?, max_tokens?, seed?, temperature?, stream?, idempotency_key?, view?)` | POST /v1/answer | yes |
| `usage(from, to)` | GET /v1/usage | no |
| `citation_text(text, start, end)` | none | n/a |
| `compare_versions(a, b)` | none | n/a |

Forward explicit `view` unchanged on either operation and return the `view` value from a
successful body or SSE meta. A later request omitting `view` must remain live, and its result
has no `view` field. Session handling remains enabled independently. The testee uses the same
optional argument and result field.

Keyed operations send `Idempotency-Key`: the caller's key, or a fresh random UUIDv4 (lower-case,
36 characters) generated once per logical operation. Every attempt of one logical operation
sends the same key, the same `X-Quarry-Request-Id` (a fresh UUIDv4 unless given), the same body
bytes and the same `X-Quarry-Deadline-Ms`. Keys are never reused for another operation.

## 3. Deadlines, retries and backoff

`X-Quarry-Deadline-Ms` = Unix milliseconds at the start of the logical operation plus
`timeout_ms`, computed once. The SDK gives up with kind `timeout` when the deadline passes,
while waiting or while reading a response. The deadline limits the whole operation, not a single
wait for data: it also ends a response that keeps arriving in small pieces. The evaluator allows
1.5 s for this. Once a streaming answer has started with status 200, the kind is `stream_error`.

An attempt is **retryable** when (a) the response is an error with `definite=true` and
`retryable=true` (429 RATE_LIMITED, 429 TOKEN_BUDGET_EXHAUSTED, 503 SHARD_UNAVAILABLE, definite
503 UNAVAILABLE), or (b) no complete response head was received (connection refused, reset or
closed before the status line), or (c) the status is 502 or 503 without a Quarry error body. Every
other response is final: other 4xx, 500 INTERNAL, 504, a non-definite error body, and any failure
after a streaming 200 status line (kind `stream_error`).

For retry number n (1-based) the SDK draws U and waits
`wait_ms = max(retry_after_ms, floor(U * min(backoff_max_ms, backoff_base_ms * 2^(n-1))))`, where
`retry_after_ms` is `Retry-After-Ms` (0 if absent). U comes from one xorshift32 state per client
instance, initialized to `jitter_seed` and advanced before each draw:
`x ^= x << 13; x ^= x >> 17; x ^= x << 5` (32-bit wrap), `U = x / 2^32`. A retry happens only if
n <= `max_retries` and the wait ends before the deadline; otherwise the last error is returned.
The actual wait must lie in `[wait_ms, 1.25 * wait_ms + 50 ms]`.

## 4. Sessions

With `session` enabled the client stores the `X-Quarry-Session` value of every 2xx response it
receives (the most recently received one wins) and sends the stored token on every request.
`session_get`, `session_set(token)` and `session_clear` expose it. Tokens are opaque strings of up
to 1024 bytes.

## 5. Results and 64-bit values

Versions, scores and usage units are returned as canonical decimal strings, never as binary64
numbers; JavaScript SDKs parse them with `BigInt` or keep strings. `compare_versions(a, b)`
returns -1, 0 or 1 by integer value. Offsets, ranks, counts and token counts are integers.

`citation_text(text, start, end)` returns the substring of `text` whose UTF-8 encoding is bytes
`[start, end)` of `text`'s UTF-8 encoding. If `start > end`, `end` exceeds the byte length, or
either offset falls inside the encoding of one character, it fails with kind `invalid_offsets`.
Python must not index by code points, TypeScript not by UTF-16 code units, Go not by runes.

Streaming answers return `token_events` (the list of token texts in order), `answer` (their
concatenation), `citations`, `usage` and the other `answer` fields of section 7. The SSE parser must
accept events split at any byte, including inside a UTF-8 character, between `\r` and `\n`, and
inside the blank line that ends an event; lines end in `\n` or `\r\n`.

## 6. Error kinds

| HTTP status and code | Kind |
| --- | --- |
| 400 BAD_REQUEST, INVALID_TEXT, PROMPT_TOO_LONG, INVALID_VIEW | `invalid_request` |
| 400 INVALID_SESSION | `invalid_session` |
| 401 | `authentication` |
| 403 | `permission` |
| 404 any code | `not_found` |
| 409 IDEMPOTENCY_CONFLICT, REPLAY_EXPIRED, CONFLICT, VIEW_LIMIT | `conflict` |
| 409 QUOTA_EXCEEDED | `quota_exceeded` |
| 413 | `payload_too_large` |
| 429 any code | `rate_limited` |
| 500 | `internal` |
| 502, 503 | `unavailable` |
| 504, or the SDK's own deadline | `timeout` |
| no response after the last attempt | `connection` |
| failure after a streaming 200 | `stream_error` |
| unparseable response | `protocol` |

The result also carries the server `code` (empty string when there was none) and `retryable`,
true only for case (a) of section 3.

## 7. Testee protocol

Build output `.quarry-build/sdk/<python|typescript|go>/sdk-testee`. The evaluator starts it with
no arguments and exchanges frames on stdin/stdout: a 4-byte big-endian length followed by that
many bytes of UTF-8 JSON (at most 16 MiB). Requests and responses:

| Request | Response |
| --- | --- |
| `{"cmd":"hello"}` | `{"lang":"python" or "typescript" or "go","sdk_version":"...","features":[...]}` |
| `{"cmd":"connect","config":{...section 1...}}` | `{"result":"ok"}` |
| `{"cmd":"op","id":N,"op":"<operation>","args":{...}}` | `{"id":N,"result":"ok","attempts":A,"value":{...}}` or `{"id":N,"result":"error","kind":"...","code":"...","retryable":bool,"attempts":A}` |
| `{"cmd":"close"}` | `{"result":"ok"}`, then the client is discarded |
| `{"cmd":"bye"}` | `{"result":"ok"}`, then exit 0 |

Operations and `args` use the names of section 2; `session_get`, `session_set` (`token`) and
`session_clear` are operations too. Values: `ingest` returns `{collection, doc_id, version, bytes,
chunks, created}`; `delete` `{doc_id, deleted_version}`; `get` `{version, text, labels, chunks}`;
`retrieve` `{embedding_model, index_generation, partial, missing_shards, results}`; `answer`
`{answer, finish_reason, template_version, citations, usage, token_events}` (`token_events` null
when not streaming); `retrieve` and `answer` also return `view` when the response carries one, and
omit the field otherwise; `usage` `{units}`; `citation_text` `{text}`; `compare_versions` `{order}`;
session operations `{token}` (null when none). `attempts` counts HTTP attempts (0 for local
operations). A testee answers one frame at a time, in order.
