<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Lanternfish SDKs and the SDK testee protocol

Two client libraries are maintained: Python (`lanternfish/sdk/python/lanternfish.py`) and
TypeScript (`lanternfish/sdk/typescript/src/client.ts`). Both MUST implement the same behaviour.
The evaluator exercises them only through the testee programs built at
`.lf-build/sdk/python/sdk-testee` and `.lf-build/sdk/typescript/sdk-testee`.

## 1. Configuration

| Option | Meaning |
|---|---|
| `base_urls` | ordered list of gateway base URLs, for example `http://10.88.0.11:8080` |
| `api_key` | the tenant API key |
| `timeout_ms` | total time budget of one call, retries and waits included (default 30000) |
| `max_retries` | 0 disables retries; any positive value allows at most one retry (default 1) |
| `backoff_base_ms`, `backoff_max_ms` | minimum and maximum client-side wait before a retry (defaults 200 and 2000) |

## 2. Error codes

| Observation | `code` | `retryable` |
|---|---|---|
| 400 | `invalid_request` | false |
| 401 with `error.code` `key_revoked` | `key_revoked` | false |
| other 401 | `authentication` | false |
| 403 | `permission` | false |
| 404 | `not_found` | false |
| 409 | `conflict` | false |
| 429 | `rate_limited` | true only with `X-LF-Definite: true` |
| 503 with `error.code` `auth_unavailable` | `auth_unavailable` | true only with `X-LF-Definite: true` |
| other 503 | `overloaded` | true only with `X-LF-Definite: true` |
| 500 and other statuses | `internal` | false |
| connection refused before anything was sent | `connection` | true |
| connection reset or closed after the request was sent | `connection` | false |
| total timeout | `timeout` | false |
| malformed response or stream | `protocol` | false |

`retryable` describes the final observed error, also when no retry budget was left.

## 3. Retry and failover

- A call starts with the first base URL. It is retried at most once, and only after a retryable
  observation of §2. Every other outcome, in particular every 401 and 403, is terminal: no retry,
  no other base URL.
- A refused connection and a definite 503 move to the next base URL in list order (wrapping
  around); a definite 429 retries the same base URL.
- Schedule retries after at least `max(1000 * Retry-After, backoff_base_ms)` milliseconds.
  The SDK may add at most `backoff_max_ms` to its scheduled wait. The evaluator checks the
  Retry-After minimum and compares observed failover waits against the reference. A refused
  connection is retried without waiting. Skip a retry that cannot start before the total timeout.
- A retry sends the same `X-LF-Request-Id`, the same body and the same headers.
- `attempts` counts connection attempts, refused ones included.

## 4. Request metadata

The SDK sends `Authorization`, `Content-Type` (requests with a body), `Accept`, `X-LF-Request-Id`
(the caller's value, else `lf-` plus 32 lowercase hex digits generated per call) and may send
`User-Agent` and `X-LF-SDK: <language>/<version>`. Apart from these, a request carries only the
transport headers of the HTTP client (`Host`, `Connection`, `Keep-Alive`, `Content-Length`,
`Transfer-Encoding`, `TE`, `Accept-Encoding`, `Accept-Language`, `Sec-Fetch-Mode`). Header values
and query strings MUST NOT depend on message content. `lf_prompt_ref` is placed in the body exactly when the caller passes
`prompt_ref`.

## 5. 64-bit integers

Tenant IDs, token counters, `charge_nano` and audit fields are JSON integers that may exceed 2^53.
Both SDKs return them as decimal strings with the exact value (§6). In the other direction, the
`seed` argument (a decimal string in the testee protocol) is sent as a JSON integer with exactly
that value, from -2^63 to 2^63-1. The TypeScript SDK MUST NOT route any of these values through
IEEE-754 numbers.

## 6. Testee protocol

The testee reads frames from standard input and writes frames to standard output: a 4-byte
big-endian length followed by that many bytes of UTF-8 JSON. Frames are answered in order.

| Command | Answer |
|---|---|
| `{"cmd": "hello"}` | `{"lang": "python"|"typescript", "sdk_version": "...", "features": [...]}` |
| `{"cmd": "connect", "config": {...§1...}}` | `{"result": "ok"}` |
| `{"cmd": "op", "id": N, "op": "chat"|"whoami"|"usage"|"shared_hits", "args": {...}}` | a result object |
| `{"cmd": "close"}` | `{"result": "ok"}` |
| `{"cmd": "bye"}` | no answer; the process exits 0 |

Arguments: `chat` takes `messages`, `model`, `max_tokens`, `temperature`, `top_p`, `seed` (decimal
string), `stream`, `include_usage`, `prompt_ref`, `request_id`; `usage` takes `from`, `to` and
optional `tenant_id` (decimal string); `shared_hits` takes `from_ms`, `to_ms` and optional
`tenant_id`.

Results: `{"id": N, "result": "ok", "attempts": A, "value": V}` or
`{"id": N, "result": "error", "code": C, "status": S, "retryable": B, "attempts": A}` where `S` is the
last HTTP status or 0. Values, with every integer as a decimal string:

- chat: `{"text", "finish_reason", "usage": {"prompt_tokens", "completion_tokens", "total_tokens",
  "cached_tokens", "shared_cached_tokens"}, "token_events", "request_id"}`; `token_events` is the
  ordered list of content texts for a stream and `null` otherwise; `request_id` is the response's
  `X-LF-Request-Id`; missing usage fields are `"0"`.
- whoami: `{"tenant_id", "name", "shared_opt_in", "key_id"}`.
- usage: `{"tenant_id", "from", "to", "requests", "prompt_tokens", "cached_tokens",
  "shared_cached_tokens", "completion_tokens", "charge_nano"}`.
- shared_hits: a list of `{"ts_ms", "tenant_id", "request_id", "prompt_id", "prompt_version",
  "hit_tokens"}`.
