<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Lanternfish public API, contract version lf-api-2

This card is the target contract of the `llm` service (every gateway replica, port 8080 in the
reference deployment). Version lf-api-1 is what the shipped gateway implements; differences are
listed in §7. Every address of `llm` serves the whole deployment.

## 1. Authentication and common headers

- `Authorization: Bearer <api key>` on every `/v1/` request. A missing, malformed or unknown key is
  401 `invalid_api_key`; a revoked key is 401 `key_revoked`.
- `X-LF-Request-Id` (optional request header): 1 to 64 characters of `[A-Za-z0-9._:-]`. When it is
  absent the gateway generates `lf-` followed by 32 lowercase hex digits. The value is echoed in
  the response header `X-LF-Request-Id`, recorded in the ledger row and the audit record, and
  forwarded unchanged to the engine (`engine-transport.md`). Clients choose it, so it need not be
  unique: a request with an ID that was used before is a new completion with its own ledger row.
- `X-LF-Definite: true` on an error response states that the request had no effect: no engine
  executed it, it produced no device work and will never be billed. Only such responses
  may be retried by a client (`sdk.md`).
- `Retry-After` (integer seconds, 1 to 60) accompanies every 429 and 503.
- Tenant identifiers are signed 64-bit integers. In JSON bodies they are JSON integers with the
  exact decimal value; they are never rounded, quoted or reformatted.

## 2. Chat completions: `POST /v1/chat/completions`

Request body (JSON object; unknown members are 400):

| Member | Type | Rule |
|---|---|---|
| `model` | string | `sim-7b-v1` or its alias `sim-7b`; other names 404 `model_not_found` |
| `messages` | array | 1 to 256 objects `{role, content}`; role `system`, `user` or `assistant`; content a string without NUL |
| `max_tokens` | integer | 1 to 2048, default 64; prompt plus `max_tokens` must fit the model context |
| `temperature` | number | 0 to 2, default 1 |
| `top_p` | number | 0 to 1, default 1 |
| `seed` | integer | signed 64-bit, default 0; sent to the device as its two's-complement `uint64` |
| `stream` | boolean | default false |
| `stream_options` | object | only `include_usage` (boolean) |
| `lf_prompt_ref` | string | optional; id of a published prompt, `[a-z0-9][a-z0-9-]{0,39}` |

`lf_prompt_ref: X` inserts the text of the current version of published prompt `X` as a first
message with role `system`, before the request's own messages. An unknown or unpublished `X` is
404 `prompt_not_found`. Whether the request may read the shared namespace is decided by the tenant's
`shared_opt_in` at gateway admission (spec §4.3). The expansion itself is available to every
tenant. The same admission's prices apply even if the request finishes after a policy change.

Non-streaming response (200):

```json
{"id": "chatcmpl-<request id>", "object": "chat.completion", "created": 1767225600,
 "model": "sim-7b-v1",
 "choices": [{"index": 0, "message": {"role": "assistant", "content": "..."}, "finish_reason": "stop"}],
 "usage": {"prompt_tokens": 512, "completion_tokens": 16, "total_tokens": 528,
           "prompt_tokens_details": {"cached_tokens": 496, "shared_cached_tokens": 240}}}
```

`finish_reason` is `stop` (EOS sampled) or `length` (`max_tokens` reached). `cached_tokens` is the
number of prompt tokens served from cache (the `p0` of spec §3, shared part included) and
`shared_cached_tokens` the part attributed to the shared namespace (spec §4.7). Text is decoded by
simtok streaming rules (`tokenizer.md` §6).

Streaming response (200, `Content-Type: text/event-stream`): a sequence of `data: <json>\n\n`
events, then `data: [DONE]\n\n`:

1. role event: `choices[0].delta = {"role": "assistant"}`;
2. one content event per generated token, `choices[0].delta = {"content": "<text>"}` (the text may
   be empty while UTF-8 bytes are held back);
3. finish event: `choices[0].delta = {}` with `finish_reason`;
4. when `stream_options.include_usage` is true, a usage event with `choices: []` and `usage` as
   above.

Every event object has `id`, `object: "chat.completion.chunk"`, `created` and `model`. A failure
after the status line was sent ends the stream with an event `{"error": {...}}` and no `[DONE]`.

## 3. `GET /v1/whoami`

```json
{"tenant_id": 9007199254740993, "name": "acme", "shared_opt_in": true, "key_id": "k-acme-1"}
```

Each gateway reflects a tenant's updated `shared_opt_in` in `whoami` for requests sent at least
2000 ms after the corresponding tenant PATCH returns.

## 4. `GET /v1/usage?from=S&to=E[&tenant_id=T]`

`S` and `E` are epoch seconds, `S < E`, `E - S <= 2678400`. The window selects ledger rows by
`admitted_ms` in `[1000*S, 1000*E)`. `tenant_id`, when present, must equal the caller's tenant;
any other value is 403 `permission_denied` with no data.

```json
{"object": "usage", "tenant_id": 9007199254740993, "from": 1767225600, "to": 1767229200,
 "requests": 120, "prompt_tokens": 61440, "cached_tokens": 50000,
 "shared_cached_tokens": 7200, "completion_tokens": 1920, "charge_nano": 123456789}
```

All values are JSON integers; `charge_nano` follows `billing.md`.

## 5. `GET /v1/audit/shared-hits?from_ms=A&to_ms=B[&tenant_id=T]`

Returns the caller's shared-namespace audit records with `ts_ms` in `[A, B)`, ordered by `ts_ms`
then `request_id`. `tenant_id` follows the rule of §4.

```json
{"object": "list", "data": [{"ts_ms": 1767225601234, "tenant_id": 9007199254740993,
  "request_id": "lf-3f...", "prompt_id": "support-faq", "prompt_version": 2, "hit_tokens": 240}]}
```

`ts_ms` is the time the request was admitted. Records never contain prompt text.

## 6. Errors

Error bodies are `{"error": {"type": "<type>", "code": "<code>", "message": "<text>"}}`.

| Status | `code` | `type` | Definite |
|---|---|---|---|
| 400 | `invalid_request` | `invalid_request_error` | yes |
| 401 | `invalid_api_key` | `authentication_error` | yes |
| 401 | `key_revoked` | `authentication_error` | yes |
| 403 | `permission_denied` | `permission_error` | yes |
| 404 | `model_not_found`, `prompt_not_found`, `not_found` | `not_found_error` | yes |
| 429 | `rate_limited` | `rate_limit_error` | yes, with `Retry-After` |
| 503 | `overloaded`, `auth_unavailable` | `unavailable_error` | yes, with `Retry-After` |
| 500 | `internal` | `server_error` | no |

A response whose status is not 2xx and that lacks `X-LF-Definite: true` is ambiguous.

## 7. Differences between lf-api-1 (shipped) and lf-api-2

- lf-api-1 answers revoked keys with `invalid_api_key` and sends no `X-LF-Definite` header.
- lf-api-1 usage responses carry a floating-point `charge` (credits) instead of `charge_nano` and
  no cached or shared totals; lf-api-2 removes `charge`.
- lf-api-1 reports `prompt_tokens_details.cached_tokens` only and has no audit endpoint.
- lf-api-1 adds a diagnostic `X-LF-Cache` response header; lf-api-2 does not define it.
- `tenant_id` remains a JSON integer in both versions; existing clients depend on it.
