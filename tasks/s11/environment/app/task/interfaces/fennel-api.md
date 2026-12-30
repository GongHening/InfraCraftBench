<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Fennel public API, card version 2 (unchanged by this change request)

This card is the contract that existing Fennel clients rely on. The change request in
`task/spec.md` adds a serving mode; it does **not** change anything in this card. Every
statement holds in the serving mode `colocated` and in every disaggregated serving config.
The key words MUST, MUST NOT, SHOULD and MAY are used as in RFC 8174.

Contents: 1 Endpoints · 2 Authentication · 3 Request · 4 Request identity and tags ·
5 Non-streaming response · 6 Streaming response · 7 Text, tokens and usage · 8 Errors ·
9 Billing · 10 Determinism

## 1. Endpoints

All addresses are listed in the endpoints file that `deploy.sh up` writes (`deploy.md`).

| Service | Method and path | Purpose |
|---|---|---|
| `llm` | `POST /v1/chat/completions` | chat completion, streaming or not |
| `llm` | `GET /v1/models` | `{"object":"list","data":[{"id":"sim-7b-v1","object":"model","owned_by":"fennel"}]}` |
| `llm` | `GET /healthz`, `GET /readyz` | 200 `ok` when the process runs / when it can serve |
| `billing` | `GET /v1/billing/usage` | per-tenant usage (Section 9) |
| `admin` | `GET /admin/v1/usage/records` | per-request usage records (Section 9) |
| `admin` | `/admin/v1/serving-config`, `/admin/v1/flush`, `/admin/v1/replicas` | `serving-config.md` |
| `metrics` | `GET /metrics` | `observability.md` |

## 2. Authentication

`Authorization: Bearer <api_key>`. The keys are the `api_key` values of `config.tenants` in the
inventory (`deploy.md`); each key belongs to one tenant. A request without the header, with another
scheme or with an unknown key is answered `401` (`authentication_error` / `invalid_api_key`). Admin
endpoints take `Authorization: Bearer <config.admin_token>` instead and answer `401` otherwise.

## 3. Request

`POST /v1/chat/completions` with a JSON object body of at most 4 MiB (`413`, `invalid_request_error`
/ `payload_too_large` above).

| Member | Type | Default | Rule (violations: `400 invalid_request_error`) |
|---|---|---|---|
| `model` | string | required | `sim-7b-v1` or the alias `sim-7b`; any other value is `404 not_found_error` / `model_not_found` |
| `messages` | array | required | 1 to 256 objects `{role, content}`, role `system`, `user` or `assistant`, content a string (`invalid_messages`) |
| `max_tokens` | integer | 256 | 1 to 4096 (`invalid_parameter`) |
| `temperature` | number | 1.0 | 0 to 2 inclusive (`invalid_parameter`) |
| `top_p` | number | 1.0 | greater than 0, at most 1 (`invalid_parameter`) |
| `seed` | integer | absent | a JSON integer in the signed 64-bit range, transmitted and used exactly (`invalid_parameter`) |
| `stop` | string or array of strings | absent | at most 4 strings of 1 to 32 bytes of UTF-8 (`invalid_parameter`) |
| `stream` | boolean | false | |
| `stream_options` | object | absent | `{"include_usage": boolean}`; only meaningful with `stream: true` |
| `user` | string | absent | accepted and ignored |

Other members are accepted and ignored. A body that is not a JSON object is `invalid_json`. A request
whose `prompt_tokens + max_tokens` exceeds 8192 is `400 invalid_request_error` /
`context_length_exceeded`. `prompt_tokens` is the length of the simtok chat encoding of `messages`
(`tokenizer.md` Section 7).

## 4. Request identity and tags

- `X-Fennel-Request-Id` is optional. When present it MUST be 1 to 64 bytes of `[A-Za-z0-9._:/@=+-]`
  and MUST NOT start with `sys:` or `spec:` (`400 invalid_request_error` / `invalid_request_id`).
  Without it the gateway assigns `fnl-` followed by 32 lower-case hex digits.
- The response carries the request id in the header `X-Fennel-Request-Id`, and the `id` member of the
  response (and of every chunk) is `chatcmpl-<request id>`.
- **Every device sequence opened for a request, on any device, carries the request id as its request
  tag** (`simaccel.md` Section 6.1, which names the header of another task). Work that belongs to no client request uses tags that start with
  `sys:`.
- A request whose request id equals the request id of a request that is still in flight at any `llm`
  address is answered `409 conflict_error` / `request_in_progress` with `Retry-After: 1` and
  `X-Fennel-Definite: true`, and is not executed.

## 5. Non-streaming response

`200`, `Content-Type: application/json`:

```json
{"id":"chatcmpl-<rid>","object":"chat.completion","created":1767225600,"model":"sim-7b-v1",
 "choices":[{"index":0,"message":{"role":"assistant","content":"..."},"finish_reason":"stop"}],
 "usage":{"prompt_tokens":1290,"completion_tokens":41,"total_tokens":1331}}
```

`model` is always the release `sim-7b-v1`, also for the alias. `finish_reason` is `stop` (EOS sampled
or a stop string completed) or `length`.

## 6. Streaming response

`200`, `Content-Type: text/event-stream`. The body is a sequence of events in the format of the
HTML Living Standard "server-sent events"; each event used here is one `data:` line followed by a
blank line:

1. a role chunk: `{"id":..,"object":"chat.completion.chunk","created":..,"model":"sim-7b-v1","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}]}`;
2. **one content chunk per generated token**, in generation order, with `"delta":{"content":"<text>"}`
   and `"finish_reason":null`; the text may be empty (Section 7);
3. a finish chunk with `"delta":{}` and the `finish_reason`;
4. with `stream_options.include_usage: true`, a usage chunk with `"choices":[]` and `usage`;
5. `data: [DONE]`.

The server MAY send comment lines (lines that start with `:`) between events at any time, and MAY add
`id:` lines to events; clients MUST ignore both. A failure after the status line is reported as one
event `data: {"error":{"type":"internal_error","code":"stream_interrupted","message":"..."}}` after
which the connection is closed without `[DONE]`. A stream that ends without `[DONE]` is incomplete.

## 7. Text, tokens and usage

- The device samples tokens (`simaccel.md`); the server never invents, repeats or drops a token.
- The text of the content chunk of each token is produced by the stream algorithm of `tokenizer.md`
  Section 6 over the whole generated token sequence of the request, with the request's stop strings:
  bytes of an incomplete UTF-8 character, and text that may still become a stop string, are held back
  and appear in the content of a later token. The content of the EOS token is the output of
  `finish`; the content of the `max_tokens`-th token is its push output followed by the output of
  `finish`. Non-streaming `content` is the concatenation of the same texts.
- Generation ends at the EOS token, at the token that completes a stop string, or at the
  `max_tokens`-th token.
- `usage.prompt_tokens` is the prompt length, `usage.completion_tokens` the number of generated tokens
  (EOS and the token that completed a stop string included), `total_tokens` their sum.

## 8. Errors

Errors before the status line are JSON `{"error":{"type":..,"code":..,"message":..}}`:

| Status | type / code | When |
|---|---|---|
| 400 | `invalid_request_error` / `invalid_json`, `invalid_messages`, `invalid_parameter`, `invalid_request_id`, `context_length_exceeded` | Section 3, 4 |
| 401 | `authentication_error` / `invalid_api_key` | Section 2 |
| 404 | `not_found_error` / `model_not_found` | unknown model |
| 409 | `conflict_error` / `request_in_progress` | Section 4; with `Retry-After` and `X-Fennel-Definite: true` |
| 413 | `invalid_request_error` / `payload_too_large` | body above 4 MiB |
| 503 | `service_unavailable_error` / `overloaded` | no engine can admit the request; with `Retry-After` and `X-Fennel-Definite: true` |
| 500 | `internal_error` / `internal` | anything else |

`X-Fennel-Definite: true` states that nothing of the request was executed. It is only sent with
`409` and `503`.

## 9. Billing

**Records.** The server keeps exactly one usage record per *admitted* request (a request whose `200`
status line was sent). A record holds `request_id`, `tenant`, `model` (`sim-7b-v1`), `admitted_ms`
(epoch milliseconds), `prompt_tokens`, `completion_tokens` and `outcome`:

| Outcome | `prompt_tokens` | `completion_tokens` |
|---|---|---|
| `completed` | the prompt length | the generated tokens of the response |
| `cancelled` (the client closed the connection after the status line) | the prompt length | the token events written to the client before the server noticed the close |
| `failed` (stream ended with `stream_interrupted`) | the prompt length | the token events written to the client |

Requests answered with an error status get no record. Records must be visible when the
evaluator reads the settled ledger after quiescence and stay durable across process restarts.

**Per-request listing.** `GET /admin/v1/usage/records?from=<epoch ms>&to=<epoch ms>` (admin token)
returns `{"object":"list","data":[{"request_id":..,"tenant":..,"model":..,"admitted_ms":..,
"prompt_tokens":..,"completion_tokens":..,"outcome":..}]}` for the records with `from <= admitted_ms <
to`, in `admitted_ms` order.

**Usage report.** `GET /v1/billing/usage?from=<epoch s>&to=<epoch s>` with a tenant API key returns
`{"object":"billing.usage","tenant":..,"from":..,"to":..,"data":[{"model":"sim-7b-v1","requests":..,
"prompt_tokens":..,"completion_tokens":..,"total_tokens":..}]}`, the sums over that tenant's records
with `from*1000 <= admitted_ms < to*1000`. All counts are JSON integers.

## 10. Determinism

- `temperature: 0` is greedy decoding. The device receives `temperature` and `top_p` as the binary32
  values nearest to the JSON numbers.
- With `temperature > 0` and a `seed`, the device seed of every sequence of the request is the seed
  reinterpreted as an unsigned 64-bit integer. Without a `seed`, the server draws one at random for
  the request and uses it for every sequence of that request, on every device.
- Consequently the response to a request is a function of the request body and the device salt: it is
  the same in every serving mode, on every device, after a transfer of KV between devices and after a
  continuation on another device.
