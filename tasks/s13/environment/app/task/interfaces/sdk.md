<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Halyard SDKs and the SDK testee protocol, halyard-sdk/4

Two SDKs are supported: Python (`sdk/python/halyard`) and TypeScript (`sdk/typescript`). They expose
the same operations with language-appropriate names.

## 1. Operations

| Operation | Python | TypeScript |
|---|---|---|
| chat completion | `Client.chat(model, messages, **options)` | `client.chat(args)` |
| prompt token count | `Client.count_prompt_tokens(messages, release)` | `client.countPromptTokens(messages, release)` |
| usage report | `Client.billing_usage(tenant, from_s, to_s, group_by="release")` | `client.billingUsage(args)` |
| billing records | `Client.billing_records(tenant, from_s, to_s, limit, cursor)` | `client.billingRecords(args)` |

Chat options: `max_tokens`, `temperature`, `top_p`, `seed` (int64), `stop`, `stream`,
`include_usage`, `idempotency_key`, `request_id`, `session`, `on_event` (called once per content
event; returning false closes the stream). A chat result exposes `text`, `finish_reason`, `usage`
(the server's usage or null), `token_events` (streams), `served` (`release`, `adapter`, `template`
from the `X-Halyard-*` response headers; `adapter` is null when the header is `-`) and `response_id`.

Rules:

- **Usage.** `usage` is the server's usage, exact as int64. When the server sends no usage (a
  stream without `include_usage`), `usage` is null. A local count may be returned separately as an
  advisory estimate but never in `usage`.
- **int64.** Seeds, usage counts, usage aggregates and `unit_id` are exact over the int64 range
  (Python `int`, TypeScript `bigint` or decimal strings; never binary64).
- **Token counts.** `count_prompt_tokens(messages, release)` renders the messages with the template
  of `release` from the catalog and tokenizes with simtok v0 byte-exactly. It returns
  `{prompt_tokens, template}`. It is advisory for budgeting and must equal the server's
  `usage.prompt_tokens` for the same messages and release. No Unicode normalization, no parsing of
  special-token strings.
- **Retries.** Retry only an attempt that ended with `X-Halyard-Definite: true` and status 429, 503
  or 409 `release_unavailable`; at most `max_retries` (default 1) retries; wait
  `max(Retry-After seconds, backoff_ms)`; keep `Idempotency-Key` (a fresh UUIDv4 is generated once per
  logical call when absent), `X-IDD-Request-Id` (generated once when absent), `X-Halyard-Session`
  and the body; send `X-Halyard-Retry: 1`. Never retry after a timeout, a connection error or an
  error after the HTTP 200 of a stream.
- **Session.** The session (per call or from the client config) is sent as `X-Halyard-Session` on
  every attempt.

## 2. Testee protocol

`.halyard-build/sdk/<python|typescript>/sdk-testee` reads frames from stdin and writes frames to
stdout: a 4-byte big-endian length and that many bytes of UTF-8 JSON. A frame is at most 1 MiB and
every command is answered within 20 s. Commands:

- `{"cmd":"hello"}` → `{"lang":"python"|"typescript","sdk_version":"...","features":["chat","count_tokens","billing"]}`
- `{"cmd":"connect","config":{"base_url","billing_url","api_key","timeout_ms","max_retries","backoff_ms","session"}}` → `{"result":"ok"}`
- `{"cmd":"op","id":N,"op":"chat"|"count_tokens"|"usage"|"records","args":{...}}` → result frame
- `{"cmd":"close"}` → `{"result":"ok"}`; `{"cmd":"bye"}` ends the process.

Chat args: `model`, `messages`, `max_tokens`, `temperature`, `top_p`, `seed` (decimal string),
`stop`, `stream`, `include_usage`, `idempotency_key`, `request_id`, `session`. Results:

```json
{"id":1,"result":"ok","attempts":1,"value":{"text":"...","finish_reason":"stop",
 "usage":{"prompt_tokens":"812","completion_tokens":"64","total_tokens":"876"},
 "token_events":["a","b"],"served":{"release":"sim-7b-v2","adapter":null,"template":"hy-chat/2"},
 "response_id":"chatcmpl-...","idempotency_key":"...","request_id":"..."}}
{"id":2,"result":"error","code":"overloaded","retryable":true,"attempts":2,"status":503}
```

`token_events` is null for non-stream calls. `usage` is null when the server sent none. Error codes:
`invalid_request`, `authentication`, `permission`, `not_found`, `release_unavailable`, `conflict`,
`overloaded`, `internal`, `upstream`, `stream_error`, `connection`, `timeout`, `protocol`,
`cancelled`. `retryable` says whether the last attempt ended with a definite retryable error (also
when no retry budget is left).

`count_tokens` args `{messages, release}` → `{"prompt_tokens":"123","template":"hy-chat/2","release":"sim-7b-v2"}`.
`usage` args `{tenant, from, to, group_by}` → `value` = the `data` rows with decimal-string counts.
`records` args `{tenant, from, to, limit, cursor}` → `value` = `{"data":[...],"next_cursor":...}`
with every integer field (`unit_id`, counts, `admitted_ms`) as a decimal string.

The SDKs find the tokenizer vocabulary at `$HALYARD_SIMTOK_MERGES`, else
`/opt/infracraftbench/share/simtok-v0.merges`, and the catalog at `$HALYARD_CATALOG`, else the copy in
their build directory.

## 3. Load adapter

`.halyard-build/sdk/<language>/sdk-load` reads JSON lines: `connect` (config as above), `submit`
(`id`, `args`, `at_epoch_ms`, optional `abort_after_events`), `drain`; `cmd` names the command. One
process holds one shared client. It answers `connect` with the line `{"result":"connected"}` and
does not acknowledge `submit`; the call starts at `at_epoch_ms`, or at once when that time has
passed, and runs concurrently with the others. It writes one line per completed call
`{"id","sdk_result":{...}}`, out of order, where `sdk_result` is the chat result frame of Section 2.
After `drain` it completes the submitted calls, writes `{"result":"drained"}` and exits with status
0 within 45 s. Every submitted call gets exactly one result line, also when it failed.
`abort_after_events: k` closes the stream after the k-th content event through `on_event`; the call
then reports `code: "cancelled"`.
