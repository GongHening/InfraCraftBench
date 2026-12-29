<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Client SDKs, card version 3

Fennel ships two SDKs, `fennel` (Python, `codebase/sdk/python`) and `@fennel/client` (TypeScript,
`codebase/sdk/typescript`). Their programming interfaces are yours to keep or improve; the behavior
below is normative and is checked through the testee executables of Section 4.

## 1. Requests

- Every HTTP request carries `X-Fennel-Request-Id`: the caller's value, or `fnl-` plus 32 lower-case
  hex digits generated once per logical call.
- `seed` is accepted as an exact integer (Python `int`; TypeScript `bigint`, a safe `number` or a
  decimal string) and is written into the JSON body as the exact decimal digits of the signed 64-bit
  value. Usage counts are returned exactly (Python `int`; TypeScript `bigint` or decimal string).

## 2. Retries and timeouts

- The SDK retries a call automatically **only** after a response that carries `X-Fennel-Definite:
  true` (statuses 409 and 503), at most `max_retries` times (default 1). It waits `max(Retry-After
  seconds, 250 ms)` before the retry, and sends the same request id and a byte-identical body.
- It never retries after a `200` status line, after a timeout, after a connection failure that
  happened once the request was sent, or after any other status.
- **Idle timeout.** A streaming call fails with code `timeout` only when no byte at all (comment
  lines included) has arrived for the idle timeout; the default idle timeout is at least 30000 ms
  and every received byte restarts it.
- An error after the status line (cut connection, missing `[DONE]`, an `error` event, idle timeout)
  is reported to the caller with code `stream_error` or `timeout`, together with the token events
  already received; it is never retried.

## 3. Streams

- Event parsing follows the HTML Living Standard: lines end with LF, CRLF or CR; comment lines
  (starting with `:`) and the fields `id`, `event` and `retry` are ignored for content; several
  `data:` lines of one event are joined with LF; `data:` with or without a following space; an event
  is dispatched at a blank line.
- Every chunk with a `delta.content` member yields exactly one token event, also when the content is
  the empty string. UTF-8 sequences may be split across TCP segments.
- **Cancellation.** `close()` (Python) and `cancel()` (TypeScript) end the call and close the
  underlying TCP connection before the server finishes the response. A cancelled connection
  is never reused. The evaluator measures close latency under `task/spec.md` Section 4.9.

## 4. Testee executables (graded protocol)

`.fennel-build/sdk/python/sdk-testee` and `.fennel-build/sdk/typescript/sdk-testee` read one JSON
object per line on stdin and write exactly one JSON object per line on stdout for every command,
in order. Stderr is free. Commands:

| Command | Answer |
|---|---|
| `{"cmd":"hello"}` | `{"ok":true,"lang":"python"or"typescript","sdk_version":".."}` |
| `{"cmd":"configure","base_url":..,"api_key":..,"max_retries":int or null,"idle_timeout_ms":int or null}` | `{"ok":true}`; `null` means the SDK default |
| `{"cmd":"chat","id":..,"body":{..},"request_id":str or null,"cancel_after_events":int or null}` | one result object (below) |
| `{"cmd":"bye"}` | `{"ok":true}`, then exit 0 |

In `body`, `seed` (when present) is a decimal string; the testee passes it to the SDK as an exact
integer. `body.stream` selects streaming. With `cancel_after_events: k` the testee cancels the call
through the SDK right after it received the k-th token event.

Results:

- success: `{"id","result":"ok","request_id","events":[..] or null,"content":str or null,
  "finish_reason","usage":{"prompt_tokens":"<decimal>","completion_tokens":"..","total_tokens":".."}
  or null,"attempts":int}` (`events` for streams, `content` for non-streaming calls);
- failure: `{"id","result":"error","code":"timeout"or"stream_error"or"connection"or"http_error",
  "status":int or null,"error_code":str or null,"events":[..] or null,"attempts":int}`;
- cancellation: `{"id","result":"cancelled","events":[..],"attempts":int}`.

`attempts` is the number of HTTP requests the SDK sent for the call. The evaluator counts requests
itself and does not trust this field.
