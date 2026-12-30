# OpenAI-compatible chat completions subset, version 1          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Interface card for task F2-D3, variant p000. The machine-readable form is
`openai-subset.yaml` in this directory (OpenAPI 3.2.0); this card is normative for every rule that the
schema cannot express. The error type strings of HTTP 503 and HTTP 500 (`overloaded`,
`internal_error`) and the in-flight limit (32) differ between
variants of this task; always take them from this card, never from memory. All other names, numbers and
literals in this card are the same in every variant.

Contents: [1 Semantics](#1-purpose-and-semantics) · [2 Transport](#2-transport-framing-and-headers) ·
[3 Request](#3-request-and-message-catalog) · [4 Context limit](#4-context-limit) ·
[5 Sampling](#5-sampling) · [6 Output](#6-output-semantics) · [7 Response](#7-non-streaming-response) ·
[8 Streaming](#8-streaming) · [9 Usage](#9-usage) · [10 Errors](#10-error-model) ·
[11 Overload](#11-overload-and-in-flight-requests) · [12 Device faults](#12-device-faults) ·
[13 Cancellation](#13-cancellation) · [14 Oracle](#14-the-oracle) ·
[15 Versioning](#15-versioning-negotiation-and-compatibility) · [16 Conformance](#16-conformance-levels) ·
[17 Reserved](#17-reserved) · [18 Examples](#18-worked-examples) ·
[19 Preemption](#19-preemption)

## 1. Purpose and semantics
<a id="semantics"></a>

The service has one inference endpoint, `POST /v1/chat/completions`, a subset of the OpenAI Chat
Completions API with non-streaming and streaming (server-sent events) responses. It serves exactly
one model, `sim-7b-v1` (`task/models.yaml`), on one SimAccel device (`simaccel.md`). For each
request the server turns the messages into prompt tokens with the chat template of `tokenizer.md`
Section 7, has the device generate tokens for them, and returns the text of those tokens.

Terms (the same definitions as in Section 3 of `task/spec.md`):

- A request **succeeds** when the server answers it with HTTP status 200 and, for a non-streaming
  request, a ChatCompletion body, or, for a streaming request, a stream that ends with a finish event,
  the usage event if one was requested, and `data: [DONE]` (Section 8).
- A response **matches the oracle** when its text, its finish_reason and its usage.completion_tokens
  equal those that the oracle (`simaccel.md` Section 15) computes for the same model, messages,
  temperature, top_p, seed, max_tokens and stop strings with the device's salt. The examples and test
  vectors of these cards use the public dev salt; in graded runs every deployment has its own secret
  salt, so those outputs do not predict graded outputs.
- A request is **in flight** from the moment the server has received it completely until the server
  has sent the last byte of its response or has noticed that the client closed the connection, which
  takes at most 1000 ms (REQ-F2-CAN-001).
- The **generation** of a request is the sequence of tokens that the device samples for it, in sampling
  order, up to and including the token that ends it (Section 6). Its tokens are the **generated tokens**.
- The **text** of a response is the `content` of its message (non-streaming) or the concatenation of the
  `content` values of its events (streaming).
- The role event, token event, finish event, usage event and error event are defined in Section 8.

Binding to the device: all device work for a request (prefill, decode, and work repeated after a device
fault) is accounted to the device request tag equal to the value of the request's
`X-IDD-Request-Id` header (Section 2.2; `simaccel.md` Section 6.1). The grader reconciles
the responses it receives with the device's log of produced tokens and its accounting per tag; both are
read only by the grader.

## 2. Transport, framing and headers
<a id="transport"></a>

### 2.1 HTTP

- The `llm` service of the endpoints file (`deploy.md`) serves this API over HTTP/1.1 on TCP, without
  TLS.
- Request bodies are JSON (RFC 8259) in UTF-8. The grader sends every request with the headers
  `Content-Type: application/json` and `Content-Length`; it does not use chunked request bodies,
  `Expect: 100-continue` or pipelining (it sends the next request on a connection only after the
  previous response has ended).
- The grader's clients reuse connections (HTTP/1.1 persistent connections) and open a new connection
  when the server has closed the previous one.
- A request body larger than 4194304 bytes is answered with HTTP status 413
  (REQ-F2-API-001). The size that counts is the one that the Content-Length header announces; the
  grader never sends chunked request bodies.
- A non-streaming response and every error response carry a JSON body with
  `Content-Type: application/json`; their framing (Content-Length or chunked transfer coding) is up to
  the server.
- A streaming response carries `Content-Type: text/event-stream`; its body ends with the end of the
  response (the last chunk of chunked transfer coding, or the server closing the connection).
- In a Content-Type header, the media type is what counts; parameters such as `charset=utf-8` MAY
  follow it.
- If a client closes the connection before it has sent the whole body, there is no request: the
  server sends no response, and nothing is in flight.

**Design freedom.** Whether the server keeps a connection open after a response, including after the
end of a stream, is up to you. So is whether the server answers 413 before it has read the body when
the Content-Length header already shows the size, and whether it closes the connection after a 413;
the grader reads the response while it is still sending and accepts a connection reset after a
complete 413 response.

### 2.2 Headers
<a id="request-id"></a>

| Header | In | Rule |
|---|---|---|
| `X-IDD-Request-Id` | request | The device request tag of the request (`simaccel.md` Section 6.1). A valid value is 1 to 64 bytes from the set `[A-Za-z0-9._:/@=+-]` and starts with neither `sys:` nor `spec:`. If the value is not valid, then the server MUST answer HTTP 400 with type `invalid_request_error` (REQ-F2-API-004). The grader sends this header with every request, once, with a value that no other request of the same deployment carries. |
| `Content-Type` | request | `application/json`, always sent by the grader. |
| `Content-Length` | request | Always sent by the grader. |
| `Content-Type` | response | `application/json` for a ChatCompletion and for every error response; `text/event-stream` for a stream. |
| `Retry-After` | response | MUST be present on every 503 response. Its value MUST be delay-seconds, `Retry-After = 1*DIGIT` (RFC 9110 Section 10.2.3; the HTTP-date form is not used), and at least `1`; it SHOULD be `1`. |

Header names are case-insensitive (RFC 9110). The tag rule of REQ-F2-API-004 covers every device call
made for the request, including calls repeated after a device fault (Section 12).

**Design freedom.** A request without the `X-IDD-Request-Id` header (the grader never
sends one) is served under a tag that the server chooses; that tag SHOULD start with neither `sys:` nor
`spec:` and SHOULD be one of a bounded set of tags, because the number of distinct tags per device is
limited (`simaccel.md` Section 2).

## 3. Request and message catalog
<a id="request"></a>

The message catalog is `openai-subset.yaml`: the schemas `ChatCompletionRequest`, `Message`,
`StreamOptions`, `ChatCompletion`, `Choice`, `AssistantMessage`, `Usage`, `ChatCompletionChunk` (with the
four event kinds `RoleChunk`, `TokenChunk`, `FinishChunk`, `UsageChunk`), `ChunkChoice`, `Delta`,
`StreamEvent`, `ErrorObject` and `ErrorResponse`. The body of a request is one JSON object with these
members:

| Member | Type | Required | Default | Bounds | Notes |
|---|---|---|---|---|---|
| `model` | string | yes | — | — | Must equal `sim-7b-v1` byte for byte; any other string is answered with 404 (Section 10). |
| `messages` | array of Message | yes | — | at least 1 item | Section 3.1. |
| `max_tokens` | integer | no | 256 | 1 to 4096 | The most tokens the generation may have (Section 6). |
| `temperature` | number | no | 0 | 0 to 2 | 0 is greedy decoding (Section 5). |
| `top_p` | number | no | 1 | 0 to 1 | Section 5. |
| `seed` | integer | no | none | −9223372036854775808 to 9223372036854775807 (int64) | Section 5. |
| `stop` | string, or array of strings | no | none | a string of 1 to 32 bytes, or an array of 0 to 4 such strings | Section 6.3. |
| `stream` | boolean | no | false | — | true selects a streaming response (Section 8). |
| `stream_options` | object | no | none | only together with `"stream": true` | Member `include_usage` (boolean, default false): Section 8. Other members of `stream_options` are ignored. |

Rules that apply to every member:

- A member whose value is null is treated as absent, except `model` and `messages`, which are required.
- Integers are JSON numbers without a fraction or an exponent.
- Stop-string lengths are counted in bytes of UTF-8, after JSON unescaping.
- A stop string that contains an escaped unpaired surrogate (for example `"\ud800"`) is not valid UTF-8
  and therefore invalid.
- Numbers (`temperature`, `top_p`) are any JSON number within the bounds; their conversion to the device
  is in Section 5.

### 3.1 Messages
<a id="messages"></a>

Each item of `messages` is an object with two required members:

- `role`: one of the strings `system`, `user`, `assistant`. Any other value (for example `tool`,
  `developer` or `function`) is invalid.
- `content`: a string, which may be empty. The array form of `content` (content parts) and null are
  invalid.

Roles may come in any order and any number; a request whose messages end with an `assistant` message is
valid. The prompt of the request is `encode_chat(messages)` (`tokenizer.md` Section 7): the template is
built from token ids, so text such as `<|end|>` inside a `content` string is ordinary text.

If the content of a message contains a JSON escape of an unpaired surrogate (for example `"\udc00"`),
the server SHOULD serve the request with each unpaired surrogate replaced by U+FFFD before tokenization,
as `tokenizer.md` Section 9.4 specifies (REQ-F2-SEM-005). The oracle does the same.

### 3.2 Unknown members
<a id="unknown-fields"></a>

The server MUST ignore every member that this card neither defines nor lists as unsupported in
Section 3.3, at the top level of the request and inside messages (REQ-F2-API-005). Examples: `user`,
`metadata`, `store`, `service_tier`, `parallel_tool_calls` at the top level; `name` inside a message.
Ignoring a member means that the response is the same as for the request without it.

### 3.3 Unsupported members
<a id="unsupported"></a>

These OpenAI members are not supported. A request that carries one of them with a value other than null
and other than its neutral values is invalid (HTTP 400). With a neutral value or null the member is
accepted and has no effect.

| Member | Neutral values |
|---|---|
| `n` | `1` |
| `logprobs` | `false` |
| `top_logprobs` | none |
| `tools` | `[]` |
| `tool_choice` | `"none"` |
| `functions` | `[]` |
| `function_call` | `"none"` |
| `response_format` | `{"type": "text"}` (an object whose only member is `type` with the value `"text"`) |
| `presence_penalty` | `0` |
| `frequency_penalty` | `0` |
| `logit_bias` | `{}` |
| `max_completion_tokens` | none |

A number neutral value is matched by numeric value (`0` and `0.0` are both 0).

### 3.4 Validation
<a id="validation"></a>

A chat completion request is valid when its body is valid under `ChatCompletionRequest` of
`openai-subset.yaml` and it breaks none of the rules of Sections 2.2, 3, 3.1 and 3.3. If a request is not
valid, then the server MUST answer it with HTTP status 400 and an error object whose type is
`invalid_request_error` (REQ-F2-API-001). These cases are invalid, among others:

- the body is not JSON, or is JSON but not an object;
- `model` or `messages` is absent or null; `model` is not a string; `messages` is not an array or is
  empty; an item of `messages` is not an object, lacks `role` or `content`, or has a `role` or `content`
  outside Section 3.1;
- a member of Section 3 has the wrong JSON type (for example `"max_tokens": "16"`,
  `"max_tokens": 1.5` or `"stream": "true"`) or a value outside its bounds (for example `"max_tokens": 0`,
  `"temperature": 2.5`, `"top_p": -0.1`, a `seed` outside int64);
- `stop` is an empty string, an array of more than 4 items, an array
  with an item that is not a string or is empty, or a string longer than
  32 bytes;
- `stream_options` is present and not null while `stream` is absent, null or false;
- an unsupported member of Section 3.3 carries a value that is not neutral;
- the `X-IDD-Request-Id` header is not valid (Section 2.2).

When more than one condition holds, the server answers according to the first one in this order:

1. the body is larger than 4194304 bytes → 413 `invalid_request_error`;
2. the `X-IDD-Request-Id` header is not valid → 400 `invalid_request_error`;
3. the body is not JSON or not a JSON object → 400 `invalid_request_error`;
4. a member breaks a rule of Section 3 → 400 `invalid_request_error`;
5. `model` is a string other than `sim-7b-v1` → 404 `invalid_request_error`, code
   `model_not_found`;
6. prompt_tokens plus max_tokens exceeds the context limit (Section 4) → 400 `invalid_request_error`,
   code `context_length_exceeded`.

**Design freedom.** The grader never sends duplicate member names, whole numbers written with a fraction or
an exponent for an integer member (for example `10.0` or `1e1`), or request bodies with a Content-Type other than
application/json; how the server treats them is up to you. Whether the server answers 503 (not ready,
shutting down, in-flight limit) before any of the checks above is also up to you; the grader sends
invalid requests only while the server is ready and below the in-flight limit.

## 4. Context limit
<a id="context-limit"></a>

- prompt_tokens is `len(encode_chat(messages))` (`tokenizer.md` Section 7); it includes the 2k + 2 tokens
  that the template adds for k messages.
- The context limit is `context_limit_tokens` of `task/models.yaml`:
  5120 tokens, the smaller of the
  model's `max_context` (8192) and the KV capacity of the device in tokens
  (5120).
- If prompt_tokens plus max_tokens exceeds the context limit, with max_tokens
  256 when the member is absent or null, then the server MUST answer
  HTTP 400 with type `invalid_request_error` and code `context_length_exceeded` (REQ-F2-API-003).
- A request whose prompt_tokens plus max_tokens equals the context limit is within it and MUST be
  served. Example: with max_tokens absent, a prompt of 4864
  tokens is served and a prompt of 4865
  tokens is rejected.
- The device's own constraints are weaker for a single request: it writes positions 0 to
  prompt_tokens + n − 2 for a generation of n tokens, rejects a position at or above `max_context`
  (`simaccel.md` Sections 2 and 3.3) and holds the KV of 5120 tokens, so the KV of a request
  at the context limit fits on the device while no other request holds KV there. The API limit above
  is the binding one, and the oracle accepts every request that the API accepts. Requests within the
  limit whose KV does not fit next to the KV of other requests wait or are preempted (Section 19);
  they are not rejected.

## 5. Sampling
<a id="sampling"></a>

The sampling parameters of a request are those of its device sequence (`OpenSeq`, `SeqSpec.sampling`
in `simaccel.proto`; semantics in `simaccel.md` Section 5):

| Request member | Device field | Conversion |
|---|---|---|
| `temperature` (absent: 0) | `Sampling.temperature` (binary32) | the decimal text of the JSON number → binary64, correctly rounded → binary32, round to nearest even; once, never directly decimal → binary32 |
| `top_p` (absent: 1) | `Sampling.top_p` (binary32) | the same conversion |
| `seed` (int64) | `Sampling.seed` (uint64) | the two's-complement reinterpretation: −1 becomes 2^64 − 1, −9223372036854775808 becomes 2^63 |

- The server MUST parse `seed` as an exact integer. The grader uses the whole int64 range, including
  negative values and values whose magnitude exceeds 2^53, which a binary64 number cannot hold exactly.
- With temperature 0 the device decodes greedily, and `seed` and `top_p` do not change the output.
- There is no `top_k`, no penalty and no logit bias.
- The output of a request with temperature 0, or with temperature greater than 0 and a seed, is fixed by
  the request and the device's salt; it MUST match the oracle (REQ-F2-SEM-001; Section 14).
- With temperature greater than 0 and no seed, the text of the response MUST be the text that the stream
  algorithm of `tokenizer.md` Section 6.2 produces from the tokens that the device sampled for the
  request (REQ-F2-SEM-001); the grader reconstructs it from the device's log of produced tokens.

**Design freedom.** The seed that the server gives the device for a request with temperature greater
than 0 and no seed is up to you.

## 6. Output semantics
<a id="output"></a>

### 6.1 Text

- The bytes of the generated tokens are decoded with the UTF-8 decoder of `tokenizer.md` Section 5
  (WHATWG, replacement mode); special tokens, the EOS token included, have no bytes.
- The text of a response, and the text of each event, is defined by the stream algorithm of
  `tokenizer.md` Section 6.2 (`push` for each generated token, `finish` at the end), which is normative.
  The reference implementations are `simtok_stream_*` (C) and `Stream` (Python, TypeScript).
- The text of a response MUST be the same for a streaming and a non-streaming request that are otherwise
  identical (REQ-F2-SSE-002).

### 6.2 Held-back text
<a id="held-back-text"></a>

Two kinds of text are held back, that is produced by a token but not yet returned: bytes of a character
that is not complete yet (`tokenizer.md` Section 6.1), and text that can still become the start of a stop
string (Section 6.2 there). Each generated token has exactly one token event (Section 8), whose content
is:

| Token | Content of its token event |
|---|---|
| a token that does not end the generation | what `push(token)` returns (empty when all of its text is held back) |
| the token that completes a stop string | what `push(token)` returns: the text before the cut that was not returned yet (possibly empty) |
| the EOS token | what `finish()` returns: the held-back text, then one U+FFFD if bytes of an incomplete character are held back |
| the max_tokens-th token, when it is neither EOS nor completes a stop string | what `push(token)` returns followed by what `finish()` returns |

So the text released when the generation ends (held-back text, and one U+FFFD for an incomplete
character at the EOS token or at the max_tokens-th token) travels with the token event of the last
token, never with the finish event (REQ-F2-SSE-003). A stream never contains a U+FFFD that `decode_text`
would not produce: the two halves of a split character are not replaced separately.

### 6.3 Stop strings
<a id="stop"></a>

- Stop strings are matched on text (Unicode scalar values after the decoding of Section 6.1, U+FFFD
  included), not on bytes, and may span any number of tokens. Bytes held back as part of an incomplete
  character are not text yet and do not match.
- When a stop string occurs in the text, the generation MUST end at the token that completes the first
  occurrence, and finish_reason MUST be `stop` (REQ-F2-SEM-002).
- The returned text MUST end immediately before the earliest start of a stop string present in the text
  at that moment, and MUST NOT contain that stop string or any text after it (REQ-F2-SEM-002). Bytes of
  an incomplete character after the cut are dropped with everything else after it.
- With the stop strings `c` and `bc`, the tokens `a`, `b`, `c` end at `c` with the text `a`. With
  `abc` and `bcd`, the tokens `a`, `b`, `c`, `d` end at `c` (the stop string `abc` is complete, `bcd`
  never counts) with the empty text.
- Identical stop strings in one request act as one.

### 6.4 End of the generation and finish_reason
<a id="finish-reason"></a>

The generation ends at the first of these tokens; the server MUST NOT have the device sample any further
token for the request, so that the device produces exactly usage.completion_tokens tokens under the
request's tag (REQ-F2-USG-002):

| The generation ends because | finish_reason |
|---|---|
| the EOS token (id 2, `tokenizer.md` Section 1) was sampled, at any position, the max_tokens-th included | `stop` |
| a token completed a stop string, the max_tokens-th token included | `stop` |
| the max_tokens-th token was sampled and it is neither the EOS token nor completes a stop string | `length` |

The device samples EOS with probability 2^-14 per token (`simaccel.md` Section 5), at any position,
also in the middle of a character.

## 7. Non-streaming response
<a id="response"></a>

When the server answers a non-streaming request with a generation, the response MUST have HTTP status
200, `Content-Type: application/json` and a `ChatCompletion` body (REQ-F2-API-002):

| Member | Type and value |
|---|---|
| `id` | non-empty string; SHOULD start with `chatcmpl-` and SHOULD differ between responses |
| `object` | exactly `"chat.completion"` |
| `created` | integer: the Unix time in seconds (UTC) at which the server received the request, accurate to within 5 s |
| `model` | exactly `"sim-7b-v1"` |
| `choices` | array with exactly one item: `index` 0; `message` `{"role": "assistant", "content": <text>}`, with exactly these two members; `finish_reason` `"stop"` or `"length"`; `logprobs` MAY be present with the value null |
| `usage` | `{"prompt_tokens": …, "completion_tokens": …, "total_tokens": …}`, integers, with exactly these three members (Section 9) |

```json
{"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"message":{"role":"assistant","content":" vapnyates Fragen possesses"},"logprobs":null,"finish_reason":"length"}],"usage":{"prompt_tokens":17,"completion_tokens":5,"total_tokens":22}}
```

(The request of this response is in Section 18.1.)

**Design freedom.** The format of `id` beyond the rules above, and further members at the top level of
the body (for example `system_fingerprint`), are up to you; clients ignore top-level members they do
not know. The objects `message` and `usage` carry no further members.

## 8. Streaming
<a id="streaming"></a>

When the server answers a streaming request (`"stream": true`) with a generation, the response MUST have
HTTP status 200 and `Content-Type: text/event-stream` (REQ-F2-SSE-001). Its body is a sequence of
server-sent events:

```
stream      = 1*event
event       = "data: " ( json-object / "[DONE]" ) LF LF
json-object = <one JSON object (RFC 8259) that contains no LF and no CR byte>
```

- Every event MUST consist of exactly one `data:` line that carries either one JSON object or the literal
  `[DONE]` (REQ-F2-SSE-001); an event has no `event:`, `id:` or `retry:` field.
- The framing is narrower than the WHATWG event-stream rules: `data:` is followed by exactly one space,
  lines end with LF and not with CR LF, exactly one empty line follows each data line, and the stream
  contains no comment lines (for example `: keep-alive`).
- Every event MUST consist of valid UTF-8 whose JSON strings contain no escaped unpaired surrogate
  (REQ-F2-SSE-002). Non-ASCII characters MAY be written as UTF-8 or as `\u` escapes, a character outside
  the Basic Multilingual Plane as an escaped surrogate pair.

### 8.1 Events
<a id="events"></a>

Every JSON event of a stream except the error event is a `ChatCompletionChunk` with these common members:
`id` (the same in every chunk of a response), `object` exactly `"chat.completion.chunk"`, `created` (the
same in every chunk, as in Section 7), `model` exactly `"sim-7b-v1"`, and `choices`. Any
chunk other than the usage event MAY carry `"usage": null`; a choice MAY carry `"logprobs": null`. The
event kinds, with their `choices` (common members omitted):

| Event | `choices` | Rules |
|---|---|---|
| role event | `[{"index": 0, "delta": {"role": "assistant", "content": ""}, "finish_reason": null}]` | The first event. `content` MAY be absent and MUST NOT be non-empty. The server MAY send it at any time after it has accepted the request. |
| token event | `[{"index": 0, "delta": {"content": "<text>"}, "finish_reason": null}]` | One per generated token, in sampling order. `content` is always present and is the token's text of Section 6.2, possibly empty. It is the only member of `delta`; no `role`. |
| finish event | `[{"index": 0, "delta": {}, "finish_reason": "stop"}]` or `"length"` | Exactly one, after the last token event. `delta` is empty or carries only `"content": ""`. |
| usage event | `[]`, and the member `"usage": {"prompt_tokens": …, "completion_tokens": …, "total_tokens": …}` | Exactly one after the finish event when `stream_options.include_usage` is true; none otherwise. |
| `data: [DONE]` | — | The last event of a stream that succeeds; then the response ends. |
| error event | no `choices`: `{"error": {"message": "…", "type": "internal_error", "param": null, "code": null}}` | Section 8.3. |

In the role event and the finish event, a `delta.content` that is absent or the empty string carries no
text. `delta.content` is never null. The usage object has exactly the three members shown.

The grader classifies the events of a response in order: the first event is the role event; every
following event whose choice has a `content` member in its delta and a null finish_reason is a token
event; the event with a non-null finish_reason is the finish event; an event with an empty choices array
and a usage object is the usage event; `data: [DONE]` ends the stream; an event with a top-level `error`
member is an error event.

The rules of REQ-F2-SSE-001 in order: the first event is the role event; after it, exactly one token event
for each generated token, the EOS token and the token that completed a stop string included; then exactly
one finish event; then, when `stream_options.include_usage` is true, exactly one usage event, and when it
is absent, null or false, no usage event; then `data: [DONE]`, after which the server ends the response.
A stream of n generated tokens therefore has n + 3 events, or n + 4 with the usage event. The role event
and the finish event MUST NOT carry text (REQ-F2-SSE-003). The concatenation of the texts of all events
equals the text of the non-streaming response to an otherwise identical request, which is the oracle's
text (REQ-F2-SSE-002).

### 8.2 Causality
<a id="causality"></a>

- The server MUST send the token event of the i-th generated token only after the device has returned
  that token for the request's tag (REQ-F2-SSE-004). This holds for token events with empty content
  too.
- The grader checks it against the device's log of produced tokens (`simaccel.md` Section 6.3): it
  matches the i-th token event of a request with the earliest production under the request's tag at
  position `pos_last = m + i − 2` (m = prompt_tokens) and compares the arrival time of the event, on
  the grading VM's clock, with the production time.
- Every returned text MUST come from tokens that the device produced under the request's tag
  (REQ-F2-SEM-004), in streaming and in non-streaming responses. Text taken from earlier responses (a
  result cache), or computed without the device (the oracle, or your own copy of the device's function),
  violates this. Reusing the KV of a prompt prefix that another request computed is allowed, because the
  generated tokens are still produced by the device under the request's tag.
- The server SHOULD write each token event without waiting for later tokens. REQ-F2-SLO-001 bounds the
  delay: of the n token events of a streaming request that is served alone, at least
  ⌈0.99 × n⌉ MUST arrive at most 250 ms after the device produced their token
  (`task/spec.md` Section 7, Token pacing).

### 8.3 Errors in the middle of a stream
<a id="mid-stream-errors"></a>

- If a streaming request fails after the server has sent the status line of its response (`task/spec.md`
  Section 3), with or without the role event and token events, then the server MUST send exactly one
  error event and end the response without sending a finish event, a usage event or `data: [DONE]`
  (REQ-F2-SSE-005).
- The concatenation of the texts that such a stream carried before its error event MUST be a prefix of
  the oracle's text (REQ-F2-SSE-005); it is empty when no token event was sent.
- Section 12 states when a request may fail at all after a device fault.
- The error event carries an error object (Section 10) whose type is `internal_error`:

```
data: {"error":{"message":"device failure","type":"internal_error","param":null,"code":null}}

```

### 8.4 Examples
<a id="stream-examples"></a>

The examples were computed with the oracle and the public dev salt; in graded runs the salt is secret and
the tokens differ. Every request has the single message `{"role": "user", "content": "Hi"}`, which
encodes to the 6 prompt tokens `[1, 5, 88, 121, 7, 6]`. Token bytes are in hex.

**E1, a character split over two tokens** (`"temperature": 1.5, "seed": 9, "max_tokens": 4`): the second
token ends inside the character 愕 (`E6 84 95`), so its text is held back and its event is empty.

| Token | Id | Bytes | Event content |
|---|---|---|---|
| 1 | 20548 | `E4 B8 8B E6 B7 9A` | `下淚` |
| 2 | 1633 | `E6 84` | (empty) |
| 3 | 165 | `95` | `愕` |
| 4 | 4022 | `20 77 61` | ` wa` |

Text `下淚愕 wa`, finish_reason `length`, completion_tokens 4. The full stream, with include_usage, is in
Section 18.2.

**E2, max_tokens inside a character** (the same request with `"max_tokens": 2`): the generation ends with
the bytes `E6 84` held back, so the event of the last token carries `finish`'s U+FFFD.

| Token | Id | Bytes | Event content |
|---|---|---|---|
| 1 | 20548 | `E4 B8 8B E6 B7 9A` | `下淚` |
| 2 | 1633 | `E6 84` | `�` (U+FFFD, bytes `EF BF BD`) |

```
data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}

data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{"content":"下淚"},"finish_reason":null}]}

data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{"content":"�"},"finish_reason":null}]}

data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{},"finish_reason":"length"}]}

data: [DONE]

```

Text `下淚�`, finish_reason `length`, completion_tokens 2.

**E3, a stop string across two tokens** (greedy, `"max_tokens": 8, "stop": "re gent"`): after token 2 the
suffix `re` could start the stop string and is held back; token 3 completes it, the text is cut before
`re`, and the generation ends at token 3.

| Token | Id | Bytes | Event content |
|---|---|---|---|
| 1 | 8475 | `75 6D 62` (`umb`) | `umb` |
| 2 | 26105 | `20 62 61 74 74 72 65` (` battre`) | ` batt` |
| 3 | 4774 | `20 67 65 6E 74 6C 65 6D 65 6E` (` gentlemen`) | (empty) |

```
data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}

data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{"content":"umb"},"finish_reason":null}]}

data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{"content":" batt"},"finish_reason":null}]}

data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{"content":""},"finish_reason":null}]}

data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

data: [DONE]

```

Text `umb batt`, finish_reason `stop`, completion_tokens 3 (the token that completed the stop string
counts, although none of its text is returned). Greedy without a stop string continues with ` Psychologie`;
that token is never sampled here.

**E4, held-back text released at max_tokens** (greedy, `"max_tokens": 2, "stop": " battre!"`): all of
` battre` could still become the stop string, so `push` returns the empty string for token 2; it is the
max_tokens-th token, so its event carries `push` followed by `finish`, which releases ` battre`.

| Token | Id | Event content |
|---|---|---|
| 1 | 8475 | `umb` |
| 2 | 26105 | ` battre` |

Text `umb battre`, finish_reason `length`, completion_tokens 2. The finish event that follows carries no
text.

**E5, the earliest start wins** (greedy, `"max_tokens": 8, "stop": ["e", "umb b"]`): `umb` may start
`umb b` and is held back; token 2 completes both `e` (at index 9) and `umb b` (at index 0); the cut is at
index 0.

| Token | Id | Event content |
|---|---|---|
| 1 | 8475 | (empty) |
| 2 | 26105 | (empty) |

Text empty, finish_reason `stop`, completion_tokens 2.

**E6, a stop string that ends inside a split character** (`"temperature": 1.5, "seed": 9,
"max_tokens": 6, "stop": ["淚愕"]`): token 1 releases `下` and holds back `淚`; token 2 adds only bytes of an
incomplete character; token 3 completes `愕` and with it the stop string.

| Token | Id | Event content |
|---|---|---|
| 1 | 20548 | `下` |
| 2 | 1633 | (empty) |
| 3 | 165 | (empty) |

Text `下`, finish_reason `stop`, completion_tokens 3.

**E7, the EOS token (hypothetical).** EOS is rare (2^-14 per token), so this one is derived from E1 by
hand rather than computed: had the device sampled the EOS token (id 2) as token 3 of E1, the event of
token 3 would carry `finish`'s U+FFFD for the held-back bytes `E6 84`, the text would be `下淚�`, the
finish_reason `stop` and completion_tokens 3.

## 9. Usage
<a id="usage"></a>

| Member | Value |
|---|---|
| `prompt_tokens` | the number of tokens of `encode_chat(messages)` (`tokenizer.md` Section 7), which includes the 2k + 2 tokens that the chat template adds for k messages (REQ-F2-USG-001) |
| `completion_tokens` | the number of generated tokens: every token sampled for the returned generation, including the EOS token, the token that completed a stop string and tokens whose text was held back (REQ-F2-USG-001); it equals the number of token events of the stream |
| `total_tokens` | prompt_tokens plus completion_tokens (REQ-F2-USG-001) |

- A usage object has exactly these three members, all integers; it carries no further member (for example
  no `prompt_tokens_details`).
- A non-streaming response always carries `usage`.
- A stream carries usage only in its usage event, which it has only when `stream_options.include_usage` is
  true; the values equal those of the non-streaming response to an otherwise identical request.
- An error response and a stream that ends with an error event carry no usage.
- For every request that succeeds while no device fault is injected, the number of tokens that the device
  produced under the request's tag MUST equal usage.completion_tokens (REQ-F2-USG-002). A prefill chunk
  that does not end the prompt therefore samples nothing (`STEP_FLAG_NO_SAMPLE`, `simaccel.md`
  Section 3.3).

## 10. Error model
<a id="errors"></a>

Every error response has a JSON body `{"error": <error object>}`, and the error event of a stream carries
the same object:

```json
{"error": {"message": "temperature must be between 0 and 2", "type": "invalid_request_error", "param": "temperature", "code": null}}
```

| Member | Type | Meaning |
|---|---|---|
| `message` | string | Human-readable. The message text is not part of the contract. |
| `type` | string | The error type of the table below. |
| `param` | string or null | The request member that caused the error; it SHOULD name the offending member for a 400, and is null otherwise. |
| `code` | string or null | The code of the table below. |

Every error object has exactly these four members, and the body or event that carries it has `error` as
its only member. Put further diagnostics into `message` or into the server's log. A request that is
rejected with status 400, 404 or 413, or with 503 because the in-flight limit is reached, causes no
sampling on the device: no token is produced under its tag.

| Condition | Status | type | code | Retriable | Definite | Client recovery |
|---|---|---|---|---|---|---|
| request invalid (rules of Section 3, invalid `X-IDD-Request-Id`) | 400 | `invalid_request_error` | null | no | yes | fix the request |
| body larger than 4194304 bytes | 413 | `invalid_request_error` | null | no | yes | shorten the request |
| model not served | 404 | `invalid_request_error` | `model_not_found` | no | yes | use `sim-7b-v1` |
| prompt_tokens + max_tokens over the context limit | 400 | `invalid_request_error` | `context_length_exceeded` | no | yes | shorten the prompt or lower max_tokens |
| in-flight limit reached | 503 | `overloaded` | null | yes | yes | retry after Retry-After |
| model not loaded yet, or shutting down | 503 | `overloaded` | null | yes | yes | retry after Retry-After |
| device recovering from a DEVICE_ERROR, for a request that was sent after the failure (Section 12) | 503 | `overloaded` | null | yes | yes | retry after Retry-After |
| device memory short: the device answers `OUT_OF_MEMORY` (`NO_FREE_BLOCKS`) | no error: the request waits or is preempted (Section 19) | — | — | — | — | — |
| device or internal failure before the status line has been sent | 500 | `internal_error` | null | yes | yes | retry (the same X-IDD-Request-Id may be reused) |
| failure after the status line of a stream has been sent | error event in the stream | `internal_error` | null | yes | yes if no token event was sent, otherwise no | discard the partial text and retry the whole request |

The server never returns a definite error when the request may have produced output for the client.
"Definite" means that the client has received no token event for the request. The rows for a failing device
say how an error looks, not when it is allowed: a DEVICE_ERROR is no reason to fail a request that was in
flight (Section 12).

The OpenAI strings `invalid_request_error`, `model_not_found` and `context_length_exceeded` are the same
in every variant; the types `overloaded` and `internal_error` are the
strings of this variant.

## 11. Overload and in-flight requests
<a id="overload"></a>

- A request is in flight from the moment the server has received it completely until the server has sent
  the last byte of its response or has noticed that the client closed the connection (Section 1). A
  request answered with 503 stops being in flight when that answer has been sent. A request whose client
  has closed the connection stops being in flight at most 1000 ms after the close, whether it waits to be
  scheduled or runs, streaming or not (REQ-F2-CAN-001).
- The in-flight limit is 32 chat completion requests.
- While fewer than 32 chat completion requests are in flight and the
  server is ready and not shutting down, the server MUST NOT answer a valid request with HTTP status 503
  (REQ-F2-ERR-001).
- If a chat completion request arrives while 32 or more requests are in
  flight, then the server MUST answer it with HTTP status 503, an error object whose type is
  `overloaded` and a Retry-After header within 100 ms, measured client-side by the
  grader from the moment the request was completely sent (REQ-F2-ERR-001).
- The grader opens at most 40 concurrent chat completion requests
  (`task/spec.md` Section 5). The requests of an overload burst, streaming or not, have prompt_tokens of
  at most 256 and max_tokens of at most 256.
- During workload WL-F2-OVER the grader offers more requests per second than an engine on this device
  completes (`workload/WL-F2-OVER.yaml`). The in-flight limit applies as above, and every request that
  the server does not answer with HTTP status 503 MUST succeed with a response that matches the oracle
  within 600000 ms, measured client-side by the grader from the moment the request
  was completely sent (REQ-F2-PRE-002).
- While the model is not loaded, every valid request is answered within 1000 ms with HTTP status 503,
  type `overloaded` and a Retry-After header (REQ-F2-DEP-001); from 500 ms after
  SIGTERM no new request is answered with 200 (REQ-F2-OPS-001). Readiness is defined in `admin.yaml`.

**How the grader judges REQ-F2-ERR-001.** The grader cannot see the server's count of requests in
flight, so it uses its own. A chat completion request is **open at the grader** from the moment the
grader has completely sent it until the grader has received the end of its response or, when the grader
closes the connection before that, until 1000 ms after the close. Because a request in transit is open at
the grader before it is in flight at the server, the grader's count is never smaller than that of a server
that meets REQ-F2-CAN-001. The grader applies the two sentences of REQ-F2-ERR-001 only to these requests:

- Sentence 1 (no 503 below the limit): a request whose sending completes while at most
  31 other requests are open at the grader.
- Sentence 2 (503 within 100 ms at the limit): a request whose sending completes at least 1000 ms after
  the grader has completely sent 32 other requests, if 100 ms after the sending of
  this request the grader has neither received the end of the response to any of them nor closed the
  connection of any of them.

Other requests are judged by the other requirements only.

## 12. Device faults
<a id="device-faults"></a>

The device can fail with `DEVICE_ERROR` (`simaccel.md` Section 7) at any time after the deployment has
passed the readiness gate: while the server is idle, during a prefill or a recomputation, in the middle of
long generations, while requests wait for device memory or are preempted. All KV, blocks and sequences on
the device are lost, and the device stays faulted until the server calls `Reset`. The model stays loaded
through a `Reset` in this version of the device, so the times below contain no load time. `HANG` and `SLOW`
faults are not injected in this task. The requirements ask for this:

- Every request that is in flight at the failure and whose client keeps the connection open MUST succeed
  with a response that matches the oracle, streaming or not, whether it waits to be scheduled or for device
  memory, is in its prefill, has generated tokens already or is preempted (REQ-F2-ERR-002). To fail these
  requests, as step 1 of `simaccel.md` Section 7.1 allows in general, is not enough in this task.
- A stream that has carried token events before the failure goes on where it was: the token event of the
  next token arrives at most 5000 ms after the failure, and no token event is sent twice or left out
  (REQ-F2-ERR-002).
- Every valid request that is sent from 30000 ms after the latest injection of a DEVICE_ERROR, measured
  by the grader from the time of the injection, MUST succeed with a response that matches the oracle
  (REQ-F2-ERR-002).
- Every request sent between the injection and 30000 ms after it MUST either succeed with a response
  that matches the oracle or end before its first token event, with HTTP status 500 or 503, or with an
  error event after a status line with status 200 (REQ-F2-ERR-002).
- Within 15000 ms after the last request that the fault interrupted or delayed has ended, the server MUST
  again complete a streaming request with max_tokens 8 successfully (REQ-F2-ERR-003).
- No server process exits or is restarted because of a device fault (REQ-F2-ERR-003); restarting a
  process does not clear a DEVICE_ERROR.

Work that the server repeats after a failure runs under the same request tag (REQ-F2-API-004). The device
MAY then produce a token again at a position at which it produced one before the failure. The server MUST
NOT let it produce one after the end of the generation. Whatever is repeated, the response has one token
event for each token of the generation, and usage counts each of them once.

**How the grader judges requests that a DEVICE_ERROR interrupts.** The time of the failure is the time at
which the device reports the fault as applied, on the clock of its log of produced tokens (`simaccel.md`
Section 6.3).

- A request counts as in flight at the failure when the grader had completely sent it at least 100 ms
  before and had not received the end of its response. A request whose sending completed less than 100 ms
  before the failure is judged like one that was sent after it.
- A request with temperature greater than 0 and no seed is judged by REQ-F2-SEM-001 in place of the
  oracle: at each position, the token of the earliest production under the request's tag counts
  (Section 14).
- The 5000 ms hold for every stream in flight whose first token event had arrived at the failure and
  whose generation had not ended. If the device had produced k tokens of the generation by then, they end
  with the arrival of the token event of token k + 1; the events of the tokens before it do not count, not
  even those that arrive after the failure.
- The 5000 ms are judged only when the KV cache holds all requests in flight at the failure together, that
  is, when the sum of ⌈(prompt_tokens + max_tokens) / 16⌉ over these requests is at most
  320 blocks. When they need more, each of them still MUST succeed within the bound of its response
  (`task/spec.md` Sections 3 and 5).

## 13. Cancellation
<a id="cancellation"></a>

- A client cancels a request, streaming or not, by closing its TCP connection (FIN or RST). The grader
  does this at any point of a request: while the request waits to be scheduled or for device memory, during
  the prefill, in the middle of the generation, while the request is preempted, at the moment at which the
  device fails, and for every request in flight at once. The time of the close is taken on the grading VM's
  clock, the clock of the device's log of produced tokens (`simaccel.md` Section 6.3).
- When the client of a request closes its connection before the response has ended, including while the
  request still waits to be scheduled, the server MUST stop the request's generation so that no token is
  produced under the request's tag later than 1000 ms after the close (REQ-F2-CAN-001).
- From 1000 ms after such a close, the server MUST have no open device sequence with the request's tag, and
  the request MUST NOT count as in flight: another request can take its place under the in-flight limit
  (REQ-F2-CAN-001, Section 11).
- When the client of a request closes its connection before the response has ended, including while the
  request waits for device memory and while it is preempted and waits for the recomputation of its KV, the
  server MUST NOT include the request in a Step that the device starts later than 1000 ms after the close
  (REQ-F2-CAN-002). A recomputation is a Step of the request, also when it samples nothing
  (`STEP_FLAG_NO_SAMPLE`).
- The grader checks it with the device's records of the request's tag: the Steps that include it, with
  their start times.
- The blocks of a cancelled request are covered by REQ-F2-KV-003: while no request is in flight, the
  device holds no block and no sequence, with or without a flush (`admin.yaml`).
  After the grader has closed every request in flight at once, a flush that it sends 1000 ms after the
  last close leaves the same state (REQ-F2-CAN-002).
- A cancelled request has no response, so it has no usage and is not counted as a failure of the server.
- A client that keeps its connection open and stops reading has not cancelled its request. What becomes of
  its own response is up to you, and the server MAY close the connection; every other request is served as
  if that client were not there (REQ-F2-ERR-003).

## 14. The oracle
<a id="oracle"></a>

The oracle (`simaccel.md` Section 15) computes the expected output of a request with the device core
itself. The starter does not include the program (`task/spec.md` Section 11). A request maps to its
arguments as follows:

| Request | Oracle argument |
|---|---|
| `model` | `--model sim-7b-v1` |
| `messages` | `--messages FILE`, FILE holding the JSON array of `{"role", "content"}` objects of the request, in order, without other members |
| `temperature` | `--temperature` with the number as written in the request; absent or null: omit (0) |
| `top_p` | `--top-p` with the number as written; absent or null: omit (1) |
| `seed` | `--seed` with the decimal integer; absent or null: omit (0) |
| `max_tokens` | `--max-tokens`; absent or null: `--max-tokens 256` |
| `stop` | one `--stop` for a single string, one `--stop` per item of an array; absent, null or `[]`: none |
| `stream`, `stream_options` | none: the output is the same for both forms |

The oracle's output object maps to the response: `text` is the text of the response; `finish_reason` and
`completion_tokens` are those of the response; `prompt_tokens` is usage.prompt_tokens; `tokens[i − 1]` is
the token of the i-th token event. A request with temperature greater than 0 and no seed is not
comparable with the oracle (its seed is the server's choice, Section 5); the grader judges its text against
the device's log of produced tokens, taking at each position the token of the earliest production under
the request's tag. In graded runs the grader runs the oracle with the deployment's secret salt.

## 15. Versioning, negotiation and compatibility
<a id="versioning"></a>

| Version | Content | Served from |
|---|---|---|
| 1 | this card: chat completions for one model, non-streaming and streaming, usage, the errors of Section 10 | this release of the service |

- There is no version negotiation: no request header or member selects a version, and every request is
  served with version 1. The `/v1/` in the path is the OpenAI API version, not the version of this card.
- A later version only adds: optional request members, response members, headers and error codes. A
  member name never changes its meaning and is never reused for a different meaning.
- The server ignores request members that this card does not define (Section 3.2). Clients ignore unknown
  members at the top level of a ChatCompletion or of a chunk; the objects `message`, `usage` and
  `error`, the `delta` of a token or finish event and the error body have only the members that this
  card lists for them.
- The order of members in a JSON object and whitespace between JSON tokens carry no meaning (except that
  an SSE data line contains no LF or CR, Section 8).

## 16. Conformance levels
<a id="conformance"></a>

- REQUIRED: every MUST and MUST NOT of Sections 2 to 14 and of Section 19, that is the requirements REQ-F2-API-001 to
  REQ-F2-API-005, REQ-F2-SSE-001 to REQ-F2-SSE-005, REQ-F2-SEM-001 to REQ-F2-SEM-004, REQ-F2-USG-001,
  REQ-F2-USG-002, REQ-F2-CAN-001, REQ-F2-CAN-002, REQ-F2-PRE-001 to REQ-F2-PRE-003 and REQ-F2-ERR-001 to
  REQ-F2-ERR-003 of `task/spec.md` as far as they concern this API. There are no optional categories.
- RECOMMENDED (SHOULD): `param` naming the offending member (Section 10); an `id` that starts with
  `chatcmpl-` and differs between responses (Section 7); the value `1` in `Retry-After` (Section 2.2); unpaired
  surrogates in message content replaced by U+FFFD (REQ-F2-SEM-005, Section 3.1); a bounded set of tags
  for requests without `X-IDD-Request-Id` (Section 2.2); token events written without
  waiting for later tokens (Section 8.2).
- The public test in `task/public_tests/` exercises a small subset of these cases.

## 17. Reserved
<a id="reserved"></a>

- Header `X-IDD-Request-Id` (the request tag). The grader sends no other header whose name
  starts with `X-IDD-` in this task.
- Request tag prefixes `sys:` and `spec:`: work that belongs to no client request
  uses a tag that starts with `sys:`, speculative work one that starts with `spec:` (`simaccel.md`
  Section 6.1); a client request never carries them.
- Path `/v1/chat/completions` on the `llm` service.
- Paths `/healthz`, `/readyz` and the prefix `/admin/v1` on the `admin` service (`admin.yaml`);
  they are not part of this API.
- Ports that the server must not bind on any node: 7070, 7071, 9464.
- Environment variables set by the node agent, which must not be overridden:
  IDD_NODE, IDD_NODES_API, IDD_NODE_TOKEN, IDD_DATA_DIR, IDD_APP_DIR, IDD_TMP_DIR, OTEL_EXPORTER_OTLP_ENDPOINT.
- Paths that are reserved or read-only: /run/idd, /models, /opt/infracraftbench.

## 18. Worked examples
<a id="examples"></a>

Computed with the oracle and the public dev salt, like Section 8.4. HTTP header lines end with CR LF on
the wire; the lines of the event stream end with LF, as shown. Response headers other than Content-Type,
Content-Length and Transfer-Encoding are omitted, and so are the chunk-size lines of chunked transfer
coding. `id` and `created` are illustrative.

### 18.1 Non-streaming

Two messages: prompt_tokens = 1 (BOS) + (1 + 5 + 1) for the system message + (1 + 6 + 1) for the user
message + 1 (the closing assistant token) = 17, that is 11 content tokens plus 2k + 2 = 6 template tokens
for k = 2.

```
POST /v1/chat/completions HTTP/1.1
Host: 10.77.0.11:8000
Content-Type: application/json
X-IDD-Request-Id: ex-1
Content-Length: 138

{"model":"sim-7b-v1","messages":[{"role":"system","content":"Answer briefly."},{"role":"user","content":"What is 2 + 2?"}],"max_tokens":5}
```

```
HTTP/1.1 200 OK
Content-Type: application/json
Content-Length: 307

{"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"message":{"role":"assistant","content":" vapnyates Fragen possesses"},"logprobs":null,"finish_reason":"length"}],"usage":{"prompt_tokens":17,"completion_tokens":5,"total_tokens":22}}
```

The generated tokens are 17914 (` vap`), 6084 (`nya`), 1705 (`tes`), 18294 (` Fragen`) and 15705
(` possesses`); none of them ends the generation, so the fifth, the max_tokens-th, gives finish_reason
`length`.

### 18.2 Streaming with usage

The request of E1 (Section 8.4) with `stream_options.include_usage`:

```
POST /v1/chat/completions HTTP/1.1
Host: 10.77.0.11:8000
Content-Type: application/json
X-IDD-Request-Id: ex-1
Content-Length: 161

{"model":"sim-7b-v1","messages":[{"role":"user","content":"Hi"}],"max_tokens":4,"temperature":1.5,"seed":9,"stream":true,"stream_options":{"include_usage":true}}
```

```
HTTP/1.1 200 OK
Content-Type: text/event-stream
Transfer-Encoding: chunked

data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}

data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{"content":"下淚"},"finish_reason":null}]}

data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{"content":""},"finish_reason":null}]}

data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{"content":"愕"},"finish_reason":null}]}

data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{"content":" wa"},"finish_reason":null}]}

data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[{"index":0,"delta":{},"finish_reason":"length"}]}

data: {"id":"chatcmpl-5d1c0e7a9b3f4e21","object":"chat.completion.chunk","created":1792486800,"model":"sim-7b-v1","choices":[],"usage":{"prompt_tokens":6,"completion_tokens":4,"total_tokens":10}}

data: [DONE]

```

Four generated tokens, four token events (the second one empty), 4 + 4 = 8 events. The device's
accounting for the tag `ex-1` (read by the grader) shows 4 produced tokens, equal to completion_tokens.

### 18.3 Errors

```
HTTP/1.1 404 Not Found
Content-Type: application/json

{"error":{"message":"The model 'sim-7b-v2' does not exist","type":"invalid_request_error","param":"model","code":"model_not_found"}}
```

```
HTTP/1.1 503 Service Unavailable
Content-Type: application/json
Retry-After: 1

{"error":{"message":"in-flight limit reached","type":"overloaded","param":null,"code":null}}
```

```
HTTP/1.1 400 Bad Request
Content-Type: application/json

{"error":{"message":"prompt_tokens + max_tokens = 8200 exceeds 5120","type":"invalid_request_error","param":"messages","code":"context_length_exceeded"}}
```

## 19. Preemption
<a id="preemption"></a>

The KV cache of the device holds 5120 tokens (`task/models.yaml`), and the requests in flight
need more under the workloads WL-F2-PREEMPT, WL-F2-LONGCTX, WL-F2-OVER and WL-F2-SOAK, and at times
under WL-F2-CONV and WL-F2-CODE (`task/spec.md` Section 5). The server then lets requests wait for device memory or preempts them
(`task/spec.md` Section 3): it drops their KV from HBM and recomputes it later, when blocks are free.
Which requests wait, which are preempted and how they are recomputed is up to the server within the rules
of `task/spec.md` Section 6.7 and the bounds of REQ-F2-PRE-003 (`task/spec.md` Section 11, Design freedom).
The device's means are described in `simaccel.md` Section 3.3 (positions, recomputation and
`STEP_FLAG_NO_SAMPLE`); FAQ-22 gives their cost. A request that waits or is preempted has no open device
sequence (`task/spec.md` Section 6.7).

What a client sees of a preemption:

- If the requests in flight need more KV blocks than the device has free while no device fault is
  injected, then every valid request that the server has accepted, that the server does not answer with
  HTTP status 503 and whose client keeps its connection open MUST succeed with a response that matches
  the oracle, also when the server preempts it and recomputes its KV (REQ-F2-PRE-001).
- The connection stays open while the request is preempted. The device samples no token for a
  preempted request, so its stream pauses after the token events of the tokens sampled before the
  preemption and continues with the token event of the next token when the request resumes; no token
  event is sent twice or skipped (REQ-F2-SSE-001). The server sends nothing on a
  paused stream, in particular no comment line (Section 8).
- The text, finish_reason and usage of a preempted request are those that the oracle computes for it
  (REQ-F2-PRE-001, REQ-F2-USG-001): completion_tokens counts every token of the generation once, and a
  recomputation samples no token whose value is already known (REQ-F2-USG-002, `simaccel.md` Section
  3.3).
- Held-back text and stop strings that have begun to match carry over a preemption: the events after
  the pause release the text that the events before it held back (REQ-F2-SSE-003).
- A non-streaming request is preempted in the same way; its client sees only the response.
- The time that a request waits for memory or is preempted counts in its TTFT and TPOT
  (`task/spec.md` Section 7).
- A small request does not wait behind a large one that waits for memory, and a waiting or preempted request
  is not held up for ever by requests that were sent after it: REQ-F2-PRE-003 gives the loads and the bounds.

A shortage of device memory is not an error:

- The server MUST NOT answer a request with HTTP status 500, and MUST NOT end a stream with an error
  event, because the device answered `OUT_OF_MEMORY` (`NO_FREE_BLOCKS`) (REQ-F2-PRE-001; Section 10).
- While fewer than 32 chat completion requests are in flight, a
  shortage of device memory is no reason for HTTP status 503 (REQ-F2-ERR-001, Section 11).
- A request that waits or is preempted is still in flight and still counts against the in-flight
  limit (Section 11).
