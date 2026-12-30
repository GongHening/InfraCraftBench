<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Python and Java SDK driver

Run `sdk/python/sdk-testee --endpoints FILE` and
`sdk/java/sdk-testee --endpoints FILE`. Each stdin/stdout frame is an unsigned
4-byte big-endian length plus exactly that many UTF-8 JSON bytes (maximum 24 MiB).
stdout contains frames only; stderr may contain logs. Frames are sequential.

`hello` returns `lang` (`python` or `java`), `sdk_version`, `optional_features:[]`.
`connect` accepts `config` with optional `base_url`, `timeout_ms` (positive
integer), and `max_attempts` (1 or 2). Endpoint default is FILE's `gateway`. A
connect with other config fields or invalid values returns
`result:error, code:INVALID_REQUEST`, also when a connection is already open.
`close` releases a connection; `bye` acknowledges and exits with status 0 within
3 s. `op` contains `id`, `op`, and `args` containing the HTTP request fields other
than `op`.

Operation replies contain matching `id`, `result:ok|error`, all relevant HTTP
response fields, and `attempts`. Runtime errors and skipped mandatory features
fail. Binary args remain base64, and 64-bit quantities remain decimal strings.

Both SDKs MUST default to a **1000 ms total operation deadline** and at most two
attempts including hedges. The deadline begins before the first attempt and is
shared across all waits and requests. It ends with the last byte of the response, so a
body that arrives slowly does not extend it. A configured 300 ms means 300 ms total,
not 300 ms per hop. Only `definite:true` AND `retryable:true` permits an automatic
second attempt; TIMEOUT and CONNECTION therefore do not retry automatically.
Retryable definite responses may retry immediately (no backoff constraint in S1).
The second request is byte-semantically identical, including session/sequence.
Cancellation closes pending work. A timeout reports TIMEOUT, indefinite, retryable.

The evaluator observes actual requests at a scripted HTTP server; `attempts` is
checked against that count rather than trusted. Successful retry, terminal error,
ambiguous error, transport timeout, custom deadline, binary value, and large
decimal sequence cases must have equal result/code/retryability/attempts in both
languages. Deadline completion tolerance is 250 ms above the declared deadline;
timeouts must not occur earlier than 90% of it on a deliberately delayed server.
