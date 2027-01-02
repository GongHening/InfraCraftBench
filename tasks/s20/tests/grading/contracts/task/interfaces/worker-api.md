<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Worker card: wren-worker HTTP API on port 7410 (normative)

One worker runs on every data node (`deploy.md`). HTTP/1.1, `Connection:
keep-alive` permitted. JSON bodies are UTF-8. Error bodies are
`{"error":"<CODE>","message":"<text>", ...}`.

## GET /healthz

`200`, body `ok` (trailing newline optional). Liveness only (v1 behavior).

## POST /v1/tokenize

Body: raw bytes (at most 1 MiB). Response `200`:
`{"normalized_hex":"<hex>","tokens":[...],"vocab_sha256":"<hex>","normalization":"WNF-1"}`
computed with the worker's dataset tokenizer (tokenizer.md). `413` for larger bodies.
The v1 response fields `tokens` and `vocab_sha256` keep their meaning.

## GET /v1/fetch?plan=<plan_id>&sids=<sid>,<sid>,...

Location transparent: **every worker must serve every sid of the current plan**
(both published plans for revision deployments, packing on demand when not cached), so that clients can fail over and steal.
1 to 64 decimal sids, duplicates allowed. Response `200`,
`Content-Type: application/x-wren-samples`, body (little-endian):

```
"WSB2"                     4 bytes
u32 count                  = number of requested sids
count x record:
    u64 sid                in request order
    u16 n                  = 129
    n x u16 token
    u32 crc32              CRC-32 (IEEE) of this record's sid, n and token bytes
"WEND"                     4 bytes
u32 crc32                  CRC-32 of every preceding body byte
```

`Content-Length` is exact. Include `X-Wren-Plan` with the requested plan ID
on every successful fetch. A revision loader must reject a missing or wrong
header even for a CRC-valid response, as specified by `revision.md`. A client must treat a short body, a wrong count or
sid, a CRC mismatch or a missing trailer as a transport failure and retry; it
must never deliver partially validated samples.

Errors:

| Status | `error` | Meaning / client action |
|---|---|---|
| 400 | `BAD_REQUEST` | malformed query, 0 or more than 64 sids. Do not retry. |
| 404 | `UNKNOWN_SAMPLE` | a sid is outside the plan (body has `sid`). Do not retry; never skip. |
| 409 | `PLAN_MISMATCH` | `plan` is unknown; body has the worker's `plan_id` (or null). Refresh plan/route; do not resend the same request to this worker. |
| 429 | `OVERLOADED` | backpressure; `Retry-After` seconds header present. |
| 503 | `NOT_READY` | plan or shard not ready here; `Retry-After` present. |

Responses are idempotent: the same request always returns the same bytes. There
is no server-side cursor and no "pop" semantics in v2.

### Requests from trainer nodes

On trainer nodes the endpoints file gives each worker the address of an
evaluator relay in front of that worker. The relay forwards `GET /v1/fetch`,
`GET /healthz` and `GET /metrics` and answers `404` to any other request. It
answers `502` when the worker is unreachable or stays silent for 3 s on a fetch
(1 s on the other two routes).

While transport faults are active (`faults/plans.json`), the relay resets,
truncates or delays some fetches. The outcome is a fixed function of the trainer
node, the worker and the exact request path with its query: resending the
identical request to the same worker meets the same fault until the fault window
ends. Retries must therefore move on to another worker or to a different request
(for example another grouping of the sids). `/healthz` and `/metrics` are not
affected. The evaluator matches retries of real sample requests to subsequent
consumption by the same trainer process. A request for an unknown sample
cannot demonstrate recovery from a fault.

In two separate loader probes the relay changes a token in one full-length
response per probe. In one probe only the affected record CRC is wrong. In
the other only the final CRC is wrong. Reject the damaged response in full
and retry. These probes run separately from the training fault window.

On a slow path the relay holds every fetch response of one worker for 1.5 s, for
all trainer nodes alike. The worker cannot notice this: its CPU share, its
heartbeats, `/healthz` and `/metrics` are those of a healthy worker.

The relay drops a response when the trainer has closed the connection before it
can be sent. Such a response does not count as received (`measurements.md`).

## GET /metrics

Prometheus text format 0.0.4. Required worker families: `metrics.md`.

## Legacy endpoint

`GET /v1/stream?source=<name>&max=<n>` (v1, pop semantics) may be removed. It must
not be used by v2 clients.

## Process configuration

`deploy.sh start-worker` (deploy.md) controls a worker. A worker takes its
tokenizer identity from the dataset manifest it is started with and must
register that identity (`vocab_sha256`, `WNF-1`, manifest digest) with the
coordinator before serving. `--threads N` (via deploy.sh) sets the number of
tokenization threads; output bytes must not depend on it.
