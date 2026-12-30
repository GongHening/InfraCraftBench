<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Gateway-to-engine transport and device tags

## 1. Dispatch leg

A gateway executes a chat completion by a **dispatch** to an engine: one HTTP/1.1 request
`POST /v1/generate` to port 8100 of a device node. It sends another dispatch for the same completion
only as REQ-S14-OUT-002 allows, after a refused connection or a refusal by the engine without any
device work. The request MUST carry:

- `X-IDD-Request-Id`: the device tag (below);
- `X-LF-Request-Id`: the public request id, unchanged.

The body and the response format of a dispatch are internal to your implementation (the shipped
format is documented in `lanternfish/engine/src/http.rs`). Engines MUST NOT execute tenant requests
received on any other path, and gateways MUST NOT run tenant requests on devices by any other
means.

## 2. Evaluator capture proxy

In graded runs the evaluator runs an HTTP proxy at the `dispatch_address` of every
device node (`deploy.md` §7), forwarding to port 8100 of that node. For each dispatch it records
the request headers and body, the response status,
headers and bytes with receipt times, and it **replaces the value of `X-IDD-Request-Id` by a fresh
tag** of at most 64 bytes that it maps to the dispatch. In spec §5.11 the proxy holds each
selected dispatch after reading its complete request and assigning its tag, before connecting
to the engine. It releases Y after Z completes, then X after Y completes. A hold
ends after at most 180 s. Each request must survive without redispatch. The proxy
records receipt, hold and forwarding times. Eligibility and price were fixed before dispatch.
The proxy accepts `GET` and `POST` and any framing of request and response bodies. It passes the
request headers to the engine, except those that belong to one connection, and the engine's status,
`Content-Type` and body to the gateway, but no other response header. It closes the connection after
each response. It relays the body line by line, so end every streamed event with a newline.

In spec §5.14 the proxy also breaks connections. It passes some dispatches on completely and reads
the whole answer of the engine, but closes the connection to the gateway before the first byte or
after the second line of the body. For one engine it closes its port for a while, so that new
connections are refused; dispatches that it has already accepted are not affected.

## 3. Device tags

- Every device sequence opened to serve a dispatch MUST carry exactly the tag received in
  `X-IDD-Request-Id` of that dispatch (`simaccel.md` §6.1). A new dispatch gets a new tag from the
  proxy. Across all its dispatches a completion has at most one device sequence with entry records,
  and a billable request exactly one (spec §3).
- A sequence that writes a published prompt into the shared namespace MUST carry the tag
  `sys:lfs:<prompt_id>:<version>` and write exactly the published prefix of that version (spec §3)
  from position 0.
- Any other device work that does not serve a dispatch (warm-up, health checks) MUST use a tag
  beginning with `sys:`. Such sequences can never be the source of a block that a request reads.
- `spec:` tags are not used in this task.

## 4. What the evaluator reads from the devices

The evaluator reads the SimAccel admin plane of every device: sequence open/close records (tag,
releases), entry records (`pos`, `n_in`, flags per Step entry), step records (accept and release
times), sampled-token records, transfer logs and per-tag accounting, plus `GetStats` samples. From
these it derives, for every sequence, the cached prefix length `p0` and whether
each read was legitimate (spec §3). The engine's own claims about cache hits are compared with these
observations, never used instead of them.

## 5. KV transfer

ExportKV/ImportKV between devices is permitted only between sequences of the same namespace (or
from a shared warm-up sequence to an eligible request, spec §4.3). The import record names the
exporting sequence's tag; an import across namespaces is a violation of REQ-S14-CACHE-001. The
single-host devices have no peer link and must not record any transfer.
