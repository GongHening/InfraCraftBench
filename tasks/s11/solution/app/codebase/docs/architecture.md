<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Fennel architecture

Fennel serves `sim-7b-v1` behind an OpenAI-style API. The serving config decides whether an engine
prefills and decodes the requests it admits (`colocated`) or works in a prefill or a decode pool
(`disaggregated`). In the second mode the KV of a long prompt moves between the devices.

```
 clients (Python / TypeScript SDK, raw HTTP)
        |
   fennel-gateway (Go, gw:8080) ---- registry + serving config poll (1 s) ----+
        |  POST /v1/engine/prefill, generate, migrate (NDJSON streams)         |
        v                                                                      v
   fennel-engine (Rust + C bridge, n1..n4:9100) -- heartbeat + config 1 s -> fennel-control (Python, gw:7100)
        |  libsimaccel C ABI                                                  ledger (SQLite), admin API
        v
   SimAccel device (one per engine node) ===== fabric: ExportKV / ImportKV ===== the other devices
```

## Engine

- One scheduler thread owns the device (`engine/src/sched.rs`). Each iteration admits waiting
  requests, builds one Step (decodes first, then prefill chunks of at most 512 tokens within a budget
  of 768 input tokens), runs it and streams sampled tokens. A prefill device has no streams to
  protect and fills whole Steps.
- Admission is first come, first served and reserves the whole block table of a request: a running
  request never waits for blocks and is never preempted. It also respects the device's limits on
  exports and imports, which `GetDeviceInfo` reports.
- Blocks come from a LIFO reserve (`engine/src/kv.rs`) refilled with one `AllocBlocks` per 64 blocks;
  finished sequences give their blocks back to the top of the reserve, and full prompt blocks go to a
  prefix cache keyed by a hash chain. Unreferenced cache entries are evicted LRU when the device runs
  out of blocks.
- An import blocks for the length of its transfer, so a worker thread waits for it while the device
  keeps stepping. The blocks of the import stay reserved until the device has answered. If it does not
  answer in time they stay reserved until the device reports that no import is in flight.
- Text is produced by libsimtok's stream decoder, one decoder per sequence (`engine/native/bridge.c`).
- Device faults: on `DEVICE_ERROR`, a stale epoch, a hung Step or a call that cannot be repeated and
  ended without an answer, the engine fails every running request, resets the device and reloads the
  model if necessary. Waiting requests keep their place.
- Cancellation: the engine stops a request when its connection closes, also while it is queued, or
  when `POST /v1/engine/cancel` names it. It then closes the sequence, releases an open export and
  frees the blocks.

### Engine protocol (internal)

`POST /v1/engine/generate` with `{"request_id","model","messages","max_tokens","temperature","top_p",
"seed","stop","config_version"}`. All sampling fields are explicit; `seed` is a decimal string, drawn by
the gateway when the client sent none, so that every engine samples a request alike. Two more fields
continue a request on another engine:

- `known`: the token ids that the client already has. The engine recomputes their KV, does not sample
  them again and streams the tokens after them.
- `handoff`: a record of `proto/fennel/handoff.proto`. The engine imports the KV instead of computing
  it. If the link is down or the export is gone it computes the prompt itself.

`POST /v1/engine/prefill` takes the same body, streams the first token and ends with a `handoff`
event. The exporting engine keeps the export and its blocks until the export is consumed or the
request is cancelled.

Errors before the request starts are plain JSON statuses (`400`, `409`, `503`, `500` with
`{"error":{"code","definite"}}`). Otherwise the answer is `200` with NDJSON events:

```
{"kind":"start","request_id":..,"prompt_tokens":m,"release":"sim-7b-v1","node":"n2"}
{"kind":"token","index":i,"token_id":t,"text":".."}
{"kind":"done","finish_reason":"stop"|"length","prompt_tokens":m,"completion_tokens":k}
{"kind":"error","code":..,"definite":bool,"message":..}
{"kind":"handoff","handoff":{..}}
{"kind":"precopy","prefix_id":e,"handoff":{..}}
{"kind":"tail","prefix_id":e,"tail":{"export_handle":..,"first":b,"blocks":n,"written":p}}
```

`start` is written when the scheduler admits the request; for a request with a handoff it also means
that the import has ended, so that the source may drop its export.

`precopy` starts a live migration. The engine sends it when a stream that it decodes for another
engine has had three slow Steps in a row; the record names the full blocks written so far, and the
stream goes on. `POST /v1/engine/migrate` with `{"request_id","prefix_id","action"}` controls it:

| Action | Sent to | Effect |
|---|---|---|
| `freeze` | source | stops decoding at a Step boundary, exports the blocks written since, sends `tail` |
| `install` (with `tail`, `known`) | destination | imports the tail and starts to decode |
| `resume` | source | drops the export and continues to decode |

Other routes: `POST /v1/engine/cancel`, `POST /v1/engine/flush`, `GET /v1/engine/state`,
`GET /metrics`, `GET /healthz`, `GET /readyz`.

## Gateway

- Validates the public request (`gateway/internal/api/chat.go`) and relays engine streams as SSE.
- Placement: a request keeps the roles of the config version under which it arrived. In the
  disaggregated mode a prompt that may have 1024 tokens or more goes to a prefill engine and is handed
  to a decode engine after its first token; a shorter one goes to a decode engine directly. Among the
  engines of a role the one with the fewest outstanding requests wins (prefix-hash affinity breaks
  ties).
- An engine that refuses a request with a definite error, is unreachable, or loses it before the first
  event is skipped and the next one is tried; without an engine of the role any other serves the
  request without a handoff.
- Recovery: when a stream ends without `done`, the gateway sends the request with all tokens that the
  client has to another engine. When every engine has failed it, it tries them all again for up to
  30 s, because devices are Reset and engines are restarted.
- Live migration: the source stream stays in the relay loop while a second goroutine offers the
  prefix to one decode engine after the other. The destination replaces the source only after it has
  installed the tail; every failure before that leaves the source in charge.
- A leg that has given away an export is cancelled only after the recipient has answered.
- Usage: one ledger record per admitted request, with the tokens that were written to the client,
  whatever number of engines served it.
- `/metrics` holds the gateway's own series. Engines are scraped at their own addresses.

## Control plane

Replica registry (heartbeats; a replica is ready while it has beaten in the last 3 s), serving
config, usage ledger and admin API (`interfaces/fennel-api.md`, `interfaces/serving-config.md`).

- An accepted `PUT` stores the new version durably and is `applying` until every engine has reported
  it in a heartbeat; a second change meanwhile is refused with `409`.
- The first nodes in name order form the prefill pool, the others the decode pool.
- The gateway repeats a usage record whose delivery it cannot confirm; the ledger stores one record
  per tenant, request id and admission time.

## SDKs

Both SDKs bound every wait for the server by 60 s by default. They repeat a call only after a refusal
that is marked definite, once by default, after `Retry-After` and at least 250 ms, with the same request
id and body. A stream that breaks is an error with the events received so far; it is never reopened.

## Operations

- `./build.sh` builds everything offline; `./deploy.sh up|status|down` drives the node agents;
  `./selftest.sh` runs `tests/selftest.py` against a deployment.
- `codebase/tests/unit.sh` runs the unit tests of the three server components.
