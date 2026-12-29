<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Fennel 2.2 architecture

Fennel serves `sim-7b-v1` behind an OpenAI-style API. Release 2.2 is **colocated**: each engine
prefills and decodes the requests it admits.

```
 clients (Python / TypeScript SDK, raw HTTP)
        |
   fennel-gateway (Go, gw:8080) ---- registry + serving config poll (1 s) ----+
        |  POST /v1/engine/generate (NDJSON stream)                            |
        v                                                                      v
   fennel-engine (Rust + C bridge, n1..n4:9100) -- heartbeat 1 s / config 5 s -> fennel-control (Python, gw:7100)
        |  libsimaccel C ABI                                                  ledger (SQLite), admin API
        v
   SimAccel device (one per engine node)
```

## Engine

- One scheduler thread owns the device (`engine/src/sched.rs`). Each iteration admits waiting
  requests, builds one Step (decodes first, then prefill chunks of at most 512 tokens within a budget
  of 768 input tokens), runs it and streams sampled tokens.
- Blocks come from a LIFO reserve (`engine/src/kv.rs`) refilled with one `AllocBlocks` per 64 blocks;
  finished sequences give their blocks back to the top of the reserve, and full prompt blocks go to a
  prefix cache keyed by a hash chain. Unreferenced cache entries are evicted LRU when the device runs
  out of blocks. When even that fails the youngest running sequence is preempted and recomputed.
- Text is produced by libsimtok's stream decoder, one decoder per sequence (`engine/native/bridge.c`).
- Device faults: on `DEVICE_ERROR`, a stale epoch or a hung Step the engine fails every running
  request (`definite` when no token was streamed yet), resets the device and reloads the model.
- Cancellation: the engine stops a request when it can no longer deliver its next event (the
  gateway closed the connection) or when `POST /v1/engine/cancel` names it.

### Engine protocol (internal; may be changed)

`POST /v1/engine/generate` with `{"request_id","model","messages","max_tokens","temperature","top_p",
"seed","stop"}` (all sampling fields explicit; `seed` a decimal string or null). Errors before the
request starts are plain JSON statuses (`400`, `409`, `503`, `500` with `{"error":{"code","definite"}}`).
Otherwise `200` with NDJSON events:

```
{"kind":"start","request_id":..,"prompt_tokens":m,"release":"sim-7b-v1","node":"n2"}
{"kind":"token","index":i,"token_id":t,"text":".."}
{"kind":"done","finish_reason":"stop"|"length","prompt_tokens":m,"completion_tokens":k}
{"kind":"error","code":..,"definite":bool,"message":..}
```

`start` is written when the scheduler admits the request. Other routes: `POST /v1/engine/cancel`,
`POST /v1/engine/flush`, `GET /v1/engine/state`, `GET /metrics`, `GET /healthz`, `GET /readyz`.

## Gateway

- Validates the public request (`gateway/internal/api/chat.go`), picks the replica with the fewest
  outstanding requests (prefix-hash affinity breaks ties), and relays the engine stream as SSE.
- If an engine does not start a request within 5 s, refuses it with a definite error, or is
  unreachable, the gateway tries one other replica. A stream that fails before its first token is
  re-dispatched the same way.
- Usage: the relay records the usage of every engine leg that finished (`done`) and sends one ledger
  record per leg to the control plane; cancelled and failed streams are billed with the token events
  written.
- `/metrics` re-exports the series of every engine (lines starting with `fennel_`) so that dashboards
  can scrape the gateway alone.

## Control plane

Replica registry (heartbeats; a replica is ready while it has beaten in the last 3 s), serving
config (colocated only in 2.2; engines read it every 5 s, the gateway every second), usage ledger
and admin API (`interfaces/fennel-api.md`, `interfaces/serving-config.md`).

## SDKs

Both SDKs default to a 5 s timeout per network operation and two retries with a fixed 200 ms backoff.
A stream that breaks is reopened and the events already delivered are skipped.

## Operations

- `./build.sh` builds everything offline; `./deploy.sh up|status|down` drives the node agents;
  `./selftest.sh` runs `tests/selftest.py` against a deployment.
- `codebase/tests/unit.sh` runs the unit tests of the three server components.
