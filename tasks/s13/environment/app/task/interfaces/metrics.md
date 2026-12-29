<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Metrics contract, halyard-metrics/2

Every service exposes Prometheus text format 0.0.4 at `GET /metrics`. The router's metrics are the
basis of the canary dashboards, so every request-level series is labelled by the **served release**
(canonical id, `releases.md`); the requested name (`sim-7b`, `sim-7b:support`, a release id) is a
separate label. A scrape is answered within 10 s. The legacy series labelled only by the requested
model mixed both releases.

## 1. Router (llm endpoint, port 8080)

| Metric | Type | Labels | Increment |
|---|---|---|---|
| `halyard_requests_total` | counter | `model`, `release`, `outcome` | once per HTTP request on `/v1/chat/completions` when its response ends |
| `halyard_prompt_tokens_total` | counter | `release` | by `usage.prompt_tokens` of each `outcome="success"` request |
| `halyard_completion_tokens_total` | counter | `release` | by `usage.completion_tokens` of each `outcome="success"` request |
| `halyard_prefix_reused_tokens_total` | counter | `release` | prompt tokens reused from the prefix cache, successful requests |
| `halyard_ttft_seconds` | histogram | `release` | router-observed time to first content event, successful streams |
| `halyard_rollout_weight` | gauge | `family`, `release` | current weight of the new release (0..100) |

`outcome` is `success` (HTTP 200 and a complete body, including `[DONE]` for streams),
`client_error` (4xx), `server_error` (5xx, or a stream that ended with an error event), `cancelled`
(client went away). `release` is the served release id, or `-` when the request ended before a
serving tuple was resolved (401, 400, 404). Replays from the idempotency store count as requests
with `outcome="success"` and add their stored usage. Counters are process-lifetime counters
starting at 0; a scrape never decreases them except across a restart.

## 2. Engine (metrics endpoint list, port 8100 on each replica)

| Metric | Type | Labels |
|---|---|---|
| `halyard_engine_resident_release` | gauge 0/1 | `release` (every catalog release; 1 iff loaded on the device) |
| `halyard_engine_cached_blocks` | gauge | `release` |
| `halyard_engine_running_sequences` | gauge | `release` |
| `halyard_engine_kv_blocks_total` | gauge | none |

## 3. Reconciliation

The evaluator scrapes the router at quiescent points (no request in flight for at least 10 s), and
the router and every engine each 15 s during the run. `halyard_requests_total` carries exactly the
three labels of Section 1 and the two token counters carry a canonical release id. Between two
quiescent router scrapes, for every release `R`: the increase of
`halyard_requests_total{release="R",outcome="success"}` summed over `model` equals the number of
successful chat requests served by `R` that the evaluator observed at ingress, and the increases of
`halyard_prompt_tokens_total{release="R"}` and `halyard_completion_tokens_total{release="R"}` equal
the sums of their device-observed usage.

The durable replay subtrial brackets the retired and active intervals with three additional
quiescent scrapes after router recovery. In each interval include one success per completed replay
under the original release with its stored usage. A replay adds no new device work or charges.
Definite errors add no successes or usage. The evaluator never subtracts counters across restart.
