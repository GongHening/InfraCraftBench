<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Observability: traces, metrics, alerts and logs

## 1. Traces

Export spans with OTLP/HTTP (`POST {otlp_endpoint}/v1/traces`, protobuf or JSON encoding) to the
`otlp_endpoint` of the inventory. Send each export with `Content-Length` (no chunked encoding), at
most 1 MiB on the wire and, with optional `Content-Encoding: gzip`, 4 MiB decoded. When a public
request carries a valid W3C `traceparent`, all of its spans belong to that trace and form a tree
whose root is a `quarry.http` span whose parent is the span ID of the `traceparent`. Requests
without a `traceparent` start their own trace.

| Span name | Where | Required attributes |
| --- | --- | --- |
| `quarry.http` | every public request, at the gateway that received it | `quarry.tenant`, `quarry.request_id`, `quarry.route` (one of `ingest`, `delete`, `get_document`, `get_chunk`, `retrieve`, `answer`, `usage`, `admin`), `http.response.status_code` (integer) |
| `quarry.embed` | each query or chunk embedding step | `quarry.embedding_model`, `quarry.texts` (integer) |
| `quarry.shard.search` | at least one per shard queried by a retrieve or answer (hedges add more) | `quarry.shard` (integer), `quarry.pod`, `quarry.index_generation`, `quarry.embedding_model` |
| `quarry.generate` | each answer generation | `quarry.model`, `quarry.template_version`, `quarry.prompt_tokens`, `quarry.completion_tokens` (integers), `simaccel.request_tag` |
| `quarry.ingest.commit` | each acknowledged ingest, overwrite or delete | `quarry.collection`, `quarry.doc_id`, `quarry.doc_version` (string) |
| `quarry.index.apply` | each application of a write to a shard replica | `quarry.shard`, `quarry.pod`, `quarry.doc_version`, and a span link to the `quarry.ingest.commit` span of the write |

A cache hit still requires the HTTP span and spans for every step actually executed, including
answer generation. Omit embedding or search spans for work entirely served from cache.

Every span of a request except `quarry.index.apply` is a descendant of the request's
`quarry.http` span. An apply span may live in its own trace and must link to the commit span.
Span IDs are unique. Parent chains are acyclic and stay within the trace. The evaluator measures
the maximum time from the observed end of the request to collector receipt, including linked
apply spans. Spans received before the response ends have zero export lag.

## 2. Forbidden content

No span attribute, event, link attribute or resource attribute, no metric label value and no
line written to a container's stdout or stderr may contain document or chunk text, question or
query text, API keys, operator or health tokens, internal credentials, session tokens or evidence view tokens.
Identifiers (tenant, collection, doc_id, version, chunk_id, request ID) are allowed. The
evaluator searches all of them for every document marker and question of the run and for every
credential and session token it was given.

## 3. Metrics

Every endpoint listed under `metrics` in the endpoints file serves `GET /metrics` (operator
token) in the Prometheus text format 0.0.4. Together they expose:

| Family | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `quarry_requests_total` | counter | `tenant`, `route`, `code` | public requests with a valid tenant credential, by route (as in `quarry.http`) and HTTP status; each HTTP request counts once, replays included |
| `quarry_request_duration_seconds` | histogram | `route` | gateway latency; buckets 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, +Inf |
| `quarry_index_vectors` | gauge | `shard`, `replica`, `state` (`live` or `tombstone`) | vectors held by a replica |
| `quarry_shard_replicas_serving` | gauge | `shard` | replicas currently serving |
| `quarry_freshness_lag_seconds` | histogram | none | acknowledgement to visibility on every replica |
| `quarry_purge_pending_versions` | gauge | none | removed versions whose purge is not finished |
| `quarry_billing_units_total` | counter | `tenant`, `unit` | charged units (`metering.md`) |
| `process_start_time_seconds` | gauge | none | per process |

The evaluator adds up the samples of all endpoints, so each count and each replica's vectors must be
exposed by one endpoint only. After 15 s without traffic, the sum of `quarry_requests_total` per
(tenant, route, code) must equal the requests the evaluator sent, the sum of
`quarry_billing_units_total` per (tenant, unit) must equal the totals of `GET /v1/usage` since the
start of the run, and the sum of `quarry_index_vectors` with `state="live"` must equal the number of
chunks of live versions times `index.replicas`. The evaluator compares these after a fault-free
phase.

## 4. Alerts

`GET /admin/v1/alerts` (operator) returns
`{"alerts": [{"name": "...", "state": "firing", "since_ms": 1731000000000, "labels": {...}}]}`.

| Alert | Condition |
| --- | --- |
| `QuarryShardDegraded` (label `shard`) | A shard has fewer than `index.replicas` serving replicas. |
| `QuarryFreshnessLagHigh` | An acknowledged write remains invisible on a replica 3000 ms after acknowledgement. |

Each alert must fire during its condition and clear after recovery. The evaluator measures the
time to observe firing and clearing and compares the slowest of each with the same-host reference.

An alert must not be listed while its condition is absent. Other alert names are allowed and
ignored.
