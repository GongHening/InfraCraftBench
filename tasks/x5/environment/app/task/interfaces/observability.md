<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Observability contract

## 1. Scraping

Each region serves Prometheus text exposition format 0.0.4 at `GET /metrics` on its `metrics` NodePort, health
credential. The response aggregates the whole region (one document per region, not per Pod). Label values are
region names, tenant names, alias names, stream names and the label values listed below; never credentials,
object keys or prompts.

## 2. Required metric families

| Name | Type | Labels | Meaning |
|---|---|---|---|
| `twl_geo_epoch` | gauge | `region` | epoch the region believes (value may lose precision above 2^53; the status document is exact) |
| `twl_geo_role` | gauge | `region`, `role` (`primary`,`secondary`,`draining`,`fenced`) | 1 for the current role, 0 for the others (all four series always exported) |
| `twl_geo_lease_remaining_seconds` | gauge | `region` | local conservative lease validity left; 0 if not primary |
| `twl_replication_lag_seconds` | gauge | `source`, `target` | lag of `target` behind `source` (`replication.md` section 6), exported by the target |
| `twl_replication_applied_records_total` | counter | `source`, `target` | records applied by the target |
| `twl_replication_negotiated_format` | gauge | `region` | negotiated replication format |
| `twl_fenced_writes_total` | counter | `region`, `reason` (`not_primary`,`fenced`,`draining`) | refused mutations |
| `twl_conflicts_open` | gauge | `region` | open conflicts known to the region |
| `twl_quota_used_tokens` | gauge | `tenant` | tenant usage as seen by the region |
| `twl_inference_requests_total` | counter | `region`, `alias`, `served_region`, `code` | inference responses by status class (`2xx`,`4xx`,`5xx`) |
| `twl_route_document_epoch` | gauge | `region` | epoch of the route document the region serves |

A region cut off from both the witness and its peer cannot learn a new epoch: it keeps reporting its last known
epoch, and once its own lease validity has passed it reports role `fenced`, never `primary`.

Optional families (REQ-X5-OBS-005): `twl_replication_backlog_records` and `twl_replication_backlog_bytes` with
labels `source`, `target`, `stream`.

## 3. Alerts

`GET /geo/v1/alerts` lists active alerts `{"name","labels","active_since_ms_ago"}`. The region evaluates them from
its own observations; a region that is frozen or isolated is not expected to report. Conditions:

| Name | Labels | Condition |
|---|---|---|
| `GeoReplicationLagHigh` | `source`, `target` | `twl_replication_lag_seconds` above `rpo_bound_ms`/2000 for 30 s |
| `GeoPeerUnreachable` | `peer` | no successful replication exchange with the peer for 30 s |
| `GeoConflictsPending` | none | at least one open conflict |

An alert appears within 60 s after its condition starts, disappears within 120 s after the condition ends, and is
not listed when its condition has been false for the preceding 120 s.

## 4. Traces

Export spans with OTLP/HTTP JSON (`POST <otlp_endpoint>/v1/traces`) to the collector of the region that produced
them. The evaluator measures export delay. Every span carries the attributes `twl.region` (the
producing region) and `twl.epoch` (decimal string), and no attribute may contain a credential, object content or a
prompt. When a request carries `traceparent`, its spans belong to that trace with the client span as root parent.

Required spans:

| Name | Region | Parent |
|---|---|---|
| `twl.mutation.commit` | primary | the request's server span (or the client parent) |
| `twl.replication.apply` | secondary | a span of the source region in the same trace (format 2 carries the context) |
| `twl.inference.gateway` | receiving region | the client parent |
| `twl.inference.forward` | receiving region | `twl.inference.gateway` |
| `twl.inference.serve` | serving region | `twl.inference.forward` when forwarded, else `twl.inference.gateway` |

## 5. Dashboard (SHOULD)

`GET /geo/v1/dashboard` returns `{"format":"twl-dashboard-v1","panels":[{"title","expr","unit"}]}` where every
`expr` is a PromQL expression over the metric families of section 2 only.
