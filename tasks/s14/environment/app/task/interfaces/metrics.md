<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Lanternfish metrics contract

Every address of the `metrics` endpoint serves `GET /metrics` without authentication in the
Prometheus text exposition format 0.0.4. That includes every gateway, every engine, the control
service and the billing service (`deploy.md` §8 lists their ports). Metrics are operator data, but
they are scraped and retained by systems that many people can read, so they must not identify
prompts, keys or individual requests.

## 1. Names

Metric family names begin with `lf_`, `process_` or `go_`. Histogram and summary suffixes
(`_bucket`, `_sum`, `_count`) are part of their family.

## 2. Labels and value domains

Only these label names may appear, each only with values from its domain:

| Label | Domain |
|---|---|
| `tenant` | the decimal ID of a tenant configured in the inventory or created through the admin API, or `none` |
| `namespace` | `tenant`, `shared` |
| `model` | `sim-7b-v1` |
| `outcome` | `hit`, `miss`, `partial`, `ok`, `error`, `rejected`, `queued`, `admitted`, `evicted`, `revoked` |
| `code` | a three-digit HTTP status, or an error code of `lanternfish-api.md` §6 |
| `replica` | a front node name of the inventory |
| `device` | a device node name of the inventory |
| `route` | `/v1/chat/completions`, `/v1/whoami`, `/v1/usage`, `/v1/audit/shared-hits`, `/v1/generate`, `/admin`, `/internal`, `/healthz`, `/readyz`, `/metrics`, `other` |
| `reason` | `quota`, `capacity`, `republish`, `unpublish`, `flush`, `reset`, `pressure` |
| `le` | a decimal number or `+Inf` (histogram buckets) |
| `quantile` | a decimal number between 0 and 1 |

No other label name may appear. In particular a label value is never a hash, prefix, fingerprint
or excerpt of prompt content, an API key or key id, a request id, a device tag, a block key or a
prompt id.

## 3. Families with defined semantics

| Family | Type | Labels | Meaning |
|---|---|---|---|
| `lf_cache_hit_tokens_total` | counter | `tenant`, `namespace` | prompt tokens served from cache by this engine, split by the namespace they were attributed to (spec §4.7); `tenant` is the requesting tenant for both namespaces |
| `lf_cache_blocks` | gauge | `tenant`, `namespace` | unreferenced cached blocks currently held (`tenant="none"` for the shared namespace) |
| `lf_cache_evictions_total` | counter | `tenant`, `namespace`, `reason` | evicted blocks |
| `lf_gateway_requests_total` | counter | `replica`, `route`, `code` | finished requests |
| `lf_auth_revocations_total` | counter | `replica` | revocations applied by this gateway |

Only `lf_cache_hit_tokens_total` is compared with device observations (REQ-S14-OBS-002); the
others are recommended. Engines write its value as a plain decimal integer without a fraction or an
exponent. A hit on a shared prefix counts under the ID of the tenant whose request read it, never
under `tenant="none"`. Additional families are allowed when they follow §1 and §2.
