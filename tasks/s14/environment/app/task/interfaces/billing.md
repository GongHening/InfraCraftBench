<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Lanternfish billing contract, version lf-billing-2

## 1. Prices

Each tenant has `prices_nano = {input, cached, shared_cached, output}`: non-negative integers in
nano-credits (10^-9 credit) per token. All arithmetic is exact integer arithmetic; no floating point
value may enter a charge. Use the whole price table in force at gateway admission, paired with
the same admission's `shared_opt_in` (spec §4.3 and §5.11). A PATCH while a dispatch is delayed
does not change its discounts, rates or attribution. Historical totals sum the original charges.

## 2. One row per billable request

A billable request (spec §3) produces exactly one ledger row, written for the requesting tenant,
also when billing or a gateway fails in between (REQ-S14-BIL-004). A row has exactly these fields:

| Field | Meaning |
|---|---|
| `request_id` | the public `X-LF-Request-Id`; several rows carry the same one if clients repeat it |
| `tenant_id` | the requesting tenant's ID (64-bit integer) |
| `model` | `sim-7b-v1` |
| `admitted_ms` | epoch milliseconds of gateway admission, before the first dispatch and equal to audit `ts_ms` when present |
| `prompt_tokens` | `m`, the prompt length after `lf_prompt_ref` expansion, in tokens |
| `cached_tokens` | `p0 - shared_cached_tokens`, in tokens |
| `shared_cached_tokens` | `min(p0, F(X, v))` for an opted-in tenant's request that referenced `X` and expanded `v`, else 0, in tokens |
| `completion_tokens` | `k`, generated tokens delivered |
| `charge_nano` | `(m - p0) * input + cached_tokens * cached + shared_cached_tokens * shared_cached + k * output` |

`p0` is the cached prefix length of the device sequence whose tokens were
delivered (spec §3); counts are always tokens, never blocks. A request that was rejected, failed
before its result was complete, or was not admitted produces no row. There are no credit rows and
no rows for any tenant other than the requester.

## 3. Usage totals

`GET /v1/usage` and `GET /admin/v1/usage` sum the rows of one tenant with `admitted_ms` in the
window: `requests` (number of rows), `prompt_tokens`, `cached_tokens`, `shared_cached_tokens`,
`completion_tokens` and `charge_nano`. A row is visible in these totals within 5000 ms after its
request completed. If billing cannot be reached or the gateway is down at that time, it is visible
within 10 s after billing can be reached and all gateways are ready again.

## 4. Ledger export

`.lf-build/bin/ledger-export --data-dir DIR` reads the data directory of the stopped billing
service (`DIR` is its `$IDD_DATA_DIR/billing`, which may be mounted read-only), never modifies it,
writes one JSON object per line to standard output and nothing to standard error, and exits 0
within 30 s:

```json
{"request_id": "lf-0a1b", "tenant_id": 9007199254740993, "model": "sim-7b-v1", "admitted_ms": 1767225601234,
 "prompt_tokens": 512, "cached_tokens": 256, "shared_cached_tokens": 240, "completion_tokens": 16,
 "charge_nano": 1234567}
```

Integers are JSON integers with exact values. The evaluator stops billing with SIGTERM, and with
SIGKILL if it is still running after 3 s. It then runs the exporter in a separate process and
compares every row with its own derivation; an export alone proves nothing.

## 5. Differences from lf-billing-1 (shipped)

lf-billing-1 rates usage in floating-point credits from per-1000-token prices, accepts a
`cached_tokens` value from the gateway, and writes a separate `cache_credit` row for the tenant
reported as the cache owner. Its export writes these rows unchanged.
