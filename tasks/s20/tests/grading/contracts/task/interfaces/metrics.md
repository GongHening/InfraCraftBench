<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Metrics card (normative)

Prometheus text exposition 0.0.4. Each family has exactly one `# TYPE` line with
the stated type and exactly the stated label names (label values are free unless
fixed below). `source` label values are manifest source names; `worker` values
are inventory node ids (`data-0` ...).

## Coordinator `GET :7400/metrics`

| Family | Type | Labels | Semantics |
|---|---|---|---|
| `wren_worker_up` | gauge | `worker` | 1 when the worker is registered and `up` or `slow`, else 0. Every inventory worker always has a series. (v1) |
| `wren_plan_ready` | gauge | none | 1 once the plan is complete |
| `wren_plan_samples` | gauge | `source` | `sum_h n(i,h)` of the complete plan |
| `wren_dedup_documents_total` | counter | `source`, `decision` | documents per decision `keeper`, `duplicate`, `empty`; equal to the plan once complete |
| `wren_shard_reassignments_total` | counter | `reason` | shard ownership moves; `reason` in `worker_lost`, `worker_slow`, `drain`, `rebalance` |
| `wren_fallback_samples_total` | counter | `source` | samples materialized by trainer fallback tokenization, as reported by clients |
| `wren_coordinator_restarts_total` | counter | none | starts that recovered existing durable state |
| `wren_client_data_wait_seconds` | histogram | none | (SHOULD) time trainer ranks spent blocked in `next_batch()` as reported by clients |

All counters are durable: after a coordinator restart they continue from their
previous values and never decrease. A family with no samples yet still has its
`# TYPE` line. Every inventory source has `wren_plan_samples`,
`wren_dedup_documents_total` (three decisions) and `wren_fallback_samples_total`
series once the plan is complete.

## Worker `GET :7410/metrics`

| Family | Type | Labels |
|---|---|---|
| `wren_worker_samples_served_total` | counter | `source` |
| `wren_worker_requests_total` | counter | `code` (HTTP status) |

The v1 family `wren_samples_total{src}` is retired: it counted fetch attempts,
including retries, under a non-standard label.

## Semantics checked against faults

* `wren_worker_up{worker=X}` reaches 0 when X is killed or frozen.
* `wren_shard_reassignments_total{reason="worker_lost"}` increases after a worker
  loss; `{reason="worker_slow"}` increases while a worker is throttled or behind
  a slow path and **stays unchanged in healthy runs**.
* `wren_fallback_samples_total` includes every sample that a trainer consumes
  without having received it from a worker, also during an outage of the
  coordinator (`measurements.md`). It is unchanged in healthy runs and increases
  when trainers fall back.
