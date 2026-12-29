<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Interface card: metrics

Every metadata member and every chunk server answers `GET /metrics` on its `url` with Prometheus
text format 0.0.4. Every metric below is present once the process reports ready, with the given type
and exactly the given label names (values may be 0). Other metrics are allowed. Units are bytes and
counts; there are no seconds-valued metrics in this card.

## 1. Metadata primary (a standby exports the same families; its values may be 0)

| name | type | labels | value |
|---|---|---|---|
| `tidewater_meta_is_primary` | gauge | — | 1 on the primary, else 0 |
| `tidewater_meta_epoch` | gauge | — | current `meta_epoch` |
| `tidewater_migration_objects` | gauge | `state` | live objects per state (all five states always present) |
| `tidewater_migration_logical_bytes` | gauge | `state` | logical bytes of live objects per state |
| `tidewater_migrated_logical_bytes_total` | counter | — | equals `migrated_logical_bytes_total` |
| `tidewater_migration_transitions_total` | counter | `from`, `to` | committed state transitions |
| `tidewater_space_bytes` | gauge | `node`, `category` | `/admin/v1/space` per node; `category` is `replica`, `fragment`, `pending_reclaim`, `garbage` or `quarantine` |
| `tidewater_logical_bytes` | gauge | — | `totals.logical_bytes` |
| `tidewater_durability_at_risk_chunks` | gauge | — | chunks of live objects whose known redundancy is below target (3 replicas, or all stored fragments of the committed generation) |
| `tidewater_repair_pending_chunks` | gauge | — | chunks with planned but unfinished repair |

## 2. Chunk servers

| name | type | labels | value |
|---|---|---|---|
| `tidewater_background_bytes_total` | counter | `node`, `direction`, `class` | request plus response body bytes sent (`out`) or received (`in`) over `peer_url` connections; `class` is `migration`, `repair`, `rollback` or `scrub` |
| `tidewater_container_bytes` | gauge | `node`, `kind` | payload bytes of valid containers on this node; `kind` is `replica` or `fragment` |
| `tidewater_scrub_verified_bytes_total` | counter | `node` | payload bytes verified by the scrubber |
| `tidewater_scrub_corruptions_total` | counter | `node`, `kind` | corrupt containers found on this node (by scrubber or read path) |
| `tidewater_degraded_reads_total` | counter | `node` | successful `/v1/reconstruct` replies coordinated by this node |
| `tidewater_reconstruct_verify_failures_total` | counter | `node` | reconstructions rejected by `chunk_crc32c` or source verification |

`node` is the inventory id of the exporting chunk server (or, for `tidewater_space_bytes`, the node
being described). Label values are exact lowercase strings from this card.

## 3. Consistency rules

1. At quiescence (`meta-api.md` §7) the primary's `tidewater_migration_objects` and
   `tidewater_migration_logical_bytes` equal the counts of `GET /admin/v1/migration`, and
   `tidewater_space_bytes` / `tidewater_logical_bytes` equal `GET /admin/v1/space`.
2. Counters never decrease within one process lifetime.
3. Migrating a stripe whose parity length is `L` increases the sum over chunk servers of
   `tidewater_background_bytes_total{class="migration",direction="out"}` by at least `2*L`.
4. A corruption found on node `n` increases `tidewater_scrub_corruptions_total{node="n"}`.
5. **SHOULD:** over an evaluation trial, each node's `tidewater_background_bytes_total` delta (all
   classes, both directions) is within 20% of the background bytes the evaluator measured on that
   node's link.
