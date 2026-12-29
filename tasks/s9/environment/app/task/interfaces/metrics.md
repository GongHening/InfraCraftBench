<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Metrics

Prometheus text exposition 0.0.4 at `GET /metrics` on the origin `listen`, every
daemon `listen` and the controller `listen`. Every family below has a `# TYPE`
line with the given type. Values are in bytes or plain counts (never MB or MiB),
are finite and non-negative, and counters never decrease within a process
lifetime. Label values are inventory ids, roots or the listed enums. Additional
families are allowed; families named here must not be renamed.

## Origin

| family | type | labels | meaning |
| --- | --- | --- | --- |
| `bramble_origin_egress_bytes_total` | counter | `node` | response body bytes sent, by `X-Bramble-Node` (`unknown` when absent) |
| `bramble_origin_requests_total` | counter | `route`, `code` | `route` in `manifest`, `chunk`, `file`, `admin`, `other`; `code` is the HTTP status |
| `bramble_origin_egress_limit_bytes_per_second` | gauge | none | configured cap, 0 when unlimited |

## Daemon

| family | type | labels | meaning |
| --- | --- | --- | --- |
| `bramble_daemon_ingress_bytes_total` | counter | `node`, `source` | response body bytes received; `source` is `origin` or `peer` |
| `bramble_daemon_peer_egress_bytes_total` | counter | `node` | chunk body bytes served on the peer API |
| `bramble_daemon_chunk_verify_failures_total` | counter | `node`, `source` | chunks whose bytes did not match the digest |
| `bramble_daemon_peer_blacklisted` | gauge | `node`, `peer` | 1 while `peer` is blacklisted, else 0; present for every peer ever blacklisted |
| `bramble_daemon_retries_total` | counter | `node`, `target` | requests sent again for a chunk after a failure; `target` is `origin` or `peer` |
| `bramble_daemon_cache_bytes` | gauge | `node`, `kind` | regular-file bytes under `cache_dir`; `kind` is `published` or `staging` |
| `bramble_daemon_cache_capacity_bytes` | gauge | `node` | `capacity_bytes` from the inventory |
| `bramble_daemon_leases` | gauge | `node` | live leases and pins |
| `bramble_daemon_release_chunks` | gauge | `node`, `root`, `state` | `state` is `verified` or `total` |

## Controller

| family | type | labels | meaning |
| --- | --- | --- | --- |
| `bramble_rollout_nodes` | gauge | `rollout`, `state` | nodes per node state of `controller-http.md` |
| `bramble_rollouts_total` | counter | `result` | `completed`, `rolled_back`, `failed` |

The legacy families `bramble_origin_bytes_sent`, `brambled_download_mb` and
`brambled_cache_used_mb` may remain for dashboards but are not evidence.
