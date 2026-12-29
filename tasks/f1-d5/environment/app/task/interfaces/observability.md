<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Interface card for task F1-D5, variant p000. Metric names and label names
differ between variants of this task; use the ones on this card.

## 1. Metrics
<a id="metrics"></a>

The `metrics` service from the endpoints file answers `GET /metrics` with the Prometheus text
exposition format, version 0.0.4 (`Content-Type: text/plain; version=0.0.4`). Every metric below MUST
be present from the moment the server is ready, with the given type and label names, even if its
value is 0. Additional metrics are allowed.

| Name | Type | Labels | Meaning |
|---|---|---|---|
| `kv_requests_total` | counter | `op`, `code` | KVP responses sent, by request operation and status name |
| `kv_request_duration_seconds` | histogram | `op` | Time from a request frame fully received to its response handed to the socket |
| `kv_keys` | gauge | — | Live keys (STATS LiveKeys) |
| `kv_bytes` | gauge | — | Used bytes (STATS UsedBytes) |
| `kv_connections` | gauge | — | Open KVP connections (STATS Connections) |
| `kv_wal_fsync_duration_seconds` | histogram | — | Duration of each fsync or fdatasync that makes acknowledged writes durable |
| `kv_snapshots_total` | counter | — | Snapshots completely persisted |
| `kv_cluster_leader_changes_total` | counter | — | Times this node's cluster status named a leader other than the last one it named |
| `kv_cluster_is_leader` | gauge | — | 1 on the leader, 0 elsewhere |
| `kv_replication_lag_entries` | gauge | `peer` | On the leader, per other member: replicated commands not yet acknowledged by that member |

Label values:

- `op`: the operation name from `kvp.json` (`HELLO`, `PING`, `GET`, `PUT`,
  `DELETE`, `SCAN`, `STATS`), or `UNKNOWN` when the request's Opcode is not defined there.
- `code`: the status **name** from `kvp.json` (for example `OK`,
  `NOT_FOUND`, `NO_SPACE`), never the numeric code.

Counting rules:

- `kv_requests_total` increases by exactly 1 for every response frame the server sends, at the
  time it is sent, labelled with the request's operation and the response's status. Frames the
  server does not answer (Section 3.4 of `kvp.md`: closing without a response) are not counted.
- `kv_request_duration_seconds` observes, for every response counted above, the time from the
  moment the request frame was fully received to the moment the response was handed to the socket.
  Its `_count` for an operation equals the sum of `kv_requests_total` over all status names for
  that operation.
- `kv_keys`, `kv_bytes` and `kv_connections` equal the STATS fields LiveKeys, UsedBytes
  and Connections (`kvp.md` Section 1.8).
- `kv_wal_fsync_duration_seconds` observes the duration of every fsync (or fdatasync) issued
  to make acknowledged writes durable.
- `kv_snapshots_total` increases by 1 every time a snapshot has been completely persisted; when
  `POST /admin/v1/snapshot` is answered with 200, the counter already includes that snapshot.
- Every node serves its own metrics. `kv_requests_total` and the gauges above count that node's
  own responses, connections and applied data.
- `kv_cluster_is_leader` is 1 on the leader and 0 on every other node.
- `kv_cluster_leader_changes_total` increases by 1 every time this node's cluster status names a
  leader other than the last leader it named. The first leader it names after starting counts; naming
  no leader (`null`) in between does not.
- `kv_replication_lag_entries` has, on the leader, one series per other member, labelled with that
  member's name in `peer`: the number of replicated commands that the leader has
  and the member has not yet acknowledged. On other nodes the metric has no series, and its `# TYPE` line may be
  present or absent there (the one exception to the rule that every metric is present once the server is ready).

## 2. Accuracy and quiescent windows
<a id="accuracy"></a>

The grader checks the numbers above against its own records only in a **quiescent window**: it waits
until every request it sent has been answered and its load connections are closed, then waits
another 2000 ms. Within such a window:

- for every operation and status name, the increase of `kv_requests_total` since an earlier
  quiescent window equals the number of responses the grader received since then (the grader compares
  increases, because the deployment's own probes, for example those of `deploy.sh status`, are counted
  by the server but not by the grader; responses to requests whose connection broke before the
  response arrived may be counted or not);
- `kv_keys` and `kv_bytes` equal STATS LiveKeys and UsedBytes, the admin stats endpoint, and the
  values implied by the grader's own record of successful writes, deletes and expiries;
- `kv_connections` equals the number of KVP connections the grader holds open.

## 3. Health and readiness
<a id="health"></a>

Served by the `admin` service (`admin.yaml`):

- `GET /healthz` returns 200 while the process can answer HTTP.
- `GET /readyz` returns 200 if and only if the server is ready: its KVP listener accepts connections and recovery (task/spec.md recovery requirements) has finished. Otherwise it returns 503
  (or does not answer, if the process that serves HTTP has exited). From 500 ms after SIGTERM until the process
  exits it does not return 200 (REQ-F1-OPS-001).

## 4. Logs
<a id="logs"></a>

Server processes SHOULD write logs to stdout or stderr as JSON lines with the fields `ts` (RFC 3339,
UTC, millisecond precision), `level` (`debug`, `info`, `warn` or `error`), `service`, `node` and
`msg`. Events that requirements name explicitly (for example `corruption_detected`)
MUST be logged as JSON lines with the field `event` set to the event name, plus the fields the
requirement lists. In `corruption_detected`, `file` is a string path and `offset` a non-negative integer
byte offset; which position it names (a record's start, a checksum, the changed byte) is up to you.

## 5. Tracing

No tracing is required in this task. KVP carries no trace context.

## D5 extensions and aggregation

Add gauges `kv_shards` (local hosted stable shards) and counters
`kv_shard_moves_total` and `kv_route_refresh_total`. Preserve all inherited
metrics including leader changes/is_leader/lag and WAL/snapshots. For per-shard
leader/replication metrics append label `shard` to existing labels. Count public
KVP requests exactly once at their ingress endpoint; forwarded internal requests
must not inflate public counters. This permits exact quiescent client accounting.
Snapshot counters refer to locally persisted shard snapshots. Table placement is
verified by data operations/fault evidence as well as its administrative view.
