<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Observability card (lattice-obs-v2)

Every process serves HTTP/1.1 on its inventory `http_port`:

* `GET /healthz` -> `200` with JSON `{"ready": true}` once it can serve requests,
  otherwise `503` with `{"ready": false}`.
* `GET /status` -> `200` JSON. `latkv` processes report at least
  `{"shard": S, "replica": R, "role": "leader"|"follower"|"candidate", "term": T}`.
  The evaluator uses `/status` to select fault targets and, in §6.10, to time
  the first `leader` report from another replica of the selected shard. It checks
  data safety and client progress separately through workload observations.
* `GET /metrics` -> Prometheus text format 0.0.4.

## Required metric families

Durations are in **seconds**. Histograms use exactly these finite bucket bounds:
`0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10`, then `+Inf`.
Counters never decrease within a process lifetime. Label names are exact; label
values listed in braces are the complete allowed set.

| Process | Family | Type | Labels | Meaning |
| --- | --- | --- | --- | --- |
| meta | `lattice_meta_requests_total` | counter | `op`, `code` | client requests finished by this process; `op` in {mkdir, create, unlink, rmdir, rename, link, lookup, getattr, readdir, open, close, commit, stage, clone, publish}; `code` = `OK` or the errno name returned |
| meta | `lattice_meta_request_duration_seconds` | histogram | `op` | server-side request duration |
| meta | `lattice_txn_total` | counter | `scope` {single, multi}, `outcome` {committed, aborted} | namespace transactions decided by this process |
| meta | `lattice_txn_recovered_total` | counter | `outcome` {committed, aborted} | in-doubt transactions this process resolved on behalf of another coordinator |
| meta | `lattice_sessions_active` | gauge | none | live sessions known to this process |
| chunk | `lattice_chunk_volume_bytes` | gauge | `node` | `physical(V)` of this server's volume (`volume-layout.md`) |
| chunk | `lattice_chunk_replicas` | gauge | `node`, `state` {open, sealed} | replica files by state |
| chunk | `lattice_chunk_requests_total` | counter | `node`, `op` {write, seal, read, stat, list, delete}, `code` | requests handled |
| gc | `lattice_gc_cycles_total` | counter | `result` {ok, error} | completed collection cycles |
| gc | `lattice_gc_reclaimed_bytes_total` | counter | none | physical bytes removed from volumes |
| gc | `lattice_gc_retained_files` | gauge | none | open-unlinked files currently retained cluster-wide |
| gc | `lattice_gc_orphan_bytes` | gauge | none | physical bytes currently classified as reclaimable |
| kv | `lattice_kv_is_leader` | gauge | `shard`, `replica` | 1 when leader |
| kv | `lattice_kv_term` | gauge | `shard`, `replica` | current term |

`node` is the inventory process id (for example `chunk-2`). The meta `code` label
uses the same errno names as the client sees; transient internal retries are not
counted as finished requests.

## Semantic agreement (evaluated)

* `lattice_chunk_volume_bytes{node}` equals the evaluator's independent
  `physical(V)` within max(1%, 1 MiB) at quiescent points.
* `statfs.physical_used_bytes` equals the sum of the same quantity within 1%;
  `statfs.logical_bytes` equals the evaluator's sum of live file sizes exactly;
  `statfs.files` equals the number of live regular-file inodes exactly. A regular
  file is live when it is reachable from `/`, lies below a live stage, or is retained
  (`sessions.md`); each inode counts once however many links it has.
* Summed over the three meta processes, the `rename`/`OK` counter grows by at least
  the number of renames the evaluator saw succeed and at most 1.25 times that plus
  10; the `lookup`+`getattr`/`ENOENT` counters grow when the evaluator causes
  `ENOENT` results.
* The `mkdir` histogram mean measured in a quiet window lies between 0.02 and 5 times
  the evaluator's client-observed mean latency for the same calls.
* `lattice_gc_retained_files` (SHOULD) equals the number of open-unlinked files the
  evaluator holds during a quiet window; `lattice_gc_reclaimed_bytes_total` (SHOULD)
  grows within 10% of the physical decrease the evaluator observes.
