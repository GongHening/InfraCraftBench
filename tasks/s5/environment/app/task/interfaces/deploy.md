<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Interface card: build, inventory and launch

## 1. Build

`./build.sh` builds every binary, SDK and driver from source with preinstalled toolchains
(`toolchains.lock.json`) and no network access. It must not depend on files outside the repository
other than the toolchains. The evaluator always rebuilds a clean copy of the submission. The build
must finish within 1,800 s and must also succeed in a container limited to 2 CPUs, 2 GiB of memory
and 160 processes and threads.

## 2. Inventory (`tidewater-inventory-v1`)

```json
{"schema": "tidewater-inventory-v1", "cluster_id": "tw-eval",
 "alert_url": "http://10.20.0.5:9099/alerts",
 "config": {"cold_after_s": 8, "rollback_hold_s": 1800, "hot_reads_per_60s": 30,
            "repair_delay_s": 300, "scrub_period_s": 4, "reclaim_deadline_s": 10,
            "garbage_deadline_s": 30, "encode_stall_s": 30,
            "node_bg_bytes_per_s": 40000000, "rack_uplink_bg_bytes_per_s": 100000000},
 "nodes": [
  {"id": "meta-a", "role": "meta", "rack": "r1", "url": "http://10.20.1.10:7400", "data_dir": "/data",
   "features": {"ec_migrate": false}},
  {"id": "w1", "role": "witness", "rack": "r3", "url": "http://10.20.3.10:7410", "data_dir": "/data"},
  {"id": "c01", "role": "chunk", "rack": "r1", "url": "http://10.20.1.11:7500",
   "peer_url": "http://10.20.1.11:7501", "data_dir": "/data"}]}
```

* Roles: two `meta` members, one `witness`, twelve `chunk` nodes (`c01`–`c12`); racks `r1`–`r3`
  hold `c01`–`c04`, `c05`–`c08`, `c09`–`c12`. `inventory.example.json` is a complete example.
* `config` values are integers: seconds for `*_s` keys, bytes per second for `*_bytes_per_s`.
  Missing keys take the production defaults `cold_after_s = 604800`, `rollback_hold_s = 1800`,
  `hot_reads_per_60s = 30`, `repair_delay_s = 300`, `scrub_period_s = 86400`,
  `reclaim_deadline_s = 300`, `garbage_deadline_s = 900`, `encode_stall_s = 900`,
  `upload_expiry_s = 86400`, `node_bg_bytes_per_s = 40000000`,
  `rack_uplink_bg_bytes_per_s = 100000000`. The values in the example are those of the timed
  evaluation plans, whose inventory may omit keys that equal their default. The separate `replica-aba`
  deployment uses `cold_after_s = 600` and `rollback_hold_s = 2` (`spec.md` §5). Local deployments
  receive other values through `--overrides`. Implementations must honor every key with its unit.
* URLs in the example are illustrative. In the graded inventory the host of every URL is the name of
  the relay (§5), each listener has its own port number, and `data_dir` may be any path.
* `features` on meta members is a 1.4 hint (`meta-replication.md` §3); it never defines the cluster
  migration setting. Unknown inventory fields must be ignored.

## 3. Launch modes

* `./deploy.sh --inventory FILE --node ID` runs node `ID` in the foreground until SIGTERM and exits
  nonzero on startup failure. `GET /healthz` must report ready on a working node. Persistent state
  lives only under that node's `data_dir`; nodes share no filesystem; all coordination uses inventory
  URLs. The alert URL and evaluator endpoints are never used for coordination. The source tree is
  read-only and only `data_dir` and `/tmp` are writable; `spec.md` §3 lists the resource limits.
* `./deploy.sh --local --state-dir DIR [--overrides FILE]` starts a complete development cluster
  (15 processes) on `127.0.0.1` in the background, writes `DIR/inventory.json`, `DIR/endpoints.json`
  and `DIR/pids.json`, and exits 0 once every node is ready. `--overrides` names a JSON
  object with optional keys `config` (merged into `config`), `alert_url`, and `node_features`
  (meta member id → `features` object).
* `./deploy.sh --local --state-dir DIR --restart NODE` (re)starts one node of that deployment with
  its original data directory and ports and exits 0 once it is ready. A node that is not ready in time
  keeps running, and the command exits nonzero.
* `./stop.sh --state-dir DIR` stops every process of that deployment.
* Time limits: 120 s for `--local` to become ready, 90 s for `--restart`, 60 s for `stop.sh` and 900 s
  for `selftest.sh`. Up to three local deployments run at the same time in one container limited to
  5 GiB of memory and 1,024 processes and threads.

`endpoints.json`:

```json
{"cluster_id": "tw-local", "meta": ["http://127.0.0.1:41001", "http://127.0.0.1:41002"],
 "witness": "http://127.0.0.1:41003", "alert_url": "",
 "chunk": {"c01": {"url": "http://127.0.0.1:41004", "peer_url": "http://127.0.0.1:41005",
                   "rack": "r1", "data_dir": "/tmp/tw/nodes/c01/data"}}}
```

`pids.json` maps every node id, the witness included, to the process-group id of that node's processes.
Sending `SIGKILL` to the group stops the node completely, `SIGSTOP` suspends it and `SIGCONT` lets it
continue. The evaluator uses all three.

## 4. Tests and drivers

* `./selftest.sh --out JUNIT [--endpoints FILE]` runs the public tests and writes JUnit XML; without
  `--endpoints` it creates and removes its own local deployment. Nonzero exit on any failure.
* `sdk/python/sdk-testee`, `sdk/java/sdk-testee` (`sdk.md` §3) and `./tidectl` (`cli.md`) are
  executable after `./build.sh`.

## 5. Network path of the graded deployment

A node listens on the port of each of its inventory URLs on all local interfaces. The host part of a
URL names a relay that forwards to the node, so it is not a local address of the node, and nodes reach
each other only through inventory URLs. The relay forwards plain HTTP and has these limits:

* methods `GET`, `POST`, `PUT` and `DELETE`, one request per connection;
* request bodies framed by `Content-Length` (no chunked request bodies);
* at most 16 MiB per request body (`413` beyond) and per reply body (`502` beyond);
* a node that sends nothing for 7 s while a reply is due counts as failed. A failed exchange, a stopped
  node and a request across a partition all produce `503` with code `NETWORK_UNREACHABLE` from the
  relay.
