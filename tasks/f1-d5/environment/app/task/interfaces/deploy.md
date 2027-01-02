<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Offline build and node deployment

`./deploy.sh build` runs in the clean submitted worktree offline with a 240 s limit
and 3 GiB of memory. It must produce the executable `.idd-build/bin/server`.
Use committed dependency locks and preinstalled toolchains only; vendor anything
not in the fixed offline image. Output .idd-build/bin and .idd-build/sdk. No
network install or mutable download. Every language is pinned in toolchains.lock;
external dependencies require that language's normal lock file. The starter has
no external dependencies. The build must not change source files. A compiler
failure is a submission failure. Services run in the build image with the
same installed runtimes. The starter sets the service PATH to
`/usr/local/node/bin:/usr/local/bin:/usr/bin:/bin` for Node.js and Python.
Use this PATH or an absolute interpreter path in your launcher.

`./deploy.sh up --inventory FILE --out FILE` (95 s): validate inventory, use
node-agent POST to start unprivileged service processes, and atomically write
endpoints matching endpoints.schema.json. Worktree is mounted read-only at
IDD_APP_DIR on all nodes; compile only at build. All control/data nodes must
run their assigned service; n5 starts as a spare. Default service arguments
--role, --node, --listen, --admin-listen, --inventory, --sync, --capacity-bytes
are merely a starter convention; deployment may adapt them, except for `--bind`
(see "Services and ports").

`./deploy.sh status --inventory FILE` (95 s): output one JSON line
{"ready":true|false,"services":[{"name":"storage","node":"n1","ready":true}]},
exit 0 iff all required processes and HTTP/KVP listeners are ready. After `up`, the
evaluator calls `status` at most 60 times, 0.5 s apart, until it reports ready.
It then checks externally for 30 s that no process crashes or restarts and that
readiness and KVP probes keep succeeding.
`./deploy.sh down --inventory FILE` (95 s) stops all owned node-agent services,
is idempotent, and leaves volumes intact. Unknown options exit nonzero. After
`down`, `status` is not ready and exits nonzero. `up` with the same inventory on
volumes that already hold data starts the service again with every acknowledged
write in effect; IDD_TMP_DIR may have been emptied in between.

Inventory shape is inventory.example.json: 3 control + 5 data nodes, unique id,
IPv4 address, role, zone, cpus, mem_mb, data_dir, tmp_dir, agent_url, agent_token.
The evaluator supplies real isolated nodes and credentials; example addresses
are illustrative. Config is authoritative; its values differ between the
deployments listed under "Evaluated inventories". stdout is machine output;
stderr logs.
Endpoints use address:port, no URL schemes; service lists have stable inventory
order (data/admin are n1..n5, control c1..c3). Only routable node addresses allowed.
Do not publish reserved ports.

## Services and ports

Each node runs its whole server as one node-agent service named `storage`; its
processes start, are signalled and restart together. The endpoints file has the
addresses and ports of endpoints.example.json:

| Service | Nodes | Port |
|---|---|---|
| `kv` (routing endpoints) | n1 first, then at least one other data node | 7000 |
| `data` (KVP of the node's own replicas) | n1–n5 | 7001 |
| `admin` | n1–n5 | 8000 |
| `control` | c1–c3 | 8000 |
| `metrics` | c1–c3 and n1–n5 | 8000 |

Traffic between nodes uses only ports 7000, 7001, 8000, 8050 and 11000–11064; no
other port is reachable from another node. Replica-to-replica consensus traffic
uses 8050 or 11000–11064, over long-lived connections that carry traffic at least
every 200 ms, also when idle. After such a connection is cut, a replica tries to
reconnect within 500 ms.

The node agent may append `--bind ADDRESS` to the command of `storage`. The server
must then listen on ADDRESS on all its ports, while it keeps advertising the
inventory address in endpoints, hints and the shard table and keeps using the
inventory addresses to reach other nodes.

## Application clock

Every storage process on control and data nodes MUST use the following clock
for application realtime, including absolute deadlines, wall-based timestamps
and any realtime input to replication or expiry. The agent may supply the
`F1D5_WALL_SOURCE` environment variable. Pass it unchanged to workers.

- Absent or empty means zero offset. Otherwise it names a read-only file
  containing a canonical signed decimal integer in ASCII, in **nanoseconds**,
  from -200000000 to 200000000 inclusive. Zero is `0`. There is no leading
  plus sign, whitespace, newline, leading zero or negative zero.
- Reopen the path for each realtime sample, including the first after a
  restart. The evaluator atomically replaces the file. A read overlapping a
  replacement may see either complete value. Do not cache an open descriptor
  or an earlier value. Treat an unreadable or invalid configured source as
  an error. The evaluator supplies valid files.
- Sample the local Unix wall time and add this signed offset exactly once.
  Keep a separate monotonic clock for elapsed time. Its origin is arbitrary
  and fixed within a process. Use at least millisecond resolution for both
  values and express them as integer nanoseconds. Use a long-lived admission
  process so repeated requests can sample the same monotonic origin across
  offset changes. Multiple persistent workers are allowed. The evaluator
  compares readings from the same worker across zero and nonzero offsets,
  separately before and after a restart. In Node.js keep nanoseconds
  in BigInt until decimal serialization. In Go, adding a duration to a
  time.Time with a monotonic component also shifts that component.
- The operating system clock and language runtime are unchanged. Do not
  change system time, another process or the source file. Logical clocks,
  timers and timeouts may use unshifted monotonic time. The KVP TTL guarantees
  in [Section 1.5](kvp.md#ttl) apply across offset changes, restarts and
  transfers without extra tolerance.

The starter provides standard-library adapters. They can be replaced with an
equivalent implementation. For the [deadline write](admin.md#deadline-write),
take both fields from one call.

| Runtime | Adapter and call from the application root |
| --- | --- |
| Go | Import `<your-module>/support/wallclock`. Use `reading, err := wallclock.Read()`, then `reading.WallNS` and `reading.MonotonicNS`. Use `reading.Instant` only for elapsed time. |
| Python | `from support.service_clock import read` followed by `wall_ns, monotonic_ns = read()`. |
| Node.js | `const [wall, mono] = require("./support/service_clock.cjs").read()`. Serialize with `String(wall)` and `String(mono)`. |

The starter build copies the Python and Node.js adapters into
`.idd-build/support/`. A launcher running outside the application root may
import them relative to the launcher or set its module search path.

## Evaluated inventories

Every inventory has `initial_shards` 8, `capacity_bytes` 134217728 (128 MiB),
`split_bytes` 67108864, `split_ops_per_second` 5000, `split_hot_seconds` 60,
`sync` `always`, and automatic split and balance on, except for these separate
deployments:

| Deployment | Changed values |
|---|---|
| automatic split (one for size, one for load) | `split_bytes` 12582912, `split_ops_per_second` 600, `split_hot_seconds` 3 |
| batch durability | `sync` `batch` |
| logical capacity | `capacity_bytes` 1048576, `automatic_split` false |

## Node agent

Node agent API, Authorization: Bearer agent_token, JSON:
POST /v1/services ->201 with {"name":"storage","command":[".idd-build/bin/server",...],
"env":{},"restart":"never"}; command[0] resolves under IDD_APP_DIR.
GET /v1/services ->200 array; GET /v1/services/storage ->200 service object;
DELETE /v1/services/storage?grace_ms=5000 ->200 (404 is already absent).
Service object: name,state(running/backoff/exited/failed),pid,restarts,exit_code,
started_at_ms. GET /v1/services/storage/logs?tail=200 ->text logs.
Agent-injected env: IDD_NODE, IDD_NODES_API, IDD_NODE_TOKEN, IDD_DATA_DIR,
IDD_TMP_DIR, IDD_APP_DIR, OTEL_EXPORTER_OTLP_ENDPOINT. Do not override these.
IDD_DATA_DIR is a 1 GiB volume and IDD_TMP_DIR a 64 MiB tmpfs.
Processes run uid1000/no capabilities, can write only data volume and scratch,
and cannot change networks, mounts, or host services. Use `"restart":"never"` for
`storage`: the evaluator stops and restarts it, and it must not come back during
intentional downtime. Only the evaluator injects network/disk faults.

## sdk-testee manifest

.idd-build/sdk/manifest.json is
{"sdks":[{"language":"python","executable":"sdk/python/sdk-testee"},...]},
paths relative to .idd-build, regular executable files contained in that tree.
It has exactly one entry for each of the languages go, python and typescript. The
directory that holds an executable is named after its language (`sdk/go/`,
`sdk/python/`, `sdk/typescript/`), and the Go executable is a native ELF binary.
SDK runner has declared runtimes but no network other than test servers and SUT.
Each receives --endpoints FILE.
