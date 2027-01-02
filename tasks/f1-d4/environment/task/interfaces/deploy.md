# Deployment contract: deploy.sh, inventory, node agent          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Interface card for task F1-D4, variant p000.

The grader never starts your server directly. It provides **nodes** (isolated machines with their
own address, CPUs, memory, data volume and a **node agent**), writes an **inventory** describing
them, and calls `./deploy.sh` at the root of your repository. `deploy.sh` starts processes on the
nodes through the node agents' HTTP API and reports where the services listen.

## 1. Subcommands

```
./deploy.sh build                                  # offline build into ./.idd-build/
./deploy.sh up      --inventory FILE --out FILE    # start the system; write the endpoints file to --out
./deploy.sh status  --inventory FILE               # one JSON line on stdout; exit code 0 iff ready
./deploy.sh down    --inventory FILE               # stop everything that up started
```

| Subcommand | Time limit | Success | Runs in |
|---|---|---|---|
| build | 45 min | exit code 0 | build environment (Section 2) |
| up | 10 min, including the readiness wait | exit code 0 and a valid endpoints file | deployer environment |
| status | 10 s per call | exit code 0 means ready; stdout is exactly one JSON line valid under `status-output.schema.json` | deployer environment |
| down | 5 min | exit code 0, also when some services were already stopped | deployer environment |

- The working directory is always the repository root, which is also `$IDD_APP_DIR`.
- Unknown subcommands or options: exit with a non-zero code. The grader passes options exactly as
  shown above.
- `up` is called once per deployment, on fresh nodes with empty data directories. A test that needs a
  fresh system calls `down` and then `up` again with a new inventory (new nodes, new data volumes).

### Readiness gate

After `up` exits 0, the grader calls `status` every 2 s until it exits 0 (within the 10-minute `up`
limit). A **stability window** follows, 30 s long after the first deployment of a run and 2 s after
each later one: during it no service started through a node agent may exit or restart, and every
readiness endpoint listed in the endpoints file, asked about once per second, must answer 200 within
2000 ms. A deployment that fails the gate fails every test that was to run on it. The first deployment
is judged by the deployment check; when it fails, the other tests get deployments of their own. After
five failed deployments in a row nothing more is deployed, and the remaining tests do not pass.

## 2. Build and run environments

**Build.** `deploy.sh build` runs in a fresh build environment:

- the repository work tree is at `$IDD_APP_DIR` (`/opt/app`), the same absolute path at which nodes
  see it later. `.git` and any `.idd-build/` in the delivered tree are left out of it. The other
  variables of Section 5 are not set;
- the grading image supplies the toolchains. Builds run offline without package mirrors.
  Include all other required dependencies in the submitted tree.
- all caches are empty; builds must work in locked mode from committed lock files;
- it runs as an unprivileged user with 8 CPUs, 16 GiB of memory and at most 8192 processes; it can
  write only inside the work tree and under `$TMPDIR` (`/tmp`), a 16 GiB tmpfs that also holds `$HOME`.

**Deployer.** `up`, `status` and `down` run in a deployer environment that provides bash, coreutils,
curl and `python3` (standard library only), can read the built work tree, and can reach the node
agents and the nodes' addresses. It has no compilers.

**Nodes.** On every node the post-build work tree, including `.idd-build/`, is mounted read-only at
`$IDD_APP_DIR`. Nodes provide a glibc-based x86-64 Linux userland (CPU baseline x86-64-v3), bash,
coreutils and `python3` (standard library only); they have no compilers and no package managers.
Ship self-contained artifacts in `.idd-build/` (for example a statically linked binary, a jar plus
the runtime libraries it needs, or a prepared virtual environment).

## 3. Inventory
<a id="inventory"></a>

The grader writes the inventory as JSON; `inventory.schema.json` is normative. Example with this
task's grading topology; the addresses and the token are illustrative, and every deployment gets
addresses of its own:

```json
{
  "task": "F1-D4",
  "variant": "p000",
  "deployment_id": "dep-0001",
  "nodes": [
    {
      "name": "n1",
      "address": "10.77.0.11",
      "zone": "z1",
      "rack": "r1",
      "cpus": 2,
      "mem_mb": 4096,
      "data_dir": "/data",
      "tmp_dir": "/tmp",
      "agent_url": "http://10.77.0.11:7070",
      "agent_token": "3b9f\u2026"
    },
    {
      "name": "n2",
      "address": "10.77.0.12",
      "zone": "z2",
      "rack": "r1",
      "cpus": 2,
      "mem_mb": 4096,
      "data_dir": "/data",
      "tmp_dir": "/tmp",
      "agent_url": "http://10.77.0.12:7070",
      "agent_token": "3b9f\u2026"
    },
    {
      "name": "n3",
      "address": "10.77.0.13",
      "zone": "z1",
      "rack": "r2",
      "cpus": 2,
      "mem_mb": 4096,
      "data_dir": "/data",
      "tmp_dir": "/tmp",
      "agent_url": "http://10.77.0.13:7070",
      "agent_token": "3b9f\u2026"
    },
    {
      "name": "n4",
      "address": "10.77.0.14",
      "zone": "z2",
      "rack": "r2",
      "cpus": 2,
      "mem_mb": 4096,
      "data_dir": "/data",
      "tmp_dir": "/tmp",
      "agent_url": "http://10.77.0.14:7070",
      "agent_token": "3b9f\u2026"
    },
    {
      "name": "n5",
      "address": "10.77.0.15",
      "zone": "z1",
      "rack": "r3",
      "cpus": 2,
      "mem_mb": 4096,
      "data_dir": "/data",
      "tmp_dir": "/tmp",
      "agent_url": "http://10.77.0.15:7070",
      "agent_token": "3b9f\u2026"
    }
  ],
  "config": {
    "capacity_bytes": 1073741824,
    "members": [
      "n1",
      "n2",
      "n3"
    ]
  },
  "collectors": {
    "otlp_endpoint": null,
    "alert_webhook": null
  }
}
```

- `nodes[].address` is the IP address that services must listen on (or on `0.0.0.0`) and that
  clients use. All nodes and the grader's clients can reach each other on that address.
- `nodes[].agent_url` and `nodes[].agent_token` address the node's agent (Section 4).
- `nodes[].data_dir` and `nodes[].tmp_dir` are the absolute paths of the node's data volume and its
  scratch tmpfs; the node agent also passes them to every process as `$IDD_DATA_DIR` and
  `$IDD_TMP_DIR`.
- The nodes' data volumes are separate file systems, but they share the grading host's storage:
  while one node writes a large amount of data and syncs it at once (several hundred MB, say), the
  fsyncs of the other nodes wait, and so does every commit that needs them.
- `config.capacity_bytes` is the capacity budget defined in `kvp.md` Section 1.7. Your deployment
  MUST apply the value from the inventory it is given; tests may use other values than the default.
- `config.sync` is `always` (the default when absent) or `batch`, the durability mode of
  REQ-F1-DUR-001, DUR-002 and DUR-006. Your deployment MUST apply it.
- `config.members` lists the names of the nodes that form the initial cluster; every other node of
  the inventory is a **spare**. `deploy.sh up` MUST start a server process on every node of the
  inventory, members and spares alike. A spare holds no data and answers data operations with
  NOT_LEADER (`kvp.md` Section 1.10) until it is added as a member through the admin API; a removed
  member becomes a spare again.

## 4. Node agent API
<a id="node-agent"></a>

Every request carries the header `Authorization: Bearer <agent_token>`; requests without it get
401. Bodies are JSON (`Content-Type: application/json`).

| Method and path | Purpose | Success |
|---|---|---|
| `POST /v1/services` | start a service | 201, the service object |
| `GET /v1/services` | list services | 200, array of service objects |
| `GET /v1/services/{name}` | one service | 200, the service object; 404 if unknown |
| `DELETE /v1/services/{name}?grace_ms=N` | stop a service: SIGTERM to its process group, then SIGKILL after `grace_ms` (default 10000, at most 60000) | 200, the final service object |
| `GET /v1/services/{name}/logs?tail=N` | last N lines (default 200) of its stdout and stderr | 200, `text/plain` |
| `GET /v1/node` | this node's name, address, cpus, mem_mb, data_dir, tmp_dir | 200 |

`POST /v1/services` request body:

```json
{
  "name": "kv",
  "command": [".idd-build/bin/server", "--listen", "10.77.0.11:7000"],
  "env": {"GOMAXPROCS": "4"},
  "restart": "never"
}
```

- `name`: 1–32 characters from `[a-z0-9-]`, unique on the node (409 if it exists, also when it has
  exited; DELETE it first).
- `command`: the argument vector. A relative `command[0]` is resolved against `$IDD_APP_DIR`, which is
  also the working directory of the process.
- `env`: additional environment variables. Setting a reserved variable (Section 5) is rejected with
  400.
- `restart`: `never` (default) or `on-failure`. With `on-failure`, the agent restarts the process after
  it exits with a non-zero code or is killed by a signal, waiting at least 1000 ms between restarts.

A **service object** is
`{"name", "state", "pid", "restarts", "exit_code", "started_at_ms"}` where `state` is `running`,
`backoff` (waiting to restart), `exited` (stopped, or exited with code 0) or `failed` (exited
otherwise and will not be restarted). `restarts` counts restarts since the service was created.

Rules:

- Processes on nodes MUST be started only through the node agent; a process started by the agent
  may start child processes of its own. Processes run unprivileged and cannot change the node's
  network or mounts.
- The agent captures stdout and stderr of each service.
- When a node is down, its agent is unreachable too.

## 5. Environment of server processes

The node agent sets these variables for every process it starts; they are reserved:

| Variable | Meaning |
|---|---|
| `IDD_NODE` | this node's name |
| `IDD_NODES_API` | comma-separated `name=agent_url` pairs for all nodes of the deployment |
| `IDD_NODE_TOKEN` | a token accepted by every node agent of this deployment |
| `IDD_DATA_DIR` | the node's data volume |
| `IDD_TMP_DIR` | a 1 GiB scratch tmpfs |
| `IDD_APP_DIR` | the read-only work tree |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | the grader's OTLP/HTTP collector (may be empty in this task) |

**Paths.** Persistent state MUST be written under `$IDD_DATA_DIR` only. `$IDD_TMP_DIR` is a scratch tmpfs that
is emptied by every crash and power loss of its node; the rest of the node's file system is
read-only. Members MUST communicate with each other only over the network, through their own
ports on the node addresses; they MUST NOT use node agents, shared files or the grader's services
to exchange data or coordinate.

## 6. Endpoints file
<a id="endpoints"></a>

`deploy.sh up --out FILE` writes JSON valid under `endpoints.schema.json`:

```json
{
  "services": {
    "kv": [
      "10.77.0.11:7000",
      "10.77.0.12:7000",
      "10.77.0.13:7000",
      "10.77.0.14:7000",
      "10.77.0.15:7000"
    ],
    "admin": [
      "10.77.0.11:7001",
      "10.77.0.12:7001",
      "10.77.0.13:7001",
      "10.77.0.14:7001",
      "10.77.0.15:7001"
    ],
    "metrics": [
      "10.77.0.11:7001",
      "10.77.0.12:7001",
      "10.77.0.13:7001",
      "10.77.0.14:7001",
      "10.77.0.15:7001"
    ]
  }
}
```

Every listed address is `host:port` with a host that is one of the inventory's node addresses.
For every service, the file MUST list exactly one address on every node of the inventory, members
and spares, in inventory order; NOT_LEADER responses name the leader by its `kv` address from this
list. This
task requires the services kv, admin, metrics:

| Service | Protocol | Notes |
|---|---|---|
| `kv` | KVP (`kvp.md`) | every listed address serves the full protocol |
| `admin` | HTTP (`admin.yaml`) | health, readiness and stats |
| `metrics` | HTTP | `GET /metrics` (`observability.md`) |

The grader uses only addresses from this file.

## 7. Status output

`deploy.sh status` prints exactly one line, a JSON object valid under `status-output.schema.json`,
for example `{"ready": true, "services": [{"name": "kv", "node": "n1", "ready": true}]}`, and exits 0
if and only if `ready` is true.

## 8. Signals and shutdown
<a id="signals"></a>

- `DELETE /v1/services/{name}` sends SIGTERM to the service's process group and SIGKILL after the
  grace period.
- The grader may also send SIGTERM to a server process directly to test graceful shutdown
  (REQ-F1-OPS-001); when it does, the service is not restarted even with `restart: on-failure` if it
  exits with code 0.
- The grader may kill server processes with SIGKILL at any time and may simulate a power loss
  (`FAQ.md`, FAQ-08). Afterwards it restarts every service through the node agent with the same
  command and environment, unless the agent has already restarted it (`restart: on-failure`), and
  waits for readiness. The server MUST be ready within 120 s of that restart (REQ-F1-REC-001) or, where
  REQ-F1-REC-004 allows it, have exited with code 3. For the 1024 MiB recovery scenario of
  REQ-F1-REC-002 the grader measures 30 s from each process start and polls each node's readiness
  endpoint directly, with the 200 ms response limit in `admin.yaml`. Leader discovery is separate.
- Exit code 3 means a server process refused to start because it detected corruption
  (REQ-F1-REC-004); exit code 4 means it stopped after a failed fsync (REQ-F1-DUR-005). The grader
  records both and does not restart a process that exited with code 3. Before the grader changes the
  files of a node (REQ-F1-REC-004), it stops that node's processes with SIGTERM.
- When a node goes down, every process on it is killed and the node, including its agent, stops
  answering. When it comes back, its data volume holds what a power loss would have left (FAQ-08),
  its `$IDD_TMP_DIR` is empty, and the grader restarts its services through the agent with the same
  command and environment. A paused node keeps its processes, which simply stop running for the
  duration of the pause.

