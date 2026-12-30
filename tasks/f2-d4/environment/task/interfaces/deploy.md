# Deployment contract: deploy.sh, inventory, node agent          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Interface card for task F2-D4, variant p000.

The grader never starts your server directly. It provides **nodes** (isolated machines with their
own address, CPUs, memory, data volume and a **node agent**, and here on three of them also a simulated accelerator),
writes an **inventory** describing them, and calls `./deploy.sh` at the root of your repository.
`deploy.sh` starts processes on the nodes through the node agents' HTTP API and reports where the
services listen.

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
| up | 10 min from its start until the readiness gate is passed | exit code 0 and a valid endpoints file | deployer environment |
| status | 10 s per call | exit code 0 means ready; stdout is exactly one JSON line valid under `status-output.schema.json` | deployer environment |
| down | 5 min | exit code 0, also when some services were already stopped | deployer environment |

- The working directory is always the repository root, which is also `$IDD_APP_DIR`.
- Unknown subcommands or options: exit with a non-zero code. The grader passes options exactly as
  shown above.
- Every graded check runs on a deployment of its own: the grader calls `down` for the previous one and
  then `up` with a new inventory: fresh nodes with empty data directories, new devices with a new salt
  and no model loaded (Section 3a), and new API keys.
- Within a deployment, `up` is called again when a node that went down is up again and when every service of a
  node has ended in a planned restart (Section 8), with the same inventory and the same `--out` path. After a node
  went down, its node agent has no services; after a planned restart, it still lists the services of the node, in
  the state `exited`. In both cases the services of the other nodes are still running. `up` MUST be idempotent: it
  starts the services that are missing or have ended, leaves running services alone (`POST /v1/services` answers
  409 for a name that exists, Section 4), leaves an endpoints file with the same addresses at `--out`, and exits 0
  within 30 s.
- `down` is idempotent: a second call exits 0 as well. After `down` no service of the node agent is in
  the state `running`, and `status` exits with a non-zero code.
- `up` writes the endpoints file (Section 6) to the `--out` path before the server's LoadModel call
  has returned, with addresses that already accept TCP connections (REQ-F2-DEP-002); it SHOULD
  write the file under another name in the same directory and rename it, so that no reader sees a
  partial file. `up` MAY exit before the server is ready.
- As soon as the `--out` file exists and is valid under `endpoints.schema.json`, clients MAY probe
  `GET /readyz` and send chat completion requests, also before the model is loaded; REQ-F2-DEP-001 states
  the answers.
- `status` and `down` receive only the inventory: they work from the inventory and the node agents
  alone (for example `GET /v1/services`) and do not rely on files written by an earlier call.

### Readiness gate

After the first `up` of a deployment exits 0, the grader calls `status` every 2 s until it exits 0 (within the
10-minute `up` limit). When `status` first exits 0, the grader asks every device whether `sim-7b-v1` is
loaded; if it is not on a deployment of the readiness check (REQ-F2-DEP-001), that check fails; for every
other check the grader waits for the load within the same limit and goes on. A **stability window** of 1 s follows:
during it no service started through a
node agent may exit or restart, and `GET /readyz` of every address of the `admin` service must answer 200
within 2 s each time the grader probes it, once per second. When a deployment fails the gate, the check that
needed it does not pass, and the next check gets a new deployment. When the deployments of the first three
checks all fail the gate, the remaining checks do not pass either and are not deployed. Because the
devices start empty (Section 3a), the gate is passed only after the model has been loaded
(`interfaces/observability.md` Section 3).

## 2. Build and run environments

**Build.** `deploy.sh build` runs in a fresh build environment:

- the repository work tree is at `$IDD_APP_DIR`, the same absolute path at which nodes see it later;
- the grading image supplies the toolchains. Builds run offline without package mirrors.
  Include all other required dependencies in the submitted tree.
- all caches are empty; builds must work in locked mode from committed lock files;
- it runs as an unprivileged user with 8 CPUs and 16 GiB of memory; it can write only inside the work
  tree and `/tmp` (4 GiB, `$HOME` and `$TMPDIR` included).

**Deployer.** `up`, `status` and `down` run in a deployer environment that provides bash, coreutils,
curl and `python3` (standard library only), can read the built work tree, and can reach the node
agents and the nodes' addresses. It has no compilers.

**Nodes.** On every node the post-build work tree, including `.idd-build/`, is mounted read-only at
`$IDD_APP_DIR`. Nodes provide a glibc-based x86-64 Linux userland (CPU baseline x86-64-v3), bash,
coreutils and `python3` (standard library only); they have no compilers and no package managers.
Ship self-contained artifacts in `.idd-build/` (for example a statically linked binary, a jar plus
the runtime libraries it needs, or a prepared virtual environment).

**Shared components.** The build environment and every node have the directory `/opt/infracraftbench`,
mounted read-only at the same path, with the shared components of the simulated accelerator and of
the tokenizer:

| Path | Content |
|---|---|
| `/opt/infracraftbench/lib/libsimaccel.so` | the device client library; its C ABI is `interfaces/simaccel.h` |
| `/opt/infracraftbench/lib/libsimtok.so` | the tokenizer library; its C ABI is `interfaces/simtok.h` |
| `/opt/infracraftbench/share/simtok-v0.merges` | the tokenizer vocabulary (`interfaces/tokenizer.md`) |
| `/opt/infracraftbench/python/simtok.py` | the Python binding of the tokenizer library |
| `/opt/infracraftbench/stubs/<language>/` | the gRPC code generated from `interfaces/simaccel.proto`, one directory per language |

You MAY use these files at their paths, in the build and on the nodes, or ship your own copies in
`.idd-build/` (FAQ-16).

## 3. Inventory
<a id="inventory"></a>

The grader writes the inventory as JSON; `inventory.schema.json` is normative. Example for this
task's grading topology:

```json
{
  "task": "F2-D4",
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
      "agent_token": "3b9f\u2026",
      "devices": [
        {
          "index": 0,
          "socket": "/run/idd/simaccel-0.sock",
          "hbm_bytes": 25769803776
        }
      ]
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
      "agent_token": "3b9f\u2026",
      "devices": [
        {
          "index": 0,
          "socket": "/run/idd/simaccel-0.sock",
          "hbm_bytes": 25769803776
        }
      ]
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
      "agent_token": "3b9f\u2026",
      "devices": [
        {
          "index": 0,
          "socket": "/run/idd/simaccel-0.sock",
          "hbm_bytes": 25769803776
        }
      ]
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
    }
  ],
  "models": [
    {
      "id": "sim-7b-v1",
      "path": "/models/sim-7b-v1"
    }
  ],
  "config": {
    "tenants": [
      {
        "id": "bench",
        "status": "active",
        "api_key": "sk-devbench000000000000000000000000"
      },
      {
        "id": "acme",
        "status": "active",
        "api_key": "sk-devacme0000000000000000000000000"
      }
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
- `nodes[].devices[]` lists the simulated accelerators of the node (none for `n4`): `index`, `socket` (the absolute
  path of the device's gRPC socket on that node) and `hbm_bytes` (the device's HBM in bytes). Use the
  `socket` of the inventory; do not assume the path.
- `models[]` lists the models of the read-only model store: `id` (the value of the request member
  `model`) and `path` (the directory of the weights on the nodes).
- `config.tenants` lists the tenants of the deployment with their API keys (`interfaces/tenancy.md`
  Section 1); it is the only place where the server learns them. The keys of the example are the keys of
  `tenants.yaml`; graded deployments have other keys.

## 3a. Devices and models
<a id="devices"></a>

The deployment has 3 devices, one on each of the nodes `n1`, `n2`, `n3`; the node `n4` has none.
The grader starts the SimAccel daemon of every device before `deploy.sh up`, with no model loaded and
no state: no block is allocated and no sequence is open. The daemon of a device runs on cores of the
grading host that are not part of the node's CPUs (`topology.yaml`). Its socket is accessible to
unprivileged processes of the node (the socket file is world-writable). The weights of
`sim-7b-v1` are at `/models/sim-7b-v1`, which is mounted read-only on the nodes that have a device.

- At start-up the server performs the sequence of `interfaces/simaccel.md` Section 7.2 for each device:
  `GetDeviceInfo`, `Reset`, then `LoadModel` of `sim-7b-v1` from the model store. The
  load takes 6.75 s (`models.yaml`).
- Each device of this task has 24 GiB of HBM, room for
  21504 tokens of KV once the model is loaded, and implements SimAccel interface
  version 0.1 as `interfaces/simaccel.md` describes it.
- When a node goes down, the grader resets its device at that moment; when it comes back, the grader calls
  `deploy.sh up` again, and the services of the node load the model again (Section 8). When only processes end,
  because they were killed or in a planned restart, the device keeps running with the model, the blocks and the
  sequences that they left on it, and the processes that take over perform the start-up sequence above.
- The server is not ready until the load has finished on every device (REQ-F2-DEP-001); `deploy.sh status` reports
  `ready` as false until then.
- The grader's own interface to the device (fault injection and accounting) is on a second socket
  that is not mounted into nodes. The server cannot reach it.
- A device fault is not tied to your processes: stopping or restarting a service does not clear it
  (`interfaces/simaccel.md` Section 7).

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
  "name": "llm",
  "command": [".idd-build/bin/server", "--listen", "10.77.0.11:8000"],
  "env": {"GOMAXPROCS": "4"},
  "restart": "never"
}
```

- `name`: 1–32 characters from `[a-z0-9-]`, unique on the node (409 if it exists, also when it has
  exited; DELETE it first). A node-agent service is a process (group) of yours; it is not the same
  thing as a service name of the endpoints file (Section 6), and one process MAY serve more than one of
  those.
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
- The grader samples the resident set size of the processes of every service and of the processes
  that they start every 1000 ms during every test and adds them up for each node (REQ-F2-RES-001, `interfaces/observability.md`
  Section 6).
- When a node is down, its agent is unreachable too.

## 5. Environment of server processes

The node agent sets these variables for every process it starts; they are reserved:

| Variable | Meaning |
|---|---|
| `IDD_NODE` | this node's name |
| `IDD_NODES_API` | comma-separated `name=agent_url` pairs for all nodes of the deployment |
| `IDD_NODE_TOKEN` | a token accepted by every node agent of this deployment |
| `IDD_DATA_DIR` | the node's data volume, empty at the start |
| `IDD_TMP_DIR` | a 256 MiB scratch tmpfs; what it holds counts towards the memory of the node |
| `IDD_APP_DIR` | the read-only work tree |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | the grader's OTLP/HTTP collector (may be empty in this task) |

**Ports.** The node agent listens on port 7070. Your services MUST
NOT listen on the ports 7070, 7071, 9464 of any node.

**Paths.** Server processes may write only under `$IDD_DATA_DIR` and `$IDD_TMP_DIR`; `/models`,
`/opt/infracraftbench` and the work tree are read-only. Nothing needs to be persisted in this task.
Server processes on different nodes MUST communicate only over the network, through their own ports
on the node addresses; they MUST NOT use node agents, shared files or the grader's services to
exchange data or to coordinate. The paths /run/idd, /models, /opt/infracraftbench are reserved
for the device sockets, the model store and the shared components of Section 2.

## 6. Endpoints file
<a id="endpoints"></a>

`deploy.sh up --out FILE` writes JSON valid under `endpoints.schema.json`:

```json
{
  "services": {
    "llm": [
      "10.77.0.11:8000",
      "10.77.0.12:8000",
      "10.77.0.13:8000",
      "10.77.0.14:8000"
    ],
    "admin": [
      "10.77.0.11:8001",
      "10.77.0.12:8001",
      "10.77.0.13:8001",
      "10.77.0.14:8001"
    ],
    "metrics": [
      "10.77.0.11:8001",
      "10.77.0.12:8001",
      "10.77.0.13:8001",
      "10.77.0.14:8001"
    ]
  }
}
```

Every listed address is `host:port` with a host that is one of the inventory's node addresses. This
task requires the services llm, admin, metrics. Different services MAY
listen on the same address.

| Service | Protocol | Notes |
|---|---|---|
| `llm` | HTTP (`openai-subset.md`) | `POST /v1/chat/completions`, non-streaming and streaming |
| `admin` | HTTP (`admin.yaml`) | health, readiness, the KV flush and the prefix-cache view: `/healthz`, `/readyz`, `/admin/v1/kv/flush`, `/admin/v1/kv` |
| `metrics` | HTTP | `GET /metrics` (`observability.md`) |

Each service lists one or more addresses:

| Service | Addresses | Meaning |
|---|---|---|
| `llm` | one or more | every address serves the API of `openai-subset.md` for the whole deployment (REQ-F2-RTR-001); unless a test has chosen the address, the grader picks one at random per request and resends a request that could not be delivered once to another address |
| `admin` | one or more | every address answers for the whole cluster, except `/healthz` (`admin.yaml`) |
| `metrics` | one or more | every address exposes the metrics of the process behind it; the grader adds the series up (`observability.md` Section 1) |

A process that is not up at an address makes a connection to it fail; the grader does not remove addresses from the list.

The grader uses only addresses from this file.

## 7. Status output

`deploy.sh status` prints exactly one line, a JSON object valid under `status-output.schema.json`,
for example `{"ready": true, "services": [{"name": "llm", "node": "n1", "ready": true}]}`, and exits 0
if and only if `ready` is true. `ready` is true only if the server is ready in the sense of
`observability.md` Section 3.

## 8. Signals and shutdown
<a id="signals"></a>

- `DELETE /v1/services/{name}` sends SIGTERM to the service's process group and SIGKILL after the
  grace period, which is at most 60000 ms.
- To test graceful shutdown (REQ-F2-OPS-001), the grader has the node agents send SIGTERM to the process
  group of every service of the deployment on every node, one directly after the other, and waits up to
  60000 ms for the services to exit with code 0 (FAQ-15). A service that exits with code 0 after SIGTERM
  is not restarted, even with `restart: on-failure`.
- In a planned restart (REQ-F2-RTR-006), the grader has the node agent of one of the nodes `n1`, `n2` and `n3` send
  SIGTERM to the process group of every service of that node, one directly after the other, while the services of the
  other nodes keep running and requests are in flight at their addresses. It waits up to 20000 ms for the
  services to exit with code 0 and then calls `deploy.sh up` again (Section 1). A process can tell the two
  cases apart only by what it knows of the other nodes: the signal is the same.
- Under the device faults, the malformed requests, the client disconnects and the overload bursts of the fault
  model no process of yours is supposed to exit or to be restarted (REQ-F2-ERR-003). A process exits after a SIGTERM of
  the grader or a `down`, when its node goes down, or when the grader kills it with SIGKILL (below).
- When a node goes down, every process on it is killed, its node agent stops answering, its `$IDD_TMP_DIR` is
  emptied and the grader resets its device; its `$IDD_DATA_DIR` keeps its files. Its address stays reachable: a new
  connection to any port of it is refused, and a connection that was open to a process on it is closed or reset when
  that process is killed. When it comes
  back, its node agent has no services, whatever their `restart` policy was, and the grader calls
  `deploy.sh up` again (Section 1), which starts the services of the node. The node `n4` never goes down.
- The grader may kill with SIGKILL the main process of any one service, or the main processes of all services of one
  node at the same moment: the processes whose `pid` the node agent reports (Section 4). When the main process of a
  service has ended, for whatever reason, the node agent sends SIGKILL to what is left of its process group. The
  node agent restarts a killed service if it has `restart: on-failure`,
  and the grader does not restart it itself. The only other SIGKILL is the one that the node
  agent sends when the grace period of a DELETE has passed.
- The grader may pause the server processes of one of the nodes `n1`, `n2` and `n3`: the node agent sends SIGSTOP to
  every process of every service of the node, directly one after the other, and SIGCONT to all of them 10 to 20 s later
  (REQ-F2-RTR-005). In between the services stay in the state `running`, their connections stay open, and the node
  still accepts connections to their ports, which nothing answers. The node agent itself keeps running.
- Device faults are injected on the device, not by signals (`interfaces/simaccel.md` Section 7).
