<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Build, deployment and stage launch (heron-deploy-v2)

## Build

The evaluator runs `./build.sh` once in a writable copy of the submitted
repository, with networking disabled and the toolchains of `toolchains.lock.json`
(`GOFLAGS=-mod=mod`, `GOPROXY=off`, `GOSUMDB=off`, `GOTOOLCHAIN=local`; `build.sh`
sets these variables itself). The build has 600 s. The copy leaves out every file
or directory named `build`, `.git` or `__pycache__`, and the repository must not
contain symbolic links or special files. The resulting tree is installed read-only
at `/opt/app` on every node. The build must not download anything; vendored or
standard-library-only dependencies only.

## Nodes

| Node | Role | Allocation |
|---|---|---|
| controller | controller | 2 vCPU, 4 GiB |
| worker-0 .. worker-3 | worker | 1 vCPU (cpu.max), 2 GiB memory.max each |

Every participant process on a node (daemon, agent, sidecar, stage process,
helpers) runs inside that node's cgroup; escaping it is a violation. A node allows
at most 160 processes and threads, and participant processes run without Linux
capabilities. Writable paths are `/data/heron` (local, no size quota), `/tmp`
(local, 512 MiB), `/dev/shm` (256 MiB) and `/shared` (shared by all nodes, no size
quota, checkpoint root `/shared/ckpt`). The root filesystem and
everything else, including `/data` outside `/data/heron`, `/opt/app`,
`/opt/heron/workload` and the corpus, is read-only.

Each node has these environment variables when the evaluator runs deploy
commands: `HERON_NODE_ID` (`controller` or `worker-0`..`worker-3`),
`HERON_NODE_ROLE` (`controller` or `worker`) and `HERON_TOPOLOGY_FILE`, the path of
a read-only JSON document. Graded nodes use `/etc/heron-topology.json`; read the
path from the variable:

```json
{"nodes": [{"id": "controller", "role": "controller", "address": "10.19.0.2"},
           {"id": "worker-0", "role": "worker", "address": "10.19.0.10"}],
 "controller_api": "http://10.19.0.2:7400",
 "ckpt_root": "/shared/ckpt", "dataset": "/datasets/corpus-v1",
 "workload_dir": "/opt/heron/workload",
 "python": "/opt/infracraftbench/torch-venv/bin/python",
 "runtime_lock": "/opt/heron/runtime-lock.json",
 "audit_socket": "/run/heron/audit.sock"}
```

(The example lists two of the five nodes.) Addresses are evaluator-provisioned IP
addresses or host names that every node resolves; never assume that `localhost`
reaches another node. Port 7400 on the controller is the public API. Port 7401 on
every worker is the agent's HTTP port and serves `GET /healthz` and `GET /readyz`.
Both ports accept connections on the node's own address, not only on loopback.
Every other port is the participant's choice.

## deploy.sh

`deploy.sh start` starts this node's daemon (controller or worker agent and any
sidecar supervisor) in the background, without deleting durable state, and
returns 0 once the daemon answers `GET /healthz` and `GET /readyz` with 200 on its
`api_url`. Record time to readiness. The evaluator starts the four workers first
and then the controller, so a worker becomes ready without the controller.
`deploy.sh status` prints one JSON object
`{"ready", "node_id", "role", "api_url", "daemon_pid"}` (exit 0 when ready,
1 otherwise); `daemon_pid` is the real controller or agent daemon process, and
`api_url` is `http://HOST:PORT` with the node's port, 7400 or 7401. After
`deploy.sh stop` it still prints this object, with `ready` false.
A successful `deploy.sh start` prints the same JSON object and nothing else on
standard output and standard error; send progress messages and daemon output to a
log file. Each `deploy.sh` invocation returns within 85 s.
`deploy.sh stop` terminates every participant process on the node, including
stage processes and sidecars, is idempotent and returns 0. Readiness must stay
stable (no daemon restart, health 200) for 30 s after start.

## selftest.sh

The evaluator runs `./selftest.sh --out FILE --endpoints FILE` once, with a 600 s
limit, while a fresh deployment is up. The endpoints file is
`{"controller_api": URL}`. The script runs in a writable copy of the built tree in
the controller's network, without `/shared`, the corpus, the runtime lock and
`/run/heron`. It exits 0 and writes a JUnit XML report of at most 16 MiB with at
least one `testcase` that was not skipped and no `failure` or `error`.

## Process identity

Components may be rewritten in another language within these limits. The evaluator
recognizes two kinds of process by their command line, observes them and injects
faults into them:

- A stage is one process whose command line starts with exactly
  `<python> -m heron.stage_main`, where `<python>` is the path named by `python` in
  the topology file. The same process does the stage's numerics, transfers and
  checkpoint writes from start to exit. No other Python process has `HERON_STAGE`
  in its environment.
- The controller daemon is one process on the controller node running a native
  executable file named `heron-controller`, started through a path that ends in
  `/heron-controller` (for example `/opt/app/build/bin/heron-controller`). A script
  run by an interpreter does not qualify. Its PID is the `daemon_pid` of the
  controller node.

The agent, the watchdog and any helper may have any name and form.

## Stage processes

A stage process runs the frozen interpreter named by `python` in the topology
file on a worker node. Its environment contains:

| Variable | Value |
|---|---|
| HERON_JOB_ID | controller job ID |
| HERON_ATTEMPT_ID | attempt ID shared by the four stages of the attempt, ending in `-a<N>` for attempt number N (`job-api.md`) |
| HERON_STAGE | 0..3 |
| HERON_STAGES | 4 |
| HERON_NODE_ID | the worker node ID |
| HERON_JOB_SPEC | path of the normalized v2 specification JSON under `/data/heron` |
| PYTHONPATH | starts with `/opt/heron/workload`; no other copy of `heron_workload` is importable |
| OMP_NUM_THREADS, MKL_NUM_THREADS, MKL_CBWR, ATEN_CPU_CAPABILITY, ONEDNN_MAX_CPU_ISA, PYTHONHASHSEED | values of `environment.md` |

The evaluator reads these variables from the exec environment of each stage
process, so the values must be final at exec time. At most one stage process per worker node is
alive for a job, and at most one per (job, stage) across the cluster.

## Management traffic

Controller-to-agent and agent-to-controller traffic uses the node network. The
controller launches and stops stages with HTTP/1.1 `POST` requests to port 7401 of
the worker's `address`; its other requests to an agent use `GET` or `POST`. A
request body has a `Content-Length` and at most 64 KiB. For all these requests the
controller honours `HTTP_PROXY` and `NO_PROXY` from the environment of
`deploy.sh start`.

During fault plans the evaluator may hold controller-to-agent requests at such a
proxy for several seconds. A held request reaches the agent even if the controller
has given up on it, has sent it again or has been killed in the meantime. The
proxy may also deliver a byte-identical copy of every earlier `POST` request later
in the job. The evaluator may further drop packets on a stage link between two
workers. All this leaves the evaluator's own observation paths intact.
