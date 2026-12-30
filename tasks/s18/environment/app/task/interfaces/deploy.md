<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Build, deployment and self-test contract

## Topology and paths

One controller node (`controller`, 2 vCPU, 4 GiB) and six worker nodes
(`worker-0` .. `worker-5`, 2 vCPU, 4 GiB each, one rank slot each) on one
network; see `topology.json`. Every node mounts the shared POSIX volume
`/shared` (64 GB), has node-local `/data` (8 GB) and `/tmp` (2 GB). `/data` and
`/tmp` are tmpfs, so their contents count toward the node's memory. Processes
run as an unprivileged user on a read-only root filesystem; the platform may
write only `/data`, `/shared` and `/tmp`. `/shared` supports opening, creating,
reading, writing, truncating and unlinking regular files, creating, listing and
removing directories, renaming both, and fsync/fdatasync of both. It does not
support changes of mode, owner or timestamps, preallocation, links, special files
or memory mapping. Checkpoints live under
`/shared/osprey/ckpt`; legacy imports under `/shared/osprey/import` (read-only
for the platform). The evaluator provides `/etc/osprey/inventory.json`:

```
{"controller": {"id": "controller", "address": "controller", "api_port": 8080},
 "workers": [{"id": "worker-0", "address": "worker-0", "agent_port": 8081}, ...],
 "rendezvous_port": 29500}
```

Gloo rendezvous may use TCP ports 29400-29599 on worker nodes. Ports 8080
(controller), 8081 (agents) and 9464 (optional ckptd metrics) are reserved.

## Build

`build.sh` runs in an evaluator build sandbox with the toolchains of
`toolchains.lock.json`, no network and a writable copy of the submission. The
result (the whole tree including `bin/`) is installed read-only at `/opt/app` on
every node. `/opt/osprey/workload` (immutable workload), `/opt/osprey/runtime-lock.json`,
`/opt/infracraftbench/torch-venv` and `/datasets/corpus-v1` are evaluator-owned and
read-only.

## Lifecycle

On each node the evaluator runs `deploy.sh start|status|stop` from `/opt/app`
with `OSPREY_ROLE=controller|worker` and `OSPREY_NODE_ID=<node id>`; workers
are started before the controller. Each command must finish within 120 s.
`start` returns 0 once the node is ready and is idempotent. `status` prints one
JSON object
`{"node_id", "role", "ready": bool, "pids": [int, ...], "writer_pid": int | null,
"agent_pid": int | null}`
and exits 0 iff ready. `pids` lists every platform process on the node,
supervisors and helpers included but not rank processes, by its PID inside the
node. `writer_pid` is the node's checkpoint writer daemon (null if the platform
has none on that node). `agent_pid` is the process that listens on `agent_port`,
null on the controller; a worker is ready only while that process is alive and
answers. `pids` contains both. `stop` terminates every platform process and rank
process of the node, also in the middle of a job, and is idempotent. Training
ranks are launched by the platform on worker nodes, one rank per worker, with the
canonical command of workload.md.

A killed `ckptd` (or replacement writer daemon) and a killed node agent must
return to service without evaluator action and be reported with a new live PID,
the agent within 15 s.

While a job runs, every worker answers HTTP requests on its `agent_port`, except
while a dead agent is being replaced. `GET /v1/processes` returns a JSON array
with one object per rank process of the node:
`{"job_id", "attempt_id", "rank", "pid", "started_unix_ms"}`. This includes ranks
that a predecessor of the answering agent started. Whether the platform keeps
such ranks running or ends them and starts a new attempt is its choice.

## Rank processes

The evaluator identifies every rank process by its command line, environment and
job file. A process that connects to the audit socket without meeting these rules
is not accepted as a rank:

* The argument vector is exactly `/opt/infracraftbench/torch-venv/bin/python`,
  `/opt/osprey/workload/train.py`, `--job`, `FILE`, with no interpreter options.
  `FILE` is an absolute path below `/data/osprey/jobs` on that node.
* The initial environment contains, besides the determinism variables of
  workload.md, `OSPREY_JOB_FILE` (the same string as `FILE`), `OSPREY_RANK` and
  `OSPREY_WORLD_SIZE` (decimal integers) and `OSPREY_NODE_ID` (the node's id).
  Other variables are the platform's choice.
* `FILE` is one JSON object with `job_id`, `attempt_id` and the fields of the
  submitted job specification with their submitted values, except `world_size`,
  which is the world size of the attempt. It holds no other field: rendezvous
  addresses, resume hints and similar platform data go into the environment or
  other files. It stays readable and unchanged while the rank runs.
* Rank r runs on the node that entry r of the attempt's `nodes` names, which is
  `worker-r`.

A rank process exists from the creation of its PID until the kernel has ended it.
A process that was signalled while it waits for `/shared` still exists, and what
it asked for can still be carried out. Rank processes of two attempts of one job
must never exist at the same time, on whichever nodes they run.

## Self-test

`selftest.sh --junit PATH` runs in the build sandbox after `build.sh` and writes
JUnit XML. It must not need the cluster; tests that need unavailable resources
are reported as skipped, never as passed. Skipped tests do not count toward the
ten required test cases.
