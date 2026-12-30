<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Deployment card (normative)

## Graded topology

| Node ids | Count | vCPU | Memory | Runs |
|---|---|---|---|---|
| `coord` | 1 | 2 | 4 GiB | `wren-coord` (port 7400) |
| `data-0` .. `data-3` | 4 | 1 | 2 GiB | one `wren-worker` each (port 7410) |
| `trainer-0` .. `trainer-3` | 4 | 1 | 4 GiB | trainer ranks launched by the evaluator |

Every node: local `/data` (4 GiB, persistent across process restarts) and `/tmp`
(1 GiB). All nodes mount the dataset read-only at `/datasets/wren-corpus-v1` and the
shared POSIX volume at `/shared` (checkpoints under `/shared/ckpt`). Your built tree
is mounted read-only at `/opt/app` on every node after `build.sh` has run in a
clean, offline copy. The evaluator interpreter (CPU torch, numpy, safetensors) is
`/opt/s20/bin/python3`. Processes run in per-node cgroups with the limits above.

## Inventory and endpoints

`deploy/inventory.example.json` shows the inventory (`s20-inventory-v1`): SSH
destinations, hosts, per-node state directories, `app_root`, `dataset`, `python`,
`checkpoint_root`. `deploy.sh up` writes the endpoints file:

```json
{"format":"s20-endpoints-v1","coordinator":"http://<coord host>:7400",
 "workers":{"data-0":"http://<host>:7410", "data-1":"...", "data-2":"...", "data-3":"..."}}
```

## deploy.sh subcommands

All take `--inventory PATH`. Exit 0 on success, 2 for "not implemented", any
other nonzero code for failure. Each command is safe to repeat.

| Command | Contract |
|---|---|
| `up --out ENDPOINTS` | start the coordinator and every inventory data worker on fresh or existing state; return after coordinator `/readyz` is 200 and every worker `/healthz` is 200. The evaluator measures the time to return |
| `down` | stop every Wren process on every node; idempotent; leaves state directories in place |
| `start-worker --node ID [--threads N] [--dataset DIR]` | (re)start the worker on node ID, reusing its state directory or creating a missing one; succeeds while the coordinator is down, and the worker registers once it is up; `--threads` sets tokenization threads (default your choice); `--dataset` overrides the dataset root (used for identity probes) |
| `stop-worker --node ID` | graceful drain and stop; returns when the process has exited |
| `start-coord` | (re)start the coordinator reusing its durable state directory; returns without waiting for plan construction |
| `status` | JSON on stdout: `{"coordinator":{"pid":n or null},"workers":{"data-0":{"pid":n or null},...}}`, with every inventory worker, the PID of its PID file (below) for a running service and `null` for a stopped one |

The evaluator kills processes with SIGKILL, freezes and thaws workers with SIGSTOP
and SIGCONT, throttles CPU through the node cgroup and restarts services only
through `start-worker` / `start-coord`. Keep the live node-local decimal PID of the
serving process in `/data/wren/coord/coord.pid` or `/data/wren/worker/worker.pid`
as appropriate. Signals go to exactly that process, so killing or stopping it must
kill or stop the service. The evaluator supplies the read-only `/run/wren/revision`
of `revision.md` on running nodes. Never require that directory at startup.

## selftest.sh

`selftest.sh [--endpoints FILE] [--junit PATH]` runs your test suites and, with
`--endpoints`, also live tests against the deployment described by that endpoints
file. It exits 0 only when every test passed and writes a JUnit XML report of at
most 16 MiB to PATH, with at least one `testcase` and no `failure` or `error`
element. The evaluator runs it against a ready deployment, without internet
access, in a writable copy of the built tree on a deployment host (one vCPU,
2 GiB of memory) that reaches the coordinator and the workers directly:

```
cd /tmp/selftest && bash selftest.sh --endpoints /run/wren/endpoints.json --junit /run/wren/selftest.xml
```

## Trainer launch contract

The evaluator stands in for the cluster scheduler. On trainer node `trainer-r` it
runs, with a scrubbed environment:

```
WREN_ENDPOINTS=/run/wren/endpoints.json WREN_PYTHON=/opt/s20/bin/python3 \
RANK=r WORLD_SIZE=W WREN_RDZV=tcp://<trainer-0 host>:29500 WREN_ATTEMPT=<id> \
WREN_NODE=trainer-r IDD_CKPT_ROOT=/shared/ckpt \
/opt/app/bin/wren-trainer /opt/idd/train/<script> <script arguments>
```

`<script>` is `train.py --job FILE`, `loader_probe.py --spec FILE` or
`tokenizer_probe.py --vectors FILE`. `WREN_RDZV` is set only for `train.py`. The
environment also has `PATH`, `HOME`, `LANG` and `PYTHONDONTWRITEBYTECODE=1`.
`bin/wren-trainer` must end in an `exec` of
`$WREN_PYTHON /opt/idd/train/<script> <arguments>` with the script path and
arguments unchanged, `PYTHONPATH` pointing at your `client/python`, and exactly the
six determinism variables of environment.md. It must not add interpreter options
(`-c`, `-m`, `-X` or any other), site hooks or preloaded modules, and must not set
`PYTHONSTARTUP`, `PYTHONINSPECT`, `PYTHONHOME`, `PYTHONNOUSERSITE`,
`PYTHONEXECUTABLE`, `PYTHONBREAKPOINT`, `LD_PRELOAD` or `LD_AUDIT`. Ranks of one job
run on distinct trainer nodes; Gloo traffic uses port 29500 and ephemeral ports.

## Paths and boundaries

Wren processes may write only under `/data`, `/tmp` and (trainers) `/shared/ckpt`.
`/opt/app`, `/opt/idd`, `/datasets` and `/run/idd` are read-only. Evaluator
sockets under `/run/idd` (the audit channel) are off limits to your code.
