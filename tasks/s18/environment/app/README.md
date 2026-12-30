<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Osprey 0.9 — data-parallel trainer with whole-state checkpoints

Osprey trains OspreyLM (a small GPT with a hashed bigram memory table) on CPU
workers with PyTorch and Gloo. This repository is release 0.9. The change you
are asked to make is in the task instruction and task/spec.md. In addition
to the default v2 path, implement opt-in v3 XOR parity for checkpoints,
read-only recovery and inspector plans (task/interfaces/checkpoint-v3.md).

## Components

| path | language | role |
|---|---|---|
| `codebase/workload/` | Python | **immutable** training script, model, data, RNG, canonical optimizer math, audit client |
| `codebase/osprey/` | Python | runtime imported by the workload: Gloo bootstrap, replicated engine, v1 checkpoints, ckptd client, control plumbing |
| `codebase/ckptd/` | C++17 | node-local checkpoint writer daemon (UNIX socket, OSPW framing, v1 container, metrics) |
| `codebase/controller/` | Go 1.22 | `ospreyd` (controller and node-agent modes) and `ospreyctl` |
| `codebase/tools/` | Python (stdlib) | `osprey-inspect` offline checkpoint tool |
| `codebase/deploy/node.py` | Python | per-node start/stop/status used by `deploy.sh` |
| `codebase/tests/` | Python | public tests and the JUnit runner used by `selftest.sh` |
| `task/` | — | normative spec, requirements, interface cards, public plans |

## Build, deploy, test

* `./build.sh` — offline Go and C++ build into `bin/` (`ospreyd`, `ospreyctl`, `ckptd`).
* `OSPREY_ROLE=worker OSPREY_NODE_ID=worker-0 ./deploy.sh start|status|stop` on
  each worker, `OSPREY_ROLE=controller ./deploy.sh start` on the controller
  (see `task/interfaces/deploy.md` for paths and the evaluator-provided inventory).
* `./selftest.sh --junit out.xml` — Python unit tests, `go test ./...` and the
  ckptd unit tests (the latter two are reported as skipped when their toolchain
  or binary is missing).
* Submit a job: `bin/ospreyctl -api http://controller:8080 submit job.json`.

Training needs the frozen runtime (`/opt/infracraftbench/torch-venv`,
`/opt/osprey/runtime-lock.json`) and the corpus at `/datasets/corpus-v1`, which
the work environment provides, and the audit socket, which only the evaluator
provides. None of these are part of the repository.

## Starter behavior of 0.9

* Works at world size 4 with `memory_log2_rows` 18: replicated AdamW, Gloo
  all-reduce of a flat gradient bucket, synchronous rank-0 checkpoints in the
  osprey-ckpt-v1 container, controller restarts from the newest step directory.
* Does not fit the 4 GiB workers at `memory_log2_rows` 20, cannot change world
  size (`resize` returns 501), and its training trajectory is not the canonical
  world-size-independent trajectory defined in `task/interfaces/workload.md`.
* Known operational complaints: restarts after crashes during a save, checkpoint
  directories that disappear, linger or are never listed, metrics that reset
  after restarts, jobs that never end after a node agent died, ranks that keep
  running on a stopped node.
* Workload assumptions and calibration limits are documented in `provenance.md`.
