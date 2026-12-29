<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Heron pipeline-parallel trainer

Heron trains a small causal GPT (vocabulary 4096, width 256, four blocks, context
up to 1024) split into four pipeline stages, one stage process per worker node,
on a CPU-only cluster. This repository is the system as it is deployed today,
together with the change request you are asked to implement
(`task/spec.md`). Read the accompanying assignment (`instruction.md`) first.

## Layout

| Path | What it is |
|---|---|
| `codebase/trainer/heron/` | Python stage runtime: schedule, Gloo transfers, micro-batch planning, checkpoints, evaluation, progress beacon, telemetry (`python -m heron.stage_main`) |
| `codebase/controller/` | Go module: `heron-controller` (job API on :7400, scheduling, supervision), `heron-agent` (per-worker launcher on :7401), `heronctl` (CLI) |
| `codebase/watchdog/` | C++17 `heron-watchdog` sidecar that reads a stage's shared-memory beacon and reports stalls to its agent |
| `codebase/workload/heron_workload/` | immutable workload library: model and stage partition, corpus, canonical sampler, numerics, shard codec, audit client |
| `task/` | immutable specification, requirements, interface contracts, workloads and fault plans |
| `tests/` | public unit tests, selftest runner (JUnit) and an end-to-end smoke test |
| `deploy/topology.example.json` | example of the topology file the operator (or evaluator) provides |

## Build, deploy, test

```sh
./build.sh                       # offline: Go 1.22 + g++ (C++17); outputs build/bin/
./selftest.sh --out build/junit.xml [--endpoints endpoints.json]
HERON_NODE_ID=worker-0 HERON_NODE_ROLE=worker HERON_TOPOLOGY_FILE=/etc/heron-topology.json ./deploy.sh start
HERON_NODE_ID=controller HERON_NODE_ROLE=controller HERON_TOPOLOGY_FILE=/etc/heron-topology.json ./deploy.sh start
./build/bin/heronctl --api http://CONTROLLER:7400 submit job.json
```

`deploy.sh status` prints the node's readiness JSON and `deploy.sh stop` stops
every Heron process on the node. Stage processes need the frozen CPU PyTorch
runtime, the runtime lock, the licensed corpus and the audit socket described in
`task/interfaces/environment.md`; this repository does not ship or download them.
The pure-Python unit tests, the Go tests and the watchdog test run without them.

## Current state (honest summary)

The legacy system trains the historical configuration (heron/v1 jobs with
micro_batch_size 4, sequence length 128) with a fill-drain schedule and
per-stage, time-based checkpoints. It has the problems described in the change
request: hangs for other micro-batch counts and after a single stage restart, no
usable activation-memory control for long sequences, checkpoints that mix steps
across stages, a watchdog that does not detect hangs, and observability that does
not match the new contracts. None of the new requirements is implemented. The
shipped tests cover the legacy behaviour only and were not executed during
authoring of this task.
