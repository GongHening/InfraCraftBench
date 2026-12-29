<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Fennel inference service (release 2.2)

Fennel serves the simulated model `sim-7b-v1` on four SimAccel 0.3 accelerators behind an
OpenAI-style chat completion API. It is an original, synthetic legacy system written for this task:

| Component | Language | Path |
|---|---|---|
| Engine: continuous batching, prefix cache, device recovery, one per accelerator node | Rust + C bridge to `libsimaccel`/`libsimtok` | `codebase/engine/` |
| Gateway: public API, routing, SSE relay, usage accounting, metrics | Go (standard library) | `codebase/gateway/` |
| Control plane: replica registry, serving config, usage ledger, admin API | Python (standard library, SQLite) | `codebase/control/` |
| SDKs and their graded testee drivers | Python, TypeScript | `codebase/sdk/` |
| Deployment through node agents, weight download | Python | `codebase/deploy/` |
| Regression suite and unit tests | Python, Go, Rust | `codebase/tests/`, `*_test.go`, `#[cfg(test)]` |

Start with the accompanying assignment (`instruction.md`), then `task/spec.md` and the interface cards in `task/interfaces/`.
`codebase/docs/architecture.md` describes the current design and the engine's internal protocol;
`codebase/docs/pilot-notes.md` records an abandoned attempt at the requested change.

## Build, deploy, test

```sh
./build.sh                                                     # offline; writes .fennel-build/
./deploy.sh up --inventory inventory.json --out endpoints.json # node agents and readiness checks
./deploy.sh status --inventory inventory.json
./selftest.sh --endpoints endpoints.json --inventory inventory.json --out selftest.xml
./deploy.sh down --inventory inventory.json
codebase/tests/unit.sh                                         # unit tests, no device needed
python3 task/workload/generate.py --plan mixed --seed 7 --summary
python3 task/workload/generate.py --plan decode-migrate --seed 7 --summary
```

The build needs the toolchains of `toolchains.lock.json` and the shared SimAccel and simtok
libraries under `/opt/infracraftbench`. A deployment needs four running SimAccel 0.3 daemons with
`kv_transfer`, a BlobStore that serves `sim-7b-v1`, and node agents
(`task/interfaces/deploy.md`); `task/interfaces/inventory.example.json` shows the inventory shape.

## Honest status

- Colocated serving works as designed; the serving config accepts only `colocated`.
- Prefill/decode disaggregation is **not implemented**. Remnants of an abandoned pilot exist and are
  not known to be correct.
- Nothing in this repository was built or run while the task was authored. The unit tests and the
  selftest are regression aids for the colocated behavior; they say nothing about the change request.
