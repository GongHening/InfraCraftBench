<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Fennel inference service (release 2.2)

Fennel serves the simulated model `sim-7b-v1` on four SimAccel 0.3 accelerators behind an
OpenAI-style chat completion API. Its serving config decides whether every accelerator prefills and
decodes (`colocated`) or whether they form a prefill and a decode pool (`disaggregated`):

| Component | Language | Path |
|---|---|---|
| Engine: continuous batching, prefix cache, KV handoff, live migration, device recovery, one per accelerator node | Rust + C bridge to `libsimaccel`/`libsimtok` | `codebase/engine/` |
| Gateway: public API, placement, SSE relay across engines, usage accounting, metrics | Go (standard library) | `codebase/gateway/` |
| Control plane: replica registry, serving config, usage ledger, admin API | Python (standard library, SQLite) | `codebase/control/` |
| SDKs and their graded testee drivers | Python, TypeScript | `codebase/sdk/` |
| Deployment through node agents, weight download | Python | `codebase/deploy/` |
| Regression suite and unit tests | Python, Go, Rust | `codebase/tests/`, `*_test.go`, `#[cfg(test)]` |

`task/spec.md` and the interface cards in `task/interfaces/` state the requirements.
`codebase/docs/architecture.md` describes the design and the engine's internal protocol;
`codebase/docs/pilot-notes.md` records an earlier, abandoned attempt at disaggregation.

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

A deployment starts in the colocated mode. The admin API changes the pools while requests are in
flight (`task/interfaces/serving-config.md`):

```sh
curl -X PUT -H "Authorization: Bearer $ADMIN_TOKEN" -H "Content-Type: application/json" \
  -d '{"mode":"disaggregated","prefill":1,"decode":3}' "$CONTROL_URL/admin/v1/serving-config"
```

## Status

- Both serving modes, recovery from device, link and engine failures, and live decode migration are
  implemented. `STATUS.yaml` names the code behind every requirement.
- The unit tests exercise single components and the selftest the public API of a deployment. Neither
  injects device or link faults; those paths need a fabric that can.
