<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Juniper

Juniper serves the SimAccel base model `sim-7b-v1` with LoRA adapters. This repository is the
platform as it runs today, before the S12 change request (`task/spec.md`):

| Component | Language | Where | Today |
|---|---|---|---|
| `juniper/engine` | Rust + C bridge (`native/bridge.c`) | every device node | continuous batching on one SimAccel device through `libsimaccel`; loads the node's static adapter set at start-up |
| `juniper/router` | Go | `ctl` | public OpenAI-subset API, tenant keys, registry snapshot, round-robin dispatch by model |
| `juniper/registry` | Python | `ctl` and device nodes | SQLite adapter registry (`registryd.py`), weight-directory syncer, BlobStore client |
| `juniper/sdk/python`, `juniper/sdk/java` | Python, Java | clients | chat and usage clients plus the `sdk-testee` / `sdk-load` executables |
| `juniper/deploy` | Python | deployer, device nodes | node-agent deployment and the device-node launcher |

Only the four legacy adapters of tenant `acme` are served; every engine loads all four at start-up.
The interfaces in `task/interfaces/` describe the required v2 behaviour; the code implements v1.

The `juniper-v2` trial also saturates every slot with live streams before promoting new versions.
The old admission loop has no way to lend a slot without losing a live request. Section 4.6 of
`task/spec.md` defines the observable continuity, latency and Step input limits.

## Build, deploy, test

```sh
./deploy.sh build                                          # offline, into .idd-build/
./deploy.sh up --inventory task/topology.json --out /tmp/endpoints.json
./deploy.sh status --inventory task/topology.json
./selftest.sh --endpoints /tmp/endpoints.json --out /tmp/selftest.xml
./selftest.sh --offline --out /tmp/unit.xml                # no deployment needed
./deploy.sh down --inventory task/topology.json
```

The build needs the toolchains of `toolchains.lock.json` and the SimAccel/simtok libraries under
`/opt/infracraftbench`; deployment needs five nodes with node agents, four running SimAccel 0.3 daemons
and the BlobStore (`task/interfaces/deploy.md`). `task/topology.json` is an example inventory whose
addresses and tokens must be replaced. `task/workload/generate.py --seed 11 --summary` prints the
synthetic trial plan for a development seed.

## Honest status

The legacy code was written for this benchmark scenario. It was not compiled, deployed or load
tested while the task was authored; treat it as a realistic starting point whose present behaviour
you must establish yourself. `REQ-S12-OPS-001` requires a clean selftest against the graded
deployment; a passing selftest is not evidence that any other requirement is met.
