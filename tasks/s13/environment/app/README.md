<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Halyard inference platform

Halyard serves the `sim-7b` model family on SimAccel devices. It is an original, compact
multi-language system written for this task; it is not derived from any real product.

| Component | Language | Path | Role |
|---|---|---|---|
| router | Go (stdlib) | `router/` | public OpenAI-subset API, tenants, canary coin, cache-affinity placement, SSE relay, metrics, billing reports |
| engine | Rust (no crates) + C bridge | `engine/` | one per replica; continuous batching on the real SimAccel client library, prefix cache, v2 chat rendering, cache digest feed |
| billing | Python (stdlib, SQLite) | `billing/` | usage ingestion, usage reports, billing records, ledger export |
| controller | Python (stdlib) | `controller/` | operator API for rolling model upgrades |
| Python SDK | Python | `sdk/python/halyard/` | client, token estimates (also imported by billing), SDK testee and load adapter |
| TypeScript SDK | TypeScript (Node built-ins) | `sdk/typescript/src/` | client with its own tokenizer port, testee and load adapter |
| deployment | Python + bash | `deploy/`, `deploy.sh`, `build.sh` | node-agent deployment of one edge node and four replicas |

Start with `instruction.md`, then `task/spec.md` and the cards in `task/interfaces/`. The SimAccel
and simtok cards and headers are exact copies of the F2 interface (version 0.3); they describe the
device and tokenizer, not a reference solution.

```sh
./build.sh                                                   # offline; needs the toolchains of toolchains.lock.json
./deploy.sh up --inventory inventory.json --out endpoints.json
./deploy.sh status --inventory inventory.json
./selftest.sh --endpoints endpoints.json --out selftest.xml   # unit tests + API regressions, JUnit XML
./deploy.sh down --inventory inventory.json
tests/run_unit_tests.sh                                      # go test, cargo test, Python unit tests
python3 task/workload/generate.py --seed 1 --plan canary-rollback | head   # synthetic workload shape
```

The build expects `/opt/infracraftbench/lib/libsimaccel.so`, `/opt/infracraftbench/lib/libsimtok.so` and
`/opt/infracraftbench/share/simtok-v0.merges`. The grader sets `INFRACRAFTBENCH_LIB_DIR`
and `HALYARD_SIMTOK_MERGES` for its own paths. Respect both overrides. The agent
image supplies build tools, client libraries and vocabulary. The general SimAccel
card also describes cluster tools (`idenv`) outside this image.
A deployment needs four running SimAccel 0.3 daemons
(48 GiB HBM each), a BlobStore with the releases of `task/interfaces/release-catalog.json`, and node
agents on five nodes. Nothing in this repository starts daemons, fabricates weights or generates
tokens without the device.

Status: the system serves `sim-7b-v1` and has a working, but unsafe, rolling-upgrade path. The
incident in `instruction.md` happened with this code. No native build, deployment, selftest or
workload run was executed while this task was authored; the selftest is a regression aid, not
evidence that a change is correct.
