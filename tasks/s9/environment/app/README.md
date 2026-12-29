<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Bramble 0.9 — model-weight distribution

Bramble moves model weights from a central origin store to the inference nodes
that serve them. It has four parts:

| Path | Language | Role |
| --- | --- | --- |
| `cmd/bramble-origin`, `internal/origin` | Go | versioned weight store: admin upload/seal, v1 manifests, whole-file and Range downloads |
| `cmd/bramble-controller`, `internal/controller` | Go | rollout API; announces a model version to every node and tracks their reports |
| `daemon/` (`brambled`) | Rust (std only) | node-local cache: downloads announced versions, serves engines and (optionally) peers, evicts old versions |
| `loader/bramble_loader`, `native/` | Python + C (ctypes) | engine-side library: resolves a version through the daemon, pins it and maps its files |

Shared Go packages live in `internal/manifest` and `internal/metrics`.
`scripts/render_config.py` turns the evaluator inventory into per-component
configuration; `scripts/local_cluster.py` is the development launcher;
`tools/bramblectl.py` is the operator CLI.

## Build, run, test

Prerequisites: Linux, Go 1.22+, Rust 1.77+ (no crates), a C99 compiler, Python
3.11+. Nothing is downloaded during the build (`toolchains.lock.json`).

```sh
./build.sh
python3 scripts/local_cluster.py make-inventory --dir /tmp/bramble-dev   # prints the inventory path
./deploy.sh --local --inventory /tmp/bramble-dev/inventory.json --state-dir /tmp/bramble-dev/state
python3 task/workload/generate.py --release r1 --out /tmp/bramble-dev/r1
python3 tools/bramblectl.py publish --origin http://127.0.0.1:17000 \
    --token-file /tmp/bramble-dev/admin.token --model sim-local --version r1 /tmp/bramble-dev/r1
python3 tools/bramblectl.py rollout --controller http://127.0.0.1:17001 --model sim-local --version r1 --wait
./selftest.sh --out /tmp/bramble-junit.xml          # creates and removes its own deployment
./stop.sh --state-dir /tmp/bramble-dev/state
```

Unit tests: `go test ./...`, `cargo test --manifest-path daemon/Cargo.toml --offline`,
`PYTHONPATH=loader python3 -m unittest discover -s tests -p 'test_*.py'`.
`tests/public_test.py` (run by `selftest.sh`) is the existing regression suite
against a running deployment; it encodes v0.9 behavior and needs to evolve with
the interface changes you make, without being weakened.

## Status

This is the code that ran during the incident described in `task/spec.md`. It
works for small releases on a quiet network: uploads, sealing, rollouts, node
downloads, pins, LRU eviction and loading all function. It was never designed for
a fleet-wide rollout of a large release, and it does not implement the change
request. Known gaps are not listed here on purpose: the incident report and the
interface cards in `task/interfaces/` are the specification, and the code is the
source of truth for what happens today.

No production deployment, benchmark or fault test of this repository was run
while preparing the task. The release data in `task/workload/` is synthetic.
