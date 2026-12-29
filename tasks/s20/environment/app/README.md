<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Wren training data service (S20 starting repository)

Wren feeds tokenized, packed training samples to distributed trainers. This
repository holds its current (v1) implementation and the change request you are
asked to deliver. Read the assignment supplied separately, then `task/spec.md` and every card
in `task/interfaces/`.

## Layout

| Path | What it is |
|---|---|
| `worker/` | `wren-worker` (Rust, std only): shard reader, WNF normalizer, tokenizer, packer, sample buffers, HTTP API, metrics |
| `coord/` | `wren-coord` (Go, std only): manifest validation, worker registry, shard assignment, HTTP API, metrics |
| `client/python/wrenloader/` | loader used inside trainer ranks, HTTP clients, Python fallback tokenizer |
| `client/python/trainkit/` | Gloo setup and checkpoints for the trainer |
| `workload/` | **immutable** trainer, model, checkpoint codec, audit client and evaluator probes |
| `bin/wren-trainer` | trainer launcher used by the evaluator (launch contract in `task/interfaces/deploy.md`) |
| `tools/wrenctl` | operator CLI |
| `deploy/` | SSH-based deployment (`launch.py`) and an example inventory |
| `tests/` | public unit and smoke suites |
| `task/` | change request, requirements, interface cards, topology, fault classes, workload generator |

## Build, deploy, test

```sh
./build.sh                                   # offline: cargo build --release, go build -> build/bin/
./deploy.sh up --inventory deploy/inventory.example.json --out /run/wren/endpoints.json
./selftest.sh --endpoints /run/wren/endpoints.json --junit build/selftest.xml
./tools/wrenctl --endpoints /run/wren/endpoints.json status --json
./deploy.sh down --inventory deploy/inventory.example.json
```

`selftest.sh` runs `cargo test`, `go test ./...`, the Python unit tests and, with
`--endpoints`, live smoke tests; it writes JUnit XML. A development dataset can be
generated locally with `python3 task/workload/gen_corpus.py --profile dev --seed 7
--out /tmp/wren-dev` (synthetic, a few MB).

## Honest status

* The v1 path works for its original purpose: workers pack shards, trainers
  receive samples, training runs and checkpoints restore at an unchanged world
  size. The public unit suites are expected to pass.
* v1 does not implement the v2 contract: there is no plan, no deterministic
  order, no v2 loader state, no lineage, no fetch-by-id API, no slow-worker
  handling and no durable coordinator state. The incident in `task/spec.md`
  describes the symptoms; the root causes are spread across components.
* The online revision extension in `task/interfaces/revision.md` requires
  coordinator publication, simultaneous access to two plans, and v3 state for
  jobs that change their corpus. The current code lacks those capabilities.
* The repository contains no evaluation dataset, runtime lock, interpreter image
  or audit service. Full training runs need the evaluation environment
  (`task/interfaces/environment.md`). Nothing here was built or run against that
  environment during authoring.
