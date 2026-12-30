<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Wren training data service

Wren feeds tokenized, packed training samples to distributed trainers. The job and
the corpus alone decide which sample a trainer consumes at which position, whatever
fails meanwhile. The contract is `task/spec.md` with the cards in `task/interfaces/`.

## Layout

| Path | What it is |
|---|---|
| `worker/` | `wren-worker` (Rust, std only): packs the shards of a plan, serves every sample by its id, tokenization API, metrics |
| `coord/` | `wren-coord` (Go, std only): dataset validation. Its `serve` command executes `coord/serve.py`, the coordinator service: plans, publication of a revision, registry of workers and shards, events, metrics |
| `client/python/wrenloader/` | the loader of the trainer ranks (`loader.py`) with its HTTP client, worker probes (`health.py`) and fallback tokenizer. The coordinator uses its plans (`dataplan.py`), sample order (`order.py`) and crash-safe files (`durable.py`) as well |
| `client/python/trainkit/` | Gloo setup and checkpoints for the trainer |
| `workload/` | **immutable** trainer, model, checkpoint codec, audit client and evaluator probes |
| `bin/wren-trainer` | trainer launcher used by the evaluator (launch contract in `task/interfaces/deploy.md`) |
| `tools/wrenctl` | operator CLI |
| `deploy/` | SSH-based deployment (`launch.py`) and an example inventory |
| `tests/` | unit and smoke suites |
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
--out /tmp/wren-dev` (synthetic, a few MB). Full training runs need the evaluation
environment (`task/interfaces/environment.md`).

## How it works

* **Plan.** The coordinator deduplicates the corpus in manifest order. The result is
  immutable and named by the digest of its content. Workers and the fallback pack
  from the plan, so a sample id means the same bytes everywhere.
* **Order.** `order.py` computes the sample of any global position directly. A restart
  at any world size continues at a position and depends on nothing that was
  prefetched before.
* **Fetching.** A rank keeps at most three requests of 64 samples ahead of its
  training. It asks the owner of the shard first and the other workers next, and it
  uses a response only when it is complete and belongs to the requested plan. When no
  worker serves for two seconds and at most half of its queue is left, it packs the
  samples itself. The plan it needs for that is under `/data/wren/trainer`, so it
  depends on the coordinator neither for this nor to start.
* **Slow workers.** A worker reports the CPU share it has, and every rank measures how
  each worker's answers arrive. One that is throttled, or late for all ranks while
  others are in time, is `slow`: its shards move and it is asked last. The ranks go on
  probing it without fetching samples, and it is `up` again once an answer is timely.
* **Coordinator state.** `plan.json`, `revision.json` and `registry.json` in its state
  directory are replaced atomically, and no answer shows a change before it is on disk.
* **Revision.** A publication is the single file `revision.json`, written under one
  lock. After a crash it is complete or absent, and of competing proposals the first
  one wins. Each source switches at its own epoch boundary. A loader delivers everything
  that needs only the old plan and waits for the publication before it uses the new one.
* **Checkpoints.** A directory counts only while its files match its manifest. Damaged
  ones are neither restored nor retained, and the step is committed again.
