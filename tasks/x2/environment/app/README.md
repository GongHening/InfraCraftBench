<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# X2: Quarry, multi-tenant RAG with verifiable freshness and deletion

Quarry is a retrieval-augmented answering platform for several tenants: documents go in through
an HTTP API, are stored in an object store, chunked, embedded with the provided `hng` library and
indexed in a sharded, replicated vector index; questions are answered by a simulated accelerator
(SimAccel) from an exactly specified prompt with byte-exact citations. Writes become visible
within seconds, deletions disappear from results within 2 s and from all storage within 600 s,
and everything is metered once. Historical evidence views pin version membership and the
embedding generation across follow-up questions. Deletion and purge still take precedence. Start with the accompanying assignment (`instruction.md`), `task/spec.md` and `SCORING.md`.
Budget: 48 hours, 480 million tokens.

## Honest status

The platform is **not implemented**. `platform/main.py` exits with an error;
`build.sh --target images` and every `deploy.sh` command exit with status 2; `selftest.sh`
without a deployment runs only the library tests and exits 2. What exists and works:

| Path | What it is |
| --- | --- |
| `task/` | specification, 78 requirements, interface cards, schemas, workload profiles, fault plans |
| `hng/` | immutable embedding library, C and Python, with golden vectors |
| `task/workload/generate.py` | immutable deterministic synthetic workload generator |
| `clients/` | raw HTTP clients in Python, TypeScript and Go |
| `sdk/` | SDK testee skeletons (protocol only, every operation `not_implemented`) |
| `deploy/` | default configuration, inventory and endpoints examples, an illustrative manifest |
| `tools/public_probe.py`, `tests/` | smoke probe of a deployment and library tests |

## Build and test what exists

```
./build.sh --target sdk          # hng library + golden check, raw clients, SDK testee skeletons
python3 -m unittest discover -s tests -p 'test_*.py'
make -C hng/c check
python3 task/workload/generate.py stats --seed 1001 --tenant alpha
```
`build.sh --target sdk` needs a C compiler, make, Python 3.11+, Node.js 22+ with `tsc`, and Go
1.22+ (`toolchains.lock.json`). The compiled-library test fails until the library is built.

## Deploying

Once implemented: `./build.sh`, then `./deploy.sh up --inventory inventory.json --out
endpoints.json`, then `./selftest.sh --endpoints endpoints.json --credentials creds.json --out
out/`. The kind target comes with the cluster, namespace, Secrets, StorageClass, BlobStore,
SimAccel daemons and OTLP collector; `deploy/inventory.example.json` shows the inventory. Grading
uses single-host containers instead; see `task/interfaces/deploy.md` section 8.
