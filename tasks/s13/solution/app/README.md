<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Halyard inference platform

Halyard serves the `sim-7b` model family on SimAccel devices and moves it from one release to the next
without mixing versions. It is an original, compact multi-language system written for this task; it is
not derived from any real product.

| Component | Language | Path | Role |
|---|---|---|---|
| router | Go (stdlib) | `router/` | public OpenAI-subset API, tenants, release of each session, prompt rendering, cache-affinity placement, SSE relay, idempotent replay, metrics, usage events |
| engine | Rust (no crates) + C bridge | `engine/` | one per replica; continuous batching on the real SimAccel client library, prefix cache, cache digest feed, change of the release |
| billing | Python (stdlib, SQLite) | `billing/` | durable usage events, usage reports, billing records, ledger export |
| controller | Python (stdlib) | `controller/` | operator API and state machine of the rollouts |
| Python SDK | Python | `sdk/python/halyard/` | client, token counts, SDK testee and load adapter |
| TypeScript SDK | TypeScript (Node built-ins) | `sdk/typescript/src/` | client with its own tokenizer port, testee and load adapter |
| deployment | Python + bash | `deploy/`, `deploy.sh`, `build.sh` | node-agent deployment of one edge node and four replicas |

The contracts are `task/spec.md` and the cards in `task/interfaces/`. Every component takes release
names, templates, stop strings and adapters from `task/interfaces/release-catalog.json`.

## Path of a request

1. The router checks the request and looks up its billing unit (tenant and key). A completed unit is
   answered from its record, whatever has become of the release.
2. It assigns a release: the one that is named, the one of the session, or for a new session the
   stable or the new release according to the weight. The prompt is rendered with the template of that
   release. From here on the request cannot change its release.
3. It sends the tokens to the replica of that release that holds the longest part of the prompt in its
   cache. It goes on to another replica only after an error which proves that no device has worked for
   the request.
4. The engine refuses a release that it does not serve. Otherwise it streams one event for each token,
   and at the end the counts of the device.
5. The router keeps one file for each unit. Before the client sees the first event of a stream, the file
   has the body digest, the first admission time, the serving tuple and any session binding. A retry of
   an interrupted stream uses that tuple even without a session. Every usage event carries the first
   admission time. Before the client sees the end of a response, the file has the response and its
   usage event.

## State

All state is stored before anything depends on it. The router, the controller and the engine replace
their files as a whole, so a crash leaves the old or the new content. The first event of a stream does
not wait until its record has reached the disk, because the record has to survive the process and not
the node.

| State | Owner | Under `$IDD_DATA_DIR` | Stored before |
|---|---|---|---|
| stable release, weight, release and state of each replica | router | `router/routing.json` | it takes effect |
| billing units of the last hour: body, admission, serving tuple, sessions, response, usage events without an acknowledgement | router | `router/units/` | the client sees the first event of a stream or the end of a response |
| usage events | billing | `billing/ledger.sqlite3` | they are acknowledged |
| rollouts, answers to commands, release that each replica should serve | controller | `controller/state.json` | a command is answered, and each step |
| release of the replica | engine | `halyard-release` | the device changes |
| weights | engine | `weights/` | the engine starts |

Any process can be killed at any time, also several at once.

- **Router.** It takes up its routing, sessions and responses again and is ready as soon as the engines
  answer. Billing and the controller are not needed for that. Usage events are sent until billing has
  acknowledged them, and billing recognizes a repeated event by its id.
- **Controller.** Each replica has a thread that compares the stored state with the release it should
  serve and takes the next step: drain, wait until no request runs, load, take requests. Each step can
  be repeated: the router ignores a routing that is not newer than its own, and an engine that already
  serves a release confirms it without loading.
- **Engine.** It resets the device and loads the release of its file, not the one of the deployment.

## Commands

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
`/opt/infracraftbench/share/simtok-v0.merges`. `INFRACRAFTBENCH_LIB_DIR` and `HALYARD_SIMTOK_MERGES`
override these paths. A deployment needs four running SimAccel 0.3 daemons (48 GiB HBM each), a
BlobStore with the releases of the catalog, and node agents on five nodes. Nothing in this repository
starts daemons, fabricates weights or generates tokens without the device.
