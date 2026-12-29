<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Build and deployment contract, card version 2

## 1. Entry points

All entry points run with the repository root as working directory.

| Command | Evaluator watchdog or constraint | Success |
|---|---|---|
| `./build.sh` (also `./deploy.sh build`) | 30 min, no network | exit 0 and every artifact of Section 2 |
| `./deploy.sh up --inventory FILE --out FILE` | 20 min watchdog | exit 0, valid endpoints file at `--out`, passes Section 7 |
| `./deploy.sh status --inventory FILE` | 10 s | one JSON line `{"ready":bool,"services":[...]}`; exit 0 iff ready |
| `./deploy.sh down --inventory FILE` | 120 s | exit 0, also when services were already stopped |
| `./selftest.sh --endpoints FILE --inventory FILE --out FILE` | 20 min | exit 0 and JUnit XML at `--out` |

The evaluator uses watchdogs to bound incomplete runs. It measures readiness latency under
`task/spec.md` Section 4.9. `status` and `down` work from the inventory and node agents only. After
`down` no service of the deployment runs on any node and `status` exits nonzero.

The JUnit XML of `selftest.sh` has a passing `testcase` for every case name of the packaged suite
(`codebase/tests/selftest.py`): `models`, `deterministic-nonstream`, `stream-equals-nonstream`,
`alias-and-request-id`, `seeded-sampling`, `error-statuses`, `duplicate-request-id`,
`serving-config-get`, `usage-record` and `flush`. Your own cases come in addition. No case may be
reported as failed, in error or skipped.

## 2. Build artifacts

`build.sh` writes everything into `.fennel-build/`. The evaluator requires at least these executable
files; it never runs anything else directly:

| Path | Meaning |
|---|---|
| `.fennel-build/bin/fennel-engine` | engine binary (one per engine node) |
| `.fennel-build/bin/fennel-gateway` | gateway binary |
| `.fennel-build/bin/fennel-control` | control-plane launcher |
| `.fennel-build/sdk/python/sdk-testee` | Python SDK testee (`sdk.md` Section 4) |
| `.fennel-build/sdk/typescript/sdk-testee` | TypeScript SDK testee (`sdk.md` Section 4) |

The build environment has the toolchains of `toolchains.lock.json`, the shared libraries
`/opt/infracraftbench/lib/libsimaccel.so` and `/opt/infracraftbench/lib/libsimtok.so`, the vocabulary
`/opt/infracraftbench/share/simtok-v0.merges`, no network and empty caches. Nodes have no compilers;
they have `bash`, `python3` (standard library) and `node`.

## 3. Inventory

`interfaces/inventory.example.json` shows the graded shape. `nodes[]` has `name`, `address`, `cpus`,
`mem_mb`, `data_dir`, `tmp_dir`, `agent_url`, `agent_token` and `devices[]` (`index`, `socket`,
`hbm_bytes`). The node without devices is the gateway node `gw`; `n1` to `n4` each have one device.
`blobstore` has `url` and a read-only bearer `token`. `config.tenants[]` has `id` and `api_key`;
`config.admin_token` authorizes the admin endpoints. Graded inventories have other addresses, keys
and tokens.

## 4. Node agents

Each node runs an agent at `agent_url` (bearer `agent_token`):

| Call | Effect |
|---|---|
| `POST /v1/services` `{"name","command":[argv],"env":{..},"restart":"no"or"on-failure"}` | starts a service; 201 |
| `GET /v1/services/<name>` | `{"name","state":"running"or"exited"or"restarting","pid","restarts","exit_code"}` |
| `GET /v1/services` | list of the above |
| `DELETE /v1/services/<name>?grace_ms=N` | SIGTERM, SIGKILL after N ms; 200, or 404 if unknown |

Services run as an unprivileged user with the read-only repository at `$IDD_APP_DIR` as working
directory, and receive `IDD_APP_DIR`, `IDD_DATA_DIR` (persistent data volume) and `IDD_TMP_DIR`.
Server processes on different nodes communicate only over the network through their own ports.

## 5. Weights

The nodes have no model store. The BlobStore serves `GET <url>/models/sim-7b-v1/MANIFEST.json` and
each file it lists (bearer `token`). Engines download them below `$IDD_DATA_DIR`, verify sizes and
SHA-256, and pass that directory to `LoadModel` (`simaccel.md` Section 3.8).

## 6. Endpoints file

```json
{"services":{"llm":["10.42.0.10:8080"],"admin":["10.42.0.10:7100"],
             "billing":["10.42.0.10:7100"],"metrics":["10.42.0.10:8080","10.42.0.11:9100"]}}
```

Every service lists at least one `host:port`. `metrics` lists every address whose `/metrics` the
evaluator scrapes; the evaluator adds a counter over all of them (`observability.md`). The file
must be valid against `interfaces/endpoints.schema.json`.

## 7. Readiness gate

After `up` exits 0 the evaluator calls `status` every 2 s until it exits 0, then observes a 30 s
stability window in which no service restarts and every `llm` address answers `GET /readyz` with 200.
The initial serving config is `colocated` (`serving-config.md`).

## 8. Faults the deployment must survive

The engine runs on each engine node as the node-agent service `fennel-engine`. The evaluator finds
its process under this name. It may kill an engine process with SIGKILL (the node agent restarts
services started with `restart: on-failure`), inject device faults, take device links down and slow devices
(`task/spec.md` Section 6). It never takes the gateway node down and never kills the gateway or the
control plane in this task.
