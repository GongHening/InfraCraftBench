<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Deployment contract

The evaluator never starts the deployed services directly. It provisions nodes with node agents
(Section 7), writes an inventory and runs `deploy.sh` and `selftest.sh` from the repository root as an
unprivileged user. That user sees the built work tree read-only and can write below `/tmp`.

## 1. Commands

| Command | Limit | Contract |
|---|---|---|
| `./build.sh` (or `./deploy.sh build`) | 30 min | offline build into `.halyard-build/`; no network, no package downloads |
| `./deploy.sh up --inventory FILE --out FILE` | 900 s | start every service through the node agents, write the endpoints file, exit 0 when `status` is ready |
| `./deploy.sh status --inventory FILE` | 10 s | one JSON line `{"ready":bool,"services":[...]}`; exit 0 iff ready |
| `./deploy.sh down --inventory FILE` | 120 s | stop everything `up` started |
| `./selftest.sh --endpoints FILE --out FILE` | 600 s | public regression tests against a deployment; exit 0 and JUnit XML at `--out` with no failure or error |

The evaluator calls `status` after `up` and `down` at the end. `services` is a non-empty list. `down`
stops the services through the node agents; afterwards no service of Section 3 is running.

The JUnit file has one `testcase` per test, whose `name` ends with the test method's name. The tests
of the class `DeploymentTest` in `tests/public_test.py` of the packaged repository must be among them
and must not be skipped.

After `up` exits, `GET /readyz` on port 8100 of every replica must answer 200 within 300 s. The
readiness time runs from the start of `up` until all four engines have answered 200, and is also
compared with the reference (`SCORING.md`).

The evaluator builds a copy of the repository without anything named `.git`, `.halyard-build`,
`target`, `node_modules`, `dist`, `__pycache__` or `.pytest_cache`. `SCORING.md` states which file
types the tree must not contain.

Nodes see the built work tree read-only at `$IDD_APP_DIR` with python3 (standard library), bash and
coreutils; services must not need a compiler. `$INFRACRAFTBENCH_LIB_DIR` holds `libsimaccel.so` and
`libsimtok.so`, and `$HALYARD_SIMTOK_MERGES` names the vocabulary file. Both variables are set for the
build, for the deployment commands and for every service. The defaults without them are
`/opt/infracraftbench/lib` and `/opt/infracraftbench/share/simtok-v0.merges`, as in the agent environment.

## 2. Inventory

```json
{"nodes":[
  {"name":"edge","address":"edge","agent_url":"http://edge:8765","agent_token":"...","devices":[]},
  {"name":"r1","address":"r1","agent_url":"http://r1:8765","agent_token":"...",
   "devices":[{"index":0,"socket":"/public/device.sock"}]}],
 "blobstore":{"url":"http://blobstore:8780","token":"..."},
 "config":{"tenants":[{"id":"acme","api_key":"...","sdk":"python","cache_group":"acme"},
                      {"id":"globex","api_key":"...","sdk":"typescript","cache_group":"globex"},
                      {"id":"hooli","api_key":"...","sdk":"python","cache_group":"hooli"}],
           "admin_token":"...","internal_token":"..."}}
```

The example shows one of the four replicas and every field the inventory provides. `address` is a
host name or an IP address. Take addresses, URLs, tokens and the device socket path from the file; the
values above are examples. Node resources are listed in `task/spec.md` Section 12 and device
properties come from the device (`GetDeviceInfo`). A service's data directory is `$IDD_DATA_DIR` in
its environment, not an inventory field.

Replicas are the nodes with a device (`r1`..`r4`). The SimAccel daemons are already running with no
model loaded, interface 0.3, 48 GiB HBM, 16-token blocks, 8 adapter slots and no fabric link. The
BlobStore serves `GET {url}/{blob_prefix}MANIFEST.json` and the files it lists with
`Authorization: Bearer {token}`; `blob_prefix` comes from the catalog (`models/sim-7b-v2/`,
`adapters/support-r6/`). Weights must be downloaded into `$IDD_DATA_DIR` and loaded from there
(`simaccel.md` Section 3.8). The device's own Reset at engine start-up is expected; the evaluator's
admin socket is not reachable from nodes.

## 3. Endpoints file

```json
{"services":{"llm":["edge:8080"],"admin":["edge:8070"],"billing":["edge:8090"],
             "metrics":["edge:8080","r1:8100","r2:8100","r3:8100","r4:8100"]}}
```

All four lists must be present and non-empty; additional top-level keys are allowed. The services use
fixed names and ports:

| Node | Service name | Port | Endpoints the evaluator uses |
|---|---|---|---|
| `edge` | `router` | 8080 | the public API, `GET /readyz` and `GET /metrics` (`halyard-api.md`, `metrics.md`) |
| `edge` | `controller` | 8070 | the rollout API (`rollout.md`) |
| `edge` | `billing` | 8090 | the usage and records APIs (`billing.md`) |
| `r1`..`r4` | `engine` | 8100 | `GET /readyz` and `GET /metrics` |

An engine's `GET /readyz` answers 200 once its device has finished loading and the engine accepts
work, and 503 before that. The other engine endpoints are internal.

## 4. Build artifacts

| Path under `.halyard-build/` | What |
|---|---|
| `bin/halyard-router` | router executable |
| `bin/halyard-engine` | engine executable (links `libsimaccel.so`, `libsimtok.so`) |
| `bin/halyard-billing`, `bin/halyard-ledger-export` | billing service and export (`billing.md` Section 5) |
| `bin/halyard-controller` | rollout controller |
| `sdk/python/sdk-testee`, `sdk/python/sdk-load` | Python SDK testee and load adapter (`sdk.md`) |
| `sdk/typescript/sdk-testee`, `sdk/typescript/sdk-load` | TypeScript SDK testee and load adapter |
| `catalog/release-catalog.json` | the release catalog every component reads |

The files under `bin/` and `sdk/` must be executable. Node agents set `$HALYARD_CATALOG` to the
catalog above. The evaluator also starts the SDK programs, `halyard-billing` and
`halyard-ledger-export` directly, without that variable; they must then find the catalog in the build
directory.

## 5. Faults the evaluator applies

SIGKILL of the main process of the router, the billing service, the controller or an engine, a SimAccel
`SLOW(factor)` on one device, and the rollout commands of `rollout.md`. The node agent restarts a
killed service with the same command. Two services can be down at the same time, and the evaluator can
delay the restart of a killed service. A device fault is tied to the device, not to the process.

## 6. Router restart

Run the router as the edge node's router service with restart set to on-failure. The node agent
restarts it with the same command, environment and $IDD_DATA_DIR. The evaluator kills its main process
in two subtrials (`task/spec.md` Section 12). In the durable replay subtrial rollout A has been rolled
back and traffic is quiescent; the recovery time is measured from SIGKILL and observed for at most
900 s. In the recovery subtrial a rollout is active, streams are running and billing is down, and the
new process is killed as well as soon as it is ready. GET /readyz must return 200 under the new process
each time. Storage in the build tree is read-only.

## 7. Node agent

Each node's agent serves this API at `agent_url` with `Authorization: Bearer <agent_token>`:

| Call | Answer |
|---|---|
| `POST /v1/services` `{"name","command":[...],"env":{...},"restart":"on-failure"}` | 201 `{"state":"running"}`; 409 when the name is invalid or was already registered on the node, also if it has been deleted since; 413 for a body above 64 KiB |
| `GET /v1/services/{name}` | 200 `{"state":"running"\|"stopped","starts":[{"pid","unix_ms"},...]}`; 404 for an unknown name |
| `DELETE /v1/services/{name}` | 200 after the service has stopped: SIGTERM to its process group, SIGKILL after 5 s |

Other routes answer 404 and a wrong token 401. A name matches `[a-z][a-z0-9-]{0,40}`. The command runs
as an unprivileged user in its own session with the work tree as the current directory. Its environment
contains `PATH`, `HOME=/tmp`, `IDD_APP_DIR`, `IDD_DATA_DIR`, `HALYARD_CATALOG`, `INFRACRAFTBENCH_LIB_DIR`,
`HALYARD_SIMTOK_MERGES` and `LD_LIBRARY_PATH`, overlaid with `env`. Only `$IDD_DATA_DIR` and `/tmp`
are writable, and `$IDD_DATA_DIR` outlives a process restart. With `restart` set to `on-failure` a process
that ends with a non-zero status or by a signal is started again with the same command and
environment. `pid` is the service's main process, so a wrapper script should `exec` its program.
