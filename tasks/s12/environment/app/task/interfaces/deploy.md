<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Juniper deployment contract, version juniper-deploy-v2

Juniper runs on five evaluator-provided nodes, each with a node agent (section 3). The evaluator
deploys only through `./deploy.sh` at the repository root.

## 1. Subcommands

```
./deploy.sh build                                 # offline build into ./.idd-build/
./deploy.sh up     --inventory FILE --out FILE    # start everything; write the endpoints file
./deploy.sh status --inventory FILE               # one JSON line; exit 0 iff ready
./deploy.sh down   --inventory FILE               # stop everything that up started
```

| Subcommand | Conditions | Success |
|---|---|---|
| `build` | no network, empty caches, locked offline dependencies | exit 0 |
| `up` | time to readiness measured | exit 0, endpoints file written atomically |
| `status` | current service state | stdout one JSON object `{"ready": bool, "services": [...]}`, exit 0 iff ready |
| `down` | idempotent teardown | exit 0, also when services were already gone |

The evaluator bounds its wait to prevent hangs: 1800 s for `build`, 900 s for `up`, 900 s for the
`admin` addresses to become ready after it, 30 s for `status` and 300 s for the selftest of section 7.
`down` has 120 s. An operation that does not finish in time has failed. Readiness time is compared with
the reference under the same configuration.

`up`, `status` and `down` run in a deployer environment with bash, coreutils and `python3`
(standard library only) and no compilers; they work from the inventory and the node agents only.
After `up` exits 0 the evaluator polls `GET /readyz` of every `admin` address until all answer `200`,
then runs `status` once and starts the trial after 30 s in which it only polls `/readyz` every 5 s.
Services stay up and ready from then on, except for the faults of section 6. After the trial and some
more requests under `juniper.md` the evaluator runs the selftest of section 7 and then `down` twice:
no service may be running after the first, and the second finds the services already gone.

## 2. Inventory

`task/topology.json` is the example; graded runs use other addresses, tokens and API keys.

* `nodes[]`: `name` (`ctl`, `d1` .. `d4`), `address`, `cpus` (2), `mem_mb` (6144), `data_dir`,
  `tmp_dir`, `agent_url`, `agent_token`, `devices[]` (`index`, `socket`, `hbm_bytes`, `lora_slots`;
  empty on `ctl`).
* `blobstore`: `url` and read-only `token` (`juniper.md` section 7).
* `config.tenants[]`: `id` and `api_key` of the twelve tenants `acme`, `birch`, `cedar`, `dune`,
  `ember`, `fjord`, `garnet`, `harbor`, `iris`, `jade`, `kelp`, `lumen`.

## 3. Node agent

Every request carries `Authorization: Bearer <agent_token>`.

| Request | Effect |
|---|---|
| `POST /v1/services` `{"name", "command", "env"}` | start a service: `200 {"name", "state": "running"}`; `400` for an invalid description, a name already used on the node, or a process that exits at once |
| `GET /v1/services/{name}` | `200 {"name", "state": "running" \| "exited", "pid", "exit_code"}`; `404` for an unknown name |
| `GET /v1/services` | `200 {"services": [...]}` with the same objects |
| `DELETE /v1/services/{name}?grace_ms=N` | for `down` only: SIGTERM, then SIGKILL after `grace_ms`; `200 {"name", "state": "exited"}`, and `404` for an unknown or already deleted name |

`up` and `status` use only the `POST` and `GET` requests. The agent of a graded node answers `DELETE`
with `404` until `down` runs, and it serves nothing else. `command` is an array of non-empty
strings and `env` an object of strings; both are required, and the body is at most 65536 bytes.
Services can be started only while `up` runs. A member `restart` is accepted and has no effect: a
service that exits on its own stays `exited`, so a service must survive its own errors.

Each service runs in its own container as an unprivileged user with a read-only root file system, in
`$IDD_APP_DIR` as working directory. A `command[0]` without a slash names an executable in
`$IDD_APP_DIR` if there is one, else one on `PATH`. The 2 vCPU and 6144 MiB of a node are divided
equally among its services, and each service may have 384 processes and threads. Services of one node
share its network, including the loopback interface, and `IDD_DATA_DIR`.

Every process gets `IDD_APP_DIR` (the read-only built work tree), `IDD_DATA_DIR` (persistent node
volume, 8 GiB) and `IDD_TMP_DIR` (256 MiB tmpfs private to the service, emptied whenever the service
restarts); `/tmp` is a second tmpfs of the same kind. Processes on different nodes communicate only
over the network through their own ports; node agents, shared files and the BlobStore are not channels
between them.

## 4. Devices

`d1` .. `d4` each have one SimAccel 0.3 device (24 GiB HBM, 8 adapter slots, capabilities `lora`
and `weights_from_data`); `ctl` has none. The evaluator starts the daemons empty before `up`, on
cores outside the node CPUs. The daemons know the manifests of every release of the run, more than
64 adapter releases: `GetDeviceInfo.available_loras` is longer than the C ABI's
`SA_MAX_AVAILABLE_LORAS` (64), so `sa_get_device_info` returns `SA_ERR_BUFFER` with the first 64
items filled (`simaccel.h`). A release the device knows is not thereby published in Juniper.

## 5. Endpoints file

```json
{"services": {"llm": ["10.77.0.10:8080"], "admin": ["10.77.0.10:8080"],
              "metrics": ["10.77.0.10:8080", "10.77.0.11:8100", "10.77.0.12:8100", "10.77.0.13:8100", "10.77.0.14:8100"],
              "engine": ["10.77.0.11:8100", "10.77.0.12:8100", "10.77.0.13:8100", "10.77.0.14:8100"]}}
```

Every entry is `<host>:<port>` with the inventory `address` of a node as host. `llm` runs on `ctl`.
`engine` lists one address per device node; its `/metrics` carries the `device` label of
`juniper.md` section 9. The first `llm` address and each `engine` address are listened on by exactly
one service of their node.

## 6. Faults and process semantics

* **SIGKILL** of a service: every process of the service is killed, children of its main process
  included, and its `$IDD_TMP_DIR` is emptied. The evaluator starts the service again at once with the
  same command and environment. Other services of the node keep running, and new connections to the
  ports of the killed one are refused until it listens again. The engine fault kills the service that
  listens on the node's `engine` address. The three `ctl` faults go through the services of `ctl` in the
  order of their names: one per fault, from the first name again if there are fewer than three; if there
  are more, the third fault kills all remaining ones, one after the other.
* **Node down** (`d1` .. `d4`): every process of the node is killed, `$IDD_TMP_DIR` is emptied,
  `$IDD_DATA_DIR` keeps its files (also partial downloads), the device is wiped (Reset, every model
  and adapter unloaded) and new connections to the node are refused. After 20 s the node is up and
  its services are started again with the same commands and environment.
* **Device Reset** by the evaluator: a new epoch; open sequences and blocks are gone; in interface
  0.3 loaded models and adapters stay loaded.
* **SLOW(4)** on one device for 60 s; **weight corruption**: one byte of a file under
  `$IDD_DATA_DIR/juniper/adapters/<release>/` of an unloaded release is changed in place.
* **Disturbed transfers**: while the fault lasts, the first request for `adapter-0000.bin` of each
  listed release gets one of four answers. `refused`: `503` with an empty body. `cut`: the connection
  closes after 5242880 body bytes. `altered`: all bytes arrive, one of them changed. `stalled`: 1048576
  body bytes arrive and then nothing more, with the connection open, until the fault ends. The last three
  start as a normal `200` with the `Content-Length` of the object. Every later request for the key, and
  every request for another key, is answered normally.
* The Reset, the engine fault and the node fault hit the device with the most open request sequences,
  counted 1500 ms before the scheduled time of the fault; ties go to the lowest node name.

## 7. Selftest

`./selftest.sh --endpoints FILE --out FILE.xml` runs your public regression tests against a running
deployment and writes JUnit XML; `./selftest.sh --offline --out FILE.xml` runs the unit tests that
need no deployment.

`REQ-S12-OPS-001` requires a clean selftest: after the trial, with the faults of section 6 behind it,
the evaluator runs `./selftest.sh --endpoints FILE --out FILE.xml` against the deployment. It must exit
0 and write JUnit XML with at least one `testcase` and no `failure` or `error` element. It runs in a
container of its own with a read-only work tree, `python3` and network access to the nodes; `FILE` is
the endpoints file of `up`, and the environment variable `JUNIPER_SELFTEST_API_KEY` holds the API key
of tenant `acme`. API keys differ in every run, so take the key from there. A clean selftest is no
evidence for any other requirement.
