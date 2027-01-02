<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Lanternfish build and deployment contract

## 1. Build

`./build.sh` (alias `./deploy.sh build`) runs without network access and produces in `.lf-build/`:

| Artifact | Purpose |
|---|---|
| `bin/lf-gateway` | gateway replica |
| `bin/lf-engine` | engine, one per device node |
| `services/control/keyd.py` | control service and its local dependencies |
| `services/billing/service.py` | billing service and its local dependencies |
| `bin/ledger-export` | ledger export (`billing.md` §4) |
| `sdk/python/sdk-testee`, `sdk/typescript/sdk-testee` | SDK testee programs (`sdk.md` §6) |

Toolchains and shared libraries are listed in `toolchains.lock.json`; `/opt/infracraftbench/lib`
provides `libsimaccel.so` and `libsimtok.so`, `/opt/infracraftbench/share/simtok-v0.merges` the
vocabulary. No dependency may be downloaded during the build.

## 2. Commands

- `./deploy.sh up --inventory FILE --out FILE` starts every service through the node agents, writes
  the endpoints file and exits 0 once the deployment is ready. Each service runs its artifact of §1
  on the port of §8 and gets its settings through the variables and fields of §8, with the values of
  the inventory. For timing in the single-host grader, see §8 and `SCORING.md`.
- `./deploy.sh status --inventory FILE` prints one line `{"ready": bool, "services": [...]}` and exits
  0 if and only if `ready` is true.
- `./deploy.sh down --inventory FILE` stops every service.
- `./selftest.sh --out FILE [--endpoints FILE --inventory FILE]` runs the unit tests and, with a
  deployment, the public regression test; it writes JUnit XML to `FILE`.

## 3. Inventory

The evaluator writes the inventory; the example below has the development values.

```json
{"task": "S14", "deployment_id": "example",
 "nodes": [
  {"name": "c1", "role": "front", "address": "10.88.0.11", "cpus": 2, "mem_mb": 4096,
   "agent_url": "http://10.88.0.11:7070", "agent_token": "<token>", "devices": []},
  {"name": "n1", "role": "device", "address": "10.88.0.21", "cpus": 2, "mem_mb": 6144,
   "agent_url": "http://10.88.0.21:7070", "agent_token": "<token>", "dispatch_address": "10.88.0.250:18121",
   "devices": [{"index": 0, "socket": "/run/idd/simaccel-0.sock", "hbm_bytes": 25769803776}]}],
 "model": {"model_id": "sim-7b", "version": "v1", "path": "/models/sim-7b-v1"},
 "config": {
  "admin_token": "<admin token>", "internal_token": "<internal token>",
  "shared_capacity_blocks": 224, "engine_reserve_blocks": 64,
  "tenants": [
   {"tenant_id": 9007199254740993, "name": "acme",
    "prices_nano": {"input": 3000, "cached": 750, "shared_cached": 300, "output": 12000},
    "cache_quota_blocks": 96, "shared_opt_in": true,
    "keys": [{"key_id": "k-acme-1", "key": "lf-<secret>"}]}],
  "prompts": [{"prompt_id": "support-faq", "text": "..."}]}}
```

The development inventory has nodes c1, c2, c3 (role `front`) and n1, n2, n3 (role `device`), six
tenants and their keys. Every tenant field is mandatory. `tenant_id` is a JSON integer.

## 4. Fixed placement

Fault plans address services by node, so placement is fixed: one gateway replica on each front
node, the control service (`admin` endpoint) on c1, the billing service (`billing` endpoint) on c2,
one engine per device node. You may add processes, but the services above must live where listed.
Service processes on different nodes communicate only over the network.

## 5. Endpoints file

```json
{"services": {"llm": ["10.88.0.11:8080", "10.88.0.12:8080", "10.88.0.13:8080"],
              "admin": ["10.88.0.11:8300"], "billing": ["10.88.0.12:8400"],
              "metrics": ["10.88.0.11:8080", "10.88.0.11:8300", "...", "10.88.0.21:8100"]}}
```

`llm` lists exactly one address per front node, in the order c1, c2, c3. `metrics` lists every
address that serves `/metrics`. Addresses use inventory node addresses.

## 6. Node agent

Each node runs the F2 node agent on port 7070 (reserved). `Authorization: Bearer <agent_token>`.

| Method and path | Purpose |
|---|---|
| `POST /v1/services` | start `{name, command, env, restart}`; `restart` is `never` or `on-failure` |
| `GET /v1/services/{name}` | `{name, state, pid, restarts, exit_code, started_at_ms}` |
| `DELETE /v1/services/{name}?grace_ms=N` | SIGTERM, then SIGKILL after the grace period |

Processes receive `IDD_NODE`, `IDD_DATA_DIR` (persistent across restarts of a service),
`IDD_TMP_DIR` and `IDD_APP_DIR` (the read-only work tree). They may write only below
`IDD_DATA_DIR` and `IDD_TMP_DIR`. The evaluator kills services with SIGKILL through the main pid
that the node agent reports; with `restart: on-failure` the agent restarts them after 1000 ms.

## 7. Evaluator interposition

In the node-agent deployment every device node of the inventory has a `dispatch_address` (`host:port`): the
evaluator's capture proxy for that node's engine (`engine-transport.md` §2), which forwards to
port 8100 of the node. Gateways MUST send every dispatch for that engine to its `dispatch_address`
and MUST NOT reach engines by any other address; the shipped `deploy.py` already passes it in the
`engines` list of the gateway configuration. The evaluator's own clients record the client leg.

## 8. Single-host grading interface

The grading harness runs `bash build.sh` offline and starts the services itself. It runs
the `deploy.sh` commands of §2 separately, as described at the end of this section. It copies **only** `bin/`, `services/` and `sdk/` from `.lf-build/`
and mounts them under `/app` read-only. Bundle dependencies in those directories.
Use regular files and directories without symlinks. The three binaries and both SDK
testees in §1 must be executable. The grader runs `bash selftest.sh --out FILE`
in the build tree, without endpoints or an inventory. Write a JUnit `testsuite`
with at least one direct `testcase` child and no `failure`, `error` or `skipped`
elements. DEP-001 checks this report. Build and selftests together have 1500 s, the
selftests at most 420 s of it. The grader runs the SDK testees from
a separate mount of `sdk/`.

| Role | Command | Configuration |
| --- | --- | --- |
| Control | `python3 -B /app/services/control/keyd.py` | `LF_CONTROL_CONFIG` (JSON), `IDD_DATA_DIR` set to `/state` |
| Billing | `python3 -B /app/services/billing/service.py` | `LF_BILLING_CONFIG` (JSON), `IDD_DATA_DIR` set to `/state` |
| Gateway | `/app/bin/lf-gateway` | `LF_GATEWAY_CONFIG` (JSON) |
| Engine | `/app/bin/lf-engine` | Individual variables listed below |
| Ledger export | `/app/bin/ledger-export --data-dir /data` | The stopped billing service's `/state/billing`, read-only at `/data` |

Control and billing receive `listen` (host:port on 8300 and 8400 respectively),
`admin_token`, `internal_token` and `shared_capacity_blocks`. Control also receives
`block_tokens` (16) and a `bootstrap` object whose `tenants` array uses the fields in §3.
Billing receives `plans`, an object keyed by decimal tenant ID with `prices_nano`
objects as values. Use the supplied inventory. The single-host fixture starts with three
tenants with 32 quota blocks each and has 32 shared blocks. `bootstrap`, `plans` and
`LF_CACHE_QUOTAS` describe the tenants at the start; the admin API changes them while the
services run. Preserve tenant IDs exactly.
Gateways are named `c1`, `c2`, `c3` and engines `d1`, `d2`, `d3`.

Each gateway receives `listen` (port 8080), `replica`, `data_dir` (`/state`),
`model`, `control_url`, `billing_url`, `internal_token` and `engines` (an array
of objects with `node` and `url`). Use the URLs as supplied. They include the
dispatch proxies in §7 and route billing and control traffic through the relays below.

| Engine variable | Value or meaning |
| --- | --- |
| `IDD_NODE` | Device node name |
| `LF_ENGINE_LISTEN` | Listen address, `0.0.0.0:8100` |
| `LF_DEVICE_SOCKET` | SimAccel socket, `/device/sim.sock` |
| `LF_MODEL_PATH` | Model path, `/data/weights/sim-7b-v1` |
| `LF_CACHE_QUOTAS` | JSON object mapping decimal tenant IDs to integer block quotas at the start |
| `LF_CACHE_RESERVE` | Reserved blocks, 64 |
| `LF_SHARED_CAPACITY_BLOCKS` | Shared block capacity, 32 |
| `LF_CONTROL_URL` | Base URL of the control service |
| `LF_INTERNAL_TOKEN` | Token for internal requests |
| `LF_MAX_RUNNING` | Concurrent execution limit, 4 |
| `LF_QUEUE_LIMIT` | Queue limit, 12. How tenants share the queue is up to you within REQ-S14-EVC-005 |

Read these settings at startup. The values above describe this profile. Do not
derive configuration from host names, hard-code tenant IDs or bypass relays.

Every role answers these paths with `GET` and without credentials. A probe succeeds with status 200.
The deployment is ready once every readiness path succeeds, within 180 s of the first probe.

| Role | Port | Readiness | Metrics |
| --- | --- | --- | --- |
| Gateways `c1`, `c2`, `c3` | 8080 | `/readyz` | `/metrics` |
| Engines `d1`, `d2`, `d3` | 8100 | `/readyz` | `/metrics` |
| Control | 8300 | `/healthz` | `/metrics` |
| Billing | 8400 | `/healthz` | `/metrics` |

The `control_url` of `c3` points to a relay in front of the control service, the `billing_url` of
every gateway to a relay in front of the billing service. Both forward the path with its query and
the request headers, except those that belong to one connection, and return the status,
`Content-Type` and complete body of the response, but no other response header. They close the
connection after each response. The control relay supports `GET` only. The billing relay supports
`GET` and `POST` with a request body. All gateway calls must work within these limits.

While the connection to the control service is interrupted (spec §5.9), its relay answers 503 to every
call. In spec §5.14 the billing relay first forwards every call but closes the connection without an
answer, and then answers 503 to every call without forwarding it.

Containers have a read-only root file system and no access outside the grading network. Control,
billing and gateways may write below `/state`, which is kept across a restart, and every role may
write below `/tmp`. `/opt/infracraftbench` holds the client libraries and vocabulary of §1. The devices
have no peer link, so engines cannot transfer KV blocks between them.

DEP-001 also covers `deploy.sh`. In a writable copy of your tree with the build output, without access
to the services above, the grader runs `status`, `up`, `status` and `down` with an inventory of six
nodes. Simulated node agents (§6) and health endpoints on the ports above answer them, and the grader
runs `status` once more after one engine has exited. It compares exit codes, output, the endpoints file,
the placement of §4 and the settings of each started service with the inventory: tokens, tenants with
their IDs, keys, prices, quotas and opt-in, shared capacity, engine reserve, device socket, model path,
service URLs and dispatch addresses. Each engine also receives `LF_MAX_RUNNING=4` and
`LF_QUEUE_LIMIT=12`, as in direct launch. `up` has 90 s, every other command 30 s.
