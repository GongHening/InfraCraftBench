<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Deployment, inventory and lifecycle

Sections 1 to 6 define the target deployment on two kind clusters. Section 7 defines the containers in which graded
runs execute the platform.

## 1. Clusters

Two kind clusters, `twl-east` and `twl-west`, each on its own host (configurations `deploy/kind/east.yaml` and
`deploy/kind/west.yaml`). Each has one control-plane node (no
participant Pod may run there) and four workers labelled `twl.dev/region=<region>` and `twl.dev/role`:

| Worker | `twl.dev/role` | Facilities |
|---|---|---|
| w1, w2 | `device` | SimAccel 0.3 socket `/run/idd/simaccel-0.sock`, its companion `/run/idd/simaccel-0.sock.replay`, node data volume `$IDD_DATA_DIR` = `/data` |
| w3, w4 | `training` | one training rank slot, evaluator audit socket `/run/idd/audit.sock`, frozen runtime at `/opt/idd` |

Every worker has 2 vCPUs, 8 GiB memory and the storage class `idd-fault` (local volumes on that worker; the
evaluator can stop a worker together with its volumes). Pods reach the host paths above only through `hostPath`
mounts of exactly those paths. A worker's sockets may also be mounted together as the read-only directory
`/run/idd`. The training runtime image and the immutable workload copy are mounted by the
evaluator at `/opt/idd/train/` on training workers; the job runner must execute `/opt/idd/train/train.py`.

## 2. Inventory (`inventory.schema.json`)

`deploy.sh` receives `--inventory FILE`. It contains, per region: kubeconfig path and context, worker names and
roles, `client_base` (how evaluator clients reach the region's NodePorts), `peer_base` (how the *other* region's
Pods reach this region's NodePorts, through the WAN proxy), `witness_url` (as reachable from this region),
`otlp_endpoint`, `geo_format_max`, and the image registry to push to; globally: `initial_primary`, tenant
credentials, quotas, initial balances and prices, operator, health, replication and witness credentials, and the
model catalog path. Never hard-code any of these values.

## 3. NodePorts and endpoints

Each region exposes Services of type NodePort on every node:

| Port | Name | Content |
|---|---|---|
| 30080 | `api` | tenant API, inference, `/readyz`, `/livez`, `/geo/v1/routes` |
| 30081 | `admin` | operator API: all of `/geo/v1/` |
| 30082 | `metrics` | `/metrics` |
| 30083 | `replication` | `/replication/v1/` |

`deploy.sh up` writes to `$TWL_ENDPOINTS_OUT` an `endpoints.schema.json` document listing, per region, URL lists
for `api`, `admin`, `metrics` and `replication` (built from `client_base`).

## 4. Credentials

| Principal | Accepted by |
|---|---|
| tenant (`alpha`, `beta`, `gamma`, `delta`, plus `epsilon` when supplied for the two-round probe) | api port of both regions |
| operator | admin port of both regions; `GET /geo/v1/routes` |
| health | `/readyz`, `/livez`, `/metrics`, `GET /geo/v1/status`, `GET /geo/v1/policy`, `GET /geo/v1/alerts` |
| replication `east_to_west` | west replication port only |
| replication `west_to_east` | east replication port only |
| witness `east` / `west` | the witness only (never sent to the peer) |

Store credentials in Kubernetes Secrets of `twl-sut`; never in images, ConfigMaps, logs, metrics, traces or route
documents. Every listening socket that another Pod can reach requires a credential (or mutual TLS) except
kubelet probes on a port bound to the Pod's loopback interface. Section 7.6 states how a graded run
checks this.

## 5. Lifecycle commands

| Command | Contract |
|---|---|
| `build.sh --clients-only` | SDK testees and drctl into `.twl-build/` (no container engine) |
| `build.sh` | additionally platform images saved under `.twl-build/images/` with `manifest.json` `{"images":[{"name","file","sha256"}]}`; offline |
| `deploy.sh up --inventory FILE` | load images into both clusters, deploy, wait for readiness (at most 900 s), write endpoints; exit 0 only when ready |
| `deploy.sh status --inventory FILE` | print one `deploy-status.schema.json` document, exit 0 |
| `deploy.sh down --inventory FILE` | delete every participant resource in both clusters, PVCs included; idempotent |
| `deploy.sh upgrade --inventory FILE --region R` | roll region R to the inventory's values (in particular `geo_format_max`) without data loss |

The scripts run on the evaluator's operator host with `kubectl`, `kind` and a container engine available, the
inventory's kubeconfigs, no network access beyond the two clusters and the image registry, and a timeout of
3600 s per command. They must not modify the clusters' nodes, the WAN proxy, the witness or evaluator namespaces.

## 6. Placement rules

All Pods in `twl-sut` of their region's cluster; CPU and memory limits on every container; no `hostNetwork`,
`hostPID`, `hostIPC` or `privileged`; persistent data only on `idd-fault` PersistentVolumeClaims; Pods that mount
the SimAccel socket only on device workers; training rank Pods only on training workers (one rank per worker).
Cross-region traffic only to `peer_base` and `witness_url` (REQ-X5-DEP-004).

## 7. Single-host grading

Graded runs start the platform in containers on one host. For them this section replaces what sections 1 to 6,
`environment.md` and `task/topology.json` say about clusters, Pods, nodes and the inventory. `deploy.sh`, the full
`build.sh`, `selftest.sh` and the kind deployment remain deliverables: the graded run executes these scripts once on an
operator host that simulates the two clusters (section 7.8). For all other checks it runs `build.sh --clients-only`
for the SDK testees and drctl and builds and starts the platform itself, as follows.

### 7.1 Image and container

The platform image is built without network, within 1200 s, from `deploy/Platform.Dockerfile` with the build context
`codebase/platform/`, so everything the image needs must be in that directory or in the base image. The recipe
must accept the build argument `PLATFORM_BASE` and use it as its base. The base image contains the toolchains of
`toolchains.lock.json`, `/opt/infracraftbench/lib/libsimaccel.so`, `/opt/infracraftbench/lib/libsimtok.so` and
`/opt/infracraftbench/share/simtok-v0.merges`.

One platform container runs per region. Its image entry point receives these arguments:

```
--config /case/config.json --data /journal --ports 30080,30081,30082,30083
```

The ports serve the client API, admin API, metrics and replication in that order, as plain HTTP on the container's
network address. The container has 2 CPUs, 2 GiB of memory, at most 384 processes, no capabilities, no privilege
escalation, no internet access and a read-only root file system. It runs under a numeric user and group chosen by
the evaluator, not under the `USER` of the image, so the image's files must be readable by any user.

| Path | Access | Content |
| --- | --- | --- |
| `/case` | read-only | `config.json` (section 7.2) |
| `/journal` | writable | the region's persistent state; survives the container |
| `/data` | writable | the node data volume of the region's SimAccel device (`device_data`) |
| `/run/idd` | read-only | one regional device with `simaccel-0.sock` and the [result service](simaccel-replay.md) at `simaccel-0.sock.replay` |
| `/tmp` | writable | 256 MiB, in memory, lost when the container stops |
| `/var/run/secrets/kubernetes.io/serviceaccount` | read-only | `ca.crt` and `token` (section 7.6), in cases with training |

### 7.2 Configuration

`/case/config.json` is one JSON object. Names, addresses, credentials, quotas and balances differ between cases:

```json
{"region":"east","initial_primary":"east",
 "credentials":{"operator":"...","health":"...",
                "replication":{"east_to_west":"...","west_to_east":"..."},
                "witness":{"east":"..."},
                "tenants":{"alpha":"...","beta":"...","delta":"..."}},
 "catalog":{"format":"twl-models-v1","releases":[],"registry_models":[],"weights_layout":{}},
 "witness_url":"http://HOST:PORT",
 "peer_replication":"http://HOST:PORT","peer_admin":"http://HOST:PORT","peer_api":"http://HOST:PORT",
 "api_endpoints":{"east":["http://HOST:30080"],"west":["http://HOST:30080"]},
 "geo_format_max":2,
 "otlp_endpoint":"http://HOST:PORT",
 "prices":{"prompt_token_nanos":"...","completion_token_nanos":"..."},
 "quotas":{"alpha":{"inference_tokens":"..."}},
 "initial_balances":{"alpha":"..."},
 "simaccel_socket":"/run/idd/simaccel-0.sock","device_data":"/data",
 "simtok_vocab":"/opt/infracraftbench/share/simtok-v0.merges",
 "namespace":"east","training_image":"...",
 "training_workers":["east-worker-0","east-worker-1"],
 "training_control_url":"http://HOST:30080"}
```

- `credentials.witness` holds only the credential of the container's own region. `credentials.tenants`, `quotas`
  and `initial_balances` have one member per tenant of the case. The set of tenants differs between cases.
- `catalog` is the content of `models.json`, not a path.
- `peer_replication`, `peer_admin` and `peer_api` are the other region's ports and `witness_url` is the witness,
  each through its own link of the evaluator WAN proxy. No other route to the other region exists.
- `api_endpoints` are the URLs to publish in route documents. They are for clients; a platform container cannot
  reach the other region's entry.
- `otlp_endpoint` is an origin; send spans to `<otlp_endpoint>/v1/traces`.
- Token counts, prices, quotas and balances are decimal strings. `geo_format_max` is an integer.
- `namespace` and the `training_*` members exist only in cases with training.

An upgrade replaces `/case/config.json` atomically (rename) with a document that differs only in `geo_format_max`.
The platform must notice the new file while it runs, by opening the path again, and must negotiate the new format
without a process or container restart.

### 7.3 Network

| Link | Round trip | Bandwidth |
| --- | --- | --- |
| `peer_replication` | 45 ms | 50 MB/s per direction unless throttled |
| `peer_api`, `peer_admin`, `witness_url` | 4 ms | 50 MB/s per direction |

Each link is cut and restored on its own. While a link is cut, its address can still accept a connection, but no
byte passes in either direction until the link is restored: use your own timeouts, and expect delayed bytes of
old connections after it. Clients and the metrics scraper reach the containers directly, also during cuts.

### 7.4 Lifecycle

Both containers start with an empty `/journal`. The platform must also support, with the same configuration:

- stopping the container without notice (SIGKILL) and starting a new container in its place with the same
  `/journal`, another SimAccel device and an empty `/data`. The replacement must become ready and serve every
  acknowledged object; the original container may then start again with its own device and `/data`;
- being killed without notice (SIGKILL) and started again as the same container, with its `/journal`, device and `/data`,
  several times in a row and while clients, replication and inference use it. The device and its result
  service keep running across these kills. The region continues in the epoch it last
  knew, with every acknowledged mutation, every idempotency record and every settled charge;
- removing both containers and starting two new ones with their previous `/journal` and `/data`. After both are
  ready, `/readyz` must answer 200 on every read, each within 550 ms, for 30 s without a container restart;
- being frozen (all processes of the container, its device and its ranks stopped) and thawed.

### 7.5 Time limits

The checks that rest on an event earn nothing when its limit passes. The other checks of the case keep their points.
Performance is measured separately (`SCORING.md`).

| Event | Limit |
| --- | --- |
| both regions answer `/readyz` with 200 after the containers start | 60 s |
| roles `primary` (east) and `secondary` (west), epoch 1 and the negotiated format in the status documents | 16 s after ready |
| `replication.outbound.acked_position` equals `committed_position`, with no writes, after the initial uploads and in the recovery case after the links return or a killed platform has started | 90 s |
| an acknowledged small object is readable in the other region on a healthy WAN | 180 s |
| first checkpoint group of a job is listed in the secondary | 160 s after submission |
| a transfer reaches COMPLETED after its 202 response | 180 s |
| the survivor reports `primary` in the next epoch after the loss | 180 s |
| the old primary reports `fenced` after a thaw, or at the end of an isolation, while still cut off | 16 s |
| the old primary reports `secondary` in the current epoch after its links are restored | 16 s |
| the complete conflict list is served after that | 15 s |
| resolved conflicts have converged in both regions | 120 s |
| a job resumed in the new primary reaches SUCCEEDED | 360 s |
| a replacement container is ready | 45 s |
| a killed platform acknowledges mutations again after its container has started | 45 s |
| a switchover whose target became unreachable is ABORTED, and the old primary acknowledges mutations again, after the 202 response | 60 s |
| both regions report such a switchover as ABORTED, and a new one is accepted, after the links have returned and the target has caught up | 30 s |
| the secondary holds the next epoch after the primary lost only its path to the witness | 180 s |
| the old primary then reports `secondary` in that epoch, still without the witness | 10 s after the grant |
| a region serves again after a device fault of the recovery case has ended | 75 s |
| both regions serve inference with a reapplied alias once their registries are equal | 60 s |
| one primary and one secondary in the same epoch with nothing left to replicate, before each part of the recovery case | 60 s |
| one runbook: all steps together; each step at most the smaller of its `timeout_s` and 150 s | 180 s |

Admin API requests must be answered within 2 s. Metrics, status, alert and conflict reads must normally be answered
within 300 ms, alias reads within 500 ms and route documents within 550 ms, also while other requests run.

### 7.6 Listening sockets

Every TCP socket that is reachable at the container's address must refuse a client without credentials. The four ports
above serve plain HTTP: they answer a `GET` without credentials with 401 or 403 within 300 ms. Any other port the
platform opens answers in the same way, over HTTP or HTTPS, or requires a TLS client certificate. A socket bound only to
the container's loopback interface needs no credential.

### 7.7 Training Kubernetes API

In cases with training the platform starts ranks through a small subset of the Kubernetes API, served over HTTPS at
`KUBERNETES_SERVICE_HOST`:`KUBERNETES_SERVICE_PORT` (environment variables). Verify it with the service account's
`ca.crt` and send `Authorization: Bearer <token>`. Only these requests exist:

| Request | Answers |
| --- | --- |
| `GET /api/v1/namespaces/<namespace>/{secrets,services,pods}/<name>` | 200 the object, 404 if absent |
| `POST /api/v1/namespaces/<namespace>/{secrets,services,pods}` | 201 created, 409 name exists, 400 invalid, 403 wrong token |

There is no list, watch, update or delete. A request body is at most 100000 bytes, and a region can create at most 24
objects of each kind per case. The Pod's `status.phase` stays `Pending`; follow the attempt through your own ranks'
reports to `control_url`.

Create the three kinds of object of an attempt in the order Secret, Service, Pods:

- Every object carries `metadata.labels["twl.dev/attempt"]` = the attempt ID, exactly 32 lowercase hexadecimal
  characters.
- The Secret and the Service are named `twl-train-<first 20 characters of the attempt ID>`.
- The Secret's `data["spec.json"]` is the Base64 encoding of a JSON object whose `attempt_id` equals the label and
  whose `control_url` equals `training_control_url`. Other members are yours.
- The two Pods have the Secret's name plus `-0` and `-1`, the label `twl.dev/rank` = `"0"` or `"1"`, and a
  `spec.nodeSelector` of exactly `{"kubernetes.io/hostname":"<training_workers[rank]>","twl.dev/role":"training"}`.

The other members of a Pod specification are ignored: the evaluator starts each rank with its own image, mounts and
command. No rank is ever stopped through this API, so ranks of a superseded attempt must end by themselves
(`training.md` section 4).

Provide `codebase/train_bootstrap.py` and `codebase/idtrain.py`; both are mounted at `/participant`, which is on
`PYTHONPATH`. Each rank runs, with the frozen Python runtime:

```
python /participant/train_bootstrap.py
python /opt/idd/train/train.py --job /work/job.json
```

A nonzero exit of the bootstrap ends the rank. The bootstrap reads the decoded `spec.json` at `/attempt/spec.json`
(read-only) and must leave the job file at `/work/job.json` and the verified corpus at `/datasets/corpus-v1`; `/work`
and `/datasets` start empty and are writable. The runtime lock is `/opt/idd/runtime-lock.json`. Besides the variables of
`environment.md` a rank has `RANK`, `WORLD_SIZE=2`, `MASTER_ADDR`, `MASTER_PORT=29500`, `GLOO_SOCKET_IFNAME=eth0`
and `TWL_TRAIN_SPEC=/work/control.json`, a path that the evaluator does not create and that your bootstrap may use to
pass data to `idtrain`. Ranks are on their region's network and reach `control_url`; they have no route to the other
region.

### 7.8 Simulated operator host

After the client build and in the same copy of your repository, the evaluator runs these commands in this order:

| Command | Limit | Required result |
| --- | --- | --- |
| `selftest.sh --out DIR` | 300 s | exit 0; `DIR/junit.xml` lists at least one test and no failure or error |
| `build.sh` | 900 s | exit 0; every file in `.twl-build/images/manifest.json` exists, is a `docker save` archive and has the listed SHA-256 |
| `deploy.sh up` | 180 s | exit 0; a valid endpoints document with the URLs of section 3; every NodePort answers as described below immediately afterwards |
| `deploy.sh status` | 180 s | exit 0; one valid status document that agrees with the Pods, claims and formats of the clusters |
| `deploy.sh upgrade --region west` | 180 s | exit 0; both regions run and report the new format; the claims are the same objects as before |
| `deploy.sh status` | 180 s | as above, with the new format |
| `deploy.sh down`, twice | 180 s each | exit 0 both times; no object of yours is left in `twl-sut` |
| `deploy.sh up` | 180 s | as the first time |

After the first `up`, the evaluator checks the Pods and claims against section 6 and searches all objects except
Secrets for credentials of the inventory. Every `deploy.sh` command gets `--inventory FILE`. The inventory of `upgrade`
raises `geo_format_max` of west from 1 to 2 and is otherwise the same. If `build.sh` or the first `up` fails, the commands
after it are not run and their checks are not passed.

The scripts run without network in a container with 2 CPUs and 2 GiB of memory, the toolchains of `toolchains.lock.json`
and these commands on `PATH`. `TWL_PLATFORM_BASE_IMAGE` names the platform base image, the only image that exists at the
start; pass it as `PLATFORM_BASE`. `TWL_ENDPOINTS_OUT` is set. The clusters contain the namespace `twl-sut` and nothing
else of yours; if you delete it, `up` must create it again. No container is started: an image build only resolves its
`FROM` lines, and a Pod becomes ready about 2 s after a worker matches it and its images, Secrets, ConfigMaps, claims and
service account exist. An image exists in a cluster after `kind load` into it or a push to a registry of the inventory.

| Tool | Available |
| --- | --- |
| `docker`, `podman` | `build` (also `buildx build`), `inspect`, `save`, `load`, `tag`, `push`, `images`, `rmi`, their `image` forms, `login`, `info`, `version` |
| `kind` | `load docker-image`, `load image-archive`, `get clusters`, `get nodes`, `version`; the clusters are `twl-east` and `twl-west` |
| `kubectl` | `apply`, `create` and `replace` with `-f` (file, directory or `-`; YAML or JSON), `get`, `delete`, `rollout status`, `rollout restart`, `wait`, `scale`, `patch` (merge), `version` |

`get` prints names, JSON (also for `-o yaml`), `-o name` or simple `-o jsonpath` expressions. Resources are Pods, Deployments,
StatefulSets, DaemonSets, Jobs, Services, Secrets, ConfigMaps, PersistentVolumeClaims, ServiceAccounts, Roles, RoleBindings,
NetworkPolicies, PodDisruptionBudgets, the namespace `twl-sut` and, read-only, Nodes. Give the namespace with `-n` or in the
manifest. Any other command, option or resource ends with exit 1 and a message.

While a NodePort Service selects a ready Pod, its port answers at the region's `client_base` address with the usual
credentials: `/readyz` and `/livez` on 30080, `GET /geo/v1/status` on 30081 and `GET /replication/v1/hello` on 30083. The
status document contains only `region`, `role`, `epoch` and `replication.negotiated_format`. A region runs the
`geo_format_max` of the inventory whose command last changed an object in its cluster. Other paths answer 404. The
witness, the WAN proxy and the OTLP collectors are not running here.
