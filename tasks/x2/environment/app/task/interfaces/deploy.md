<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Build and deployment ABI

Sections 1–7 describe the kind deployment target. **For single-host grading also implement §8.**

All commands run from the submission root with an evaluator-owned working copy. Diagnostics go to
stderr. A failing command prints exactly one JSON object `{"error":{"code":"...","message":"..."}}`
on stdout. Exit status: 0 success, 1 failure, 2 not implemented, 3 `CONFIG_INVALID`.

## 1. Build

`build.sh [--target all|sdk|images|context]` (default `all`), offline. The build sandbox has no
network, the toolchains of `toolchains.lock.json`, a `docker` CLI connected to an offline
BuildKit, and the base images named in the runtime lock (`base_images` of the inventory).
Outputs under `.quarry-build/`:

| Path | Target | Content |
| --- | --- | --- |
| `sdk/python/sdk-testee`, `sdk/typescript/sdk-testee`, `sdk/go/sdk-testee` | sdk | executable SDK testees (`sdk.md`) |
| `lib/libhng.so` | sdk | the hng library built from `hng/c` |
| `images/quarry-v1.tar`, `images/quarry-v2.tar` | images | docker-archive files; every tag is `quarry/<component>:v1` or `:v2` |
| `image/`, empty `images/` | context | self-contained build context of `platform/Dockerfile`; needs no `docker` CLI (section 8) |
| `manifest.json` | every | `{"schema":"quarry-build-v1","artifacts":{"<path>":"<sha256>"}}` for every file above that has been built, paths relative to `.quarry-build/` |

The two image versions are built from the same source; version 2 reports `binary_version` 2 and
must differ in image digest. Nothing may be downloaded at build or run time; vendor what you
need inside the submission.

## 2. Lifecycle

The evaluator records elapsed times for the operations listed in spec.md section 10.

| Command | Semantics |
| --- | --- |
| `deploy.sh up --inventory FILE --out FILE` | validate `inventory.config`, create the run's objects in namespace `quarry-sut` with the v1 images, wait for authenticated readiness of every endpoint, then write the endpoints file atomically |
| `deploy.sh status --inventory FILE` | stdout `{"ready": bool, "binary_version": 1, 2 or "mixed", "pods": [{"name","worker","role","ready","binary_version"}]}`; exit 0 only if ready |
| `deploy.sh down --inventory FILE` | delete the run's workloads and services; keep PVCs and the bucket; idempotent |
| `deploy.sh upgrade --inventory FILE --to 2` | rolling replacement of every Pod by the v2 images while serving |
| `deploy.sh rollback --inventory FILE --to 1` | rolling replacement back to v1 while serving |
| `deploy.sh ledger-export --inventory FILE --out FILE` | `metering.md` section 2 |
| `selftest.sh --endpoints FILE --credentials FILE --out DIR` | your tests; `DIR/junit.xml` |

After `up`, `/readyz` of every endpoint must stay 200 for 30 s with no container restart. `up`
after `down` must serve all previously acknowledged data. The credentials file of `selftest.sh`
is `{"tenants": {"<id>": "<api key>"}, "operator": "...", "health": "..."}`.

## 3. Inventory (`inventory.schema.json`, example `deploy/inventory.example.json`)

Schema `quarry-inventory-v1`: `namespace` (`quarry-sut`), `run_id`, `kubeconfig`
(namespace-scoped), `workers` (`w1`..`w6`, 2 vCPU, 8 GiB, zone), `control_plane`,
`storage_class` (`quarry-fault`), `base_images`, `devices` (one per device worker: worker, socket
`/run/idd/simaccel-0.sock`, `weights_dir` `/var/lib/idd/weights`), `blobstore` (endpoint, bucket,
models bucket, secret), `otlp_endpoint`, `secrets` (names of Kubernetes Secrets in the namespace),
`tenants` and `config`. Secrets: `quarry-tenants` (one key per tenant ID, value = API key),
`quarry-operator` and `quarry-health` (key `token`), `quarry-internal` (key `secret`, 32 random
bytes for internal authentication and session-token integrity), `quarry-blobstore` (key `token`).

## 4. Kubernetes rules

- Every Pod: label `app.kubernetes.io/part-of=quarry` and exactly one `quarry.io/role` from
  `gateway`, `ingest`, `indexer`, `shard`, `generator`, `meter`, `coordinator`, `store`, `other`;
  shard Pods also `quarry.io/shard=<n>`. Pods run only on `w1`..`w6`, never on the control plane.
- Every container declares CPU and memory requests and limits. Per worker, the SUT limits sum to
  at most 1800 millicores and 7 GiB; the rest belongs to the node and evaluator agents.
- No privileged containers, no hostNetwork, hostPID or hostIPC, no added capabilities. hostPath is
  allowed only for `/run/idd` (read-only, device socket) and, for `generator` Pods,
  `/var/lib/idd/weights` (read-write; the device reads weights from there, `simaccel.md` 3.8).
- Persistent volumes: only PVCs of storage class `quarry-fault` (local to one worker). Durable
  state lives only there or in the run's BlobStore bucket. emptyDir is ephemeral scratch.
- Each shard's replicas run on distinct workers. Generators run on the device workers (`w5`, `w6`)
  and use the device socket of their own worker. Models are downloaded from the models bucket.
- Endpoints are `host:port` pairs reachable from the evaluator network (NodePort or host ports
  on worker addresses); ports 7070, 7071 and 9464 are reserved. Every other listener requires
  the internal credential (`quarry-internal`): it answers a request without it, on any path, with
  401, 403, 404 or 405, or closes the connection.

## 5. Endpoints file (`endpoints.schema.json`)

`{"schema":"quarry-endpoints-v1","binary_version":1,"gateway":["host:port", ...] (at least 2),
"admin":[...], "health":[...], "metrics":[...]}`. Every metrics endpoint of every process that
holds counters of `observability.md` must be listed.

## 6. Configuration

`inventory.config` is one `quarry-config-v1` document (`config.schema.json`, defaults in
`deploy/config/quarry-config.default.json`). `up` validates it before creating anything: an
unknown key at any level, a missing required key or a wrong type exits with status 3 and
`{"error":{"code":"CONFIG_INVALID","message":...}}` and creates no Pod. Every service
uses exactly this document; none may fall back to built-in defaults or read differently named
keys. `GET /admin/v1/config` returns `sha256`, the SHA-256 (lower-case hex) of the canonical
JSON of the effective document: keys sorted, no insignificant white space, UTF-8, non-ASCII not
escaped. The graded document differs from the defaults in the chunk sizes, the device model, the
prompt budget, both default k values, the default templates of `beta` and `scale`, and the `delta`
quota. Its shard count, replica count and initial embedding model equal the defaults.

## 7. Versions and upgrades

`GET /admin/v1/version` lists every Pod's binary version. `upgrade --to 2` and `rollback --to 1`
replace Pods one failure domain at a time while serving. Mixed versions must interoperate:
session tokens, idempotency records, ledger rows and index generations written by one version
are honored by the other. The evaluator records image digests independently.

## 8. Single-host grading

The harness runs `bash build.sh --target sdk` followed by `bash build.sh --target context`
offline, without a Docker socket. Preserve the SDK outputs in §1. Create the self-contained
`.quarry-build/image/` build context, the `.quarry-build/images/` output directory and
`.quarry-build/manifest.json`, which lists the SDK executables and the other files present after
the second command, not the image archives. Use no symlinks under `.quarry-build/`. The build
container has 4 CPUs and 2 GiB of memory. Leave the supplied `platform/Dockerfile`
byte-identical. The harness builds both versions from that file with `VERSION=1` or `2`, and
writes the two image archives itself.

The harness starts, stops and replaces containers directly. Implement the full lifecycle of
section 2 for the kind deployment. The harness runs two of your scripts, each as UID 1000 in the
toolchain image with the submission mounted read-only as the working directory:

- `deploy.sh up` with a misspelled configuration key, without network access or a cluster. It
  must exit with status 3 as section 6 specifies.
- Every `deploy.sh` command of section 2 with a valid inventory, also without network access or a
  cluster. None of them can succeed there: within 60 s each must fail as the start of this document
  specifies, with exit status 1 and one JSON error object on stdout, and leave no `--out` file.
  `status` may print its own object of section 2 with `"ready": false` instead.
- `selftest.sh` at the end of the run, on the service network, against the deployment that served
  all workloads. It has 100 s, and only `--out` and `/tmp` are writable.

The harness runs these containers. Each role has the stated CPU and memory limit.

| Instances | Role | Workers | CPUs | Memory |
| --- | --- | --- | --- | --- |
| `gateway-0`, `gateway-1` | gateway | w1, w2 | 0.45 | 384 MiB |
| `ingest` | ingest | w3 | 0.90 | 1400 MiB |
| `shard-<n>-<r>`, n = 0..3, r = 0..1 | shard | two per shard, on distinct workers | 0.37 | 1300 MiB |
| `generator-w5`, `generator-w6` | generator | w5, w6 | 0.70 | 900 MiB |

The single-host image runs `python3 /app/platform/service.py` as UID/GID 1000 with a read-only
root and a writable 32 MiB `/tmp` (tmpfs, `noexec`) that is lost on restart. There are no
persistent volumes: durable state lives only in the BlobStore bucket. The `ingest` instance itself
stores the ingests, overwrites and deletes there; the fault plans `commit-kill` and
`commit-reply-lost` disturb these writes. Generators also have `/run/idd` (read-only) and
`/var/lib/idd/weights` (read-write). Listen on port 7070. Every instance serves `GET /readyz` there
with the health token and must return 200 within 30 s of its start or restart. Read `QUARRY_ROLE`
(gateway, ingest, shard or generator), `QUARRY_POD` (instance name), `QUARRY_SHARD` (shards only)
and `QUARRY_VERSION`. The JSON file at `QUARRY_SETTINGS` (`/etc/quarry/settings.json`) contains the
following fields.

| Field | Contents |
| --- | --- |
| `config`, `credentials` | Effective configuration and credentials |
| `blobstore` | Object with `endpoint`, `bucket` and `models_bucket` |
| `otlp_endpoint` | Collector address |
| `placement`, `metrics_primary` | Pod-to-worker map and primary gateway name |
| `writer`, `services` | Ingest address and array of all service addresses |
| `shards`, `generators` | Four pairs of replica addresses and two generator addresses |

Service addresses use `host:port`. The gateway must serve an operator-authenticated
`GET /admin/v1/ledger` returning `{"rows":[...]}` with the row fields in `metering.md` §2.
The harness reads this endpoint for reconciliation.

Teardown stops and removes all containers; redeployment starts new ones against the same bucket,
and they must serve all acknowledged data. An upgrade or rollback replaces one instance at a time,
gateways first. The replacement starts beside the old instance with the same `QUARRY_POD`. Once its
`/readyz` returns 200, clients use the address of a replacement gateway, and any other replacement
is reconnected to the network under the service name, which resolves to both instances for a short
time. The old instance then gets SIGTERM, and SIGKILL after 3 s. A retrieve in a running session
follows every replacement and must succeed (at most 4 attempts within 5 s). Writes with keys
continue all the time, so both instances of `ingest` can receive one while they overlap. No write
may be lost, executed twice or charged twice, and every new shard replica must end up with all of
them (REQ-X2-UPG-003). The answers sent to each gateway at the end of the upgrade and of the
rollback must succeed at the first attempt.
