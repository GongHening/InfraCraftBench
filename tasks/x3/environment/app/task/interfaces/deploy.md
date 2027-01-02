<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# kind deployment contract

## Cluster

The evaluator creates a fresh kind cluster per case (topology.json): one control-plane
node that runs no participant Pod, and six workers labeled
`rlpost.infracraftbench.dev/role`:

| Node | Role | vCPU | Memory | Allocatable to participant Pods |
|---|---|---|---|---|
| x3-control | control | 4 | 8 GiB | 3750m CPU, 7.5 GiB |
| x3-trainer | trainer | 2 | 8 GiB | 1750m CPU, 7.5 GiB; at most 2 trainer processes |
| x3-rollout-0..3 | rollout | 2 | 4 GiB | 1750m CPU, 3.5 GiB; exactly 1 rollout slot each |

Every participant Pod selects its node by this label in `spec.nodeSelector`, including
short-lived helper Pods. Node affinity is not a substitute.

The remaining capacity hosts evaluator agents. Evaluator services (object store, reward
service, OTLP collector) run in namespace `rlpost-eval` outside participant allocations
and are reached only at the inventory URLs. There is no Internet egress.

## Inventory

`deploy.sh up` receives an `x3-inventory-v1` file (inventory.schema.json,
inventory.example.json): nodes and allocatable budgets, storage class, the two NodePorts,
service URLs, mount paths, runtime image, tenants with API tokens, bucket, object-store
credential, reward credential and initial quota, plus admin and metrics tokens. Names,
ports, buckets and credentials come only from the inventory; nothing is hard-coded.
Credentials must reach Pods without appearing in logs or outputs (observability.md).

## Images, code and mounts

All participant containers use the preloaded `runtime_image` (`imagePullPolicy: Never`):
the frozen Python with torch, numpy and safetensors of the runtime lock, a Node.js 20
runtime and coreutils. The driver runs `build.sh all --out DIR` offline in the builder
image and copies DIR to every worker; with the inventory mount paths, every worker
provides hostPath mounts:

| Path | Content | Mode |
|---|---|---|
| /opt/rlpost/app | the `build.sh all` output | read-only |
| /opt/rlpost/workload | evaluator copy of `codebase/workload/` | read-only |
| /datasets/rlprompts-v1 | evaluator prompt set | read-only |
| /opt/rlpost/runtime-lock.json | evaluator runtime lock | read-only |
| /run/rlpost | directory of the evaluator audit socket `audit.sock` | socket only |

Rollout processes run `python3 /opt/rlpost/workload/rollout_worker.py` (one per rollout
node) and trainer processes `python3 /opt/rlpost/workload/trainer.py` (one per job attempt,
at most two concurrently on the trainer node), each with the determinism environment of
environment.md and `PYTHONPATH` reaching the participant's `rlrt` package under
`/opt/rlpost/app`. All other participant code also runs from `/opt/rlpost/app`.

An admission policy rejects Pods that use a host PID, IPC or network namespace, a
privileged container, added capabilities, a hostPath outside the table above, or a
writable or propagated mount of one of these paths.

## Resources and state

Every participant container sets CPU and memory requests equal to its limits; per node
the sums stay within the allocatable budget. Durable state lives only in the object
store or in PersistentVolumeClaims of the inventory storage class (`rlpost-local`,
node-local, at most 10 GiB per claim). The API Service is NodePort 30080 and the metrics
Service NodePort 30090, both served from the control node. Every other listener
authenticates its callers (platform-api.md).

## Lifecycle commands

`deploy.sh` runs in a container of the builder image with 1 CPU, 1 GiB of memory and at
most 128 processes. Its only connection is the Kubernetes API server named by the
kubeconfig. The root filesystem, the submission (the working directory), the
`--app-dir` directory, the inventory and the kubeconfig are read-only. `/tmp` is
writable and `HOME=/tmp`; put every temporary file there. The kubeconfig grants get,
list, watch, create, update, patch, delete and deletecollection on Deployments,
DaemonSets, StatefulSets, Services, Secrets, PersistentVolumeClaims and Pods in
`rlpost-sut`, and on no other resource kind.

* `deploy.sh up --inventory FILE --kubeconfig FILE --app-dir DIR` creates or updates all
  resources in namespace `rlpost-sut` (the kubeconfig is namespace-scoped), waits until
  the platform is ready, prints the status JSON and exits 0, or exits
  nonzero. After `up` returns, Pods must stay Ready without restarts.
* `deploy.sh status --kubeconfig FILE` prints one JSON object
  `{"ready":BOOL,"components":[{"name":STRING,"ready":BOOL}]}` and exits 0 iff ready, else 1.
* `deploy.sh down --kubeconfig FILE` deletes every participant resource except
  PersistentVolumeClaims. Repeating it exits 0.
  `deploy.sh down --kubeconfig FILE --purge` deletes every participant resource,
  including PersistentVolumeClaims.
  The evaluator measures the durations of `up` and `down`.
* The two `down` commands, `status` and the second `up` of the clean case have 900 s
  together, and `down --purge` has 300 s.
* `up` after `down` (same inventory, PVCs kept) restores all durable state: jobs,
  idempotency records, quotas, published versions, checkpoints and event sequences.
  Jobs that were RUNNING continue from their latest checkpoint without operator action.

## Self-tests

`selftest.sh --out DIR [--endpoints FILE]` runs your own meaningful tests and writes
JUnit XML to `DIR/junit.xml`. The evaluator runs it once without FILE, after
`build.sh sdk` in the same copy of the submission and under the same limits
(environment.md). The optional FILE describes a running deployment to test;
its format is yours to define. Self-test results never count as evidence.

## Observation

The evaluator observes Pod specs, node bindings, readiness, restarts, cgroup memory and
OOM kills, listening sockets and process trees from outside the namespace.
