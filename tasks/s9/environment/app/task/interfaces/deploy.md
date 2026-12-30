<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Build, inventory and launch

## Build

`./build.sh` builds offline from a clean checkout, with no network, using the
toolchains of `toolchains.lock.json`. It produces:

* `bin/bramble-origin`, `bin/bramble-controller`, `bin/brambled`
* `lib/libbramble_native.so`
* the importable package `loader/bramble_loader/`

## Inventory

The evaluator writes the inventory (JSON). Every listed path exists and is owned
by the component that uses it. Unknown keys must be ignored.

```
{"schema":"bramble-inventory-v1","cluster_id":"s9-local-1","admin_token_file":"/run/bramble/admin.token",
 "origin":{"id":"origin","listen":"127.0.0.1:7000","data_dir":"/var/lib/bramble/origin","egress_bytes_per_second":8000000},
 "controller":{"id":"controller","listen":"127.0.0.1:7100","state_dir":"/var/lib/bramble/controller",
               "origin_url":"http://127.0.0.1:7000","event_webhook":"http://127.0.0.1:7900/events"},
 "nodes":[{"id":"n01","listen":"127.0.0.1:7201","peer_listen":"127.0.0.1:7301",
           "cache_dir":"/var/lib/bramble/n01","capacity_bytes":2147483648,
           "origin_url":"http://127.0.0.1:7401","controller_url":"http://127.0.0.1:7100",
           "peers":{"n02":"http://127.0.0.1:7501/n02","n03":"http://127.0.0.1:7501/n03"}}]}
```

* `egress_bytes_per_second` and `capacity_bytes` are bytes (not MB, not MiB).
* Every `origin_url`, `controller_url` and `peers` value is an opaque base URL,
  possibly through an evaluator proxy and possibly with a path prefix. `peers`
  lists every other node.
* `listen` and `peer_listen` are the addresses a component binds. They may be
  wildcard addresses such as `0.0.0.0:7000`, may repeat across components, and
  are not addresses at which other components can reach it. In particular the
  controller may be unable to connect to a node: daemons must initiate all contact
  with the controller through `controller_url`.
* Evaluator proxies relay HTTP/1.1 GET, HEAD, POST, PUT and DELETE requests whose
  bodies have a `Content-Length`. A response without `Content-Length` is
  delivered only when it is complete, and a request whose upstream sends nothing
  for 60 s fails.
* `admin_token_file` holds the origin admin token. Only the origin needs it; for
  other roles the file may be empty.

## Launch modes

`./deploy.sh --inventory FILE --role origin|controller|node [--node ID]`
runs one component in the foreground until it receives SIGTERM, and exits nonzero
on startup failure (before its listeners accept requests). The evaluator
supervises it. On SIGTERM it exits within 3 s with status 0 or 143. SIGKILL of the
launched process must also close the component's listeners, so `deploy.sh` replaces
itself with the component (`exec`). A node or a controller restarted after SIGKILL or
power loss is launched the same way with the same inventory, on the same `cache_dir`
or `state_dir`.

In the 24-node topology every role runs this mode in its own container as an
unprivileged user:

* The repository and the root file system are read-only. Only the directories
  named in the inventory and a 32 MiB `/tmp` without execute permission are
  writable.
* A role uses at most 128 processes and threads and stays within the CPU and memory
  limits of `topology.json`. There is no swap.
* `/healthz` must report ready within 18 s of every launch, including a restart on
  a populated cache.
* The cache volume of the node that loses power is a FUSE file system. File data is
  volatile there until `fsync` or `fdatasync` of that file returns. Call them on a
  descriptor that is open for writing: with unsynced data a read-only descriptor
  gets `EBADF`. `fsync` of a directory works as on any other file system.
* The engine process that uses the loader runs in a separate container with 512 MiB
  of memory, at most 64 processes and threads, and a read-only view of the node's
  `cache_dir`.

`./deploy.sh --local --inventory FILE --state-dir DIR` starts every component of
the inventory in the background on this host, writes `DIR/pids/<id>.pid` (one
decimal PID per component, `<id>` being `origin`, `controller` or a node id, the
PID of the process that owns that component's listeners) and
`DIR/endpoints.json`, and exits 0 once every `/healthz` reports ready, or nonzero
on startup failure. Local deployment time is measured. `endpoints.json` is
`{"controller":"http://...","origin":"http://...","nodes":{"n01":"http://<listen>"}}`.

`./stop.sh --state-dir DIR` stops that local deployment (SIGTERM, then SIGKILL
after 10 s) and exits 0 when no component remains.

`./selftest.sh --out FILE.xml [--endpoints DIR/endpoints.json --inventory FILE]`
runs the public tests and writes JUnit XML; without `--endpoints` it creates and
removes its own local deployment.

The repository is read-only at run time in local mode as well. The evaluator
never relies on files written outside `DIR`, the inventory paths and the build
outputs. Leftover processes after `stop.sh` are a failure.
