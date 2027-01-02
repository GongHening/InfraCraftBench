<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Offline build and launch

`build.sh` builds every required native binary and SDK using only preinstalled
toolchains and offline dependencies. `deploy.sh --config FILE --node ID` runs one
inventory node in the foreground until SIGTERM, exiting nonzero on startup failure.
After SIGTERM the node finishes the requests that it has accepted, closes its storage
and exits with status 0 within 30 s, also when its disk is slow. Started again on the
same data directory, it serves the same data and session receipts.
`deploy.sh --local --state-dir DIR` launches the development cluster and writes
`DIR/endpoints.json`; `stop.sh --state-dir DIR` stops only that deployment.
The local cluster must be ready within 60 s of writing that file and gone within 30 s
of `stop.sh`. The endpoints file is a JSON object with `gateway` (URL), `controls`
(array of three URLs) and `data` (object from node id to URL).

Inventory schema: `cluster_id`, `alert_url`, and `nodes` array. Each node has `id`,
`role` (`control|data|gateway`), `url`, `data_dir`, `device`. Three controllers
c1–c3 share 2 dedicated vCPUs. Five data nodes d1–d5 each have 2 dedicated vCPUs,
6 GiB RAM, and an independent evaluator-managed 160 GiB data volume. The gateway
runs with controllers and shares their allocation. Total SUT allocation is 12
vCPUs plus control/gateway memory, separate from load-generator resources. These
are the full-scale resources; the single-host profile below uses smaller limits.

Official nodes have separate network/mount/PID namespaces. Persistent data stays
under that node's `data_dir`; there is no shared filesystem for coordination.
All SUT communication crosses inventory network endpoints. Controller/gateway
persistent metadata, if needed, uses its own assigned `data_dir`. Every service
must answer `/healthz` with `ready:true` after launch. Once all services are ready,
the first request to the gateway must succeed for every shard. This holds after the
initial launch and after a restart of all nodes from their volumes. It also holds when
one data node is stopped, with an existing or an empty gateway volume: all other nodes
must become ready without it. Readiness is necessary but never counts as proof of the
scenario's functional behavior.

`selftest.sh --endpoints FILE --out JUNIT` runs public tests against an existing
deployment and returns nonzero for any failed test. `selftest.sh --out JUNIT`
may create a temporary local deployment itself and must clean it up. The report's
root is `testsuite`, or an element with `testsuite` children, whose `tests`,
`failures` and `errors` attributes count at least one test and no failure. In the
single-host profile the selftest gets 180 s, writes only below `/tmp`, and runs on
the network of the gateway and controllers. The data-node URLs are not reachable
from there.

The scoring harness rebuilds in a fresh directory. It never assumes workspace
binaries or daemons are trustworthy artifacts. The evaluator alone owns fault
injection, process kill, device tables, load timing, capture proxies, and evidence.

## Single-host source profile

Each node runs in its own container as an unprivileged user without capabilities.
The root filesystem is read-only and `/tmp` is a tmpfs. Each container is limited
to 2 CPUs, 1 GiB of memory and 384 processes and threads, and all nodes share one
CPU set.

Honor `S1_LISTEN_ADDR` as the bind address. Inventory URLs are the addresses
other services use and can point to an external witness. Only data nodes and
the gateway have writable data volumes in this profile. In the relay and interrupt
plans the gateway can start with a fresh empty directory while data nodes retain theirs.

With `S1_VIRTUAL_FILE_IO=1`, the data directory is on tmpfs. Use buffered
filesystem access through dynamically linked libc and the RocksDB C API
(`rocksdb_get`). The virtual device covers `read`, `pread`, `write`, `pwrite`,
`fsync` and `fdatasync` on files under the data directory. Memory-mapped files,
direct system calls and other I/O interfaces bypass it and do not count as device
I/O. A client GET must look up its record with `rocksdb_get`, which reads any table
files on the calling thread. Chain any preload instrumentation to the next
implementation. The main process launched by `exec` must issue storage calls for
the evaluator to attribute its delayed I/O. The virtual device adds 80/80/250 ms to
reads, writes and flushes. The evaluator projects a crash by dropping unsynced WAL
tails on stopped volumes. `http.md` gives the WAL location and file names.

The load plans use 4,096 preloaded KV records of 16 KiB and send 200 operations/s.
They start with a 12 s read sweep and 6 s of mixed load, followed by the 55 s
baseline. The sustained and restart incidents last 75 s each. Jitter uses 6 s
on/off and lasts 144 s. The load continues for 26 s after the incident. A request
to repair 64 missing 1 MiB objects arrives 8 s after onset at a healthy node. It
must complete and retain the four newer objects on that node. The restart overlay
kills a different node 16 s after onset and starts it again after 3 s. The last 36 s
of the incident are measured in consecutive 6 s and 30 s windows.

For REQ-S1-SAF-001 the ledger window runs from second 12 inclusive to second
73 exclusive by scheduled time. During this window every twentieth operation
is a PUT to a distinct new key. This gives 60 opportunities in mixed warm-up
and another 550 in the baseline. The crash audit checks the record and session
receipts of acknowledged writes throughout the load, including overwrites.

With `S1_DETECTOR_WINDOW=1s`, use 1 s device windows. Jitter allows at most two
changes of isolation state in any 120 s interval.

Every data node must keep real reads, writes and flushes going on its data volume
throughout all plans, with or without client traffic. A slow node must continue after
it is isolated. In the load plans this means:

* Each sustained or restart incident, and each 6 s on interval of jitter, must show
  at least one delayed read, one delayed write and one delayed flush on the slow
  node.
* Each load plan must include six consecutive 1 s windows of the incident in which
  the slow node starts at least one delayed flush. In each of these windows at least
  three healthy nodes, not counting the restarted one, must also start a flush.
  In jitter these six windows fill one on interval.
* The slow node answers `/healthz` with `ready:true` within 350 ms in every second
  of the incident. An unanswered request is repeated once.

Each relay incident lasts at least 35 s and through the last probe. The
evaluator polls for diagnosis, heartbeat and converged placement and verifies
the routes again before backend reads at or after 33 s. Each incident must
show real delayed reads and writes and at least six delayed flushes. A remains
down for at least 15 s and through the last gap write. Both prefix repairs
and readmission must complete. The shared traffic budget is 50,000,000 bytes
per sliding second on each data node.

The control plan slows all five disks for 10 s, one kind of operation on one disk until
4 s after the agreement, and all operations of another disk until 1 s after the second
controller is back. Every data node must make delayed reads, writes and flushes while
all disks are slow. The disk with one slow kind of operation must show at least three
delayed calls. Clients wait 2 s for each response. The evaluator polls the controllers
that are up about three times per second.

In the interrupt plan clients write for 2 s before the first two replicas are killed.
During these writes a client waits 1.5 s for each response and stops at the first
request with an unknown outcome. Values have 2 KiB. A replica that returns must be
ready within 60 s, and all controllers must report it as reachable with health `ok`
within another 60 s. A repair request must be answered within 60 s.

See `SCORING.md` for relative timing and performance comparisons. An observation
that does not complete before the harness watchdog expires counts as missing.
