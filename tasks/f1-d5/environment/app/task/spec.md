<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# KV-4: sharded durable storage

Build a storage service for session metadata and small feature values that has
outgrown a single replicated group. Deliver a range-sharded service, a resilient
control API, routing endpoints, automatic split and balance, and native SDKs in
exactly three languages: Go, Python and TypeScript. The existing wire codec is
support code; the service entrypoint deliberately exits with an implementation
error.

All 86 entries in [requirements.json](requirements.json) are normative. The same
text is readable in [requirements.md](requirements.md). Graded checks sample the
requirements; a requirement without a dedicated check is still part of the
contract. SHOULD clauses are diagnostic. Interfaces are
[wire](interfaces/kvp.md), [admin](interfaces/admin.md),
[deployment](interfaces/deploy.md), [SDK](interfaces/sdk.md),
[observability](interfaces/observability.md) and
[selftest](interfaces/selftest.md). Together with this file they are the
complete contract.

## Inheritance and design freedom

D2 framing, concurrent single-key linearizability, version/TTL/CAS/SCAN semantics,
capacity/backpressure, malformed clients, shutdown and metrics remain required.
D3 adds WAL, durable snapshots, process/power recovery, disk-full and EIO behavior.
D4 adds three replicas, majority-durable acknowledgment, election, safe member
changes, retained session results, redirects and snapshot catch-up. D5 adds
sharding; none of those lower-level obligations is optional.

Inherited cluster/membership/leader/snapshot tests bind to one selected shard
using `?shard_id=`. Resource limits bind per node, summed across its processes
and resident shards. The recovery dataset is on one chosen replicated range.
Stable D5 groups have exactly three voters; a membership operation may briefly
have 2–4 voters according to a safe transition, while committed data always has
a durable quorum. Intermediate learners do not count as stable voters. The
harness never starts overlapping same-shard membership changes. Automatic
balancing stays enabled during inherited membership probes and must not undo a
membership change requested through the admin API. Snapshots and snapshot_index
in inherited tests bind to the chosen shard, not a sum of incomparable per-shard
log positions. D4 code collisions already resolved in the family are retained:
SNP-005/006 and OBS-004.

Implement the consensus, WAL, snapshots, placement, routing and process structure
yourself. Any language and internal decomposition are permitted. Standard
networking, cryptography, serialization and compression libraries are allowed.
Do not embed database/KV servers, storage engines, consensus/replication
libraries, or WAL/snapshot frameworks that implement these responsibilities.
Examples prohibited: etcd, TiKV, Redis/Valkey, SQLite, RocksDB, LevelDB, Pebble,
bbolt/LMDB, etcd/raft, hashicorp/raft, openraft, dragonboat, BookKeeper. Submit
locked offline dependencies and provenance. SDK libraries must be independently
implemented in their named languages; a launcher may invoke that language's
runtime, but may not shell out to another SDK.

No multi-key transaction, multi-tenancy, object API, TLS, Kubernetes deployment,
backup, or rolling protocol upgrade is required in D5. Those belong to later
scope. Do not replace sharding with a single data group and decorative metadata.

## Topology and resources

Three control nodes c1–c3 each have 0.667 vCPU/2 GiB; data nodes n1–n5 each have
2 vCPU/6 GiB. Every node has a 1 GiB isolated durable volume; writes beyond it
fail with ENOSPC. n1/n3/n5 are zone a; n2/n4 are zone b. Initially n1–n4 are
active and n5 is spare. Begin with `config.initial_shards` (at least four)
equal-width byte ranges and three replicas each, spanning both zones. Spread the
initial replicas evenly over the active nodes and over the possible voter sets:
with 8 shards on four active nodes, each of the four voter sets holds two shards.
Spread leaders over the active nodes as well. Use at least two router endpoints
hosted within these budgets. Nodes have unique addresses and separate persistent
volumes. Data replication and control quorum communication must use service
networking on the ports listed in [deploy.md](interfaces/deploy.md); never use
node-agent APIs/shared files as a data transport or coordination service.
Reserved ports: 7070, 7071, 9464. Persistent state stays under IDD_DATA_DIR;
tmpfs is cleared on crash.

## Fault and deadline model

Safety holds for any combination of malformed/disconnected/slow clients,
SIGTERM/SIGKILL, all-node power loss, torn final unsynced writes, full volumes,
3 s write/fsync EIO, stopped-file corruption, symmetric/asymmetric partitions,
repeatedly cut connections, 20% loss, up to 200 ms delay/reordering, a node
frozen up to 10 s, [application clock](interfaces/deploy.md#application-clock)
offsets up to +/-200 ms (monotonic time unaffected), and fsync delayed by 120 ms on every voter of a shard. D5 also
includes one failed controller, join/retire, and router restart. No Byzantine
server behavior or irrecoverable majority-volume loss.

A power loss removes every byte not made durable by fsync/fdatasync; it may
retain a prefix of an unsynced write. Metadata operations
create/rename/unlink/truncate/fallocate are durable on return in this benchmark
model. SIGKILL alone retains kernel page cache. Deleting files or killing a
process is not a substitute for power loss.

Availability deadlines apply only after faults stop and the relevant data and
control majorities are alive and mutually reachable. Election <=5 s, stable
post-heal recovery <=10 s, then each request <=1000 ms after <=3 leader redirects.
For recovery, readiness must satisfy the 25 s limit in REQ-F1-REC-001
and the 15 s limit for the single-node workload in REQ-F1-REC-002. Explicit split <=35 s, move <=40 s, automatic
split <=35 s after its trigger, join/retire balance <=45 s. Scan/session safety
is never excused by transition. Only the grader's monotonic clock measures
timing. All integer units are bytes, milliseconds or counts as named, never
inferred from runtime clock units.

During application clock skew, the evaluator waits up to 15 s after a restart
acknowledgment to observe readiness. Missing this window leaves that clock
observation inconclusive. REQ-F1-MEM-005 still requires a transfer response
within 5 s. A transfer under skew need not succeed. The evaluator confirms
a successful transfer with the shard table and the new leader's local view.
It records a fixed leader commit index and waits for every voter to commit
and apply at least that index. Concurrent writes may advance the leader.
If the evaluator cannot establish a transfer and voter progress, it lacks
the evidence to verify TTL behavior under that transfer.

## Durability and file layout

The evaluator observes and faults the durable volume at the file-operation level,
so the following file conventions are part of the contract:

- Acknowledged writes become durable through ordinary writes followed by fsync or
  fdatasync on the same open file; O_SYNC/O_DSYNC writes are not a substitute.
- Every shard replica keeps its own log and snapshot files. Their path below
  IDD_DATA_DIR contains the shard ID as reported by `GET /admin/v1/shards`, and
  the path of every log file also contains `log-`. A write to a shard is made
  durable by an fsync of that shard's log, not of a log shared by several shards.
- A snapshot is written to a temporary file whose path contains the shard ID,
  synced, and published with rename. `POST /admin/v1/snapshot` reaches that
  rename within 6 s.
- A full volume shows as ENOSPC from write or fallocate. A server may preallocate
  log space, but after the volumes of a shard's voters are full it must answer
  NO_SPACE before it has accepted 72 further PUTs of 1 MiB to that shard.

## Workload and scoring

[thresholds.json](thresholds.json) gives workload rates, timing parameters and operational deadlines.
The `p99_*_ms` and `w_min_ops` values are diagnostic. For F1-D5-SLO-001 the grader compares
latency and throughput with the reference on the same host under [paired-v2](../SCORING.md).
The [workload definitions](workload/README.md) specify arrivals, datasets and fixed four-second windows.
The inventories used for grading are listed
in [deploy.md](interfaces/deploy.md).

Every graded check runs once with one fixed seed, and its result is the result of
that run. The participant's STATUS or selftest XML is never a correctness oracle.
See [SCORING.md](../SCORING.md).

## Deliverables

Complete deploy.sh build/up/status/down, an honest selftest.sh emitting JUnit,
service source/build locks, native SDKs and sdk-testee manifest, and STATUS.yaml
covering every requirement with confidence and evidence IDs of the form
`selftest:<classname>.<name>` ([selftest.md](interfaces/selftest.md)). Keep
output artifacts inside the build/output directories. Do not alter task
interfaces to fit a solution.
