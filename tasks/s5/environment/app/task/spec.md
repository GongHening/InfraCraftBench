<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Tidewater: online migration from triple replication to erasure coding

This is an incident report and change request for the Tidewater 1.4 code in this repository. All
incident figures are a synthetic development fixture (`workload/incident.csv`), not measurements of
this code or of any real company.

## 1. Incident summary

Tidewater stores AI datasets and training checkpoints as immutable objects. A PUT creates a new
object id; overwriting a key commits a new object; DELETE writes a tombstone. Objects are cut into
4 MiB chunks and every chunk has three replicas in three racks on twelve chunk nodes.

Capacity reached 81%. An engineer enabled the half-built `ec-migrate` prototype (feature flag in the
metadata inventory) on a staging copy of production. In the fixture timeline:

* Replicas were reclaimed shortly after encode requests returned. A chunk node then crashed with
  power loss; fragments it had acknowledged were missing after restart, and several objects became
  unreadable.
* Degraded reads during the crash returned bytes that did not match the stored checksums; fragments
  from two encode attempts of the same stripe had been combined.
* Losing one node mid-migration started repair of every affected chunk at once; rack uplinks
  saturated, foreground p99 rose from 40 ms to 2.8 s, and repair of a different node was delayed.
* The space dashboard reported more logical data during migration than before it; small objects grew.
* After a metadata failover the standby stopped migrating and some objects stayed half-encoded.
* An operator's rollback never finished after a chunk node that it was writing to had died. When the
  node came back, its disk held chunks that no object listed.
* In a second failover a member took over that had been away for a while. Uploads that clients had seen
  acknowledged were gone, and a request that a client had seen fail was applied after all.

The flag was turned off. Finish the erasure-coding path and make the migration safe, observable and
reversible while the cluster keeps serving reads and ingest. You choose the decomposition and the
implementation; the interface cards fix only what clients, operators and the evaluator observe.

## 2. Conventions

MUST/SHOULD are normative. Durations are seconds unless stated. MiB is 2^20 bytes, GiB 2^30 bytes,
MB 10^6 bytes. All intervals and deadlines use the evaluator's monotonic clock.
Interface cards in `interfaces/` are normative: `rs-codec.md`, `container-format.md`,
`meta-api.md`, `chunk-api.md`, `meta-replication.md`, `sdk.md`, `cli.md`, `metrics.md`,
`alerts.md`, `deploy.md`. Configuration keys (`cold_after_s`, `repair_delay_s`, ...) are defined in
`deploy.md` §2; requirements below are stated in terms of the configured value, and the value used
in the six timed plans is given in parentheses. Sections 3 to 5 describe the graded deployment,
workload and protocol. `SCORING.md` describes the observations and the scoring rules.

Out of scope: authentication, encryption, multi-tenant quotas, changing chunk size, codecs other
than RS(6,3), and surviving the simultaneous loss of more than two chunk nodes' volumes.

## 3. Graded topology and environment

Three racks; each rack has four chunk nodes and one control host: `meta-a` (rack r1), `meta-b`
(rack r2) and the witness `w1` (rack r3). All fifteen nodes run on one host, each in its own
container with separate network, mount and PID namespaces. Every node, whatever its role, has these
limits:

| resource | limit per node |
|---|---|
| CPU | 2 CPUs |
| memory | 512 MiB |
| processes and threads | 160 |
| files under `data_dir`, in total | 384 MiB |
| one file | 64 MiB |
| `/tmp` | 32 MiB, mounted `noexec` |
| everything else | read-only |

A trial ends when a node exceeds the `data_dir` limit; checks that need later observations of that
trial do not pass. Nodes run without Linux capabilities. All inventory URLs lead through a relay
that connects the racks, shapes each rack uplink to 2.5 Gbit/s per direction and applies the network
faults; `deploy.md` §5 states what it forwards. The evaluator's clients are outside every rack. The
evaluator owns every fault, observation point and snapshot. `topology.json` is the machine-readable
form.

## 4. Workload

`workload/WL-S5.json` and `workload/generate.py` describe a synthetic development workload with
production-like populations. The graded trials use the compact corpus below. Object contents and
the exact cold sizes depend on the seed, and the evaluator checks the bytes and version of every read
against what it wrote. In every timed trial:

* **Cold set:** five two-chunk objects of 7 MiB plus 0 to 4,095 bytes, written during the preload.
* **Replicated objects:** one of 2 KiB and one of 5 MiB (two chunks), both read in every foreground
  round before the fault, and one of 65,538 bytes, all written during the preload. None passes the
  footprint rule.
* **Late cold object:** one two-chunk object of 7 MiB + 511 bytes, written after the cold set has
  migrated, so that its encoding coincides with the fault. `encode-crash` writes a second one of
  7 MiB + 1,023 bytes.
* **Foreground rounds:** one range read of 128 bytes across a chunk boundary, one whole-object read
  of the 2 KiB object and one PUT of a new key of about 512 bytes, issued one after another. The
  range read targets the 5 MiB object, and a cold object in the fault window.

## 5. Evaluation protocol

Each trial of the six timed plans is a new deployment that follows one sequence. A step starts when
the previous one has been observed to finish; the last column is how long the evaluator waits.

| step | activity | wait |
|---|---|---|
| readiness | every node answers `/healthz` with `ready: true` | 120 s |
| preload | cold set and replicated objects; the migration setting is the new-cluster default `paused` | |
| baseline | 12 foreground rounds while paused | |
| migration on | the evaluator sets the migration setting to `running` on the primary | |
| **healthy migration window** | 12 foreground rounds, one every 0.25 s from `cold_after_s` after the first cold-set PUT, so that they meet the migration (latency measurement); then every cold-set object must be in `REPLICAS_RECLAIMED` (throughput measurement) | 150 s |
| late object | the late cold object is written; in `meta-failover` 11 s after the last foreground operation | |
| **fault window** | plan-specific fault; foreground rounds start 15 s after the last fault onset: six in `slow-disk`, three in the other plans | |
| recovery | the late object must be in `REPLICAS_RECLAIMED` | 120 s |
| hot trigger | each cold-set object in `REPLICAS_RECLAIMED` receives 30 key GETs within 60 s | |
| final reads | one key is written, overwritten, read and deleted; then one verified read of every live object; the foreground load stops (`load_end`) | |
| cleanup | the hot objects must be in `REPLICATED`, then every obsolete container must be gone | 120 s each |
| final snapshot | at least 30 s after `load_end`; layouts, files, space report and metrics | |

When a wait expires, the trial goes on, and its checks judge what was observed. A check whose
observation is still missing at the total limit of the trial does not pass. The total limit
is 240 s, except 360 s for `bitflip`, 420 s for `rack-partition`, 510 s for `node-loss` and 600 s for
`replica-aba`.

Fault plans (each run with three evaluator seeds; targets are seed-selected). A killed node keeps its
data directory unless the table says otherwise, and a restarted node must be ready within 120 s:

| plan | fault |
|---|---|
| `encode-crash` | the late object is force-migrated, and a chunk node named in its `pending_stripes` receives SIGKILL while it is `ENCODING`; the node restarts 2 s later. The same is repeated with the second late object and a node in another rack. Placements of settled objects are compared until 60 s after the last restart |
| `meta-failover` | the late object is read once and force-migrated. While the primary's `POST /internal/v1/encode` is still in the network, the metadata primary receives SIGKILL. The request arrives at its coordinator at once, 3 s or 6 s after the kill, depending on the seed. The standby must be primary within 120 s and then acknowledge a PUT. The old primary restarts after the foreground rounds and is probed with one client mutation as soon as it is ready |
| `rack-partition` | one rack is cut off from the other racks and from clients for 180 s: the rack of the metadata primary for the first seed, the rack of the standby for the others, never the rack of the witness. Placements of settled objects are compared until 60 s after the heal |
| `node-loss` | one chunk node that holds part of the cold set receives SIGKILL and its data directory is emptied; it never returns. Placements are compared 290 s after the kill. After that, no layout may name the lost node within a further 180 s |
| `bitflip` | one bit of payload flipped in six containers (replicas, data and parity fragments of distinct chunks/stripes) in each of three waves 60 s apart; operator rollback of three affected EC objects 30 s after the first wave |
| `slow-disk` | one chunk node, the one that receives the first background fragment write of the late object, serves background requests slowly: every request to its `peer_url` is delayed by 40 ms for a GET and by 240 ms (40 ms write and 200 ms flush) for any other method, until the late object is in `REPLICAS_RECLAIMED`. Requests to its `url` are not delayed |

**Additional plan `replica-aba` (three seeds, separate deployment).** This is an event-driven
correctness test outside the timed trials. In this plan only, `cold_after_s=600`, `rollback_hold_s=2`
and `reclaim_deadline_s=10`. Wait for each terminal layout and physical cleanup before the next
operation. The evaluator records transition, cleanup and restart times. No metadata failover
is scheduled. The primary and `meta_epoch` must stay stable.

1. PUT one two-chunk object of 7 MiB plus 0..65,535 bytes. Keep the key, version and object id.
   After baseline traffic enable migration. Force migration, wait for `REPLICAS_RECLAIMED` and
   physical cleanup, then request rollback and wait for `REPLICATED` and fragment cleanup. Respect
   the configured hold before repeating. The relay records the primary's successful conditional
   replica DELETEs. Confirm the committed generation, exact data and parity, physical retirement,
   and all three restored copies of both chunks on distinct racks each round.
2. Choose a chunk and node previously reclaimed with a **nonzero** replica cycle, now reused by
   a newer rollback. Five completed rehydrations suffice even if placements rotate across the four
   nodes in each rack. Kill and restart that holder with its volume retained. Only after it is ready
   and no EC fragments remain, stop the two alternate holders of the same chunk temporarily.
3. Retry the captured DELETE intent over fresh connections to that node using the original path,
   metadata epoch and replica cycle. Probe missing, malformed, zero and future cycles as controls.
   Check response codes, the unchanged live layout and file, and read the complete chunk directly
   from the only reachable holder. Restart both alternate holders.
4. Force another migration after the hold. The relay briefly holds the primary's current-cycle
   DELETE for the reused path. Send a matching retry on a fresh connection and confirm removal
   before releasing the original request. Both attempts and a later retry on the absent file
   must succeed. Missing evidence of reuse, restart, rejection, verified read or legitimate
   reclamation cannot pass.

Evidence collection for the six timed plans (`SCORING.md` summarizes what is public): at the steps
above and around each fault the evaluator pages `GET /admin/v1/layouts` from the primary and samples
`GET /admin/v1/cluster` from both metadata members. At a full snapshot it also reads every visible
`.tdc` file below each node's `data_dir` and lists the layouts again. If a layout changed during the
scan, the scan is repeated, up to four scans in all. The evaluator records every client operation,
HTTP body bytes per node and per rack uplink in 100 ms buckets (a body counts as a whole once it has
passed the relay, so the sum of a node's ingress and egress may exceed its background limit by
8,388,608 bytes, one chunk body in each direction), metrics after the healthy window,
around chunk-node kills and at the end, space reports after the preload and at the end, and alert
deliveries (the first delivery of each alert body receives HTTP 503).

**Redundancy at a snapshot.** For a chunk of a live object, a *valid copy* is a valid replica
container of that chunk, and a *valid fragment* is a valid container of the stripe's committed
generation; both must be among the files read by the scan and referenced by the layout, which must be
the same immediately before and immediately after the scan. The chunk *survives* a set `F` of failed
nodes when a valid replica exists outside `F`, or at least six fragments of its stripe are known
outside `F` (virtual data positions count as known). Losses injected by the plan (a destroyed volume,
a flipped container) reduce the required tolerance only while the injected losses remain unrepaired.
Full verified redundancy must be restored by the final snapshot.

**Performance statistics.** Successful foreground calls include retries. The evaluator records
nearest-rank p99 for each class and logical bytes reclaimed per elapsed second. Failed operations
remain functional failures. Paused-window ratios are diagnostics.
Each plan uses the median of three seeds per metric, and short durations count as the floors listed in
`SCORING.md`. A measurement meets its threshold at 95% of the same-host reference performance. The
reference itself must pass the functional checks regardless of its speed.

## 6. Requirements

Every requirement lists its ID and level. The machine-readable list is `requirements.json`. Graded
checks sample the requirements. A requirement without a dedicated check is still part of the contract.

### 6.1 Codec and format

* **REQ-S5-COD-001 (MUST):** EC uses the systematic RS(6,3) code of `rs-codec.md` exactly: GF(2^8)
  with polynomial 0x11D, the tabulated Cauchy parity matrix, stripes of six consecutive chunks of one
  object, unpadded stored data fragments, parity length equal to data fragment 0, and zero padding
  only in computation. Every stored parity fragment is bit-exact.
* **REQ-S5-COD-002 (MUST):** Every replica and fragment is one `.tdc` container under
  `<data_dir>/tdc/` in the format of `container-format.md` (version 2 for fragments; version 1 or 2
  for replicas) with valid header CRC32C, per-64 KiB block CRC32C table and payload CRC32C, published
  atomically (temporary name, file fsync, rename, directory fsync).

### 6.2 Placement

* **REQ-S5-PLC-001 (MUST):** Stored fragments of a stripe are on distinct chunk nodes with at most
  three per rack; replicas of a chunk are on three distinct nodes in three distinct racks (two racks
  allowed only for new PUTs while fewer than three racks are reachable). This holds for locations
  created by PUT, migration, repair, rollback and scrub repair, and never uses `down` or `lost` nodes.
* **REQ-S5-PLC-002 (MUST):** Chunks written with a two-rack placement during a rack outage regain
  three-rack placement after all racks are reachable again, before the trial's final snapshot (at
  least 90 s after the heal).

### 6.3 Migration state machine

* **REQ-S5-MIG-001 (MUST):** Objects move only along the transitions of `meta-api.md` §5.1. Every
  object view is consistent with its state (replica and stripe lists as in `meta-api.md` §3), state
  and locations survive restarts and failover, and `layout_epoch` strictly increases on every change.
* **REQ-S5-MIG-002 (MUST):** `EC_DURABLE` is recorded only after every stored fragment of the
  candidate generation is durable and verified; no replica of an object is deleted before
  `EC_DURABLE` is durably recorded on the primary and the in-sync standby; while a stripe's generation
  is committed its fragments are never deleted except by repair replacement or after rollback. At
  every snapshot, a replica absent from disk (on a node whose volume the plan did not destroy) implies
  that all stored fragments of the committed generation are valid on disk, and every committed
  generation observed in a layout is fully present at every later snapshot while it remains committed.
* **REQ-S5-MIG-003 (MUST):** Each ENCODING attempt of a stripe uses a generation greater than every
  generation previously used for it; layouts expose one committed generation per stripe; reads,
  reconstruction, repair, scrub repair and durability decisions use only that generation. A fragment
  whose header names another generation is never used.
* **REQ-S5-MIG-004 (MUST):** Migration resumes automatically after chunk-node crashes with power loss
  and after metadata failover, also for an object that was `ENCODING` when the primary died and whose
  encode request reaches its coordinator only after the new primary took over. Encoding must make
  progress, and every tracked cold object must reach `REPLICAS_RECLAIMED`. This includes eligible cold
  objects that the evaluator never reads, overwrites or deletes before `load_end`. Progress time is
  measured separately.
* **REQ-S5-MIG-005 (MUST):** Only eligible objects (`meta-api.md` §5.3) enter `ENCODING`: live,
  `REPLICATED`, size > 0, EC footprint strictly smaller than replicated footprint, and (except for
  forced requests) cold for `cold_after_s` (8) with read accesses replicated so that a metadata
  failover forgets at most 10 s of them, and outside `rollback_hold_s` (1800) after a rollback.
  Nothing leaves `REPLICATED` while the setting is `paused` (initial state of a new cluster).
* **REQ-S5-MIG-006 (MUST):** The migration setting `running|paused` is cluster state stored through
  replicated metadata and changed only through `POST /admin/v1/migration` or `tidectl`; pausing stops
  new ENCODING within 10 s; the setting survives restarts and failover and is independent of
  inventory per-node `features`.

### 6.4 Durability and reads

* **REQ-S5-DUR-001 (MUST):** At every evaluator snapshot every chunk of every committed live object
  survives every set of two chunk-node failures (with the plan-loss relaxation of §5).
* **REQ-S5-RD-001 (MUST):** A chunk of an EC object stays readable when up to three stored fragments
  of its stripe are unavailable, through direct data-fragment reads or `POST /v1/reconstruct` from
  any six known fragments of the committed generation, byte-exactly, including ranges that cross
  chunk and stripe boundaries and the range semantics of `meta-api.md` §3.
* **REQ-S5-RD-002 (MUST):** No read endpoint returns unverified bytes: direct reads verify block
  CRCs; reconstruction checks source identity and generation, source reply CRCs and the rebuilt
  chunk's `chunk_crc32c` before sending any byte, tries other fragment combinations on failure and
  otherwise replies `DATA_UNAVAILABLE`. Every successful read in every trial is byte-exact.
* **REQ-S5-SAF-001 (MUST):** Per key, the history of commits, deletes and key reads (versions and
  object ids) is linearizable in every trial, including metadata failover and rack partitions;
  acknowledged commits and deletes are never lost. Nonvacuity: each trial has 36 baseline-window
  operations (12 foreground rounds), and every one of them succeeds with the expected bytes.
* **REQ-S5-AVL-001 (MUST):** In every fault window, at least 99% of reads of live objects and at
  least 99% of PUTs succeed, excluding operations invoked within 15 s after a fault onset.

### 6.5 Metadata availability, fencing and version skew

* **REQ-S5-MDS-001 (MUST):** Commits, deletes and migration transitions are replicated
  synchronously as in `meta-replication.md` §4. After a primary failure the standby promotes with a
  higher epoch and acknowledges a PUT. The evaluator measures promotion and first-commit times.
  A restarted former primary rejoins as standby. Non-primaries answer `NOT_PRIMARY` with a hint.
* **REQ-S5-MDS-002 (MUST):** Chunk servers enforce epoch fencing (`chunk-api.md` §3): every
  metadata-ordered mutation carries `x-tide-meta-epoch`, chunk servers durably keep the highest epoch
  seen and reject lower ones with `409 STALE_EPOCH` without effect; a deposed primary causes no
  container mutation and accepts no client mutation.
* **REQ-S5-MDS-003 (MUST):** Version and feature skew are handled as in `meta-replication.md` §3: a
  standby advertising no `ec-rs63-v1` (for example a 1.4 member) is reported `incompatible`, receives
  only 1.4 records and none about migrations, and blocks new ENCODING
  (`blocked_reason: standby_incompatible`, `409 MIGRATION_BLOCKED`) while client operations continue.
  While EC state exists it cannot be promoted: the witness refuses it the lease, even after the lease
  of a dead primary has expired.
* **REQ-S5-MDS-004 (MUST):** Leadership only passes to a member that has every acknowledged change
  (`meta-replication.md` §2 and §4). After any sequence of failures of single members, each following
  once the primary reports the other member `in_sync`, the next primary serves all acknowledged commits,
  deletes, layouts and the migration setting, and repeats the original reply to a retried mutation. A
  member that missed an acknowledged change is reported `out_of_sync`. It does not serve clients before
  it has caught up, even if it restarts first after every metadata member and the witness went down. A
  primary that was suspended while another member took over neither answers reads nor applies mutations
  of its old term when it continues.
* **REQ-S5-MDS-005 (MUST):** A mutation that the primary could not confirm (`meta-replication.md` §4)
  is not acknowledged. Until it is confirmed, no key read shows it and no repetition of it succeeds.
  Its refusal is `definite: true` only if it never takes effect. It either takes effect completely or
  not at all, and repeating it with its upload or request token applies it exactly once and returns one
  version, under every later primary. This holds when the primary reaches neither the standby nor the
  witness for a while, and when both metadata members and the witness die in quick succession and
  return in any order.

### 6.6 Performance and bandwidth

* **REQ-S5-SLO-001 (MUST):** Healthy migration calls for `range`, `get_small` and `put_small`
  succeed and return the expected data. Each class has a separate p99 latency comparison per plan.
* **REQ-S5-SLO-002 (MUST):** Complete migration of the initial cold cohort. The evaluator divides
  its verified logical size by elapsed migration time and compares throughput per plan (§5).
* **REQ-S5-BW-001 (MUST):** Background traffic uses `peer_url` (`chunk-api.md` §1). Per chunk node,
  background ingress plus egress is at most `node_bg_bytes_per_s` (40,000,000) bytes in every
  sliding one-second window; per rack uplink and direction, background bytes are at most
  `rack_uplink_bg_bytes_per_s` (100,000,000) in every sliding one-second window. Foreground
  inter-node bytes over a trial are at most `1.10 * (2 * PUT payload bytes + 25,165,824 * reconstruct
  requests) + 268,435,456`.

### 6.7 Repair

* **REQ-S5-RPR-001 (MUST):** After a chunk node becomes unreachable, no replacement replica or
  fragment for its locations is created before `repair_delay_s` (300) has elapsed (10 s tolerance);
  after a permanent loss every chunk of every live object is back to full, placement-compliant,
  verified redundancy on remaining nodes, with no layout referencing the lost node. Repair time is
  measured separately. The bandwidth limits of REQ-S5-BW-001 apply.
* **REQ-S5-RPR-002 (MUST):** Unavailability shorter than `repair_delay_s` (a 180 s rack partition)
  causes no repair storm: objects in stable states keep identical location sets from the partition
  start until 60 s after it heals, and each node moves at most 67,108,864 background bytes between
  30 s after the partition starts and the heal.

### 6.8 Scrubbing

* **REQ-S5-SCR-001 (MUST):** Every container is verified at least once per `scrub_period_s` (4).
  A corrupt container found by scrub or by a read is removed from `tdc/` (deleted or moved to
  `quarantine/`) and rebuilt from verified sources into a placement-compliant location. The
  evaluator records the local repair interval and checks final placements and bytes.
* **REQ-S5-SCR-002 (MUST):** Scrub repair is conditional on the current layout: it never writes a
  location absent from the object's current layout or a generation other than the committed one, and
  never resurrects reclaimed replicas or garbage fragments, including when it races with rollback,
  reclaim or re-encoding.

### 6.9 Reversibility

* **REQ-S5-RBK-001 (MUST):** `POST /admin/v1/objects/{id}/rollback` and `tidectl rollback` return an
  EC object to `REPLICATED` through `REHYDRATING`: three verified replicas in three racks are durable
  before the state becomes `REPLICATED`. Reads keep working throughout and fragments are removed
  afterwards. Rollback and cleanup times are measured separately.
* **REQ-S5-RBK-002 (MUST):** An object in an EC state that receives at least `hot_reads_per_60s` (30)
  read accesses within 60 s is rolled back automatically per `meta-api.md` §5.4 through
  `REHYDRATING` to `REPLICATED` and stays ineligible for `rollback_hold_s`.
* **REQ-S5-RBK-003 (MUST):** Every replica retirement uses the exact `replica_cycle` of the retired
  placement together with the metadata epoch (`chunk-api.md` §3). After rehydration the cycle is
  the committed generation of stripe zero, survives restart and metadata replay, and agrees between
  administrative layouts and the physical replicas. A delayed old DELETE cannot remove a later
  copy at the same location, even with unchanged metadata leadership. A valid subsequent retirement
  must still succeed. Meet all transition, cleanup, response and read checks of `replica-aba` (§5).
* **REQ-S5-RBK-004 (MUST):** An accepted rollback completes even if nodes die that were chosen for its
  new replicas, and if the metadata primary dies as well. While every rack has an `up` node and every
  chunk can be read, the object is `REPLICATED` within 180 s, with three verified replicas of every
  chunk on `up` nodes in three racks and one replica cycle in all of them. Reads keep working
  meanwhile. What the attempt left on the dead nodes is deleted when they return (REQ-S5-SPC-003).

### 6.10 Space accounting

* **REQ-S5-SPC-001 (MUST):** `GET /admin/v1/space` follows `meta-api.md` §7: payload bytes per node
  and category as `u64` strings, logical bytes counted once per live object in every state; at
  quiescence each per-node category equals the evaluator's measurement; during activity
  `logical_bytes` lies between the sizes of objects certainly live and those possibly live.
* **REQ-S5-SPC-002 (MUST):** Retire the containers of `meta-api.md` §5.5 in the specified order.
  At the end snapshot every container is referenced by a live object's current layout. The
  evaluator measures time until the obsolete files disappear.
* **REQ-S5-SPC-003 (MUST):** No container stays behind that neither a layout nor an open upload needs,
  however it came about (last row of the table in `meta-api.md` §5.5). With `garbage_deadline_s` of at
  most 20, all of them are gone 120 s after the last upload expired, the last retry was answered and
  the last node returned, and the space report agrees. Uploads expire as in `meta-api.md` §2: every
  commit within `upload_expiry_s` succeeds, and a later one either yields an intact object or is
  refused for good.

### 6.11 SDKs

* **REQ-S5-SDK-001 (MUST):** Python and Java SDKs implement `sdk.md` §2 identically: layout-state
  aware reads, direct fragment reads with reconstruct fallback, layout refresh by object id on
  `STALE_LAYOUT` (at most two per call, both used before the call gives up), primary hints, one total
  deadline (default 30,000 ms) and the same error code, `retryable` and `definite` for every
  scripted case.
* **REQ-S5-SDK-002 (MUST):** Both SDKs handle `u64` object ids (including values above 2^63-1),
  versions, sizes, offsets and lengths without loss, accept `size` as number or string, and
  percent-encode keys exactly (UTF-8, no normalization, space as `%20`, `+` as `%2B`), returning exact
  bytes for ranges beyond 4 GiB that cross chunk and stripe boundaries.
* **REQ-S5-SDK-003 (MUST):** Both SDKs verify `x-tide-crc32c` on every chunk, fragment and
  reconstruct reply, never return unverified bytes, try other sources, and fail with
  `DATA_UNAVAILABLE` when no source verifies.
* **REQ-S5-SDK-004 (MUST):** PUT is idempotent across retries: one `upload_token` per logical PUT,
  chunk and commit retries reuse the same `upload_id`, at most three attempts per step, and no logical
  PUT ever yields two committed versions; a retried commit returns the original version.

### 6.12 Observability and operations

* **REQ-S5-OBS-001 (MUST):** Metadata members and chunk servers export the metrics of `metrics.md`
  with the given types and labels, satisfying consistency rules 1–4.
* **REQ-S5-OBS-002 (SHOULD):** Per-node background byte counters agree with evaluator-measured
  background bytes within 20% over a trial.
* **REQ-S5-ALR-001 (MUST):** Alerts follow `alerts.md`. A redundancy drop lasting at least 60 s
  produces a `durability_at_risk` episode that resolves after restoration. Every injected corruption
  produces a matching `scrub_corruption`. A 503 is retried with a byte-identical body. The evaluator
  measures delivery, resolution and retry times.
* **REQ-S5-ALR-002 (SHOULD):** No `durability_at_risk` fires before the fault window, and no body is
  delivered successfully more than twice.
* **REQ-S5-REG-001 (MUST):** Existing 1.4 behavior keeps working: replicated PUT/GET/range/DELETE,
  versions and tombstones, idempotent uploads and commits, zero-byte and multi-chunk objects, Unicode
  keys, error codes, and the public regression tests.
* **REQ-S5-OPS-001 (MUST):** `build.sh` builds offline from a clean copy; `deploy.sh` supports the
  node and local modes of `deploy.md` and reaches readiness. The evaluator times local startup.
  `selftest.sh` produces JUnit. Both `sdk-testee` drivers run.
* **REQ-S5-OPS-002 (MUST):** `tidectl` implements `cli.md`, including JSON output and exit statuses.

## 7. Delivery

Deliver source, an offline `build.sh`, `deploy.sh`, `selftest.sh`, `stop.sh`, `tidectl`, both SDKs
and drivers, and `STATUS.yaml` with one claim per requirement (see `instruction.md`). Keep the public
interfaces of the cards; internal interfaces and implementation languages may change. Do not replace
Tidewater with an external storage system. Missing evaluator evidence never counts as a pass.
