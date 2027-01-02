<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Lattice FS: incremental checkpoint publication and cross-shard rename

This is an incident report followed by a change request for the existing Lattice FS
code in this repository. The incident, its numbers and its timeline are a synthetic
development fixture (see `../provenance.md`); they describe symptoms to investigate,
not measurements of this code.

## 1. Incident report (synthetic)

Lattice FS stores training data and checkpoints for a training cluster. Training
jobs write checkpoints into `step-N.tmp/` and rename the directory to `step-N/`;
evaluation jobs list `step-*` directories and load the newest one.

* **T+0 min.** Planned rolling restart of metadata node `m2` (shard leaders for
  shards 1 and 3 move). Thirty-one jobs are checkpointing.
* **T+4 min.** Two jobs report `step-N` missing although their logs show a
  successful rename; three jobs show both `step-N.tmp/` and `step-N/`, with the
  same files in both. An evaluation job loads a `step-N/` whose `model.bin` is
  shorter than the manifest size recorded by the trainer.
* **T+38 min.** A job resuming from `step-4100/` diverges. Its `optim.bin` was
  unlinked and replaced by a rename while the resume reader still had it open;
  the reader received zero-filled regions after the garbage collector deleted
  the old chunks.
* **T+2 days.** Capacity alarms: chunk volumes hold about 1.3 times the bytes that
  the namespace accounts for; `statfs` still reports a healthy free percentage.
* **T+3 days.** A disk of chunk node `c2` returns changed sectors. Readers receive
  wrong bytes and no error, although two other chunk servers hold intact replicas of
  the same chunks. A job that appends to such a file stores the wrong bytes again in
  its new chunk.
* **T+4 days.** The metadata process on `m1` hangs for 20 s and then continues.
  Clients whose calls were waiting there run into their deadline, although `m2` and
  `m3` are healthy. Afterwards a renamed directory is back under its old name. On
  the same day a listing of a dataset directory with 4,000 entries lacks files that
  have existed for weeks, while another job renames entries in it.
* **Operations notes.** `fsck` reported "clean" throughout. Retried renames
  returned `EEXIST` to trainers whose rename had in fact succeeded. Python
  trainers saw `OSError` with errno 11 and occasionally 0. Dashboards showed the
  metadata p99 at "12" while users measured several seconds; the unit was
  milliseconds.

`workload/incident.csv` contains the synthetic timeline and counters. Restore
correct behavior. The design and decomposition are yours; the requirements below
are the acceptance contract.

The new checkpoint format also needs incremental saves. Two training jobs
can start from the same public model, overwrite different bytes and publish
or abandon their stages independently. Readers may still hold the old model
after it has lost its last name. The allocation and lifetime of unchanged
blocks must follow every surviving reference.

## 2. Scope

In scope: atomic and isolated multi-shard namespace operations, the POSIX subset in
`interfaces/namespace.md`, client sessions and open-unlink retention, safe and
complete chunk garbage collection, exact data in spite of damaged replicas, atomic
directory publication and copy-on-write staging for incremental checkpoints, a
trustworthy `fsck`, client-crash handling, error mapping through the C ABI and the
Python SDK, capacity accounting and metrics, and throughput/latency under failover.
Out of scope: permissions and ownership enforcement, extended
attributes, symlinks, `mmap`, quotas, data re-replication after permanent loss of a
chunk server, rebalancing, encryption and authentication.

Keep the existing languages' roles or change them; any component may be rewritten.
The evidence-visible contracts (`interfaces/`) are fixed: C ABI v2, Python SDK,
testee protocol, inventory and launch contract, volume layout, fsck CLI/report and
metrics. Internal protocols (shard KV wire format, metadata RPC, chunk protocol, KV
key layout) may change. The shard KV must remain the system of record for metadata;
do not replace it with an external database.

## 3. Conventions and environment

MUST and SHOULD denote required and recommended behavior. `ms` and `s` are
milliseconds and seconds on the evaluator's monotonic clock. MiB is 2^20 bytes,
GiB 2^30 bytes. The evaluator compares performance against a reference
measured with the same settings on the same machine.

Graded topology (`topology.json`): three metadata nodes (2 vCPU, 4 GiB memory, 4 GiB
data volume), each running one replica of each of the four KV shards and one
`latmeta`; four chunk nodes (2 vCPU, 4 GiB memory, 8 GiB volume) running `chunkd`; one
ops node (1 vCPU, 2 GiB memory, 1 GiB data volume) running the garbage collector.
The files of a node must fit in its volume. Two evaluator client nodes (4 vCPU each)
run testee processes. Host clocks are NTP-disciplined; in skew plans they differ by up
to 2 s.

The evaluator also runs every process of the inventory on one host (loopback) with
evaluator-chosen ports and directories and applies process-level faults there.
Results from both modes count; neither substitutes for the other where a
requirement names a topology plan.

## 4. Fault model

Local process plans (evaluator-controlled, any of them in one run, with
evaluator-seeded timing):

| Plan | Fault |
| --- | --- |
| `kv-kill` | SIGKILL the process reporting itself leader of a shard (replica 0 when none does); restart after 3 s |
| `kv-pause` | SIGSTOP that process for 4-6 s, then SIGCONT |
| `meta-kill` | SIGKILL one meta process during multi-shard operations; it stays down 30 s (10 s when the kill targets a publish call), then restarts |
| `meta-pause` | SIGSTOP all meta processes for 2 s, or for 15 s |
| `meta-stall` | SIGSTOP one meta process while calls are in flight there, then SIGCONT after 16-18 s; the others keep running |
| `chunk-kill` | SIGKILL one chunk server; it stays down until the evaluator has finished that outage's reads and writes, then restarts |
| `replica-damage` | Change bytes in replica files, cut or extend them, or remove them, while the chunk servers run or are stopped |
| `client-kill` | SIGKILL a testee during writes, while it holds handles, or with stages it created |
| `client-pause` | SIGSTOP a testee for 8 s or for 25 s, or an idle testee for 11 s |
| `gc-pause` | SIGSTOP the garbage collector for 10-45 s at arbitrary points, repeatedly |
| `clone-lifetime` | Compose `gc-pause`, `client-kill` of one stage owner and `meta-kill` at another stage's publish dispatch (§6.13) |

Topology plans (privileged evaluator infrastructure on the graded topology):
`kv-partition` (a shard leader loses connectivity to its two peers for 8 s while
metadata processes can still reach it); `client-kill` (a data writer, a holder of an
open-unlinked file and the owner of a populated stage); `clock-skew` (host clock
offsets up to 2 s between any two hosts, combined with `client-pause`); `power-loss`
(simultaneous power loss of all metadata and chunk nodes, dropping volatile caches,
then restart; see `interfaces/deploy.md` for what counts as durable); and `kv-kill`
under the load of §5.4.

At most one KV shard leader, one meta process or one chunk server is faulty at a
time, except in `meta-pause`, `replica-damage` and `power-loss`. Safety requirements
hold under every plan; liveness requirements hold once the stated recovery time has passed.

## 5. Measurement protocol

**5.1 Clients.** The evaluator drives both testees (`interfaces/testee.md`) and
records every request's invocation and response on its own monotonic clock at the
pipe boundary. A response `ETIMEDOUT`, no response within the evaluator's wait (at
least 16 s), or a killed testee makes a mutation **ambiguous**; ambiguous reads are
discarded. Every other error is definite. Client observations determine the
outcomes of operations independently of submitted logs, metrics and claims.
The separate role observation in §6.10 uses `/status` as specified in
`interfaces/observability.md`.

**5.2 Histories.** Workloads use independent *cells*: evaluator-created directories
whose subtrees are only touched by that cell's clients (three to five clients per
cell, sequential operations per client, mixes of mkdir, create, unlink, rmdir,
rename, link, stat and readdir over small name pools). The checker searches for a
linearization of each cell's history under the namespace model
(`interfaces/namespace.md`) and errno table, treating ambiguous mutations as either
not applied or applied at some instant after their invocation. After quiescence
the evaluator walks every cell and appends the walk to the history. A cell with more
than 400 operations or more than 8 ambiguous mutations, or a search exceeding the
evaluator's budget, is retried once with ten times the budget and is then
INCONCLUSIVE, never PASS. The local transaction workloads (REQ-S8-TXN-001 to 004) also
require non-vacuous work: at least 1,500 successful operations per run. Under
`kv-kill` and `kv-pause`, at least 95% of the mutations must be definite.

Two workloads are judged by the same principle without a cell. For the listings of
REQ-S8-NS-007 one order of all listings and changes of the directory must explain
every reply. For the clones of REQ-S8-CLONE-003 one order of all clones and changes of
a source must do so. In both, each operation takes its place between its invocation
and its response.

**5.3 Content and capacity.** Files written by the evaluator carry the synthetic
content stream of `interfaces/testee.md`. Reads are verified against the
evaluator's own computation of the stream. Raw chunk volumes are scanned outside the
SUT (`interfaces/volume-layout.md`). `L` is the sum of sizes of every live regular
file (found by an evaluator walk and verified by reading) plus every retained file.
*Quiescent* means all evaluator clients have closed or been killed, all processes
are up, and the stated wait has elapsed. The wait is 190 s before the fsck of
REQ-S8-FSCK-001, 70 s before the planted corruption of REQ-S8-FSCK-002 and before the
accounting comparison of REQ-S8-OBS-002, and 180 s in the `kv-partition` and
`client-kill` topology plans.

**5.4 Workload and observations.** 32 testee processes on two client nodes
offer a seeded open-loop schedule of 2,000 metadata operations per second.
The workload contains 35% stat, 15% readdir, 15% exclusive create of new
names, 10% mkdir, 15% rename (half between directories) and 10% unlink of
existing files, spread over 512 directories. The evaluator checks scheduled
counts within 1% of the planned volume, operation shares within one percentage
point, and ordered timestamps. Send lag is diagnostic. The baseline run
has a 30 s warm-up and a measured window of [30, 120) s. A separate failover run
offers the same load for 120 s and kills the leader at the 45 s mark.

Success fractions divide successes by all scheduled operations in a window.
Errors and timeouts count against success. Latency is the observed elapsed
time from scheduled arrival to reply or timeout observation. p99 uses the
nearest rank. A run without valid load coverage or fault observations is
inconclusive. An all-error trace cannot establish functional success.

**5.5 Seed and comparison.** Every graded check runs once with one fixed seed, and
its result is the result of that run. For each metric in §6.10 the evaluator
compares the observed value with the corresponding reference value. Durations in
seconds must satisfy `submission * 0.95 <= reference`. Success fractions must
satisfy `submission >= reference * 0.95`. Only submissions are compared. The
reference is judged on correctness, even when a metric is unavailable.
Missing observations are never assigned artificial values.

## 6. Requirements

### 6.1 Multi-shard namespace transactions

* **REQ-S8-TXN-001 (MUST):** Every mkdir, create, unlink, rmdir, rename, link,
  clone and publish takes effect atomically across all shards it touches. Under every fault
  plan of §4, each recorded cell history (§5.2) is linearizable under the namespace
  model; a renamed entry is never observed at both its source and destination, or at
  neither. The evaluator measures directory spread indirectly during its
  mkdir-heavy phase. Each shard's three replica `data_dir`s together grow by at
  least 12% of the growth of all twelve, using total regular-file lengths.
* **REQ-S8-TXN-002 (MUST):** Readers are isolated: lookup, stat and readdir never
  observe an intermediate state of a multi-shard operation, including a pending,
  aborted or crashed one. A reader that encounters an undecided operation waits for
  or resolves it and still returns within the operation deadline. Histories that
  interleave readers with multi-shard writers are linearizable.
* **REQ-S8-TXN-003 (MUST):** When a meta process is killed while coordinating
  multi-shard operations and stays down for 30 s, the surviving processes decide
  every in-doubt operation. From 15 s after the kill, each stat and readdir of every
  path in the affected cells must reply without `ETIMEDOUT`, and the
  final namespace shows exactly one outcome for each in-doubt operation, consistent
  with a linearization of the history.
* **REQ-S8-TXN-004 (MUST):** Killing a shard leader (`kv-kill`), pausing it
  (`kv-pause`) or isolating it from its peers (`kv-partition`) never produces a stale
  read, never loses an acknowledged operation, and never reports a definite error
  for an operation that took effect. Every such history is linearizable and at
  least 95% of the mutations issued in the run return a definite result.
* **REQ-S8-TXN-005 (MUST):** A meta process can stop responding without exiting and
  continue later (`meta-stall`). Operations issued before or during the stall complete
  through another meta process within the operation deadline and return their true
  outcome: no `ETIMEDOUT`, and no error caused by their own earlier attempt. When the
  stalled process continues, nothing it still holds takes effect a second time or
  undoes an operation that completed in the meantime. From its first reply on it
  answers from the current namespace, like the other meta processes, and no live
  session has lost a handle, a write lease or a stage.

### 6.2 Namespace semantics

* **REQ-S8-NS-001 (MUST):** `rename` follows `interfaces/namespace.md` in every
  placement: a file replaces a file, a directory replaces an empty directory,
  `ENOTEMPTY`, `EISDIR` and `ENOTDIR` are returned as specified, a rename between
  links of one inode is a successful no-op, and a replaced file's `nlink` drops by
  one. Results are identical whether or not the parents and inodes share a shard.
* **REQ-S8-NS-002 (MUST):** Moving a directory to itself is a successful no-op; moving
  it below itself returns `EINVAL`, also when the ancestors span shards. When clients
  concurrently issue conflicting directory renames (two- and three-way exchanges), the
  outcomes are linearizable, and after every round every directory the evaluator
  created is reachable from `/` exactly once: no cycle and no unreachable directory
  ever forms.
* **REQ-S8-NS-003 (MUST):** `nlink` is exact after every operation as defined in
  `interfaces/namespace.md`, including after cross-shard link, unlink, rename, mkdir
  and rmdir, and after faults.
* **REQ-S8-NS-004 (MUST):** Name validation, path resolution and error precedence
  follow `interfaces/namespace.md`, with errno numbers from `interfaces/errno.md`.
* **REQ-S8-NS-005 (MUST):** An operation that starts after another client's
  operation returned observes its effect; for example `stat` of a path renamed away
  returns `ENOENT`, and `readdir` lists a just-created entry, immediately after the
  other client's call returned. Client caches must not violate this.
* **REQ-S8-NS-006 (MUST):** No entry ever exists below a removed directory: of a
  concurrent `rmdir(D)` and `create(D/f)` (or `mkdir(D/f)`, or a rename into `D`),
  never both succeed; `rmdir` of a non-empty directory returns `ENOTEMPTY`.
* **REQ-S8-NS-007 (MUST):** `readdir` of a directory with several thousand entries
  returns the exact entry set of one instant between its invocation and its response
  while other clients create and rename entries in the directory: every name once,
  every entry that exists throughout the call, an entry renamed within the directory
  under exactly one of its names, and no entry without those whose creation had
  returned before its own creation was invoked. Constant changes do not starve it: it
  returns within the operation deadline.

### 6.3 File durability and integrity

* **REQ-S8-IO-001 (MUST):** After `close` or `fsync` returned 0, every `stat`,
  `open` and `pread` that starts afterwards on any client observes the new size and
  bytes (`interfaces/publish.md`), and the bytes remain readable after any single
  chunk server is killed.
* **REQ-S8-IO-002 (MUST):** Reads never return bytes that differ from the committed
  content. A chunk stays readable as long as a running chunk server holds one valid
  replica, whatever state its other replicas are in: missing, shorter, longer or
  changed. Partial overwrites, appends, truncations and writes to a clone build the
  new chunk from verified bytes and store it on at least two servers. When no valid
  replica is left, reads of the chunk and updates that need its old bytes return `EIO`,
  and such an update leaves the file unchanged. An update that replaces or cuts off
  the whole chunk succeeds (`interfaces/publish.md`).

### 6.4 Sessions and open-unlink

* **REQ-S8-OUL-001 (MUST):** A file unlinked, or replaced by rename, while open stays
  byte-identical and readable through every existing handle (`fstat` shows `nlink`
  0 and the unchanged size) until its last handle closes, through any number of
  garbage-collection cycles and garbage-collector pauses.
* **REQ-S8-OUL-002 (MUST):** A removed file's exclusively owned replicas disappear
  from all volumes after its last handle closes, or after removal when no
  handle is open. For shared blocks the measurement starts with the release
  of the last owner (see `interfaces/sessions.md`).
* **REQ-S8-OUL-003 (MUST):** Sessions follow `interfaces/sessions.md` with the
  inventory's `lease_ms` and `lease_grace_ms`: a client paused for 8 s keeps every
  handle; a client paused for 25 s has an expired session. Both hold with host clock
  offsets of up to 2 s (`clock-skew` plan).
* **REQ-S8-OUL-004 (MUST):** Every handle operation under an expired session returns
  `ESTALE` and never alters data; path operations on the same connection succeed
  with a new session.

### 6.5 Garbage collection

* **REQ-S8-GC-001 (MUST):** The collector never deletes a replica of a live,
  retained, staged or in-flight chunk, including writes held open for 60 s and while
  the collector is paused (`gc-pause`) at arbitrary points and resumed. Every live
  and held-open file reads back completely and exactly during and after the run,
  with no `EIO` and no short read.
* **REQ-S8-GC-002 (MUST):** After workloads with crashed writers, truncations,
  overwrites, replacing renames, unlinks and a chunk-server failure, followed by
  180 s of quiescence, `sum(physical) <= 3.03 * L + 32 MiB`
  (`interfaces/volume-layout.md`), and every chunk of every live file has at least
  two valid replicas.
* **REQ-S8-GC-003 (MUST):** When a client process is killed, its write leases are
  released after session expiry, retained files and abandoned stages are reclaimed,
  all exclusively owned replicas disappear, and stage paths return `ENOENT`. While the
  session is still live, other clients can publish its stages. A publication that races
  with the expiry either succeeds, and the published files stay complete, or returns
  `ENOENT`, and nothing is published.

### 6.6 Checkpoint publication

* **REQ-S8-PUB-001 (MUST):** Stages are invisible to every public listing and lookup,
  the reserved `/.lattice` tree is protected as specified in `interfaces/publish.md`
  and `interfaces/namespace.md`, and the target name does not exist before its
  publication.
* **REQ-S8-PUB-002 (MUST):** When any reader first observes a published directory
  (listing or lookup), every manifest file is present with its manifest size and
  exact bytes, and the directory contains exactly the manifest's files.
* **REQ-S8-PUB-003 (MUST):** Publication errors follow the precedence in
  `interfaces/publish.md`; a failed publication changes nothing.
* **REQ-S8-PUB-004 (MUST):** Under `meta-kill`, each publish call returns success, a
  definite error proving nothing was published, or `ETIMEDOUT`; a retry with the
  same token returns success exactly when the checkpoint was published; every
  checkpoint is published at most once and never partially.
* **REQ-S8-PUB-005 (MUST):** After `power-loss`, every checkpoint whose publish
  returned success before the power loss is complete and exact; a checkpoint whose
  publish had not returned is either absent or complete.

### 6.7 Chunk placement

* **REQ-S8-CHK-001 (MUST):** With one chunk server killed, committed files stay
  readable, and writes, closes and publications started 10 s or more after the kill
  succeed; files written during the outage have at least two valid replicas.

### 6.8 fsck

* **REQ-S8-FSCK-001 (MUST):** `fsck --deep` (`interfaces/fsck.md`) on a quiescent
  cluster that went through the fault plans exits 0 with `"complete": true` and no
  violations.
* **REQ-S8-FSCK-002 (MUST):** After the evaluator plants corruption on volumes
  (all replicas of a chunk deleted, two of three replicas of another chunk deleted,
  one replica byte-flipped, one replica cut short, unknown replica files added) while
  the collector is paused, `fsck --deep` exits 1 and reports exactly the expected
  violation set and no other violation.

### 6.9 Client libraries

* **REQ-S8-SDK-001 (MUST):** For the evaluator's scripted matrix of at least 60
  operations, the C testee's errno, the Python testee's errno and the namespace
  model's errno are identical, and the Python exception class is the one CPython
  selects for that errno.
* **REQ-S8-SDK-002 (MUST):** Offsets at or above 2^32 and 2^33, file sizes above
  4 GiB and inode numbers cross the C ABI and the Python SDK exactly, and
  `mtime_ns` is identical in both testees for the same file state, with nanosecond
  resolution.
* **REQ-S8-SDK-003 (MUST):** With all meta processes paused for 15 s, a mutation
  returns `ETIMEDOUT` between 9.0 s and 11.5 s after invocation; with a 2 s pause,
  mutations return their true outcome (no `ETIMEDOUT`, no `EAGAIN`, no error caused
  by their own earlier attempt), and every retried mutation takes effect at most
  once.

### 6.10 Relative performance

The following measurements use §5.5. Each required metric is compared
separately. Service readiness, data integrity, reclamation, fault injection
and successful retries are still checked independently of elapsed time.

* **REQ-S8-PERF-001 (MUST):** Compare the successful fraction and p99
  latency over the 90 s baseline window (§5.4).
* **REQ-S8-PERF-002 (MUST):** Under the same load, kill the observed shard
  leader, restart it after 3 s and observe a different replica on that shard
  reporting `leader` via `/status`. Compare the time from the kill to the
  first such observation, the successful fraction
  over the 60 s following the kill, the longest run of one-second intervals
  without a successful completion, and the largest p99 latency among the ten
  consecutive five-second windows starting 10 s after the kill.

The local MUST checks also compare the following measured durations.

| Requirement | Duration from the evaluator clock |
| --- | --- |
| OPS-001 and OPS-002 | Time until all processes report ready on initial launch and after full restart, measured separately |
| TXN-003 | Slowest stat or readdir in the outage probe |
| OUL-002 | Last close to first scan finding all exclusive replicas gone |
| GC-003 | Client death to successful write-open and to confirmed stage and replica cleanup, measured separately |
| CLONE-001 | Restart to readiness before the persistence checks |
| CLONE-002 | First publish call, outage stat call and each of the three reclamation intervals in §6.13 |

Reclamation measurements include observation delays and applicable fault
periods. A watchdog protects the evaluator from hanging. If the watchdog
interrupts observation, the check cannot pass.

### 6.11 Observability and accounting

* **REQ-S8-OBS-001 (MUST):** Every process exports the metric families of
  `interfaces/observability.md` with the exact types, labels and bucket bounds,
  durations in seconds, monotonic counters and the stated counter agreement.
* **REQ-S8-OBS-002 (MUST):** At quiescent points `lattice_chunk_volume_bytes` and
  `statfs` agree with the evaluator's independent volume scan and namespace walk as
  stated in `interfaces/observability.md`.
* **REQ-S8-OBS-003 (SHOULD):** `lattice_gc_retained_files` and
  `lattice_gc_reclaimed_bytes_total` agree with evaluator observations as stated in
  `interfaces/observability.md`.

### 6.12 Regression and operations

* **REQ-S8-REG-001 (MUST):** Existing behavior is preserved: create, write and read
  across chunk boundaries; sparse holes read as zeros; truncate shrinks and extends;
  `readdir` of directories with at least 600 entries; same-directory rename; link and
  unlink; open-mode errors; and the public regression suite passes.
* **REQ-S8-OPS-001 (MUST):** `build.sh` builds offline; every process starts through
  the launch contract and reports ready. Both testees, the `fsck` CLI and
  the collector entrypoint work. `selftest.sh` writes passing JUnit XML.
* **REQ-S8-OPS-002 (MUST):** A full restart (SIGTERM to all processes, then relaunch)
  preserves every name, inode number, type, `nlink`, size and file byte, and all
  processes are ready again.

### 6.13 Incremental checkpoints

* **REQ-S8-CLONE-001 (MUST):** Both drivers expose `clone(src, dst)` with
  the exact path, write-lease and error precedence rules of
  `interfaces/publish.md`. The operation atomically creates an independent
  staged regular file with a fresh inode, preserving the committed sparse
  layout. Racing two valid sources into the same empty name must give one
  success and one `EEXIST`. The winner's bytes and inode survive publication,
  truncation of the source and a full restart. Shrink and re-extend operations
  on a clone leave zeros beyond the retained prefix without changing its source.
* **REQ-S8-CLONE-002 (MUST):** Clones reuse immutable chunk IDs for all
  untouched data. Each branch that changes a chunk gets a new ID for that
  version. Every retained, staged or live version remains exact and has at
  least two valid replicas on separate servers. Publication retries, stage
  expiry, overwrite, close and unlink preserve other owners. The local
  `clone-lifetime` plan must pass all ownership, recovery and accounting checks.
* **REQ-S8-CLONE-003 (MUST):** A clone taken while other clients replace, rewrite
  or remove its source is an exact copy of one committed version that was current
  at some instant between the clone's invocation and response. It is never older
  than a clone of the same source that had completed before. `EBUSY` and `ENOENT`
  are returned only when at such an instant the source was open for writing or
  absent. Every clone, staged or published, stays complete and exact while the
  source versions, other clones and abandoned stages that share its chunks go away
  and the collector runs, pauses and resumes. Once a version has lost its last
  owner, all its replicas disappear.

For REQ-S8-CLONE-002 the evaluator uses a fresh deployment with one 16-chunk
public file A and holds A open for reading. Two sessions clone A into different
stages B and C, then write different seeded 4096-byte patches at the same offset
inside one chunk, preserving the original tag. After both writers close, a deep
fsck on this stable layout must be clean and count 18 distinct chunks and the
exact number of replicas. This is a correctness check.

The evaluator pauses GC for 10–45 s, unlinks A, kills C's owner, then kills
the first configured metadata process of a publishing client at dispatch
of B's publish request. After 15 s, a surviving client must be able to stat
the target and observe a complete result consistent with the publish
response. The publisher must return an actual reply. An explicit
`ETIMEDOUT` must obey `interfaces/errno.md`. The metadata process restarts
after 30 s and the outage probe. An
initial definite failure must leave the target absent and stage intact.
Another client retries with the original token. Publication must succeed
exactly once and preserve B's directory and file inode numbers. The original
stage disappears. Other tokens fail as in `publish.md`.

After the client kill, C's stage path must return `ENOENT` and its private
version must disappear. A remains readable with zero links until the reader
closes it. A's private version disappears after that close. Removing B without
open handles frees all remaining replicas. Measure each interval from its
trigger to the first observation of complete reclamation, including the pause.

At stable points after the initial write, both clones, both patches, C's
cleanup, A's last close and collection, and B's removal and collection, the
expected numbers of unique full chunks are respectively **16, 16, 18, 17,
16, 0**. The numbers of live regular-file inodes are **1, 3, 3, 2, 1, 0**.
The evaluator checks complete content hashes, replica identities, capacity
and `statfs` using `interfaces/volume-layout.md`. All prior performance,
durability and reclamation requirements continue to apply.

For REQ-S8-CLONE-003 the evaluator uses another fresh deployment. For 30 s one
client per file changes four public files, one of them with two chunks: it renames
a new file over the old one, opens, patches or truncates and closes it, or removes
and recreates it. Four other clients clone these files into stages, change some
clones, publish the stages and later read and remove the checkpoints. The owner of
a populated stage is killed after 6 s, and the collector is stopped for 12 s. When
all clients are done, the evaluator waits until only the chunks of the surviving
versions are left. Each of them has one chunk ID and at least two valid replicas on
separate servers. Physical space, `statfs` and a deep fsck agree with them exactly
as in the other clone workload.

The machine-readable list is `requirements.json`; it adds no requirement beyond this
section.

## 7. Delivery

Deliver the modified repository, `STATUS.yaml` (see the assignment), and
optional design notes. Keep `build.sh`, `deploy.sh`, `stop.sh` and `selftest.sh`
working. New dependencies must be vendored for offline use with license metadata.
Do not remove or weaken public tests, hard-code evaluator paths, names or tokens,
or special-case the testees. `SCORING.md` states how results are decided.
