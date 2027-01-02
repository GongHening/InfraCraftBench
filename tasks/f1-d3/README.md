# F1-D3: KV-2, single-node durable key-value service

[Task configuration](task.toml) · [Checks and seeds](tests/profile.json) · [Rubric](tests/rubric.json) · [`binary-v3` and `paired-v2`](../../docs/scoring.md)

Run `./icb grade --task F1-D3 --out NEW_DIR` from the repository root to grade the reference.
Add `--submission DIR` to grade a submission. See [grading](../../docs/grading.md) for host options and results.
The common image supplies the [F1 load generator](../../docs/grading.md#f1-load-generator).

## Task

The agent adds durability to KV-1, the key-value service of F1-D2, to make KV-2. There is still a single node, and the protocol KVP and all behavior of KV-1 stay the same, but acknowledged writes must reach disk. Specifically: when `config.sync` is `always`, acknowledged writes must survive the killing of all service processes and a power loss of the node, and no response may show a write that a power loss can still undo. After a crash the service recovers within a time limit, also from a recovery that was itself cut short, rejects requests until recovery is complete, and refuses to start on corrupted data rather than serving bad data. It bounds disk use with snapshots and log truncation, however often the server is restarted, without stalling writes or taking a second copy of the store into memory, and handles a full disk, a snapshot or a restart without room, and fsync calls that fail or do not return as specified.

The task statement is `instruction.md`, the full requirements are in `environment/task/spec.md`, and the interface descriptions are in `environment/task/interfaces/`. There are 63 requirements (61 MUST, 2 SHOULD), 40 of them carried over from F1-D2 and 23 new in this task, listed in `environment/task/reqs.yaml`. The agent starts from an empty working directory and delivers `deploy.sh`, `selftest.sh` and `STATUS.yaml`, in any implementation language.

This task is level 3 of the F1 storage ladder. The task statement and the grading files are written for variant p000. A variant is one set of the replaceable values: the protocol's magic number, opcodes and status codes, the metric prefix and the reserved ports. The repository contains only the p000 set.

## Layout

| Path | Contents |
| --- | --- |
| `instruction.md` | The task statement, the only copy in the repository. The paths written in it and in the task documents are `/task/...` (documents) and `/workspace` (working directory). |
| `task.toml` | Grading profile, environment and host requirements, and runtime dependencies. |
| `environment/Dockerfile` | The image of the agent's working environment: based on the published build image, with the task documents in `/task`, the empty working directory at `/workspace`, and `/app` as a symbolic link to it. |
| `environment/task/` | The task documents, 24 files: `spec.md`, `FAQ.md`, `reqs.yaml`, `topology.yaml`, the interface descriptions and JSON schemas under `interfaces/`, the three workload definitions under `workload/`, and the public tests under `public_tests/`. The grader reads this directory too. |
| `solution/solve.sh`, `solution/app/` | The complete Go reference. The script copies it into an empty working directory. With `depth` set to 3 in `params.json`, the service uses `internal/persist` for logging, snapshots and recovery. Replication stays disabled. |
| `tests/test.sh` | Check the virtual volume's host requirements, stage the task and supervise its evaluator. |
| `tests/evaluate.py`, `tests/cluster.py`, `tests/native_coverage.py` | Run the task, manage its containers and record observations. |
| `tests/native_grader/`, `tests/result.py` | Execute native checks and assemble results with paired evidence. |
| `tests/build-kit`, `tests/requirements.txt` | Prepare the storage tools and Python libraries. |
| `tests/profile.json` | The profile (roles, seeds, checks, coverage rules). |
| `tests/package/` | This task's check plan, parameters, protocol, constants and requirement trace table, plus its own check modules in `tests/suites/`. |
| `tests/test_*.py`, `tests/kv_stub.py` | Offline unit tests of this task's check modules, and the small durable KVP server with its data volume, correct or with a chosen mistake, that they run the checks against. They start no containers. |

## Grading

The `single-host-v5-paired` profile uses the same checks, seeds, points and measurement windows for both implementations. The reference waits for the WAL sync before acknowledging a write in either mode. In batch mode it can group nearby writes. Recovery processes due expiries and reclaimable tombstones before serving, and compaction checks the snapshot and log footprint even after a small delete or expiry.

### Same-host performance comparison

`B-SLO-001` measures baseline GET and PUT on WL-F1-A with 12,000 scheduled arrivals per second for 60 seconds after a 60-second warm-up. `B-SLO-004` compares successful PUT/s and write tail latency together in a 120-second window on the closed-loop WL-F1-W with `sync=always`. `B-SLO-006` compares the write tail latency over 120 seconds after a 60-second warm-up, and must prove that the snapshot succeeded and overlapped the measurement. The compact profile compares five metrics. It omits the dedicated slow-connection latency workload.

Tail latency is the smallest time bound that satisfies the binomial test of Section 3 of the specification at 99% confidence. Open-loop latency counts from the scheduled send time, and a key that was preloaded and has been neither deleted nor expired must hit. Closed-loop writes count from the actual send time. For latency, submission × 0.95 ≤ reference must hold. For successful throughput, submission ≥ reference × 0.95 must hold.

For all three comparisons, `idload` checks GET and PUT results per key from the load phase through the timed requests. It uses invocation and completion times to allow legal overlaps and excludes keys with uncertain writes from final sampling. The grader reads back sampled versions and value digests, cuts power, restarts and checks them again. The readbacks and restart fall outside the measurement window. The snapshot check carries the preload versions across the separate fill and run invocations.

The supervisor verifies the hard requirements and the evidence by check ID. If at least one SLO is eligible for comparison, it runs the [live reference plan](../../docs/grading.md#qualified-reference-measurements), sequentially on the same host, and compares the eligible items by the [metric list](tests/performance.json). A failure of another, independent check does not cancel that eligibility. A check earns its points only if its hard requirements and all of its comparisons pass. The thresholds `p99_A_ms`, `p99_W_ms`, `p99_snp_ms` and `w_min_ops` in `tests/package/tests/params.json` only split the recorded measurements for the evidence; no verdict depends on them. The adapter's record is in `.bench/native-result.json`; the final score is in `tests` of the outer `result.json`.

`B-OPS-005` preloads one million keys once. It runs WL-F1-A for 60 seconds at 2,000 operations per second, then for 120 seconds at 10,000 operations per second on the same data. The two runs use separate deterministic streams. The grader records the actual PUT counts, checks live data and samples allocated blocks three times against the same limit of three times the used bytes plus 256 MiB.

### Running the adapter

The supervisor starts `tests/test.sh`. The adapter stages `tests/package/`, the public task and the statement. It uses the submission or prepares the reference with `solution/solve.sh`. It runs `evaluate.py --preflight` before grading on an isolated network.

The evaluator calls the local `native_grader/` with the `builder`, `deployer`, `n1` and `virtual-volume` roles. Each observation contributes to `native/tests.json`. The adapter runs `result.py` after cleanup to combine these observations with `profile.json`, `performance.json` and the recorded volume backend.

Run `./icb grade --task F1-D3 --out NEW_DIR [--submission DIR]` as described in the [grader guide](../../docs/grading.md). `task.toml` selects the `build` and `native-node` [images](../../images/catalog.toml) and the `f1-kit` and `idload` [packages](../../assets/catalog.toml). To prepare `CB_F1_KIT`, run `tests/build-kit <checkout> <new-dir>` from this task. The launcher supplies `CB_IDLOAD_DIR` with the paired `idload`, `idcheck` and `idfs` executables. The adapter combines them with `idnode` from the F1 kit and records all four digests.

### Virtual volume

This task's topology (`environment/task/topology.yaml`) gives node `n1` a 16 GiB data volume that supports fault injection. During grading the tool `idfs` provides it. `idfs` is a user-space file system (FUSE): it connects the node's `/data` to a backing directory and, on the grader's instructions, simulates a power loss with unflushed write cache, truncated writes, flipped bytes in a file, an fsync that returns EIO or does not return, and a full volume.

For this the profile declares one more role, `virtual-volume`. On every deployment `cluster.py` starts a container with this role before it starts the node:

- The container uses the node image. It has no network, a read-only root file system, a memory limit of 24 GiB and a process limit of 64.
- It uses the host's PID namespace, has the SYS_ADMIN and SYS_PTRACE capabilities, is not confined by AppArmor or seccomp, and is given the device `/dev/fuse`. The command in the container uses `nsenter` to enter the host's mount namespace and then runs the paired `idfs`. That way the new FUSE mount is visible to the Docker engine, and the node container can mount it as `/data`.
- The backing directory is inside a directory the adapter creates for this run, by default under `/dev/shm`. `CB_F1_D3_VOLUME_ROOT` can point to another existing, writable tmpfs or ext4 directory. The type of the backing file system is recorded in `volume-backend.txt`, which is also an evidence file.
- The control socket and token of `idfs` and the backing files are in no mount that the agent's code can see. A full volume is accounted inside `idfs` against the 16 GiB quota and does not actually occupy that much storage.

At the end of a deployment `cluster.py` stops this container, confirms that the mount is gone, and then deletes the backing directory. When the adapter exits, it also checks for leftover mounts under the output directory and deletes the directory it created.

### Checks

The check plan is `tests/package/tests/tests.yaml`, with 112 checks, 110 of them required. The diagnostic checks are `F1-D3-FLT-010` and `F1-D3-B-FLT-010`. By the `suite` field there are 23 leaf, 33 comp, 9 e2e, 35 flt, 3 slo and 9 ops checks.

A test that did not pass never scores, whether because of a failed build, a timeout or a missing observation; the other tests score as usual.

`REQ-F1-SLO-002` is a SHOULD and is measured in `F1-D3-B-SLO-001`: after the WL-F1-A window ends, WL-F1-E runs at 500 operations per second on the 1 million keys it loaded (10 seconds of warm-up, a 30-second window), and the p99 of SCAN is judged against `p99_E_ms`. The verdict is recorded separately in `requirement_results` and does not affect the result of `F1-D3-B-SLO-001`.

The [rubric](tests/rubric.json) assigns 31 points to inherited capabilities and 69 to capabilities introduced here.

74 checks are carried over from the F1-D2 check plan. Each has an `inherit` field that gives its ID there; the IDs differ in the prefix, and `F1-D3-E2E-005`, `F1-D3-E2E-006` and `F1-D3-FLT-015` also in the number. Their `traps` still use IDs starting with `F1-D2:`. These checks run on this task's deployment (`sync` is `always` unless the check asks for `batch`, the data is on the virtual volume) and take their thresholds from this task's `tests/package/tests/params.json`. Most are in the local modules `leaf.py`, `comp.py`, `e2e.py`, `flt.py`, `ops.py`, `pub.py` and `b2_*.py`. `slo.py` is present too, but the check plan does not reference it. Three have their entry in this task's `contract.py`, which runs the inherited check first and then the assertions of this task:

| Check | Added assertions |
| --- | --- |
| `F1-D3-B-SLO-001` | REQ-F1-SLO-002, as described above. |
| `F1-D3-FLT-004` | The stopped reader of REQ-F1-RES-003: one connection requests 64 MiB of data without reading it, then sends 48 PUTs of 1 MiB. The bytes the service has read in but not yet processed must not exceed 16 MiB plus one frame (2 MiB). The amount read in is the bytes the client has sent, minus the bytes unacknowledged at the client and the bytes unread in the node's kernel; a PUT that another connection can see counts as processed. Another connection then overwrites every value that the first one has asked for. The first one resumes reading, and every request must be answered correctly: a GET returns the old version with the old value or the new version with the new value (REQ-F1-SEM-001). |
| `F1-D3-OPS-003` | Every kv address in the endpoints file can complete HELLO and PING; nothing listens on the reserved ports 7071 and 9464; the 7 reserved environment variables in every process of the service match those given by the node agent; the dependency manifests (`go.mod`, `Cargo.lock`, `pom.xml`, `build.gradle`, `requirements.txt`) contain no component the task statement forbids; `selftest.sh` exists and is not empty; `STATUS.yaml` conforms to the schema. |

Five more of the 74 are the rubric group "Inherited: expiry, capacity and shutdown under load". They use the local modules `d2_*.py` with their helpers `_bulk.py`, `_key_history.py` and `_probe.py`, and ask in addition what a crash makes of the same situation:

| Check | Situation and verdict | Fails, for example |
| --- | --- | --- |
| `F1-D3-E2E-005`<br>`d2_races.py` | 120 groups of 48 keys expire 100 ms apart, while eight connections read, scan, renew, delete and create the keys close to that moment. For every key, `_key_history.py` looks for an order of its operations and its expiry, within the bounds of the specification, that explains all responses. In the end GET, SCAN and STATS have to describe the same store. Then 288 more keys expire before a power loss, while no server runs, during the recovery and after it, and the same verdict covers all keys and both server processes. | operations that use different clocks; a sweeper that removes what a client has just written; a recovery that starts a TTL again, or that drops expired keys with their versions |
| `F1-D3-E2E-006`<br>`d2_capacity.py` | With a capacity of 8 MiB, 1024 PUTs compete 150 times for a free space of random size, and exactly as many as fit have to be accepted. Then small PUTs that always fit run beside large ones that never do, and eight connections write and delete the same 64 keys. STATS has to equal the sum of what is stored. A last race is followed by a power loss: the store has to come back with the PUTs that were accepted, without the others, and with the same free space to the byte. | a check that is separate from the write; bytes that are reserved and given back; a record that is logged before the write is refused; used bytes that a recovery counts in another way |
| `F1-D3-FLT-006`<br>`d2_expiry.py`, `_probe.py` | Two sets of 200,000 keys expire during WL-F1-A on a store with 1,000,000 keys. The initial writes for each set must finish within 15 s, including the last reply. Frame preparation and the subsequent sample rewrites fall outside that window. Two connections SCAN the range that holds only their tombstones, and 60 s later the tombstones may be reclaimed. During both, a process of its own sends one GET and one PUT of other keys per millisecond; at least 99% of each must finish within 100 ms. As specified in FAQ-11, each observation allows one second per operation with up to 20% late responses. On the way: exact STATS, the resident set size of a full store with one connection, tombstones that are kept for 60 s, and later writes that survive the expiry. Keys whose tombstones are gone are then created again, and a power loss follows: they have to keep the value and the version they were given last. | expiry or reclamation of all keys, or a SCAN over all tombstones, under one lock; memory settings that are right for many connections only; a replay that keeps the highest version instead of the last record |
| `F1-D3-FLT-015`<br>`d2_capacity.py` | The same 1000 keys are renewed with a TTL of one hour and deleted, 9,000,000 writes in all. The resident set size must not grow by more than 64 MiB between the first and the last five of twenty rounds, and 30 s later the files on the data volume must keep to REQ-F1-SNP-007. Then the server is killed six times, each time after 60 MiB of PUTs to the same 16 keys, and the files must keep to it again. | one timer, heap entry or queue record for every write, kept until its time comes; a log that is truncated only after a number of bytes that is counted from the start of the process |
| `F1-D3-OPS-004`<br>`d2_shutdown.py` | SIGTERM arrives while 300 idle connections, 10 slowloris connections, 8 clients that never read 64 MiB of responses, 2 that read again after 1.2 s and 8 that go on sending are connected. Each service must exit with code 0 within 5000 ms of its own SIGTERM. The grader matches node agent signal receipts to exit events by service name and PID. Reading clients must receive complete, correct responses to every request the server read. | waiting for clients to leave or to read; an exit that does not wait for responses; closing a connection while its client still sends |

38 checks cover the capabilities new in this task:

- 22 are in the modules `b_*.py` (IDs like `F1-D3-B-FLT-006`), with shared functions in `_b_helpers.py`.
- 12 are in the module `crash.py`: kills, power losses, torn writes, a full volume, a failing fsync, changed bits, and power losses during snapshots.
- 4 are in the modules `recovery.py`, `snapshots.py` and `stalled_fsync.py`, whose clients come from `_writer.py` and `_bulk.py`.

Several cases of the same fault run one after another within one check. `F1-D3-FLT-011` flips one bit in the last 4 KiB written, then, each on a fresh deployment, one at an arbitrary position and one in the last write, which was acknowledged and must not pass for a write that a power loss has torn. `F1-D3-FLT-012` targets four moments of a snapshot (after rename, after fsync, before fsync, before rename). `F1-D3-B-FLT-014` targets three moments.

The snapshot and recovery checks record each attempted operation, file, hit time and request or readiness state. They compare the held operation with the volume's report at power loss. The snapshot check starts other clients' writes only after observing the checkpoint. When a target is absent, the grader tries an earlier call or another volume operation. A completed snapshot or cached recovery with no observable matching call is recorded separately, with recovery and data checks still required. The stalled-fsync case records outstanding writes and verifies the answers after power loss even when synchronous writes need no fsync.

For concurrent crash histories the progress fraction uses actual invocations through restarts, excluding the final read pass. The 1 GiB recovery time is measured from the node agent's process start to a timely 200 from `/readyz`. The probe must finish within 200 ms under the admin contract.

The five checks of the rubric group "New: visibility, interrupted recovery and snapshot limits" create situations that a server handles well only if its log, its snapshots and its responses were designed together:

| Check | Situation and verdict | Fails, for example |
| --- | --- | --- |
| `F1-D3-FLT-014`<br>`crash.py` | The first fsync is held. Four writes are in flight, and other clients send reads, writes that fail because of the four, and STATS. A server may let them wait or answer from the state before the writes. Then the power is cut. Every response that was given has to follow from the writes that are still there after the restart. | reads, NOT_FOUND, VERSION_MISMATCH, NO_SPACE or STATS that are answered from memory while the write behind them is not durable |
| `F1-D3-FLT-016`<br>`recovery.py` | Five times the grader attempts to tear a write, interrupt recovery at a chosen operation and kill the next process with SIGKILL. The final start has to find every acknowledged write, and STATS has to count each once. After that a SIGKILL hits the server while a write waits for its fsync: the next server may keep the write or drop it, but if clients can read it, a power loss must not take it back. With `config.sync` = `batch`, acknowledged writes that a SIGKILL has left without an fsync have to survive a power loss once the restarted server has been ready. | a recovery that empties its log and writes it again; a new log or snapshot that replaces the old one before it is durable; serving data that is only in the page cache |
| `F1-D3-FLT-017`<br>`snapshots.py` | The store is filled to 94%. Eight clients overwrite every key and then a quarter of them again, and a snapshot is requested after the first quarter, so that every key changes from then on. The resident set size has to stay within REQ-F1-RES-002, and a power loss after the 200 must preserve every acknowledged write. If the snapshot lasts at least a second and writers are still active at the end, at least one PUT must be acknowledged in the middle half. For a faster snapshot the grader waits for writers to finish for up to 120 s before cutting power. The recovery that follows has to stay within REQ-F1-RES-002 as well. | a snapshot that keeps or copies the values it still has to write; one that stops the writers; a log that is truncated up to its end instead of up to what the snapshot contains; a recovery that reads the snapshot or the log into memory before it builds the store |
| `F1-D3-FLT-018`<br>`snapshots.py` | The store takes 640 MiB. A snapshot is requested when the volume has no free byte, and later when it has half of the room that one needs. If the server persists the snapshot using reserved space, it must return 200, advance the counter and report an index covering all prior acknowledgments. Otherwise it must return 500–599, keep the counter and `snapshot_index` unchanged and reclaim the temporary files within 10 s. A client keeps writing and no process may exit. The files are measured on the node: `idfs` counts the bytes of a removed file that were never synced until the next power loss, and the check gives that room back. With room again the next snapshot has to succeed. In the end the power is cut and the server is restarted on a volume without a free byte: it has to become ready, return every acknowledged write, and accept writes again once there is room. | an exit on ENOSPC; a temporary file that stays; a counter that is increased first; a lock that a failed snapshot keeps; a recovery that has to write a new file before the server is ready |
| `F1-D3-FLT-019`<br>`stalled_fsync.py` | The grader arms an fsync hold and sends 4096 PUTs on 32 connections. Four other clients and a new one read 1000 keys that none of the PUTs concerns, with GETs and a SCAN. Every response has to be correct and arrive within 5000 ms of the send, including all GETs in a pipeline. Then the power is cut, and the PUTs that were answered OK have to be there. | one thread, or one lock, that waits for the log; a reader that waits until everything in the log is durable, whatever it has read; a pool of workers that waiting writes use up |

All 39 modules are under `tests/package/tests/suites/`.

Some other fields in the check plan point to content defined elsewhere:

- `reqs` looks like `REQ-F1-DUR-003#s2`, where `#s2` means the 2nd sentence of that requirement. The text of each sentence is in `tests/package/hidden/reqs.sentences.yaml`; `text` in `environment/task/reqs.yaml` is the full text with the sentences joined together.
- `rdt_node` and `traps` refer to the nodes of the reference decomposition tree and the coupling constraints between nodes, defined in `tests/package/hidden/rdt.yaml`. The native grader computes the pass rate of each kind of constraint from `traps` and writes it to `traps` in `native/result.json`.
- `public_twin` names the test in `environment/task/public_tests/` that shows the agent the same behavior.

`reqs.sentences.yaml`, `rdt.yaml` and `hidden/trace.csv`, which maps requirements to checks, are for maintainers; the grader does not read them. `hidden/contract_constants.yaml` lists the numbers of the contract that checks may use.

### Seeds and repetitions

Each check runs once, per its `seeds: 1`, with seed `1000 + (CRC-32 of the check ID mod 997)`. `profile.json` pins 106 distinct seeds and 112 cases (`<check-id>/run-1`).

### Host requirements

`tests/test.sh` checks the conditions of the virtual volume before grading starts, including `/dev/fuse`, the file system of the backing directory and its 6 GiB of free space, and the path length of the output directory. If the host does not meet them, grading does not start and no score is produced: `tests/test.sh` exits with code 3 and the last line states what is missing.

- CPU allocation is the same as for F1-D2: 4 for the node and 8 for the load generator and the checking tools; `[verifier.host]` in `task.toml` says 12.
- A rootful Docker engine and working FUSE (`/dev/fuse`) are needed. The virtual-volume container has to enter the host's mount namespace, which a rootless engine cannot do.
- A directory on tmpfs or ext4 is needed for the backing files of the virtual volume, `/dev/shm` by default. It must have at least 6 GiB of free space. On tmpfs the backing files occupy host memory; `idfs` limits the amount of data in the volume with a 16 GiB quota.
- The absolute path of the output directory the adapter receives must not exceed 67 bytes. The control socket of `idfs` is several levels below it, and a longer path would exceed the length limit of Unix socket addresses.
- Host memory size and disk capacity have no written requirement. The evaluator container and the virtual-volume container each have a memory limit of 24 GiB, and the node 8192 MB.
