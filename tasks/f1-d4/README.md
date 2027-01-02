# F1-D4: KV-3, three-replica highly available key-value service

[Task configuration](task.toml) · [Checks and seeds](tests/profile.json) · [Rubric](tests/rubric.json) · [`binary-v3` and `paired-v2`](../../docs/scoring.md)

Run `./icb grade --task F1-D4 --out NEW_DIR` from the repository root to grade the reference.
Add `--submission DIR` to grade a submission. See [grading](../../docs/grading.md) for host options and results.
The [shared F1 package](../../docs/grading.md#f1-load-generator) supplies the load generator, history checker and fault volume.

The verifier profile is `single-host-v5-paired`. Each of the 118 required checks earns its assigned points once. The 2 diagnostic checks have no weight.

## Task

The agent implements KV-3, a key-value service with several replicas. The data is held on three members at once. When any one member crashes, loses power, is cut off by the network or becomes slow, the service stays available, acknowledged writes are not lost, and the behavior as a whole stays linearizable. A client can connect to any member, and the service directs the request to a member that can handle it. Writes can carry a client session: when a client does not know the outcome and resends the same write, it does not take effect twice. Operators can add, remove and replace members and transfer the leader online. The binary protocol KVP that clients use, and all requirements of the previous level, KV-2 (single node, durable), stay the same.

The task statement is `instruction.md`, the full requirements are in `environment/task/spec.md`, and the interface descriptions are in `environment/task/interfaces/`. There are 70 requirements (68 MUST, 2 SHOULD), listed in `environment/task/reqs.yaml`. The agent starts from an empty working directory and delivers `deploy.sh`, `selftest.sh` and `STATUS.yaml`, in any implementation language.

This task is level 4 of the F1 storage ladder; the previous level is F1-D3. The task statement and the grading files are written for variant p000. A variant is one set of the replaceable values: the protocol's magic number, opcodes and status codes, the metric prefix and the reserved ports. The repository contains only the p000 set.

## Reference implementation

Both the reader and writer of [Raft term and vote records](solution/app/internal/raftlog/hardstate.go)
use the 68-byte HST5 format. The vote has an end marker and the checksum has a separate trailing
marker. A zero at the end of a valid checksum cannot by itself identify a torn write. Recovery
atomically upgrades a verified HST4 file. It reports corruption for an ambiguous damaged HST4
tail because rolling back a durable vote would be unsafe.

[Snapshot capture](solution/app/internal/replica/apply.go) requires a successful read barrier
for an explicit request and waits for the applied state. Installing a snapshot invalidates
older cursors. Log synchronization covers the writes already queued at the barrier. Later
appends do not prolong it, and errors prevent compaction.

The reference can obtain a read index from the leader for a follower's snapshot request.
For GET and SCAN it checks the leader's term and combines the read time with the replicated
clock to filter expired entries. An earlier conditional write that may still affect an
expired key must settle before that decision. Duplicate session requests return the cached
result without extending the retention period. When a full volume prevents new writes,
a read barrier lets the server consult retained session outcomes before refusing a retry.

Raft commits through each configuration change separately. It recalculates the durable
quorum for the suffix with the new voters. A removed member stops receiving log entries,
drops its in-memory database and session table, and keeps a durable prefix for rejoining.

## Layout

| Path | Contents |
| --- | --- |
| `instruction.md` | The task statement, the only copy in the repository. The paths written in it and in the task documents are `/task/...` (documents) and `/workspace` (working directory). |
| `task.toml` | Grading profile, environment and host requirements, and runtime dependencies. |
| `environment/Dockerfile` | The image of the agent's working environment: based on the published build-and-node image, with the task documents in `/task`, the empty working directory at `/workspace`, and `/app` as a symbolic link to it. |
| `environment/task/` | The task documents, 26 files: `spec.md`, `FAQ.md`, `reqs.yaml`, `topology.yaml`, `single-host.md`, the interface descriptions and JSON schemas under `interfaces/`, the four workload definitions under `workload/`, and the public tests under `public_tests/`. `single-host.md` explains how the nodes' data volumes and the various faults are implemented during grading. The grader reads this directory too. |
| `solution/solve.sh`, `solution/app/` | The Go reference solution and its self-test. The starting working directory is empty, so `solution/app/` is the complete reference solution, and `solve.sh` copies it to the target directory. |
| `tests/test.sh` | The adapter's entry point. The adapter is this task's own grader, that is, this set of files under `tests/`, started by the supervisor in the grader image. |
| `tests/materialize.py` | Copies the grading package into the in-memory file system of this run and replaces the placeholders with the hidden marker (see "What the adapter does"). |
| `tests/native.py` | Runs the native grader (`Grader` in `tests/native_grader/run.py`) and adjusts the nodes' data volumes, node addresses, container labels, run records and seed scheduling (see "Changes to the native grader in this task"). |
| `tests/normalize.py` | Turns the native grader's ledger, matched against the profile, into the `result.json` that the supervisor reads, one row per check. |
| `tests/bin/docker` | A wrapper for the `docker` command, first in `PATH` only while the native grader runs: it adds this run's label to the build container and passes every other call unchanged to the real Docker client. |
| `tests/profile.json` | The profile (roles, seeds, checks, coverage rules). `task.toml` also sets the grading time limit for the launcher. |
| `tests/test_grading.py` | Offline unit tests of the adapter and of this task's check modules; they start no containers. |
| `tests/package/` | Check plan, hidden material and all 41 check modules. |
| `tests/runtime/` | Recipes of the image and the grading tools: `Dockerfile`, `prepare` and `idfs.go`; see "Image and tool recipes". |

### Grading package

The grading package has 77 files. The adapter combines 50 files from `tests/package/`, 26 files from `environment/task/` and `instruction.md`.

After assembly, the files in the grading package meant for the grader side are the following.

| Path | Contents | Read during grading |
| --- | --- | --- |
| `tests/tests.yaml` | The check plan, 120 checks. | Yes |
| `tests/params.json` | Variant values, thresholds and the placeholder of the hidden marker. | Yes |
| `tests/kvp.json` | The protocol definition, identical in content to `environment/task/interfaces/kvp.json`. | Yes |
| `tests/suites/` | 41 check modules. | Yes |
| `hidden/contract_constants.yaml` | Constants used by the checks. | Yes |
| `environment/manifest.yaml` | The grading environment's description of itself, copied verbatim into the native result. | Yes |
| `hidden/meta.yaml` | Size of the reference decomposition tree, coupling constraints, design choices left to the agent and threshold parameters. | Opened only by `materialize.py`, to replace the placeholder |
| `hidden/rdt.yaml`, `hidden/reqs.sentences.yaml`, `hidden/trace.csv` | The reference decomposition tree, the sentence-by-sentence original text of the requirements, and the table that maps requirements to checks (with CRLF line endings). | No |

The "Yes" and "No" entries come from reading the code: the native grader, the check modules and the adapter open files in the grading package only by fixed names and never walk the directory. From `environment/task/`, grading reads `reqs.yaml`, `topology.yaml`, the four schemas under `interfaces/`, the workload definitions under `workload/`, and `public_tests/`.

The hidden marker is the value of `hidden` in `tests/canary.hidden.yaml`. If this value appears in a submission, grading material has reached the agent, and the static scan rejects the submission. This task's grading package does not contain the value directly: three files of `tests/package/` (`tests/params.json`, `hidden/contract_constants.yaml`, `hidden/meta.yaml`) contain the placeholder `@F1_D4_PRIVATE_MARKER@`, and only at grading time does `tests/materialize.py` replace it with the real value.

## Grading

### Fault evidence

- `FLT-008` applies bounded ENOSPC to the initial members. `RULE-DUR-003-S3` adds a spare, waits for it to catch up and removes an original follower. It verifies the committed set and faults those three volumes. `B-FLT-011` adds a power cut and checks the recovered ledger. The grader records each volume's control acknowledgments and change in ENOSPC count. A member can write entirely within reserved extents. Both successful PUT and DELETE replies must finish within 10 seconds of the final confirmed clear. DUR-003 imposes no response requirement while only a subset is full.
- `FLT-014` issues a GET while the volume holds a flush. If the hold misses, it probes writes on individual members so synchronous writes also exercise the observation. The grader abandons a blocked operation after SIGKILL and checks the recovered value and version. The GET may block. Any new value it observed must survive the cut.
- `B-FLT-012` and `B-FLT-013` select one persisted nonzero byte on a stopped member. They retry selection on other members and other extents when no byte was changed. Missing fault evidence is an infrastructure error. They check the affected member's own refusal event or data responses as well as the cluster's ledger.
- `B-FLT-005` samples each node's service RSS against the configured capacity and the KVP connections directed to that node. The 64 workload connections and one control connection all target the bound leader.
- `B-FLT-014` gates a write, a completed sync or a pending rename on the member handling a snapshot request before starting concurrent PUTs. At least one operation must remain blocked through the cut with the request outstanding. The grader checks recovery after every cut.
- `B-OPS-004` measures each node's readiness from the node agent's process start timestamp. Readiness replies must complete within 200 ms. Leader election has its own interval after readiness.
- `OPS-008` keeps the session workload running until the three rolling outages and catch-ups are complete, then drains it and checks that each outage saw PUTs.
- `FLT-034` sends a GET to the newly elected leader at least 100 ms after the original PUT acknowledgment plus its TTL. There are no intervening writes or clock shifts. `FLT-035` isolates a follower while the majority overwrites and deletes keys, then requests a snapshot on the lagging member and restores connectivity. An isolated failure can be retried after healing. Every 200 must cover the acknowledged write count and increment that member's counter. After power loss the grader checks each persisted index, reads the data and retries the original session writes. Neither the file layout nor the catch-up mechanism is prescribed.
- Availability samples record the initial member, redirects, send and completion times, status, value and version. REP-004 checks definite replies, latency and redirects. Scenarios that also exercise REP-001 independently compare GETs with successful writes and deletions, leaving a rejected write without effect.

### Same-host performance comparison

`B-SLO-001` and `B-SLO-003` use WL-F1-A to measure the baseline and slow-connection scenarios, and `SLO-005` measures WL-F1-B sent to the leader with three members. All three measurements schedule 4,000 arrivals per second and compare GET and PUT separately. `B-SLO-004` compares successful PUT/s and write tail latency over the same window on the closed-loop WL-F1-W with `sync=always`. `B-SLO-006` compares the write tail latency during a snapshot; the snapshot must succeed and overlap the measurement. That makes 9 metrics.

Paired loads check versions and complete values against the operations for the same key and re-read sampled keys after draining the writers. The membership and snapshot workload histories use the first 64 bits of SHA-256 over the complete value, including the preload and final reads. A serial session that receives an unexpected SESSION_EXPIRED fails the check.

Tail latency is the smallest time bound that satisfies the original binomial test at 99% confidence. Open-loop latency counts from the scheduled send time, and a key that was preloaded and has been neither deleted nor expired must hit. Closed-loop writes count from the actual send time. For latency, submission × 0.95 ≤ reference must hold. For successful throughput, submission ≥ reference × 0.95 must hold.

The supervisor verifies the hard requirements and the evidence by check ID. If at least one SLO is eligible for comparison, it runs the [live reference plan](../../docs/grading.md#qualified-reference-measurements), sequentially on the same host, and compares the eligible items by the [metric list](tests/performance.json). A failure of another, independent check does not cancel that eligibility. Each ID counts once at its assigned weight, and the hard requirements and the corresponding same-host comparison must all pass. Absolute speed targets are diagnostic only. The adapter's record is in `.bench/native-result.json`; the final score is in `tests` of the outer `result.json`.

### How to run

Run `./icb grade --task F1-D4 --out NEW_DIR [--submission DIR]` as described in the [grader guide](../../docs/grading.md). The launcher resolves the names in `task.toml` using the [image](../../images/catalog.toml) and [asset](../../assets/catalog.toml) catalogs. It prepares the following settings before the supervisor starts `tests/test.sh --repo <checkout> --out <empty-dir> [--submission <submission>]`.

- `CB_F1_D4_IMAGE` defaults to the `f1-d4` image (`f1-d4-image-0fe2f683`). The build of the submission, the five nodes and the deployer container all use this image.
- `CB_F1_D4_TOOLS` points to the unpacked `f1-d4-tools` package (`f1-d4-tools-v2-20261204-905a79e5`). The adapter uses only its `idnode` (node agent).
- `CB_IDLOAD_DIR` must contain the current shared `idload` (load generator), `idcheck` (linearizability checker) and `idfs` (fault-injecting volume). The adapter requires all three even when the base kit has its own copies.
- `CB_GRADE_TIMEOUT_S` defaults to 72000 unless the caller sets it. See “Grading time limit”.

The adapter also reads the following environment variables, all of which have defaults:

| Variable | Default | Purpose |
| --- | --- | --- |
| `CB_F1_D4_PYTHON` | `/usr/bin/python3` | The interpreter that runs the adapter's Python programs; it needs PyYAML and jsonschema installed. |
| `CB_F1_D4_RUNTIME_ROOT` | The parent of the output directory | The in-memory file system of this run is created under it. The path must be short; see "Host requirements". |
| `CB_F1_D4_CIDR` | `10.77.48.0/20` | The subnet of this run's internal network. |
| `CB_F1_D4_BOOTSTRAP_PROBE` | Empty | Runs only the listed checks, for maintainers troubleshooting the environment. Checks not listed are recorded as not observed. |

Without `CB_F1_D4_TOOLS` the adapter compiles the base kit on the spot. Without `CB_F1_D4_IMAGE` it uses the local tag `infracraftbench-f1-d4:single-host-v1`. See "Image and tool recipes".

### What the adapter does

`tests/test.sh` does the following in order. Except for the in-memory file system of step 5, every file it writes is in the `--out` directory (written `<out>` below).

1. Checks Docker, privileges, required commands, Python modules, CPU, memory, the subnet, FUSE, path length and the kernel's network-fault features; see "Host requirements".
2. Copies this task's package, public specification and statement to `<out>/package`. Without `--submission`, creates `<out>/reference` and runs `solution/solve.sh` to put the reference solution there.
3. Writes to `evaluator.sha256` the SHA-256 of every file in the grading package, and of `runtime/idfs.go`, `runtime/Dockerfile`, `materialize.py`, `native.py`, `normalize.py`, `performance.json`, `profile.json` and `test.sh`.
4. If the directory that `CB_F1_D4_TOOLS` names has no executable `idnode`, runs `tests/runtime/prepare` to compile the base kit into `<out>/tooling`. Then installs `idnode` from that kit and the three tools from `CB_IDLOAD_DIR` in `<out>/paired-tools`, and writes the SHA-256 of the four tools actually used to `tools.sha256`.
5. Creates a directory and mounts a tmpfs with a 48 GiB limit on it, called the runtime directory below. The nodes' data volumes, temporary directories and logs are all in it.
6. Runs `tests/materialize.py` as root: it copies `<out>/package` into the runtime directory, replaces the placeholder in the three files with the hidden marker, and writes the SHA-256 of every file after the replacement to `materialized-package.sha256`. The grading package with the real value exists only in the runtime directory and disappears with the unmount at the end of the run.
7. Creates an internal Docker network labeled with this run and saves its configuration as `topology.json`, then runs a trial container with a node's specification to confirm that the image works and can see the runtime directory.
8. Runs `tests/native.py` as root, with results written to `<out>/native/`. The submission is built and run only from this step on.
9. Cleans up at the end, whether the run ended normally, failed midway or was interrupted: removes the containers labeled with this run, removes the network, and unmounts and deletes the runtime directory. If the first 7 steps were not completed, it exits with code 3. Otherwise it writes the outcome of the cleanup to `cleanup.json`, runs `tests/normalize.py` to write `result.json`, and exits with the status that program gives.

### Phases of the native grader

The native grader first scans the submission statically. The hidden marker appearing in a file, a symbolic link pointing outside the submission, a special file such as a device file, a single file over 100 MB or a total over 2 GB all count as violations. After the scan passes, it copies the submission to `<out>/native/app` and runs `deploy.sh build` in the build container, with a time limit of 45 minutes. It then starts the five nodes and the deployer container, runs `deploy.sh up`, waits for `deploy.sh status` to report ready, and observes for 30 seconds that the service does not exit or restart and that the readiness endpoint keeps returning 200. Finally it runs the checks one by one in the order leaf, comp, sub, e2e, flt, slo, ops, pub.

The 82 checks marked `reset: redeploy` in the check plan run after a redeployment. The grader tears down the previous set of containers, starts five separate nodes in parallel, then starts the deployer container and verifies 2 seconds of stable readiness. The other 38 checks can share a deployment; they use separate key prefixes or check only metrics and connections. When a check fails on a shared deployment, the next check gets a new one.

If the first deployment does not pass the readiness threshold, `F1-D4-B-OPS-001` is judged FAIL, and the other checks run as usual after deploying for themselves. If a check's own deployment fails, only that check is FAIL. After 5 consecutive failed deployments nothing is deployed any more and the remaining checks are recorded as FAIL, because one failed deployment can take more than 10 minutes of waiting. If the static scan rejects the submission or the build fails, there is no service to test and all checks are recorded as FAIL.

### Changes to the native grader in this task

This task adjusts the single-host grading behavior through `tests/native.py`; seed scheduling is described further below.

- Data volumes. A node's data volume is a FUSE file system mounted by `idfs`, with the 8 GiB quota written in `topology.yaml`. `idfs` keeps track of which data has not reached disk yet, so it can simulate power loss, torn writes, `fsync` failures and bit flips. The native grader puts the backend of `idfs` on a block device carved from a dedicated disk, with a delay layer and a fault layer on the block device. A single host does not have that disk, so here the backend is an ordinary directory in the runtime directory. A slow disk used to rely on the block device's delay layer; here `idfs` adds a delay to each read, write, sync, rename, file creation and file deletion instead.
- Addresses. The five nodes of each deployment take a new set of addresses in this run's subnet: the 1st deployment uses the addresses at offsets 11 to 15 (10.77.48.11 to 10.77.48.15 in the default subnet), the n-th takes five consecutive addresses starting at offset `11 + 5 × (n − 1)`, and when the subnet is used up the sequence starts over. If the same set of addresses were used repeatedly, connections left in TIME_WAIT by the previous deployment would occupy the port combinations available to the grading client and make connections fail, so adjacent deployments do not use the same set.
- Labels and records. The node and deployer containers are attached to this run's network instead, and carry the labels `org.infracraftbench.run=<run-id>` and `org.infracraftbench.role=<role>`. Every container start and stop is recorded in `containers.jsonl`. For each execution of a check, one line is written to `native/cases.jsonl`: the case, the seed, the deployment it ran on, the duration and how it ended.

The shared [idfs](../../infrastructure/fault-injection/idfs/) supports `POST /space-error`. Within a limited count and time, requests that grow a file or preallocate space return ENOSPC, without actually occupying space. The three checks for "the volumes of all members are full" (`F1-D4-FLT-008`, `F1-D4-B-FLT-011`, `F1-D4-RULE-DUR-003-S3`) use it through `tests/package/tests/suites/_space_error.py`, at most 1024 times per member and for at most 60 seconds. The volume also applies the delay setting to reads.

When power loss is simulated, the service may exit on its own after being enumerated and before KILL is sent. If the node agent reports that the target process no longer exists, the grader re-checks the state of the corresponding service on that node. Only after confirming that the original process has exited does it go on to check the volume and the recovery result. When judging the exit code after an `fsync` fault, the grader also checks the normal exit codes recorded on that node during the power loss, to exclude exits caused by the KILL the grader sent.

The other faults work as in the native grader. Network partitions are implemented with nftables rules in the node's network namespace. Packet loss, delay and reordering between nodes use netem of `tc`; the link-fault check `F1-D4-FLT-028` applies 20% loss, 100 ms of delay and 25% reordering at the same time. Taking a node offline means freezing the container, killing the service process and cutting off its network. Clock skew is produced by the node agent rewriting the time the service process reads.

### Containers and roles

The profile declares six roles: `n1` to `n5` and `deployer`.

| Role | Description |
| --- | --- |
| `n1`–`n5` | The nodes that host the service under test. `n1`, `n2` and `n3` are the initial members; `n4` and `n5` are spare nodes. The node agent `idnode` runs as root with only the five capabilities SETUID, SETGID, KILL, SYS_PTRACE and DAC_OVERRIDE; the service it starts runs as UID 1000. Each container is pinned to 2 CPUs, with a memory limit of 4096 MB, a process limit of 16384 and a read-only root file system. Only the data volume `/data`, the 1 GiB tmpfs `/tmp` and the log directory `/var/log/idd` are writable, and the built submission is mounted read-only at `/opt/app`. |
| `deployer` | Runs `deploy.sh up`, `status` and `down` as UID 1000. Its root file system is read-only, it has no capabilities, and it sees only the built submission and the deployment directory (it reads the inventory `inventory.json` and writes `endpoints.json`). |

Each deployment creates five new node containers and one new deployer container. In addition there is one build container for the whole run: it has no network, runs as UID 1000, and has a read-only root file system, 8 CPUs, 16 GiB of memory, a process limit of 8192 and a 16 GiB tmpfs at `/tmp`. It carries only this run's label and no role label. All containers use the build-and-node image. The containers the adapter starts while checking the host (the trial container with a node's specification, the tool compilation) carry the `preflight` role and do not touch the submission.

### Checks

The check plan is `tests/package/tests/tests.yaml`, with 120 checks, 118 of them required. The diagnostic checks are `F1-D4-FLT-010` and `F1-D4-B-FLT-010`. By the `suite` field there are 23 leaf, 32 comp, 11 sub, 5 e2e, 33 flt, 5 slo, and 11 ops checks.

The durations of the workloads are set by the values in `tests/package/tests/params.json` whose names start with `fast_`:

| What is checked | Warm-up | Measurement |
| --- | --- | --- |
| Baseline latency, idle connections, leader latency, synchronous writes | 20 s | 30 s |
| Scan latency (WL-F1-E) | 10 s | 30 s |
| Write latency during a snapshot (at least one snapshot request must get 200 during the measurement) | 20 s | 45 s |
| Memory under load | None | 20 s |
| History with repeated crashes | None | 60 s |
| Contention history | None | 12 s |

The disk-limit check `F1-D4-OPS-010` first accumulates a large number of acknowledged overwrites on one key, then runs the load phase of WL-F1-A and 30 seconds of traffic. The recovery-time check `F1-D4-B-OPS-004` uses 1 GiB of data. The membership-change and catch-up scenarios preload 100,000 keys and warm up for 5 seconds; in the catch-up scenario the node is offline for 45 seconds, and disk use is sampled every 5 seconds. The fault histories in `d4_faults.py` last 43 or 60 seconds, with another 5 seconds recorded after recovery, and check the actual requests, the successful writes and linearizability. `REQ-F1-SLO-002` is a SHOULD: after measuring WL-F1-A, `F1-D4-B-SLO-001` runs WL-F1-E on the same keys, and the verdict is recorded separately in this check's `requirement_results` without changing its PASS or FAIL.

The `entry` field of each check is "module:function", and the assembled modules are in `<out>/package/tests/suites/`. The 120 checks come from:

- 88 checks use single-node designs. Their `inherit` fields identify 87 checks from F1-D3 and the idle-connection test from F1-D2. They were written for a single node, so they carry `rebind: leader`: "the server" in a check means the current leader, and it is determined again when the leader changes. The two checks with `volumes: members` apply volume faults to every member rather than only to the leader. Three of the checks have their entry in this task's `contract.py`, which runs the inherited check first and then adds this task's part. `F1-D4-B-SLO-001` adds REQ-F1-SLO-002. `F1-D4-B-FLT-004` adds the stopped reader of REQ-F1-RES-003 on the leader: one connection requests 64 MiB of data without reading it, then sends 48 PUTs of 1 MiB that write the same key, and the bytes the service has read in but not yet processed must not exceed 16 MiB plus one frame (2 MiB); the amount read in is the bytes the client has sent, minus the bytes unacknowledged at the client and the bytes unread in the node's kernel, and the PUTs that have taken effect are derived from the version number of that key; the client then resumes reading, every GET must be answered correctly, and a PUT may return only OK, TIMEOUT, UNAVAILABLE or NOT_LEADER. `F1-D4-B-OPS-001` verifies that nothing listens on the reserved ports 7071 and 9464 on any node, that the 7 reserved environment variables in every process of the service match those given by the node agent, that the dependency manifests (`go.mod`, `Cargo.lock`, `pom.xml`, `build.gradle`, `requirements.txt`) contain no component the task statement forbids, that `selftest.sh` exists and is not empty, and that `STATUS.yaml` conforms to the schema.
- 23 checks were written for this task, in the modules `d4_sub.py`, `d4_e2e.py`, `d4_faults.py`, `d4_ops.py`, `d4_slo.py` and `_d4_sessions.py`.
- 5 checks are in `d4_transitions.py` (`F1-D4-FLT-033` to `035`, `F1-D4-SUB-008`, `F1-D4-OPS-010`).
- 4 checks have IDs of the form `F1-D4-RULE-<requirement>-S<sentence>`, each for one sentence of a requirement: one uses `disk_full_after_change` in `crash.py`, and three are in `cb_f1_additions.py`.

Some other fields in the plan point to content defined elsewhere. `reqs` looks like `REQ-F1-API-006#s2`, where `#s2` means the 2nd sentence of that requirement; the original text of each sentence is in `tests/package/hidden/reqs.sentences.yaml`. `rdt_node` and `traps` refer to the nodes of the reference decomposition tree and the coupling constraints between nodes, defined in `tests/package/hidden/rdt.yaml`. The grader does not read these two files; it only computes the pass rate of each kind of constraint from the values of `traps` and writes it to `native/result.json`.

### Seeds and repetitions

Each check runs once, per its `seeds: 1`, with the same seed algorithm as F1-D2. `profile.json` pins 117 distinct seeds and 120 cases (`<check-id>#1`). The adapter uses `native/cases.jsonl` to match the cases with the seeds actually observed. The supervisor also verifies the coverage of cases and seeds.

`statistical` checks measure the machine's baseline speed (single-core SHA-256 throughput, memory copy, fdatasync latency, loopback round-trip time) before and after every run. A difference of more than 10% is only recorded and does not affect the verdict.

If a run takes longer than `max(3 × timeout_s, timeout_s + 600)` seconds (at most 7200 seconds), the check is FAIL; `timeout_s` in the plan is between 30 and 2400 seconds.

When one of the grader's own actions fails (the node agent or the fault-injecting volume does not respond, a Docker command fails, or a pause by the grader exceeds the duration the task statement allows), the check starts over on a new deployment, with at most two retries. When a required check has no verdict because the grader could not produce or observe the scenario it needs, it is executed once more. Behavior of the submission that does not meet the requirements is never retried.

### The adapter's native verdict

A test that did not pass never scores, whether because of a failed build, a timeout or a missing observation; the other tests score as usual. If the host does not meet the requirements, grading does not start and no score is produced.

`normalize.py` writes one row for each of the profile's 120 checks:

| Native ledger | Status in `result.json` |
| --- | --- |
| PASS, and `cases.jsonl` has this case with its seed | PASS |
| PASS, but the case record is missing | INCONCLUSIVE |
| FAIL; BLOCKED (the static scan rejected the submission or the build failed) | FAIL |
| INCONCLUSIVE, infrastructure error, error of the grader itself, no ledger entry | INCONCLUSIVE |

The status of a check depends only on its own ledger entry. When all 118 required checks are PASS, the overall `status` is PASS and the exit code is 0. When any required check is FAIL, it is FAIL with exit code 1. When none is FAIL but some required check has no verdict, it is INCONCLUSIVE with exit code 2. The two diagnostic checks and the outcome of the cleanup do not affect the overall status; the outcome of the cleanup is recorded only in `cleanup.json`.

The evidence files are `bootstrap.log` (the adapter's own output), `topology.json`, `containers.jsonl`, `cleanup.json`, `evaluator.sha256`, `materialized-package.sha256` and `tools.sha256`, plus `result.json`, `tests.json`, `grader.log`, `build.json`, `build.log` and `cases.jsonl` under `native/`. The raw records of each run are in `native/tests/<check-id>/run-<n>/`, and the inventory and logs of each deployment are in `native/nodes/deploy-<number>/`.

### Host requirements

Before it touches the submission, the adapter checks the conditions below as well as the grading tools and images. If any one is not met it stops: exit code 3, no `result.json`, and the last line of output states what is missing.

- CPU: at least 18 available logical CPUs. The adapter sorts them by number; the first 10 go to the five nodes, 2 each, and the next 8 go to the load generator, the checking tools and the grader itself.
- Privileges: the adapter must mount file systems and run `materialize.py` and `native.py` as root. When it is not root it uses `sudo -n`, which is already configured in the grader image. The Docker engine must be rootful: the grader enters the network namespaces of node containers by their process IDs on the host and sends signals to processes in the containers.
- FUSE: the host must have `/dev/fuse`.
- Kernel: nftables is needed, and the prio and netem queueing disciplines and the u32 filter of `tc`. The adapter tries them out in a temporary network namespace.
- Memory: available memory plus free swap must be at least 20 GiB, that is, 4096 MB for each of the five nodes. The tmpfs of the runtime directory is limited to 48 GiB and the build container to 16 GiB; both occupy memory according to actual use. The resident memory of the grader itself is limited to the smaller of half the host's memory and 24 GiB; beyond that the current check is FAIL.
- Path length: the runtime directory is created under the parent of the output directory (or under `CB_F1_D4_RUNTIME_ROOT`), and the path of each node volume's control socket is 43 characters longer than the path of that directory. A Unix socket path can have at most 107 characters, so the path of that directory must not exceed 64 characters.
- Subnet: the default `10.77.48.0/20` must not overlap any other network on the host. If it does, choose another with `CB_F1_D4_CIDR`, no smaller than /22. Each deployment uses 5 addresses. In the order of the check plan, a run in which everything passes deploys about 102 times and uses the addresses up to offset 520; a /22 can hold 202 deployments without repetition.
- The host should have no other load, which would affect the verdicts of the latency checks. The adapter does not verify this.

### Grading time limit

By default the supervisor gives the adapter 43200 seconds. This task's `task.toml` sets the limit to 72000 seconds through `CB_GRADE_TIMEOUT_S`. If the caller has already set that variable, the caller's value takes precedence. When there is not enough time left to execute a check, the adapter no longer starts it, records it as not observed, and still writes `result.json` normally.

### Image and tool recipes

The three files in `tests/runtime/` are not run when grading with the published images; the adapter only records the SHA-256 of two of them in `evaluator.sha256`.

- `prepare <checkout> <new-dir>` compiles the four grading tools: it copies `infrastructure`, installs `idfs.go` as `fault-injection/idfs/main.go`, and compiles with `go build -trimpath` (`CGO_ENABLED=0`) in a container of the build-and-node image, downloading the Go modules from proxy.golang.org. The four tools in the published tool image `f1-d4-tools-v2-20261204-905a79e5` were compiled in `f1-d4-image-0fe2f683`. [assets/pack.sh](../../assets/pack.sh) can package `<new-dir>/bin` so the launcher finds the four tools directly under `/infracraftbench-assets/`. When `CB_F1_D4_TOOLS` is not set, the adapter also uses `prepare` to compile on the spot.
- `idfs.go` preserves the original base kit recipe used by `prepare`. Grading always installs the shared volume from `CB_IDLOAD_DIR`.
- `Dockerfile` is a substitute for when the published image is not available: when `prepare` cannot find the image `CB_F1_D4_IMAGE` names locally (by default `infracraftbench-f1-d4:single-host-v1`), it builds one from this file. It contains Go 1.27.2 on Debian, plus Python 3 and a few common tools.

The published build-and-node image `f1-d4-image-0fe2f683` was not built from this `Dockerfile`. It is the published toolchain image `toolchain-abd627d7` (`docker.io/congraaa/infracraftbench:toolchain-abd627d7`, Ubuntu 24.04, Python 3.12) with Go replaced by 1.27.2: the contents of `/usr/local/go` come from the official go.dev archive `go1.27.2.linux-amd64.tar.gz` (SHA-256 `ecbadb99091a3f46e31f5f934b068b1864eafa7995211b39eaddf76996045fe5`). The repository has no recipe file for this step.
