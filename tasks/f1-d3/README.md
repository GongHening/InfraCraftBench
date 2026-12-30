# F1-D3: KV-2, single-node durable key-value service

[Task configuration](task.toml) · [Checks and seeds](tests/profile.json) · [Rubric](tests/rubric.json) · [`binary-v3` and `paired-v2`](../../docs/scoring.md)

Run `./icb grade --task F1-D3 --out NEW_DIR` from the repository root to grade the reference.
Add `--submission DIR` to grade a submission. See [grading](../../docs/grading.md) for host options and results.
The common image supplies the [F1 load generator](../../docs/grading.md#f1-load-generator).

## Task

The agent adds durability to KV-1, the key-value service of F1-D2, to make KV-2. There is still a single node, and the protocol KVP and all behavior of KV-1 stay the same, but acknowledged writes must reach disk. Specifically: when `config.sync` is `always`, acknowledged writes must survive the killing of all service processes and a power loss of the node. After a crash the service recovers within a time limit, rejects requests until recovery is complete, and refuses to start on corrupted data rather than serving bad data. It bounds disk use with snapshots and log truncation without stalling writes, and handles a full disk and fsync failures as specified.

The task statement is `instruction.md`, the full requirements are in `environment/task/spec.md`, and the interface descriptions are in `environment/task/interfaces/`. There are 51 requirements (49 MUST, 2 SHOULD), 34 of them carried over from F1-D2 and 17 new in this task, listed in `environment/task/reqs.yaml`. The agent starts from an empty working directory and delivers `deploy.sh`, `selftest.sh` and `STATUS.yaml`, in any implementation language.

This task is level 3 of the F1 storage ladder. The task statement and the grading files are written for variant p000. A variant is one set of the replaceable values: the protocol's magic number, opcodes and status codes, the metric prefix and the reserved ports. The repository contains only the p000 set.

## Layout

| Path | Contents |
| --- | --- |
| `instruction.md` | The task statement, the only copy in the repository. The paths written in it and in the task documents are `/task/...` (documents) and `/workspace` (working directory). |
| `task.toml` | Grading profile, environment and host requirements, and runtime dependencies. |
| `environment/Dockerfile` | The image of the agent's working environment: based on the published build image, with the task documents in `/task`, the empty working directory at `/workspace`, and `/app` as a symbolic link to it. |
| `environment/task/` | The task documents, 24 files: `spec.md`, `FAQ.md`, `reqs.yaml`, `topology.yaml`, the interface descriptions and JSON schemas under `interfaces/`, the three workload definitions under `workload/`, and the public tests under `public_tests/`. The grader reads this directory too. |
| `solution/solve.sh`, `solution/app/` | The reference solution, 58 files, implemented in Go. The starting working directory is empty, so `solution/app/` is the complete reference solution, and `solve.sh` copies it to the target directory. It is the same implementation as the F1-D2 reference solution; only the three files `STATUS.yaml`, `kvp.json` and `params.json` differ. |
| `tests/test.sh` | Check the virtual volume's host requirements, stage the task and supervise its evaluator. |
| `tests/evaluate.py`, `tests/cluster.py`, `tests/native_coverage.py` | Run the task, manage its containers and record observations. |
| `tests/native_grader/`, `tests/result.py` | Execute native checks and assemble results with paired evidence. |
| `tests/build-kit`, `tests/requirements.txt` | Prepare the storage tools and Python libraries. |
| `tests/profile.json` | The profile (roles, seeds, checks, coverage rules). |
| `tests/package/` | This task's check plan, parameters, protocol, constants and requirement trace table. `tests/package/tests/suites/` also holds `b_faults.py`, `contract.py` and `crash.py`, which are specific to this task. |
| `tests/test_suites.py` | Offline unit tests of these three modules; they start no containers. |

## Grading

### Same-host performance comparison

`B-SLO-001` and `B-SLO-003` measure GET and PUT in the baseline and slow-connection scenarios on WL-F1-A with 12,000 scheduled arrivals per second. `B-SLO-004` compares successful PUT/s and write tail latency over the same window on the closed-loop WL-F1-W with `sync=always`. `B-SLO-006` compares the write tail latency during a snapshot, and must prove that the snapshot succeeded and overlapped the measurement. That makes 7 metrics.

Tail latency is the smallest time bound that satisfies the original binomial test at 99% confidence. Open-loop latency counts from the scheduled send time, and a key that was preloaded and has been neither deleted nor expired must hit. Closed-loop writes count from the actual send time. For latency, submission × 0.95 ≤ reference must hold. For successful throughput, submission ≥ reference × 0.95 must hold.

The supervisor verifies the hard requirements and the evidence by check ID. If at least one SLO is eligible for comparison, it runs the complete reference implementation once, sequentially on the same host, and compares the eligible items by the [metric list](tests/performance.json). A failure of another, independent check does not cancel that eligibility. Each ID counts once at its assigned weight, and the hard requirements and the corresponding same-host comparison must all pass. Absolute speed targets are diagnostic only. The adapter's record is in `.bench/native-result.json`; the final score is in `tests` of the outer `result.json`.

### Running the adapter

The supervisor starts `tests/test.sh`. The adapter stages `tests/package/`, the public task and the statement. It uses the submission or prepares the reference with `solution/solve.sh`. It runs `evaluate.py --preflight` before grading on an isolated network.

The evaluator calls the local `native_grader/` with the `builder`, `deployer`, `n1` and `virtual-volume` roles. Each observation contributes to `native/tests.json`. The adapter runs `result.py` after cleanup to combine these observations with `profile.json`, `performance.json` and the recorded volume backend.

Run `./icb grade --task F1-D3 --out NEW_DIR [--submission DIR]` as described in the [grader guide](../../docs/grading.md). `task.toml` selects the `build` and `native-node` [images](../../images/catalog.toml) and the `f1-kit` and `idload` [packages](../../assets/catalog.toml). To prepare `CB_F1_KIT`, run `tests/build-kit <checkout> <new-dir>` from this task. The launcher supplies `CB_IDLOAD_DIR` for paired measurements.

### Virtual volume

This task's topology (`environment/task/topology.yaml`) gives node `n1` a 16 GiB data volume that supports fault injection. During grading the tool `idfs` provides it. `idfs` is a user-space file system (FUSE): it connects the node's `/data` to a backing directory and, on the grader's instructions, simulates a power loss with unflushed write cache, truncated writes, flipped bytes in a file, fsync returning EIO, and a full volume.

For this the profile declares one more role, `virtual-volume`. On every deployment `cluster.py` starts a container with this role before it starts the node:

- The container uses the node image. It has no network, a read-only root file system, a memory limit of 24 GiB and a process limit of 64.
- It uses the host's PID namespace, has the SYS_ADMIN and SYS_PTRACE capabilities, is not confined by AppArmor or seccomp, and is given the device `/dev/fuse`. The command in the container uses `nsenter` to enter the host's mount namespace and then runs `idfs` from the kit. That way the new FUSE mount is visible to the Docker engine, and the node container can mount it as `/data`.
- The backing directory is inside a directory the adapter creates for this run, by default under `/dev/shm`. `CB_F1_D3_VOLUME_ROOT` can point to another existing, writable tmpfs or ext4 directory. The type of the backing file system is recorded in `volume-backend.txt`, which is also an evidence file.
- The control socket and token of `idfs` and the backing files are in no mount that the agent's code can see. A full volume is accounted inside `idfs` against the 16 GiB quota and does not actually occupy that much storage.

At the end of a deployment `cluster.py` stops this container, confirms that the mount is gone, and then deletes the backing directory. When the adapter exits, it also checks for leftover mounts under the output directory and deletes the directory it created.

### Checks

The check plan is `tests/package/tests/tests.yaml`, with 106 checks, 103 of them required. The diagnostic checks are `F1-D3-PUB-001`, `F1-D3-FLT-010` and `F1-D3-B-FLT-010`. By the `suite` field there are 23 leaf, 33 comp, 8 e2e, 29 flt, 4 slo, 8 ops and 1 pub checks.

A test that did not pass never scores, whether because of a failed build, a timeout or a missing observation; the other tests score as usual.

`REQ-F1-SLO-002` is a SHOULD and is measured in `F1-D3-B-SLO-001`: after the WL-F1-A window ends, WL-F1-E runs at 500 operations per second on the 1 million keys it loaded (10 seconds of warm-up, a 30-second window), and the p99 of SCAN is judged. The verdict is recorded separately in `requirement_results` and does not affect the result of `F1-D3-B-SLO-001`.

The 106 checks form two groups:

- 72 checks are carried over from the F1-D2 check plan, with `F1-D2-` in the ID replaced by `F1-D3-`. Each has an `inherit` field that gives its ID in F1-D2. Their `traps` still use IDs starting with `F1-D2:`. These checks run on this task's deployment (`sync` is `always`, the data is on the virtual volume) and take their thresholds from this task's `tests/package/tests/params.json`. Three of them have their entry in this task's `contract.py`, which runs the local implementation of the inherited check first and then adds this task's part. `F1-D3-B-SLO-001` adds REQ-F1-SLO-002. `F1-D3-FLT-004` adds the stopped reader of REQ-F1-RES-003: one connection requests 64 MiB of data without reading it, then sends 48 PUTs of 1 MiB that write the same key, and the bytes the service has read in but not yet processed must not exceed 16 MiB plus one frame (2 MiB); the amount read in is the bytes the client has sent, minus the bytes unacknowledged at the client and the bytes unread in the node's kernel, and the PUTs that have taken effect are derived from the version number of that key; the client then resumes reading, and every request must be answered correctly. `F1-D3-OPS-003` verifies that every kv address in the endpoints file can complete HELLO and PING, that nothing listens on the reserved ports 7071 and 9464, that the 7 reserved environment variables in every process of the service match those given by the node agent, that the dependency manifests (`go.mod`, `Cargo.lock`, `pom.xml`, `build.gradle`, `requirements.txt`) contain no component the task statement forbids, that `selftest.sh` exists and is not empty, and that `STATUS.yaml` conforms to the schema. The modules of the remaining checks are `leaf.py`, `comp.py`, `e2e.py`, `flt.py`, `ops.py`, `pub.py` and `b2_*.py`. `slo.py` is present too, but the check plan does not reference it.
- 34 checks cover the capabilities new in this task: 12 are in the module `crash.py` (IDs like `F1-D3-FLT-007`), and 22 are in the modules `b_*.py` (IDs like `F1-D3-B-FLT-006`), with shared functions in `_b_helpers.py`.

Several cases of the same fault run one after another within one check. `F1-D3-FLT-011` first flips one bit in the most recently written 4 KiB, then redeploys and flips one bit at an arbitrary position. `F1-D3-FLT-012` cuts power once at each of four moments of a snapshot (after rename, after fsync, before fsync, before rename). `F1-D3-B-FLT-014` cuts power once at each of three moments.

The complete suite consists of 28 modules under `tests/package/tests/suites/`.

Some other fields in the check plan point to content defined elsewhere:

- `reqs` looks like `REQ-F1-DUR-003#s2`, where `#s2` means the 2nd sentence of that requirement. The original text of each sentence is in `tests/package/hidden/reqs.sentences.yaml`; `text` in `environment/task/reqs.yaml` is the full text with the sentences joined together.
- `rdt_node` and `traps` refer to the nodes of the reference decomposition tree and the coupling constraints between nodes, defined in `tests/package/hidden/rdt.yaml`. The native grader computes the pass rate of each kind of constraint from `traps` and writes it to `traps` in `native/result.json`.

The grader does not read these two files. `hidden/trace.csv` is also for maintainers; it maps requirements to checks.

### Seeds and repetitions

Each check runs once, per its `seeds: 1`, with seed `1000 + (CRC-32 of the check ID mod 997)`. `profile.json` pins 100 distinct seeds and 106 cases (`<check-id>/run-1`).

### Host requirements

`tests/test.sh` checks the conditions of the virtual volume before grading starts, including `/dev/fuse`, the file system of the backing directory and its 4 GiB of free space, and the path length of the output directory. If the host does not meet them, grading does not start and no score is produced: `tests/test.sh` exits with code 3 and the last line states what is missing.

- CPU allocation is the same as for F1-D2: 4 for the node and 8 for the load generator and the checking tools; `[verifier.host]` in `task.toml` says 12.
- A rootful Docker engine and working FUSE (`/dev/fuse`) are needed. The virtual-volume container has to enter the host's mount namespace, which a rootless engine cannot do.
- A directory on tmpfs or ext4 is needed for the backing files of the virtual volume, `/dev/shm` by default. It must have at least 4 GiB of free space. On tmpfs the backing files occupy host memory; `idfs` limits the amount of data in the volume with a 16 GiB quota.
- The absolute path of the output directory the adapter receives must not exceed 67 bytes. The control socket of `idfs` is several levels below it, and a longer path would exceed the length limit of Unix socket addresses.
- Host memory size and disk capacity have no written requirement. The evaluator container and the virtual-volume container each have a memory limit of 24 GiB, and the node 8192 MB.
