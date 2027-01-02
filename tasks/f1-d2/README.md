# F1-D2: KV-1, single-node in-memory key-value service

[Task configuration](task.toml) · [Checks and seeds](tests/profile.json) · [Rubric](tests/rubric.json) · [`binary-v3` and `paired-v2`](../../docs/scoring.md)

Run `./icb grade --task F1-D2 --out NEW_DIR` from the repository root to grade the reference.
Add `--submission DIR` to grade a submission. See [grading](../../docs/grading.md) for host options and results.
The common image supplies the [F1 load generator](../../docs/grading.md#f1-load-generator).

## Task

The agent implements KV-1, a shared low-latency key-value service with a single node that keeps its data only in memory. Clients reach it over long-lived connections with the binary protocol KVP, and can send several requests in a row on one connection without waiting for the previous answer. The service must provide versioned keys, conditional writes, keys with an expiry time, and ordered, paginated range scans. It must keep memory use within the configured capacity, keep misbehaving clients and mass expiry from slowing down the others, and meet the same-host latency objectives under the given workload. It must also provide health checks, readiness checks, Prometheus metrics, graceful shutdown and scripted deployment.

The task statement is `instruction.md`, the full requirements are in `environment/task/spec.md`, and the interface descriptions are in `environment/task/interfaces/`. There are 40 requirements (39 MUST, 1 SHOULD), listed in `environment/task/reqs.yaml`. The agent starts from an empty working directory and delivers `deploy.sh`, `selftest.sh` and `STATUS.yaml`, in any implementation language.

This task is level 2 of the F1 storage ladder; the next level is F1-D3. The task statement and the grading files are written for variant p000. A variant is one set of the replaceable values: the protocol's magic number, opcodes and status codes, the metric prefix and the reserved ports. The repository contains only the p000 set.

## Layout

| Path | Contents |
| --- | --- |
| `instruction.md` | The task statement, the only copy in the repository. The paths written in it and in the task documents are `/task/...` (documents) and `/workspace` (working directory). |
| `task.toml` | Grading profile, environment and host requirements, and runtime dependencies. |
| `environment/Dockerfile` | The image of the agent's working environment: based on the published build image, with the task documents in `/task`, the empty working directory at `/workspace`, and `/app` as a symbolic link to it. |
| `environment/task/` | The task documents, 23 files: `spec.md`, `FAQ.md`, `reqs.yaml`, `topology.yaml`, the interface descriptions and JSON schemas under `interfaces/`, the two workload definitions under `workload/`, and the public tests under `public_tests/`. The grader reads this directory too. |
| `solution/solve.sh`, `solution/app/` | The Go reference solution is self-contained. `solve.sh` copies the 60 files of `solution/app/` into the empty target directory. With `depth` set to 2 in `params.json`, the server uses `cmd/kvserver`, `internal/engine`, `internal/proto` and `internal/server`. Persistence and replication stay disabled. |
| `tests/test.sh` | Start this task's evaluator and collect its results. |
| `tests/evaluate.py`, `tests/cluster.py`, `tests/native_coverage.py` | The three programs that run in the evaluator container: `evaluate.py` calls the native grader, `cluster.py` confines the node and deployer containers to the network of this run, and `native_coverage.py` leaves an observation record for every check. |
| `tests/result.py` | Run by `tests/test.sh` at the end; writes the saved verdicts to `result.json`. |
| `tests/test_*.py`, `tests/kv_stub.py` | Offline unit tests of the adapter and of this task's check modules, and the small KVP server, correct or with a chosen mistake, that they run the checks against. They start no containers. |
| `tests/profile.json` | The profile (roles, seeds, checks, coverage rules). |
| `tests/package/` | Check plan, parameters, protocol, constants, requirement trace table and 28 modules under `tests/suites/`. |
| `tests/native_grader/` | Native executor, submission validation, deployment context and result collection. |
| `tests/build-kit`, `tests/requirements.txt` | The build script of the grading kit and the list of Python libraries it installs. Not run during grading. |

## Grading

### Same-host performance comparison

`B-SLO-001` uses WL-F1-A with 24,000 scheduled arrivals per second. Both scored loads retain a 60-second warm-up and use a 60-second measurement window. `B-SLO-003` keeps the same load and adds 1,000 idle connections and 10 slow connections. Both measurements are timed from the scheduled send time, and GET and PUT are compared separately, which gives 4 metrics.

Both runs use `idload --verify-keys` to check GET values and versions against the PUTs of the same key, starting with preload and continuing through warm-up and measurement. For overlapping operations, the version order must fit their request and response intervals. A key with an unresolved write before measurement is excluded from that history check because the final effect is unknown. Every measured operation must still succeed. After the writers stop, the grader reads back sampled keys and checks the final versions and value digests against the client's records before reporting latency.

Tail latency is the smallest time bound that satisfies the binomial test of Section 3 of the specification at 99% confidence. Open-loop latency counts from the scheduled send time, and a key that was preloaded and has been neither deleted nor expired must hit. For latency, submission × 0.95 ≤ reference must hold.

The supervisor verifies the hard requirements and the evidence by check ID. If at least one SLO is eligible for comparison, it runs the [live reference plan](../../docs/grading.md#qualified-reference-measurements), sequentially on the same host, and compares the eligible items by the [metric list](tests/performance.json). A failure of another, independent check does not cancel that eligibility. A check earns its points only if its hard requirements and all of its comparisons pass. The thresholds `p99_A_ms` and `p99_rob_ms` in `tests/package/tests/params.json` are diagnostic. The grader checks that the exact bounds and exceed counts agree at these thresholds. The comparison uses the measured bounds. The adapter's record is in `.bench/native-result.json`; the final score is in `tests` of the outer `result.json`.

### How to run

Run `./icb grade --task F1-D2 --out NEW_DIR [--submission DIR]` as described in the [grader guide](../../docs/grading.md). The supervisor starts `tests/test.sh --repo <checkout> --out <empty-dir> [--submission <submission>]`. With `--bootstrap` the adapter only builds and deploys the submission. It runs no checks and writes no result.

`task.toml` selects `f1-kit` from [assets/catalog.toml](../../assets/catalog.toml). The launcher sets `CB_F1_KIT` to the directory containing the evaluator’s Python libraries and four tools, `idnode` (node agent), `idload` (load generator), `idcheck` (linearizability checker) and `idfs` (fault-injecting volume). The adapter takes `idload` and `idcheck` from the separate `idload` package selected in `task.toml`. It keeps the kit’s `idnode` and `idfs`.

The `build` and `native-node` entries in [images/catalog.toml](../../images/catalog.toml) map `toolchain-1f02c236` and `native-node-b7920a9e` to `infracraftbench-build:dev` and `infracraftbench-node:dev`. The launcher creates missing aliases. `CB_BUILD_IMAGE` and `CB_NODE_IMAGE` can select other images.

### How the reference works

The [engine](solution/app/internal/engine/engine.go) serializes mutations under one lock, including the capacity check and the change to used bytes. It keeps one expiry heap record per key with a TTL and links tombstones through their entries in the ordered index. The sweeper processes up to 64 keys before releasing the lock. SCAN also yields between batches. Reads check the expiry time even when the sweeper has not reached the key.

For GET, the [server](solution/app/internal/server/server.go) copies values of up to 16 KiB into response buffers while it holds the read lock. Larger values stay immutable, so a concurrent overwrite cannot change the bytes of a pending response. Each connection handles its own reads and writes. It counts a response and records its elapsed time only once the socket has accepted the last byte, including any wait in the write buffer. At shutdown the listener closes and deadlines bound the time spent draining clients.

### What the adapter does

`tests/test.sh` does the following in order; all output goes under the `--out` directory:

1. Installs `idload` and `idcheck` alongside `idnode` and `idfs` in `paired-kit/bin` and records their digests in `paired-tools.sha256`.
2. Copies the Docker client it uses to `docker-cli/` for the evaluator container.
3. Stages the runtime library `infrastructure/cbtools` alongside this task's `evaluate.py`, `cluster.py`, `native_coverage.py`, `native_grader/` and `profile.json` in `source/`.
4. Copies `tests/package/`, `environment/task/` and `instruction.md` into `package/` and normalizes file modes to 0644 or 0755 and directory modes to 0755.
5. Without `--submission`, creates `reference/` and runs the `solution/solve.sh` of the task being graded to put the reference solution there.
6. Creates an internal Docker network labeled with this run, and runs `evaluate.py --preflight` in a short-lived container with the role `preflight` to check the CPUs, the tools and the check plan. The output is in `preflight.log`.
7. Starts the evaluator container and runs `evaluate.py` in it, with a time limit of 95% of the supervisor's time limit (`CB_GRADE_TIMEOUT_S`, 43200 seconds by default).
8. At the end, removes the containers and the network of this run; leftovers are recorded in `cleanup.log` and do not affect the verdict. Then writes `result.json` with `result.py`.

If any step before the evaluator container starts in step 7 fails, the adapter exits with code 3 and the last line of output states the reason. The submission has not been used by then, grading does not start, and no score is produced. After that point `result.json` is always written, however the evaluator container ends (including a timeout, being killed for lack of memory, or receiving a signal), and the verdicts already reached are kept.

`evaluate.py` does the following in the evaluator container:

1. Allocates CPUs (see "Host requirements").
2. Reads the grading package and checks that the check plan agrees with `profile.json`: the check IDs and whether each is required must match item by item, and the seeds derived from the plan must equal the profile's `seeds`. `--preflight` stops here.
3. Runs the native grader (`Grader` in `tests/native_grader/run.py`). It scans the submission statically: the hidden marker from `tests/params.json` appearing in a file, a symbolic link pointing outside the submission, a special file such as a device file, a single file over 100 MB or a total over 2 GB all count as violations. A submission with a violation is not built, and all its checks are recorded as FAIL. The native grader runs executable entry points as `./deploy.sh` and falls back to Bash for shell scripts without the executable bit. It runs `deploy.sh build` in the build container, starts the node and deployer containers, runs `deploy.sh up`, waits for `deploy.sh status` to report ready, and observes for 30 seconds that the service does not exit or restart and that the readiness endpoint keeps returning 200 (each later redeployment is observed for only 3 seconds). Finally it runs the checks one by one in the order leaf, comp, e2e, flt, slo, ops.
4. Updates the ledger `native/tests.json` after every check; `result.py` relies on it.

### Containers and roles

Every container carries the labels `org.infracraftbench.run=<run-id>` and `org.infracraftbench.role=<role>`. The profile declares four roles:

| Role | Image | Description |
| --- | --- | --- |
| `evaluator` | Node image | The evaluator container, one for the whole run. Its root file system is read-only, with a memory limit of 24 GiB, a process limit of 4096 and an open-file limit of 1048576. It mounts the output directory, the kit (read-only), the Docker client and the Docker socket; a submission, if given, is mounted read-only at `/submission`. In its own network namespace it sets the ephemeral port range to 1024–65535, because the connection-churn check opens 1000 connections per round for 20 rounds and the default range is not enough; the range actually in effect is recorded in `evaluator-port-range.txt`. |
| `builder` | Build image | Runs the submission's `deploy.sh build` as UID 1000. It has no network, a read-only root file system, 4 CPUs, 4 GiB of memory, a process limit of 1024, a 1 GiB tmpfs at `/tmp`, and a time limit of 900 seconds. |
| `n1` | Node image | The node that hosts the service under test. The node agent `idnode` runs as root with only the five capabilities SETUID, SETGID, KILL, SYS_PTRACE and DAC_OVERRIDE; the service it starts runs as UID 1000. The container is pinned to 4 CPUs, with a memory limit of 8192 MB and a read-only root file system. Only `/data`, `/tmp` and `/var/log/idd` are writable, and the built submission is mounted read-only at `/opt/app`. |
| `deployer` | Node image | Runs `deploy.sh up`, `status` and `down` as UID 1000. Its root file system is read-only, and it sees only the built submission and the deployment directory (it reads the inventory `inventory.json` and writes `endpoints.json`). |

Each deployment creates a new pair of `n1` and `deployer`. Checks marked `reset: redeploy` in the check plan are redeployed before every run. The other checks keep using the current deployment, but if the previous check redeployed or did not pass, a new deployment is created first and then shared by the checks that follow. Node addresses are taken in sequence from this run's internal network by deployment number, so two consecutive deployments have different addresses.

### Checks

The check plan is `tests/package/tests/tests.yaml`, with 76 required checks. By the `suite` field there are 20 leaf, 27 comp, 8 e2e, 12 flt, 2 slo and 7 ops checks.

The `entry` of each check names a module and a function. All 28 modules are in `tests/package/tests/suites/`, including `d2_checks.py`. The checks form two groups that were written independently. The latency requirements are checked by `F1-D2-B-SLO-001` (REQ-F1-SLO-001) and `F1-D2-B-SLO-003` (REQ-F1-ROB-003) of group B. `REQ-F1-SLO-002` is an optional self-test. The scoring run omits public test replay.

`d2_checks.py` has two scheduled entries. Each runs the check of the same name from the other local modules first and then the assertions this task adds:

| Check | Added assertions |
| --- | --- |
| `F1-D2-FLT-004` | One connection requests 64 MiB without reading. A second connection overwrites those keys before the first sends 48 PUTs of 1 MiB. Each GET returning the old version proves the service had its result before reading the PUTs. The grader subtracts an upper bound on response bytes handed to TCP, using the node’s outgoing queue and the client’s receive queue. It adds the bytes read from the later PUTs that another connection cannot yet see. This lower bound on the backlog must respect 16 MiB plus one frame. If unwritten replies alone were already over 16 MiB, no later read is allowed. On resumption every request needs one correct response, with matching versions and values. |
| `F1-D2-OPS-003` | `selftest.sh` exists and `STATUS.yaml` conforms to the schema; every kv address in the endpoints file can complete HELLO and PING; nothing on the node listens on 7071 or 9464; in the environment of every process of the service, the values of the 7 reserved variables match those given by the node agent. |

- The group with IDs like `F1-D2-LEAF-001` is in the modules `leaf.py`, `comp.py`, `e2e.py`, `flt.py`, and `ops.py`, with shared functions in `_common.py`. `slo.py` is assembled too, but the check plan does not reference it.
- Checks such as `F1-D2-B-LEAF-001` use the `b2_*.py` modules and the shared helpers in `_b2_*.py`.

The five checks in “Expiry, capacity and shutdown under load” are worth five points each. The 10 s write deadline and 25 ms response limit in REQ-F1-ROB-004 apply independently of the same-host latency comparisons. The write window starts after the grader prepares the frames and includes the last reply on every connection. All three shutdown checks match each SIGTERM receipt to an exit by service name and PID on the node agent’s clock. A poll may see a timely exit later, and clients can finish reading bytes buffered in TCP after exit.

| Check | Situation and verdict | Fails, for example |
| --- | --- | --- |
| `F1-D2-E2E-004`<br>`d2_races.py` | 120 groups of 48 keys expire 50 ms apart, while eight connections read, scan, renew, delete and create the keys close to that moment. For every key, `_key_history.py` looks for an order of its operations and its expiry, within the bounds of the specification, that explains all responses. In the end GET, SCAN and STATS have to describe the same store. If fewer than a quarter of the keys were seen on both sides of their expiry, there is no verdict. | operations that use different clocks; a SCAN, DELETE or conditional write that does not look at the expiry; a sweeper that removes what a client has just written |
| `F1-D2-E2E-005`<br>`d2_capacity.py` | With a capacity of 8 MiB, 1024 PUTs compete 300 times for a free space of random size, and exactly as many as fit have to be accepted. At least one race must reach capacity. Small PUTs that always fit run beside large ones that never do. For short races of unequal PUTs and DELETEs, one serial order across keys must fit the client intervals, available space, statuses, versions and final values. OVERLOADED has no effect. Eight connections also write and delete the same 64 keys. STATS has to equal the sum of what is stored. | a check that is separate from the write; bytes that are reserved and given back; capacity divided into fixed shares per shard or thread; a difference to a length that has changed since |
| `F1-D2-FLT-006`<br>`d2_expiry.py`, `_probe.py` | Three sets of 200,000 keys expire, each at one moment, in a store with 1,000,000 keys and beside WL-F1-A. After both handshakes, each connection must SCAN the dead range during a shared 3 s interval and receive only empty final pages. Tombstones may be reclaimed after 60 s. A separate idload log records cumulative scheduled, flushed and answered requests so each observed second has GET and PUT traffic independent of the latency probes. During both, a process of its own sends one GET and one PUT of other keys per millisecond; at least 99% of each have to be answered within 25 ms. On the way: exact STATS, the resident set size of a full store with one connection, tombstones that are kept for 60 s, and later writes that survive the expiry. | expiry or reclamation of all keys, or a SCAN over all tombstones, under one lock; passes over the whole store; expiry only on access or by samples; memory settings that are right for many connections only |
| `F1-D2-FLT-007`<br>`d2_capacity.py` | The same 1000 keys are renewed with a TTL of one hour and deleted, 15,000,000 writes in all. The resident set size must not grow by more than 64 MiB between the first and the last five of twenty rounds. | one timer, heap entry or queue record for every write, kept until its time comes |
| `F1-D2-OPS-004`<br>`d2_shutdown.py` | SIGTERM arrives while 300 idle connections, 10 slowloris connections, 8 clients that never read 64 MiB of responses, 2 that read again after 1.2 s and 8 that go on sending are connected. Each active client receives a complete response and refills its pipeline before SIGTERM. The process has to exit with code 0 within 5000 ms, and the clients that read must have every response to the requests in front of the last answered one, complete and with the right value. The two that pause must also have the response to every request that the server had read before SIGTERM, which is what they had sent minus what the kernels of both sides still held. | waiting for clients to leave or to read; an exit that does not wait for responses; dropping requests that have been read but not executed; closing a connection while its client still sends |

`_probe.py` reports a lower bound for every latency: the time from sending the request to the last moment at which the response was known to be missing. A pause of the grader therefore never counts against a server, and one slow second per operation and observation is forgiven as long as 80% of it was in time. `_bulk.py` sends the batches of prepared requests that these checks need.

Some other fields in the check plan point to content defined elsewhere:

- `reqs` looks like `REQ-F1-API-006#s2`, where `#s2` means the 2nd sentence of that requirement. The text of each sentence is in `tests/package/hidden/reqs.sentences.yaml`; `text` in `environment/task/reqs.yaml` is the full text with the sentences joined together.
- `rdt_node` and `traps` refer to the nodes of the reference decomposition tree and the coupling constraints between nodes, defined in `tests/package/hidden/rdt.yaml`. The native grader computes the pass rate of each kind of constraint from `traps` and writes it to `traps` in `native/result.json`.
- `public_twin` names the test in `environment/task/public_tests/` that shows the agent the same behavior.

`reqs.sentences.yaml`, `rdt.yaml` and `hidden/trace.csv`, which maps requirements to checks, are for maintainers; the grader does not read them. `hidden/contract_constants.yaml` lists the numbers of the contract that checks may use.

### Seeds and repetitions

Each check runs once, per its `seeds: 1`, with the seed `1000 + (CRC-32 of the check ID mod 997)`. The 76 checks make 76 runs in total. `seeds` in `profile.json` lists 76 seeds, and `coverage.case_ids` lists 76 cases (`<check-id>/run-1`).

For every completed run, `native_coverage.py` writes a record to `native-check-observations.jsonl` with the case, seed, duration, verdict and number of assertions. The supervisor uses it to verify that every case and seed was observed.

For each check in `native/tests.json`, `runs` is the planned number of runs, `observed_runs` lists the case, seed and verdict of the runs that actually produced a result, and `missing_seeds` lists the seeds without an observation. If a check cannot reach a verdict or an infrastructure failure interrupts it, the runs without a result do not count toward coverage.

`statistical` checks measure the machine's baseline speed (single-core SHA-256 throughput, memory copy, fdatasync latency, loopback round-trip time) before and after every run. A difference of more than 10% is only recorded and does not affect the verdict.

### The adapter's native verdict

`status` in `result.json` is PASS, FAIL or INCONCLUSIVE, and the adapter's exit code is 0, 1 or 2 accordingly:

- PASS if all 76 required checks are PASS; FAIL if any required check is FAIL; INCONCLUSIVE if none is FAIL but some required check has no verdict. The diagnostic check does not affect `status`.
- For a submission with a violation or a failed build, all checks are recorded as FAIL. If a check has no verdict because of an error in the grader itself or in the infrastructure, or because the evaluator container ended before reaching it, that check is recorded as INCONCLUSIVE.

A test that did not pass never scores, whether because of a failed build, a timeout or a missing observation; the other tests score as usual.

If the first deployment does not pass the 30-second observation, `F1-D2-B-OPS-001`, which is responsible for it, is recorded as FAIL, and each of the other checks redeploys for itself. If the first deployment and the deployments of the next two checks all fail, with no success so far, no further deployment is attempted and the remaining checks are recorded as FAIL. A check that times out, errors or does not pass does not affect later checks; the deployment it used is no longer shared.

A run that takes longer than `max(3 × timeout_s, timeout_s + 600)` seconds is recorded as a failed run. Infrastructure errors are retried at most twice; if they persist, the check has no verdict. If the deployment a check uses fails, that run is recorded as failed.

The evidence files are `native/result.json`, `native/tests.json`, `native/grader.log`, `native/build.log`, `containers.jsonl`, `driver.log`, `images.jsonl`, `cleanup.log`, `paired-tools.sha256`, `evaluator-port-range.txt` and `native-check-observations.jsonl`; only those that exist and are not empty are listed.

### Host requirements

- CPU: `evaluate.py` sorts the CPUs available to the evaluator container by number, gives the first 4 to the node `n1`, and takes another 8 for the load generator and the checking tools. With at least 18 available CPUs these are the 11th to the 18th in sorted order, otherwise the 5th to the 12th. With fewer than 12 available CPUs grading does not start, consistent with `[verifier.host]` in `task.toml`.
- Assets: the kit that `CB_F1_KIT` points to has four executable tools, the build image and the node image are on this machine, and the Docker client is usable. If any of these is missing, grading does not start.
- Memory and disk have no written requirement. The memory limits of the containers above can serve as a guide.

### Kit and image recipes

`tests/build-kit <checkout> <new-dir>` compiles the four tools from `infrastructure/` in the build image and installs the Python libraries in `tests/requirements.txt`. The build and node image recipes are in `images/toolchain/`.
