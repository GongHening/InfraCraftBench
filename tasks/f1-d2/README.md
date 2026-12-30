# F1-D2: KV-1, single-node in-memory key-value service

[Task configuration](task.toml) · [Checks and seeds](tests/profile.json) · [Rubric](tests/rubric.json) · [`binary-v3` and `paired-v2`](../../docs/scoring.md)

Run `./icb grade --task F1-D2 --out NEW_DIR` from the repository root to grade the reference.
Add `--submission DIR` to grade a submission. See [grading](../../docs/grading.md) for host options and results.
The common image supplies the [F1 load generator](../../docs/grading.md#f1-load-generator).

## Task

The agent implements KV-1, a shared low-latency key-value service with a single node that keeps its data only in memory. Clients reach it over long-lived connections with the binary protocol KVP, and can send several requests in a row on one connection without waiting for the previous answer. The service must provide versioned keys, conditional writes, keys with an expiry time, and ordered, paginated range scans. It must keep memory use within the configured capacity, keep misbehaving clients from slowing down the others, and meet its latency targets under the given workload. It must also provide health checks, readiness checks, Prometheus metrics, graceful shutdown and scripted deployment.

The task statement is `instruction.md`, the full requirements are in `environment/task/spec.md`, and the interface descriptions are in `environment/task/interfaces/`. There are 34 requirements (33 MUST, 1 SHOULD), listed in `environment/task/reqs.yaml`. The agent starts from an empty working directory and delivers `deploy.sh`, `selftest.sh` and `STATUS.yaml`, in any implementation language.

This task is level 2 of the F1 storage ladder; the next level is F1-D3. The task statement and the grading files are written for variant p000. A variant is one set of the replaceable values: the protocol's magic number, opcodes and status codes, the metric prefix and the reserved ports. The repository contains only the p000 set.

## Layout

| Path | Contents |
| --- | --- |
| `instruction.md` | The task statement, the only copy in the repository. The paths written in it and in the task documents are `/task/...` (documents) and `/workspace` (working directory). |
| `task.toml` | Grading profile, environment and host requirements, and runtime dependencies. |
| `environment/Dockerfile` | The image of the agent's working environment: based on the published build image, with the task documents in `/task`, the empty working directory at `/workspace`, and `/app` as a symbolic link to it. |
| `environment/task/` | The task documents, 23 files: `spec.md`, `FAQ.md`, `reqs.yaml`, `topology.yaml`, the interface descriptions and JSON schemas under `interfaces/`, the two workload definitions under `workload/`, and the public tests under `public_tests/`. The grader reads this directory too. |
| `solution/solve.sh`, `solution/app/` | The reference solution, 58 files, implemented in Go. The starting working directory is empty, so `solution/app/` is the complete reference solution, and `solve.sh` copies it to the target directory. |
| `tests/test.sh` | Start this task's evaluator and collect its results. |
| `tests/evaluate.py`, `tests/cluster.py`, `tests/native_coverage.py` | The three programs that run in the evaluator container: `evaluate.py` calls the native grader, `cluster.py` confines the node and deployer containers to the network of this run, and `native_coverage.py` leaves an observation record for every check. |
| `tests/result.py` | Run by `tests/test.sh` at the end; writes the saved verdicts to `result.json`. |
| `tests/test_*.py` | Offline unit tests of the adapter and of this task's check module; they start no containers. |
| `tests/profile.json` | The profile (roles, seeds, checks, coverage rules). |
| `tests/package/` | Check plan, parameters, protocol, constants, requirement trace table and 20 modules under `tests/suites/`. |
| `tests/native_grader/` | Native executor, submission validation, deployment context and result collection. |
| `tests/build-kit`, `tests/requirements.txt` | The build script of the grading kit and the list of Python libraries it installs. Not run during grading. |

## Grading

### Same-host performance comparison

`B-SLO-001` uses WL-F1-A with 24,000 scheduled arrivals per second. `B-SLO-003` keeps the same load and adds 1,000 idle connections and 10 slow connections. Both measurements are timed from the scheduled send time, and GET and PUT are compared separately, which gives 4 metrics.

Tail latency is the smallest time bound that satisfies the original binomial test at 99% confidence. Open-loop latency counts from the scheduled send time, and a key that was preloaded and has been neither deleted nor expired must hit. For latency, submission × 0.95 ≤ reference must hold.

The supervisor verifies the hard requirements and the evidence by check ID. If at least one SLO is eligible for comparison, it runs the complete reference implementation once, sequentially on the same host, and compares the eligible items by the [metric list](tests/performance.json). A failure of another, independent check does not cancel that eligibility. Each ID counts once at its assigned weight, and the hard requirements and the corresponding same-host comparison must all pass. Absolute speed targets are diagnostic only. The adapter's record is in `.bench/native-result.json`; the final score is in `tests` of the outer `result.json`.

### How to run

Run `./icb grade --task F1-D2 --out NEW_DIR [--submission DIR]` as described in the [grader guide](../../docs/grading.md). The supervisor starts `tests/test.sh --repo <checkout> --out <empty-dir> [--submission <submission>]`.

`task.toml` selects `f1-kit` from [assets/catalog.toml](../../assets/catalog.toml). The launcher sets `CB_F1_KIT` to the directory containing the evaluator’s Python libraries and four tools, `idnode` (node agent), `idload` (load generator), `idcheck` (linearizability checker) and `idfs` (fault-injecting volume). The adapter uses the separate `idload` package selected in `task.toml` for paired measurements.

The `build` and `native-node` entries in [images/catalog.toml](../../images/catalog.toml) map `toolchain-1f02c236` and `native-node-b7920a9e` to `infracraftbench-build:dev` and `infracraftbench-node:dev`. The launcher creates missing aliases. `CB_BUILD_IMAGE` and `CB_NODE_IMAGE` can select other images.

### What the adapter does

`tests/test.sh` does the following in order; all output goes under the `--out` directory:

1. Installs `idload` alongside the other three tools in `paired-kit/bin` and records their digests in `paired-tools.sha256`.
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
3. Runs the native grader (`Grader` in `tests/native_grader/run.py`). It scans the submission statically: the hidden marker from `tests/params.json` appearing in a file, a symbolic link pointing outside the submission, a special file such as a device file, a single file over 100 MB or a total over 2 GB all count as violations. A submission with a violation is not built, and all its checks are recorded as FAIL. The native grader then runs `deploy.sh build` in the build container, starts the node and deployer containers, runs `deploy.sh up`, waits for `deploy.sh status` to report ready, and observes for 30 seconds that the service does not exit or restart and that the readiness endpoint keeps returning 200 (each later redeployment is observed for only 3 seconds). Finally it runs the checks one by one in the order leaf, comp, e2e, flt, slo, ops, pub.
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

The check plan is `tests/package/tests/tests.yaml`, with 72 checks, 71 of them required. The diagnostic check is `F1-D2-PUB-001`. By the `suite` field there are 20 leaf, 27 comp, 6 e2e, 10 flt, 2 slo, 6 ops and 1 pub checks.

The `entry` of each check names a module and a function. All 20 modules are in `tests/package/tests/suites/`, including `d2_checks.py`. The checks form two groups that were written independently. The latency requirements are checked by `F1-D2-B-SLO-001` (REQ-F1-SLO-001) and `F1-D2-B-SLO-003` (REQ-F1-ROB-003) of group B. `REQ-F1-SLO-002` is a SHOULD; the diagnostic check `F1-D2-PUB-001` measures it, and it affects neither the verdict nor the score.

`d2_checks.py` has three entries. Each runs the check of the same name from the other local modules first and then the assertions this task adds:

| Check | Added assertions |
| --- | --- |
| `F1-D2-FLT-004` | The stopped reader of REQ-F1-RES-003: one connection requests 64 MiB of data without reading it, then sends 48 PUTs of 1 MiB. The bytes the service has read in but not yet processed must not exceed 16 MiB plus one frame. The amount read in is the bytes the client has sent, minus the bytes unacknowledged at the client and the bytes unread in the node's kernel; a PUT that another connection can see counts as processed. The client then resumes reading, and every request must be answered correctly. |
| `F1-D2-OPS-003` | `selftest.sh` exists and `STATUS.yaml` conforms to the schema; every kv address in the endpoints file can complete HELLO and PING; nothing on the node listens on 7071 or 9464; in the environment of every process of the service, the values of the 7 reserved variables match those given by the node agent. |
| `F1-D2-PUB-001` | REQ-F1-SLO-002: WL-F1-E runs at 500 operations per second, measured for 60 seconds after loading the data and warming up for 10 seconds; the p99 of SCAN must not exceed 4.7 ms and every status must be OK. |

- The group with IDs like `F1-D2-LEAF-001` is in the modules `leaf.py`, `comp.py`, `e2e.py`, `flt.py`, `ops.py` and `pub.py`, with shared functions in `_common.py`. `slo.py` is assembled too, but the check plan does not reference it.
- Checks such as `F1-D2-B-LEAF-001` use the `b2_*.py` modules and the shared helpers in `_b2_*.py`.

Some other fields in the check plan point to content defined elsewhere:

- `reqs` looks like `REQ-F1-API-006#s2`, where `#s2` means the 2nd sentence of that requirement. The original text of each sentence is in `tests/package/hidden/reqs.sentences.yaml`; `text` in `environment/task/reqs.yaml` is the full text with the sentences joined together.
- `rdt_node` and `traps` refer to the nodes of the reference decomposition tree and the coupling constraints between nodes, defined in `tests/package/hidden/rdt.yaml`. The native grader computes the pass rate of each kind of constraint from `traps` and writes it to `traps` in `native/result.json`.

The grader does not read these two files. `hidden/trace.csv` is also for maintainers; it maps requirements to checks.

### Seeds and repetitions

Each check runs once, per its `seeds: 1`, with the seed `1000 + (CRC-32 of the check ID mod 997)`. The 72 checks make 72 runs in total. `seeds` in `profile.json` lists 72 seeds, and `coverage.case_ids` lists 72 cases (`<check-id>/run-1`).

For every completed run, `native_coverage.py` writes a record to `native-check-observations.jsonl` with the case, seed, duration, verdict and number of assertions. The supervisor uses it to verify that every case and seed was observed.

For each check in `native/tests.json`, `runs` is the planned number of runs, `observed_runs` lists the case, seed and verdict of the runs that actually produced a result, and `missing_seeds` lists the seeds without an observation. If a check cannot reach a verdict or an infrastructure failure interrupts it, the runs without a result do not count toward coverage.

`statistical` checks measure the machine's baseline speed (single-core SHA-256 throughput, memory copy, fdatasync latency, loopback round-trip time) before and after every run. A difference of more than 10% is only recorded and does not affect the verdict.

### The adapter's native verdict

`status` in `result.json` is PASS, FAIL or INCONCLUSIVE, and the adapter's exit code is 0, 1 or 2 accordingly:

- PASS if all 71 required checks are PASS; FAIL if any required check is FAIL; INCONCLUSIVE if none is FAIL but some required check has no verdict. The diagnostic check does not affect `status`.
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
