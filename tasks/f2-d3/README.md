# F2-D3: INF-2, continuous batching and preemption on an accelerator with limited memory

This task uses [`binary-v3` and `paired-v2`](../../docs/scoring.md); the grading profile is in [task.toml](task.toml).

## Task

The agent implements the inference service INF-2, the next version of INF-1 (F2-D2). The interface is still a subset of OpenAI Chat Completions and the model is still `sim-7b-v1`, but the service moves to an accelerator with less memory. The HBM is only 16 GiB, and once the model is loaded the KV cache holds only 5120 tokens, about the context of one long request. The accelerator is simulated and is called SimAccel: a device daemon, run by the grader, that holds the model weights and the KV cache, executes prefill and decode in batches, and samples each token deterministically from the sequence contents. A separate reference program (called the oracle in the task documents) can compute the exact output due for any request.

This version replaces the static batching engine of INF-1. A new request can start without waiting for unrelated requests to finish, and requests no longer reserve device memory for tokens they will not use. When the in-flight requests need more KV than the device holds, the engine preempts some of them (drops their KV and recomputes it later) instead of letting requests fail. All INF-1 requirements remain. In addition, the service must meet latency targets at a given request rate, complete every accepted request under sustained overload, stop using the device for a cancelled request within 1 second, and run for a long time without leaking device memory or growing host memory.

The task statement is `instruction.md`, the full requirements are in `environment/task/spec.md`, and the interface descriptions are in `environment/task/interfaces/`. There are 37 requirements (36 MUST, 1 SHOULD), listed in `environment/task/reqs.yaml`. The agent delivers `deploy.sh`, `selftest.sh` and `STATUS.yaml`, in any implementation language. The budget is 4 hours and 40 million tokens (`[agent]` in `task.toml`).

This task is level 3 of the F2 inference ladder; the previous level is F2-D2 and the next is F2-D4. The task statement and the grading files are written for variant p000. A variant is one set of values for the replaceable settings: the in-flight limit, the metric prefix, the request header names, the error type names and the reserved ports. Grading uses only the p000 set.

This profile is graded on a single host, and two values were reduced for that: the in-flight limit from 256 to 32, and the size of the overload burst from 512 to 40. The new values are in `environment/task/single-host-params.json` (the agent sees `/task/single-host-params.json`), and the task statement, the requirements and the interface cards use the same single-host parameters.

## Layout

| Path | Contents |
| --- | --- |
| `instruction.md` | The task statement, the only copy in the repository. The paths written in it and in the task documents are `/task/...` (documents) and `/workspace` (working directory). |
| `task.toml` | Metadata: budget, profile name, and the requirements on the agent environment and the grading host. |
| `environment/Dockerfile` | The image of the agent's working environment. It is based on the published build image, with the task documents in `/task`; the working directory is `/workspace`, and `/app` is a symbolic link to it. The working directory comes with a `vendor/` directory already in place (see "Go modules"). |
| `environment/task/` | The task documents, 39 files: `spec.md`, `FAQ.md`, `reqs.yaml`, `topology.yaml`, `models.yaml` and `single-host-params.json`; 21 files under `interfaces/`, which are interface descriptions, JSON schemas, the SimAccel proto and header files, and the tokenizer's vocabulary and test vectors; 8 workload definitions and a description under `workload/`; and the public tests under `public_tests/`. The grader reads this directory too. |
| `solution/solve.sh`, `solution/app/` | The Go reference solution. `solution/app/` is the complete reference solution except for the `vendor/` directory (see "Go modules"); `solve.sh` copies it to the target directory. For the implementation of continuous batching see `internal/engine/continuous.go` and its tests. |
| `tests/test.sh` | Grades one submission under the [scoring rules](../../docs/scoring.md); without `--submission` it grades the reference solution. |
| `tests/run` | The adapter's entry point. The adapter is this task's own grader, started by the supervisor in the grader image. |
| `tests/evaluate.py`, `tests/scenarios.py`, `tests/acquisition.py` | The three programs that run in the evaluator container: `evaluate.py` calls the native grader and writes the verdicts, `scenarios.py` replaces or wraps 19 checks (see "Checks changed for a single host"), and `acquisition.py` keeps an evidence record for each run. |
| `tests/profile.json`, `tests/release.json` | The profile (roles, seed numbers, checks, coverage rules) and the digests of the published images. |
| `tests/native.patch` | This task's changes to the shared grading library `shared/cbtools` (8 modules). It also contains one change to the simulated accelerator's source, `shared/simaccel`, which takes effect only when the kit is built. |
| `tests/test_deployment.py`, `tests/test_scenarios.py` | Unit tests that do not need Docker. The former tests deployment, the build, and the paths that write a verdict from any stage; the latter tests the verdict of each check with synthetic observations. |
| `tests/trace-pins.json` | The source addresses, sizes and SHA-256 of the two trace files used in grading (conversation and code completion). |
| `tests/package/` | The part of the grading package that the agent does not see, 9 files. The grader reads `tests/tests.yaml` (the check plan), `tests/params.json` (variant values, thresholds, hidden markers), `tests/metrics.yaml` (metric definitions), `hidden/contract_constants.yaml` (a description of the thresholds and workload lengths; it is loaded but plays no part in the verdicts, whose thresholds come from `params.json`) and `environment/manifest.yaml`. The grader does not read the other 4 files; they are kept unchanged with the grading package (see "Checks"). |
| `tests/build-kit`, `tests/requirements.txt`, `tests/prepare-traces.py`, `tests/seal-kit` | The build script for the grading kit, the versions of the Python libraries it installs with the SHA-256 of each wheel, the program that fetches the trace files, and the script that writes the kit's manifest. None of these four files is used during grading. |

## Grading

### Same-host performance comparison

`SLO-001`, `SLO-002` and `SLO-003` measure conversations, code completion with Poisson arrivals, and code completion with arrivals from the trace. Each run has 459 requests. The time to first token (TTFT) and the time per output token (TPOT) are normalized by each request's length budget, and the maximum of each is compared separately, 6 comparisons in all. If the output has fewer than 16 tokens, only TTFT counts. The two sides share one device clock calibration value, and queueing counts toward latency. `E2E-006` verifies that the time-to-first-token limit under on-demand allocation is still 1 second. Every comparison requires submission value × 0.95 ≤ reference value.

The supervisor verifies the hard requirements and the evidence by check ID. If at least one SLO item is eligible for comparison, it runs the complete reference implementation once, sequentially on the same host, and compares the eligible items according to the [metric list](tests/performance.json). A failure in another, independent check does not remove an item's eligibility. Each ID has only its one original weight, and the hard requirements and the corresponding same-host comparison must all pass. The original absolute speed targets are diagnostic only. The adapter's record is in `.bench/native-result.json`; the final score is read from `tests` in the outer `result.json`.

### How to run

Build the current grader image with `tools/image/build --worktree F2-D3`, then run `tests/test.sh --out DIR [--submission DIR]`. The entry point uses the local `infracraftbench-grader:f2-d3` by default. For usage, exit codes and host requirements see the [grader entry point](../../grader/README.md). The supervisor starts the adapter as `tests/run --repo <checkout> --out <empty-dir> [--submission <submission>]`.

The adapter needs two environment variables. The launcher `shared/grader/launch` sets both after unpacking the asset images listed in `tests/release.json`:

- `CB_F2_KIT` points to the directory of the grading kit, which comes from the asset image `f2-d3-kit-v1-20261203-015323da`. The kit contains the node agent `idnode`, the simulated accelerator's daemon `simaccel-daemon` and its control program `simaccel-control` (`bin/`); the two libraries used by the oracle (`oracle/`); the Python libraries used by the evaluator container (`python/`); the shared components, model repository and two trace files mounted into the build container and the node (`runtime/`); and a `manifest.sha256`.
- `CB_F2_VENDOR` points to the directory of Go modules used to build the reference solution, which comes from the asset image `f2-vendor-30596c1c`. It is used only when grading the reference solution (see "Go modules").

The two images the adapter uses are the local tags `infracraftbench-build:dev` (build image) and `infracraftbench-node:dev` (node image). The launcher binds them to `toolchain-1f02c236` and `native-node-b7920a9e` in `release.json`; `CB_BUILD_IMAGE` and `CB_NODE_IMAGE` can name other images instead. The adapter works through the local Docker socket; if `DOCKER_HOST` is set, it must be an address that starts with `unix://`.

### What the adapter does

`tests/run` does the following in order, with all output under the `--out` directory:

1. Confirm that the output directory is empty; if it is not, exit with 2. Confirm that `CB_F2_KIT` points to the unpacked kit; when `--submission` is not given, confirm that the directory `CB_F2_VENDOR` points to contains `modules.txt`.
2. Copy the Docker client it uses itself to `evaluator-tools/` for the evaluator container.
3. Verify the kit's files one by one against `manifest.sha256`, then verify the sizes and digests of the two trace files against `tests/trace-pins.json`; the results are recorded in `kit-validation.log`. Save the kit's manifest as `kit-manifest.sha256`, and record the IDs of the two images in `images.txt`.
4. Stage the source files the evaluator container will run into `source/`, with the same directory structure as the checkout: `shared/cbtools`, `shared/simaccel`, and `evaluate.py`, `acquisition.py`, `scenarios.py` and `profile.json` under `tasks/f2-d3/tests/`.
5. Apply `tests/native.patch` to `source/`, then copy the kit's two oracle libraries to `source/shared/simaccel/oracle/build/`.
6. Assemble the grading package `package/`: copy `tests/package/`, copy `environment/task/` to `package/task/`, and copy `instruction.md` in as well.
7. When `--submission` is not given, put the reference solution in the grading package's `solution/` directory, which is where the evaluator container always takes the reference solution from: create `package/solution/`, run `solution/solve.sh`, then copy the directory `CB_F2_VENDOR` points to as `package/solution/vendor/`.
8. Set the modes of the files in the grading package to 0644 or 0755, and of the directories to 0755.
9. Create an internal Docker network labeled with this run. Start the `preflight` container to run `evaluate.py --preflight`, which verifies the number of CPUs, the CPU instruction set, whether the check plan agrees with `profile.json`, whether the oracle can be loaded, and whether the two images exist. The output is in `host-checks.log`.
10. Start the evaluator container and run `evaluate.py` in it.
11. If `evaluate.py` is killed before it writes a result, run `evaluate.py --report` in the evaluator container to write the result from the checks already recorded. If the evaluator container cannot start either, the adapter writes the result itself, with no verdict for any check.
12. Delete this run's containers and network and `evaluator-tools/`, then look once more for containers or networks carrying this run's label, and write the outcome to `cleanup_verified` in `result.json`. Leftovers do not affect the verdict of any check. Finally, add the adapter's own few evidence files.

A failure in any step before the evaluator container starts in step 10 means that this host or the evaluation assets do not meet the requirements. The submission has not been touched at that point: the adapter exits with 3 without writing `result.json`, and the last line of output states the reason.

Inside the evaluator container, `evaluate.py` does the following:

1. Allocate CPUs (see "Host requirements").
2. Read the grading package.
3. Run `configure` from `scenarios.py`, which replaces or wraps the implementations of 19 checks and changes two time windows (see "Checks changed for a single host").
4. Run the native grader (`Grader` in `shared/cbtools/grader/run.py`):
   - Scan the submission statically. Each of the following is a violation: a hidden marker from `tests/params.json` appears in a file, a symbolic link points outside the submission, there is a special file such as a device file, a single file exceeds 100 MB, or the total exceeds 2 GB.
   - Run `./deploy.sh build` in the build container. If Docker fails to start the build container, retry once; a non-zero build exit code or a build longer than 900 seconds is a build failure. On a static scan violation or a build failure, no check passes.
   - Deploy. Start the device container, wait for its two sockets to appear, and verify the device's startup attestation (the evaluator container uses the oracle to compute a set of expected values from this deployment's salt and hands them to the device; at startup the device compares them with the values it computes itself, and the evaluator container reads the result of the comparison and stops on a mismatch). Start the node and the deployer container, run `deploy.sh up`, and call `deploy.sh status` every 2 seconds until it reports ready. Then confirm through the device's admin interface that the model has been loaded, and observe for a period during which the service does not exit or restart and the readiness endpoint keeps returning 200. The first deployment is observed for 30 seconds and each later redeployment for 3 seconds.
   - Run the checks one by one in the order leaf, comp, e2e, flt, slo, ops.
5. Run `acquisition.py` to collect the HTTP request records of each run into `native/acquisition.jsonl`.
6. Compare the native grader's ledger (`native/tests.json`) with the profile and write `result.json`. The ledger is updated after each check, so completed checks have a verdict whatever stage grading stops at.

The sampling salt is 16 bytes and determines the tokens the device samples. In a paired run, the trusted side derives it from the pair's private random condition, so that both sides of the same case use the same sampling conditions. It is passed to the device daemon through a file descriptor and is not visible to the agent's containers; the evaluator container gives the same salt to the oracle to compute the expected output.

### Containers and roles

Every container carries the labels `org.infracraftbench.run=<run-id>` and `org.infracraftbench.role=<role>`. The profile declares five roles, and there is also a `preflight` container that verifies the host. `builder`, `device`, `n1` and `deployer` all run with a read-only root filesystem, with all capabilities dropped and only those named in the table added back, and are barred from gaining new privileges.

| Role | Image | Description |
| --- | --- | --- |
| `evaluator` | Node image | The evaluator container; there is only one in the whole run. Its root filesystem is read-only, its memory limit is 4 GiB, its process limit is 1024, and `/tmp` is a 256 MiB tmpfs. It mounts the output directory, the kit (read-only), the Docker client and the Docker socket; when there is a submission, it is mounted read-only at `/submission`. The output directory is also mounted at `/grader-trial`; the evaluator container reaches the device's sockets through this short path, so the length of the output directory's path is not restricted. |
| `preflight` | Node image | Runs once before the evaluator container, with the same mounts and environment variables, but cannot see the submission. |
| `builder` | Build image | Runs the submission's `./deploy.sh build` as UID 1000. It has no network, 4 CPUs, 4 GiB of memory, a process limit of 1024, a 1 GiB tmpfs at `/tmp` and a time limit of 900 seconds. A copy of the submission is mounted at `/opt/app`, and the kit's shared components are mounted read-only at `/opt/infracraftbench`. |
| `device` | Node image | The simulated accelerator's daemon `simaccel-daemon`. It has no network, a memory limit of 512 MiB and a process limit of 128, and is pinned to one CPU. It opens the socket used by the service in one directory; in another directory, visible only to the evaluator container, it opens the admin socket and writes the event log. The device's HBM size comes from `environment/task/topology.yaml`; in this task it is 16 GiB. Deployments for slo checks set the device's time scale to 0.05; all other deployments use 1. |
| `n1` | Node image | The node where the service under test runs. The node agent `idnode` runs as root with only the five capabilities SETUID, SETGID, KILL, SYS_PTRACE and DAC_OVERRIDE; the services it starts run as UID 1000. The container is pinned to 4 CPUs, with a memory limit of 8 GiB and a process limit of 1024. Only `/data` (a 256 MiB tmpfs), `/tmp` (a 1 GiB tmpfs) and `/var/log/idd` are writable. The built submission is mounted read-only at `/opt/app`, the device's socket directory read-only at `/run/idd`, the model repository read-only at `/models`, and the shared components read-only at `/opt/infracraftbench`. |
| `deployer` | Node image | Runs `deploy.sh up`, `status` and `down` as UID 1000. It is on the same network as `n1` and can see the built submission and the deployment directory (it reads the inventory `inventory.json` and writes `endpoints.json`); `/tmp` is a 64 MiB tmpfs. |

Each deployment creates a new set of `device`, `n1` and `deployer`. All 50 checks in the check plan carry `reset: redeploy`, so the service is redeployed before every run.

### Checks

The check plan is `tests/package/tests/tests.yaml`. It has 50 checks, of which 49 are required. The one that is not required is `F2-D3-LEAF-008`, which corresponds to the SHOULD requirement. The first 34 are inherited from F2-D2 (with the task ID in the check ID changed to F2-D3, and an `inherit` field in the plan); the last 16 are new at this level. By the `suite` field:

| suite | Checks | Contents |
| --- | ---: | --- |
| leaf | 10 | Interface behavior of single requests, the same as in F2-D2. |
| comp | 13 | Output semantics (the same 11 checks as in F2-D2, of which COMP-010 also verifies the arrival delay of token events), plus request pairs that force the engine to preempt (COMP-012), and held-back bytes and stop-string prefixes across preemption (COMP-013). |
| e2e | 7 | A mixed concurrent workload, metric values that agree with the device records, and no device memory leak after the workload, plus preemption under the workload WL-F2-PREEMPT (E2E-004), a long-context workload in parallel with a mixed workload (E2E-005), requests that end early without slowing down others (E2E-006), and the accuracy of the preemption counter (E2E-007). |
| flt | 13 | The 7 checks of F2-D2, plus disconnecting during recomputation, disconnecting while waiting for device memory, disconnecting while preempted, and cancelling preempted and running requests in batches (FLT-008 to FLT-011), and device faults during recomputation and while a request is preempted (FLT-012, FLT-013). |
| slo | 3 | The latency targets when the conversation trace is replayed at the calibrated rate (SLO-001) and when the code completion workload arrives as a Poisson process (SLO-002) and as in the trace (SLO-003). |
| ops | 4 | Draining requests before exit on SIGTERM and the deployment contract, plus overload and recovery (OPS-003) and SIGTERM while a request is preempted (OPS-005). |

The name of each check is in the plan's `title` field. The `entry` of every check is `cb_f2:run`, which looks up the implementing function in the grading library by check ID. The function name is recorded in the `implementation_entry` field, and the modules are `api.py` (10 checks), `inference.py` (23 checks) and `operations.py` (17 checks) under `shared/cbtools/grader/f2/`. Verdicts rest on three kinds of observation: the HTTP responses, the device daemon's event log and counters, and the expected output that the oracle computes from this deployment's salt.

During grading these modules are not the versions in the repository. `tests/native.patch` modifies 6 of the modules, `shared/cbtools/grader/run.py` and `shared/cbtools/runtime/simaccel.py`, and is part of this task's check logic:

- `api.py`: a request with `top_p` of 0 should be accepted; the context limit comes from `models.yaml`; LEAF-006 covers valid and invalid values when the request ID header is sent only once; LEAF-008 now requires that requests containing unpaired surrogates be accepted. These changes are the same as in the F2-D2 patch.
- `inference.py`: E2E-007 reads the preemption counter 2 seconds after the workload ends; whether a request was preempted is now decided by whether the device's completion records show the same request writing the same range of positions more than once; the preemption counter must fall between the number of preempted requests and the number of repeated writes; the time to first token of requests that end early is judged by a statistical rule.
- `operations.py`: adds scenarios such as batch cancellation, disconnecting in the preempted state and injecting a fault in the preempted state, and adjusts several device fault and shutdown checks. After a cancellation, the generation times in the device records are used to verify that there are no new tokens later than 1000 milliseconds after the disconnect; FLT-004 and FLT-005 use requests that, according to the oracle, output at least 64 tokens; if a disconnect does not land in the target state, another request is tried.
- `context.py`, `wire.py`, `workloads.py`: the device log is sealed only once for a group of responses, which are then verified one by one; the moment the request body has been fully sent is recorded; idle connections already closed by the server are discarded before a connection is reused; invalid UTF-8 in the metrics text does not make the grader fail; the trace file's timestamps are parsed at their original precision; workload replay supports rates by phase and a warm-up phase.
- `run.py` adds the overload throughput threshold `over_goodput` for OPS-003, which is judged on that run's overload throughput.
- `runtime/simaccel.py`: adds two methods that read device records in bulk by request label.

Several other fields in the check plan point to content defined elsewhere. `reqs` has the form `REQ-F2-API-001#s1`, where `#s1` means sentence 1 of that requirement; the older sentence-by-sentence record is in `tests/package/hidden/reqs.sentences.yaml` and `tests/package/hidden/requirements.yaml`. `rdt_node` and `traps` refer to the nodes of the reference decomposition tree and the coupling constraints between nodes; the constraints are listed in `tests/package/hidden/meta.yaml`. The native grader computes the pass rate of each kind of constraint from `traps` and writes it to `native/result.json`.

`reqs.sentences.yaml`, `requirements.yaml`, `meta.yaml` and `trace.csv` in `hidden/` record the sentences of the requirements, the constraints of the reference decomposition tree, and their mapping to checks. The check IDs agree with `tests/package/tests/tests.yaml`. Sentences 1 and 3 of REQ-F2-KV-002 are verified by E2E-005 on a shorter workload: every request in the workload succeeds and matches the oracle, and after the workload ends, without calling flush, the device has no allocated KV blocks and no open sequences. Sentence 2 compares the number of successes across the 600-second intervals within 3600 seconds; no check corresponds to it.

### Checks changed for a single host

The check plan contains no long-running mixed workload. Device memory after a workload is verified by checks such as E2E-003 and E2E-005, and overload recovery is covered by OPS-003.

1. Values in the grading package. In `tests/package/tests/params.json` the device's HBM is 16 GiB, the KV capacity is 5120 tokens, the in-flight limit is 32 and the overload burst is 40. `WL-F2-PREEMPT.yaml` and `WL-F2-LONGCTX.yaml` in `environment/task/workload/` have changed ranges for the number of prompt and output tokens. The former uses 1193 to 1247 prompt tokens and 240 to 304 output tokens, so that 8 concurrent requests exceed the KV capacity and cross a block boundary early; the latter uses 3920 to 4096 prompt tokens, so that a long request occupies more than 90% of the device's KV capacity when it ends.
2. Before grading starts, `tests/scenarios.py` replaces or wraps the implementations of 19 checks:
   - LEAF-009: the metrics are already complete after deployment and before the first request is sent; labeled series are verified after the requests. LEAF-010: the response conforms to `FlushResult` in `admin.yaml`.
   - COMP-011: redeploys once and probes while the model is loading. Before loading ends, the endpoint file has been written and the addresses accept connections, `/readyz` does not return 200, a chat request gets a 503 within 1000 milliseconds, and `deploy.sh status` does not report ready.
   - E2E-002: adds one invalid request and one nonexistent model to the workload, and verifies one by one the request counts, token counts, queue depth, number of KV blocks, and the counts and means of the two histograms.
   - E2E-003: a mixed workload from 32 clients, after which device memory is verified; the flush response conforms to `FlushResult`.
   - OPS-002: the first deployment succeeds; `status` outputs exactly one line of valid JSON that agrees with its exit code; an unknown subcommand exits with a non-zero code; `selftest.sh` is executable; `STATUS.yaml` is valid; both `down` calls succeed, and `status` exits with a non-zero code afterwards.
   - E2E-004, E2E-005 and OPS-003 sample the resident memory of all service processes about once per second during the workload; it must not exceed 6 GiB.
   - FLT-004, FLT-006, FLT-007, FLT-011 and E2E-005 verify that the service processes did not exit or restart.
   - FLT-001, FLT-003: inject one DEVICE_ERROR while streaming responses are in progress, and require that the fault really interrupted work on the device, that the service issued a Reset to the device, and that the service processes did not exit or restart. FLT-003 injects twice, at least 60 seconds apart, and sends a new request 30 full seconds after each fault and verifies its output.
   - FLT-002: injects a fault while the device is idle, uses the device state to confirm that the injection took effect and that the Reset happened, then sends a new request 30 full seconds after the fault and verifies its output.
   - FLT-006: first sends streaming requests up to the in-flight limit (32), then 8 excess requests, and judges by the counting rule in the task statement: a 503 must not be returned while fewer than 32 requests are in flight, and must be returned when the service is certainly full. The median time of these 503s must not exceed 100 milliseconds, and the rejected requests must have produced no work on the device; cancellation and recovery follow. If no additional request arrived while the service was certainly full, there is no verdict.
   - FLT-007: sends an incomplete request body and disconnects, three times, with one normal request after each.
   - E2E-006: 29 rounds of requests that end early, with 16 concurrent requests per round. Each request outputs at most 64 tokens, the upper limit on the time to first token is 1000 milliseconds, and the verdict follows a statistical rule.
   - SLO-001, SLO-002, SLO-003: each run takes 459 requests, sent according to the specified trace or Poisson schedule, with an output limit of 32 tokens. The device's time scale is set to 0.05. The trusted side sends prefill and decode directly to the device to calibrate the ratio of the actual time taken by this machine's device to the original latency model. The value must be between 0.04 and 0.25, and both sides of the pair scale the arrival intervals and the full latency budget by the same ratio. SLO-001 also requires at least 99% of the token events in the whole run to arrive within 250 milliseconds of generation. SLO-002 also requires that, while a long request is still producing output, a short request that arrived later has already received its first token.
   - OPS-003: the overload phase lasts 8 seconds and the recovery phase 5 seconds; the response time limit and the overload throughput threshold are unchanged. Every 503 and every accepted request is judged by the same counting rule.
   In addition, every closed-loop load window in the grading library is at most 8 seconds. The window limits the time during which new requests are issued; requests already issued are all awaited to completion.
3. Deployments for slo checks set the device's time scale to 0.05 (see "Containers and roles").

### Seeds and cases

The plan runs each check once. SLO-001 to SLO-003 each compare the latency statistics of the two sides; E2E-006 keeps its original statistical threshold. The seed is `1000 + (CRC-32 of the check ID mod 997)`. `seeds` in `profile.json` lists run number 1, and `coverage.case_ids` lists 50 cases (`<check-id>/run-1`).

For each run that has request records, `acquisition.py` writes one line to `native/acquisition.jsonl`: the case, run number, seed, the check's verdict, the number of requests, the number of responses per HTTP status code, the first and last times, and the path and SHA-256 of the request record file. The coverage rules in `profile.json` require such a record for all 50 cases and run number 1, and `coverage.docker_roles` states the container role label that corresponds to each of the five roles; the supervisor verifies against these rules.

This task does not measure the machine's baseline speed (`canary` is set to off).

### The adapter's native verdict

A test that does not pass never earns points, whether because of a build failure, a timeout or a missing observation; the other tests earn theirs as usual. If the host does not meet the requirements, grading does not start and no score is produced.

Each check gets its own PASS, FAIL or INCONCLUSIVE (the evaluation program did not observe the facts a verdict needs). `status` in `result.json` combines the 49 required checks: FAIL if any is FAIL, otherwise INCONCLUSIVE if any is INCONCLUSIVE, and PASS if all pass; the adapter's exit code is 1, 2 or 0 accordingly. F2-D3-LEAF-008 does not affect the combination. If the host or the evaluation assets do not meet the requirements, the adapter exits with 3 and there is no `result.json`.

- A failed deployment fails only the check that needed it; the next check redeploys as usual. If none of the first three checks gets a ready deployment, grading stops, and the remaining checks take the status of the third.
- The first deployment is not used by the other checks. If it fails, the deployment contract check F2-D3-OPS-002 fails and the other checks run as usual.
- When `status` reports ready before the model has finished loading, only COMP-011 fails. The deployments of the other checks wait until the model is loaded before continuing; the time limit is still the 10 minutes of `up`.
- When a run takes longer than `max(3 × timeout_s, timeout_s + 600)` seconds, the check fails. Infrastructure errors are retried at most twice; if the check still does not succeed, it has no verdict. A cleanup error is only logged and the containers are force-removed; no check is affected.
- The overall grading time limit is given by `CB_GRADE_TIMEOUT_S`, 43200 seconds by default. Grading stops when the time left is not enough for another check, and checks that did not run fail.

The evidence files are `native/result.json`, `native/tests.json`, `native/acquisition.jsonl`, `native/build.json`, `native/build.log`, `native/grader.log`, `containers.jsonl`, `driver.log`, `cleanup.log`, `network.id`, `kit-validation.log`, `kit-manifest.sha256` and `images.txt`.

### Host requirements

- CPUs: `evaluate.py` sorts the CPUs available to the evaluator container by number. The first 4 go to node `n1` and the next 4 to the grader side: the 1st of those is dedicated to the device container, and the other 3 go to the load generator and the validators in the evaluation process. With fewer than 7 CPUs available, it exits with 3 and does not grade. `[verifier.host]` in `task.toml` says 8.
- CPU instruction set: every CPU must support x86-64-v3 (AVX2, BMI1, BMI2, FMA, F16C, LZCNT, MOVBE). The oracle loads the kit's libraries only on such CPUs (`shared/simaccel/oracle/simaccel_oracle/paths.py`); if this is not met, it exits with 3 and does not grade.
- There is no written requirement for memory or disk, and the adapter does not verify them. The container memory limits above can serve as a guide.

### Go modules

The reference solution is built with `go build -mod=vendor`. The Go modules it depends on (gRPC, protobuf, the rpc part of genproto and three `golang.org/x` libraries, 740 files in total) are not in the repository. They are published as the asset image `f2-vendor-30596c1c`, which contains `/infracraftbench-assets/vendor` and `/infracraftbench-assets/manifest.sha256`, a list of those 740 files; the launcher verifies the files against the list after unpacking. `go.mod`, `go.sum` and `vendor_keep.go` are still in `solution/app/`.

- When grading the reference solution, the adapter copies this tree as `package/solution/vendor/`. The assembled reference solution has 810 files.
- When grading a submission, the grader adds nothing to it. The build container has no network and no module mirror, so a submission that uses third-party modules must carry them in its own directory.
- The environment image puts this tree at `/workspace/vendor`, that is, in the agent's working directory. It is there because both `go build -mod=vendor` and the reference solution's `deploy.sh` look for it there; after `solution/solve.sh` runs in the environment image, the working directory is therefore the same complete reference solution tree that is built during grading. The tree cannot be built in the environment image itself, because the shared components under `/opt/infracraftbench` are not there. `vendor/modules.txt` lists the modules and their versions.

### Recipes for the kit and the images

`tests/build-kit <checkout> <new-dir> [trace-dir]` compiles the node agent in `shared/f1-tools` and `shared/simaccel` in a container of the build image (after applying the change to the simulated accelerator from `tests/native.patch`), assembles the shared components and the model repository with `shared/cbtools/runtime/prepare.py`, and installs the Python libraries according to `tests/requirements.txt`. That list gives the versions of nine libraries (the same as in `tasks/f1-d2/tests/requirements.txt`) and the SHA-256 of each library's wheel. pip installs with `--require-hashes --only-binary=:all:` and stops if the digest of a downloaded file does not match. `tests/prepare-traces.py` copies the two trace files from the given directory, or downloads them from the addresses recorded in `tests/trace-pins.json` when no directory is given, and verifies their sizes and digests. `tests/seal-kit` writes `manifest.sha256`. The build needs network access to download the Go modules and Python libraries.

The change that `tests/native.patch` makes to the simulated accelerator is this: when a device fault interrupts a Step, the daemon records each interrupted entry in its own diagnostic log. FLT-012 relies on these records to confirm which request the fault interrupted, so the daemon in the kit must be built with this change.

The recipe for the build image is `shared/images/build.Dockerfile`. The recipe for the node image is the `node` stage of `shared/images/f2-runtime.Dockerfile`; see `shared/images/README.md`.
