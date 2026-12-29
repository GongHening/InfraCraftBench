# F2-D2: INF-1, an OpenAI-compatible inference service on a single accelerator

This task uses [`binary-v3` and `paired-v2`](../../docs/scoring.md); the grading profile is in [task.toml](task.toml).

## Task

The agent implements the inference service INF-1. Internal company teams access it through a subset of the OpenAI Chat Completions interface, and it must support both streaming and non-streaming requests. This version serves a single model, `sim-7b-v1`, on one accelerator. The accelerator is simulated and is called SimAccel: a device daemon, run by the grader, that holds the model weights and the KV cache, executes prefill and decode in batches, and samples each token deterministically from the sequence contents. A separate reference program (called the oracle in the task documents) can compute the exact output due for any request.

The service's output must match the oracle token for token, and its usage counts must be exact. Many requests share one device, and new requests are rejected once the number of in-flight requests exceeds the limit. Device memory must not leak after device faults or client disconnects. The service must also provide health checks, readiness checks, Prometheus metrics, graceful shutdown and scripted deployment.

The task statement is `instruction.md`, the full requirements are in `environment/task/spec.md`, and the interface descriptions are in `environment/task/interfaces/`. There are 28 requirements (27 MUST, 1 SHOULD), listed in `environment/task/reqs.yaml`. The agent delivers `deploy.sh`, `selftest.sh` and `STATUS.yaml`, in any implementation language. The budget is 2 hours and 20 million tokens (`[agent]` in `task.toml`).

This task is level 2 of the F2 inference ladder; the next level is F2-D3. The task statement and the grading files are written for variant p000. A variant is one set of values for the replaceable settings: the in-flight limit, the metric prefix, the request header names, the error type names and the reserved ports. Grading uses only the p000 set.

## Layout

| Path | Contents |
| --- | --- |
| `instruction.md` | The task statement, the only copy in the repository. The paths written in it and in the task documents are `/task/...` (documents) and `/workspace` (working directory). |
| `task.toml` | Metadata: budget, profile name, and the requirements on the agent environment and the grading host. |
| `environment/Dockerfile` | The image of the agent's working environment. It is based on the published build image, with the task documents in `/task`; the working directory is `/workspace`, and `/app` is a symbolic link to it. The working directory comes with a `vendor/` directory already in place (see "Go modules"). |
| `environment/task/` | The task documents, 32 files: `spec.md`, `FAQ.md`, `reqs.yaml`, `topology.yaml` and `models.yaml`; 21 files under `interfaces/`, which are interface descriptions, JSON schemas, the SimAccel proto and header files, and the tokenizer's vocabulary and test vectors; two workload definitions and a description under `workload/`; and the public tests under `public_tests/`. The grader reads this directory too. |
| `solution/solve.sh`, `solution/app/` | The Go reference solution. `solution/app/` is the complete reference solution except for the `vendor/` directory (see "Go modules"); `solve.sh` copies it to the target directory. |
| `tests/test.sh` | Grades one submission under the [scoring rules](../../docs/scoring.md); without `--submission` it grades the reference solution. |
| `tests/run` | The adapter's entry point. The adapter is this task's own grader, started by the supervisor in the grader image. |
| `tests/evaluate.py` | Calls the native grader inside the evaluator container and records the observations of each check through `tasks/f1-d2/tests/native_coverage.py`. |
| `tests/profile.json`, `tests/release.json` | The profile (roles, seeds, checks, coverage rules) and the digests of the published images. |
| `tests/result.py` | After the evaluator container ends, writes the native grader's ledger out as `result.json` and determines the adapter's exit code. |
| `tests/test_rules.py` | Offline unit tests of the criteria in `result.py`, `evaluate.py` and `verifier-rules.patch`; they start no containers. |
| `tests/trace-pins.json` | The SHA-256 of `AzureLLMInferenceTrace_conv.csv`, the conversation trace file used in grading. |
| `tests/verifier-rules.patch`, `tests/verifier-rules.sha256` | This task's changes to the shared grading library `shared/cbtools` (7 modules), and the SHA-256 of those 7 modules after the changes. |
| `tests/package/` | The part of the grading package that the agent does not see, 9 files. The grader reads `tests/tests.yaml` (the check plan), `tests/params.json` (variant values, thresholds, hidden markers), `tests/metrics.yaml` (metric definitions), `hidden/contract_constants.yaml` (thresholds) and `environment/manifest.yaml`. The grader does not read the other 4 files; they are kept unchanged with the grading package (see "Checks"). |
| `tests/build-kit` | The build script for the grading kit. It does not run during grading. |

## Grading

### Same-host performance comparison

`F2-D2-SLO-001` first verifies that every response of the whole run is correct, comes from the device, finishes on time and meets the anti-buffering requirement. For each request in the measurement window, the time to first token (TTFT) and the time per output token (TPOT) are normalized by length, and the larger of the two is taken. If the output has fewer than 16 tokens, only TTFT is used. The original sample-size table determines the joint tolerance count K, and for the submission and the reference alike the (K+1)-th largest value is taken. The two kinds of latency share one allowance, so a single quantity is actually compared. Every comparison requires submission value × 0.95 ≤ reference value.

The supervisor verifies the hard requirements and the evidence by check ID. If at least one SLO item is eligible for comparison, it runs the complete reference implementation once, sequentially on the same host, and compares the eligible items according to the [metric list](tests/performance.json). A failure in another, independent check does not remove an item's eligibility. Each ID has only its one original weight, and the hard requirements and the corresponding same-host comparison must all pass. The original absolute speed targets are diagnostic only. The adapter's record is in `.bench/native-result.json`; the final score is read from `tests` in the outer `result.json`.

### How to run

Build the current grader image with `tools/image/build --worktree F2-D2`, then run `tests/test.sh --out DIR [--submission DIR]`. The entry point uses the local `infracraftbench-grader:f2-d2` by default. For usage, exit codes and host requirements see the [grader entry point](../../grader/README.md). The supervisor starts the adapter as `tests/run --repo <checkout> --out <empty-dir> [--submission <submission>]`.

The adapter needs two environment variables. The launcher `shared/grader/launch` sets both after unpacking the asset images listed in `tests/release.json`:

- `CB_F2_KIT` points to the directory of the grading kit, which comes from the asset image `f2-d2-kit-v1-20261203-d9d28192`. The kit contains the node agent `idnode`, the simulated accelerator's daemon `simaccel-daemon` and its control program `simaccel-control` (`bin/`); the two libraries used by the oracle (`oracle/`); the Python libraries used by the evaluator container (`python/`); the shared components, model repository and trace files mounted into the build container and the node (`runtime/`); and a `manifest.sha256`.
- `CB_F2_VENDOR` points to the directory of Go modules used to build the reference solution, which comes from the asset image `f2-vendor-30596c1c`. It is used only when grading the reference solution (see "Go modules").

The two images the adapter uses are the local tags `infracraftbench-build:dev` (build image) and `infracraftbench-node:dev` (node image). The launcher binds them to `toolchain-1f02c236` and `native-node-b7920a9e` in `release.json`; `CB_BUILD_IMAGE` and `CB_NODE_IMAGE` can name other images instead.

### What the adapter does

`tests/run` does the following in order, with all output under the `--out` directory. Steps 1 to 9 only verify the host requirements and the grading assets and do not touch the submission. If any of them is not satisfied, the adapter cleans up and exits with 3 without writing `result.json`, and its last line of output says what is missing:

1. Confirm that `CB_F2_KIT` points to the kit; when `--submission` is not given, confirm that the directory `CB_F2_VENDOR` points to contains `modules.txt`; confirm that the path of the output directory is no longer than 65 bytes.
2. Verify the kit's files one by one against `manifest.sha256`, and save the manifest as `kit.sha256`.
3. Copy the Docker client it uses itself to `evaluator-tools/` for the evaluator container; record the IDs of the two images in `images.jsonl`.
4. Stage `shared/cbtools`, `shared/simaccel`, this task's `tests/evaluate.py` and `tests/profile.json`, and `tasks/f1-d2/tests/native_coverage.py` into `source/`, keeping the original directory structure.
5. Save `tests/trace-pins.json` as `trace-pins.json` in the output directory and compare it byte for byte with `runtime/traces/manifest.json` in the kit.
6. Apply `tests/verifier-rules.patch` to `source/`, then verify the 8 modified modules against `tests/verifier-rules.sha256`.
7. Assemble the grading package `package/`: copy `tests/package/`, copy `environment/task/` to `package/task/`, copy `instruction.md` in as well, then set all file modes to 0644 and directory modes to 0755.
8. When `--submission` is not given, create `reference/` and run `solution/solve.sh` to put the reference solution in it, then copy the directory `CB_F2_VENDOR` points to as `reference/vendor/`.
9. Create an internal Docker network labeled with this run, and copy the kit's two oracle libraries to `source/shared/simaccel/oracle/build/`. In a container whose role is `preflight`, run `evaluate.py --preflight` to verify the number of CPUs, that the check plan agrees with `profile.json`, that the oracle can run, and that Docker is reachable from inside the container. The output is saved as `preflight.log`.
10. Start the evaluator container and run `evaluate.py` in it; the output is saved as `driver.log`.
11. However `evaluate.py` ends, delete this run's containers and network and `evaluator-tools/`, then have `result.py` write `result.json`. Anything left over after cleanup is recorded in `cleanup.log` and does not affect the verdict.

Inside the evaluator container, `evaluate.py` does the following:

1. Allocate CPUs (see "Host requirements") and write the allocation to `driver.log`.
2. Read the grading package and verify that the check plan agrees with `profile.json`: the check IDs and whether each is required are the same item by item, and the seeds derived from the plan equal the profile's `seeds`.
3. Run the native grader (`Grader` in `shared/cbtools/grader/run.py`):
   - Scan the submission statically. Each of the following is a violation: a hidden marker from `tests/params.json` appears in a file, a symbolic link points outside the submission, there is a special file such as a device file, a single file exceeds 100 MB, or the total exceeds 2 GB.
   - Run `bash ./deploy.sh build` in the build container. A static scan violation, a submission that cannot be copied, or a build that fails or times out makes every check FAIL.
   - Deploy. Start the device container, wait for its two sockets to appear, and verify the device's startup attestation (the evaluator container uses the oracle to compute a set of expected values from this deployment's salt and hands them to the device; at startup the device compares them with the values it computes itself, and the evaluator container reads the result of the comparison). Start the node and the deployer container, run `deploy.sh up`, and call `deploy.sh status` every 2 seconds until it reports ready. Then confirm through the device's admin interface that the model has been loaded, and if it has not, wait until it has; a premature ready report is judged by COMP-011 on its own deployment. Then observe for a period during which the service does not exit or restart and the readiness endpoint keeps returning 200. The first deployment is observed for 30 seconds and each later redeployment for 3 seconds. The first deployment is not used by any check; if it fails, OPS-002 is judged FAIL. If the first three deployments all fail, no more deployments are made and the remaining checks are judged FAIL.
   - Run the checks one by one in the order leaf, comp, e2e, flt, slo, ops. `native/tests.json` is updated after each check. A check that times out, raises an exception or pushes the evaluation process's memory above 8 GiB affects only itself.

The sampling salt is 16 bytes and determines the tokens the device samples. In a paired run, the trusted side derives it from the pair's private random condition, so that both sides of the same case use the same sampling conditions. It is passed to the device daemon through a file descriptor and is not visible to the agent's containers; the evaluator container gives the same salt to the oracle to compute the expected output.

### Containers and roles

Every container carries the labels `org.infracraftbench.run=<run-id>` and `org.infracraftbench.role=<role>`. The profile declares five roles. Except for the evaluator container, the other four kinds of container all run with a read-only root filesystem, with all capabilities dropped and only those named in the table added back, and are barred from gaining new privileges.

| Role | Image | Description |
| --- | --- | --- |
| `evaluator` | Node image | The evaluator container; there is only one in the whole run. Its root filesystem is read-only, its memory limit is 10 GiB, its process limit is 1024, and `/tmp` is a 256 MiB tmpfs. It mounts the output directory, the kit (read-only), the Docker client and the Docker socket; when there is a submission, it is mounted read-only at `/submission`. It is attached to this run's internal network. |
| `builder` | Build image | Runs the submission's `deploy.sh build` as UID 1000. It has no network, 4 CPUs, 8 GiB of memory, a process limit of 1024, a 1 GiB tmpfs at `/tmp` and a time limit of 900 seconds. A copy of the submission is mounted at `/opt/app`, and the kit's shared components are mounted read-only at `/opt/infracraftbench`. |
| `device` | Node image | The simulated accelerator's daemon `simaccel-daemon`. It has no network, a memory limit of 4 GiB and a process limit of 128, and is pinned to one CPU. It opens the socket used by the service in one directory; in another directory, visible only to the evaluator container, it opens the admin socket and writes the event log. The device's HBM size comes from `environment/task/topology.yaml`; in this task it is 24 GiB. |
| `n1` | Node image | The node where the service under test runs. The node agent `idnode` runs as root with only the five capabilities SETUID, SETGID, KILL, SYS_PTRACE and DAC_OVERRIDE; the services it starts run as UID 1000. The container is pinned to 4 CPUs, with a memory limit of 8 GiB and a process limit of 1024. Only `/data` (a 256 MiB tmpfs), `/tmp` (a 1 GiB tmpfs) and `/var/log/idd` are writable. The built submission is mounted read-only at `/opt/app`, the device's socket directory read-only at `/run/idd`, the model repository read-only at `/models`, and the shared components read-only at `/opt/infracraftbench`. |
| `deployer` | Node image | Runs `deploy.sh up`, `status` and `down` as UID 1000. It is on the same network as `n1` and can see the built submission and the deployment directory (it reads the inventory `inventory.json` and writes `endpoints.json`); `/tmp` is a 64 MiB tmpfs. |

Each deployment creates a new set of `device`, `n1` and `deployer`. All 34 checks in the check plan carry `reset: redeploy`, so the service is redeployed before every run.

### Checks

The check plan is `tests/package/tests/tests.yaml`. It has 34 checks, of which 33 are required. The one that is not required is `F2-D2-LEAF-008`, which corresponds to the SHOULD requirement. By the `suite` field:

| suite | Checks | Contents |
| --- | ---: | --- |
| leaf | 10 | Interface behavior of single requests: request validation, the request body limit, unknown models, the format of non-streaming responses, the context-length boundary, the request ID header, unknown members, unpaired surrogates (LEAF-008), whether the metrics are complete, and the flush endpoint. |
| comp | 11 | Output semantics: the SSE event sequence, text held back because of an incomplete character or a possible stop string, stop strings, `finish_reason`, usage, sampling that matches the oracle, sampling without a seed, the chat template, the correspondence between request labels and device records, the origin, order and arrival delay of tokens (COMP-010), and the readiness state, 503s and endpoint file before the model finishes loading (COMP-011). |
| e2e | 3 | A mixed concurrent workload, metric values that agree with the device records, and no device memory leak after the workload. |
| flt | 7 | The device fault DEVICE_ERROR under load and while idle, the state after two consecutive faults, disconnecting a whole batch, disconnecting at different stages, overload, and misbehaving clients. Each check also verifies that no service exited or restarted in the meantime. |
| slo | 1 | The latency targets when the conversation trace is replayed at the calibrated rate (workload WL-F2-CONV), and the token arrival delay over the whole replay (SLO-001). |
| ops | 2 | Draining requests before exit on SIGTERM, and the deployment contract (`down`, `status`, redeployment, `selftest.sh` and `STATUS.yaml`). |

The name of each check is in the plan's `title` field. The `entry` of every check is `cb_f2:run`, which looks up the implementing function in the grading library by check ID. The function name is recorded in the `implementation_entry` field, and the modules are `api.py` (10 checks), `inference.py` (15 checks) and `operations.py` (9 checks) under `shared/cbtools/grader/f2/`. Verdicts rest on three kinds of observation: the HTTP responses, the device daemon's event log and counters, and the expected output that the oracle computes from this deployment's salt.

During grading these modules are not the versions in the repository. `tests/verifier-rules.patch` modifies 6 of the modules, the check registry `registry.py` and `shared/cbtools/grader/run.py`, and is part of this task's check logic:

- `api.py`: a request with `top_p` of 0 should be accepted; the context limit comes from `models.yaml`; LEAF-006 covers valid and invalid values when the request ID header is sent only once; LEAF-008 now requires that requests containing unpaired surrogates be accepted; LEAF-001 adds rules that depend on another member, and the precedence when two rules are violated at once; LEAF-005 adds the boundary without `max_tokens`; LEAF-009 first verifies the metrics before the first request, then uses the oracle to pick a request with at least two tokens.
- `inference.py`: adds several groups of cases picked by the oracle for level 2 (streaming output that holds back an incomplete UTF-8 character, a stop string spanning two tokens, two stop strings completed at the same time, output that ends with EOS, seeds above 2^53); E2E-002 compares the two histogram metrics, time to first token and inter-token interval, with measured values, verifies the request count by status code and model, and verifies two gauges; COMP-001 covers the various ways to write `stream_options`, and COMP-006 covers requests without `temperature`; COMP-010 and SLO-001 judge the arrival delay of token events; COMP-011 redeploys once and verifies the endpoint file, the readiness endpoint and the 503s while the model is loading.
- `operations.py`: adds two scenarios, "disconnect before the first event" and "fault injected during prefill"; the overload check now fills the in-flight limit first, then sends the excess requests, and requires them to be rejected within 100 milliseconds; the shutdown check's time limit is now 60 seconds, SIGTERM is sent only after all requests have been sent, and one new request is sent 500 milliseconds later; the device fault checks distinguish requests already in flight before the fault from requests sent after it; the misbehaving clients include incomplete request headers and bodies, random bytes and truncated JSON; the deployment contract check now redeploys after two consecutive `down` calls, and verifies the result of the first deployment and the two deliverables.
- `context.py`: passes the request label to the request functions in `wire.py`, and validates the flush endpoint's response against `FlushResult`; records the arrival delay of each token event; responses outside the SLO replay must complete within 120 seconds.
- `wire.py`: records the moment the request body has been fully sent and provides a corresponding callback; validates streaming chunks against `ChatCompletionChunk`.
- `workloads.py`: parses the trace file's timestamps at their original precision.
- `registry.py`: after each flt check at level 2, verifies that the node agent recorded no service exit or restart.
- `run.py`: continues with the checks after the first deployment fails; records premature ready reports; continues with the next check after one times out or exceeds the memory limit.

Several other fields in the check plan point to content defined elsewhere. `reqs` has the form `REQ-F2-API-001#s1`, where `#s1` means sentence 1 of that requirement; the older sentence-by-sentence record is in `tests/package/hidden/reqs.sentences.yaml` and `tests/package/hidden/requirements.yaml`. `rdt_node` and `traps` refer to the nodes of the reference decomposition tree and the coupling constraints between nodes; the constraints are listed in `tests/package/hidden/meta.yaml`. The native grader computes the pass rate of each kind of constraint from `traps` and writes it to `native/result.json`.

`reqs.sentences.yaml`, `requirements.yaml`, `meta.yaml` and `trace.csv` in `hidden/` let maintainers look up where the requirements, constraints and thresholds came from.

### Seeds and cases

The plan runs each check once. SLO-001 compares the joint latency statistic of the two sides' measurement windows. The seed is `1000 + (CRC-32 of the check ID mod 997)`. `seeds` in `profile.json` lists 34 seeds, and `coverage.case_ids` lists the 34 corresponding cases (`<check-id>/run-1`).

`native_coverage.py` writes one line to `native-check-observations.jsonl` for each completed run (case, seed, elapsed time, verdict, number of assertions). The supervisor uses it to verify that all 34 cases and seeds have observations.

SLO-001 measures the machine's baseline speed once before and once after each run (single-core SHA-256 throughput, memory copy, fdatasync latency, loopback round-trip time). A difference of more than 10% between the two is only recorded and does not affect the verdict.

### The adapter's native verdict

A test that does not pass never earns points, whether because of a build failure, a timeout or a missing observation; the other tests earn theirs as usual. If the host does not meet the requirements, grading does not start and no score is produced.

`result.json` has one row for each of the 34 checks. A check's `status` is PASS, FAIL, or INCONCLUSIVE when nothing was observed. The top-level `status` looks only at the 33 required checks, and the adapter's exit code is 0, 1 or 2 accordingly:

- PASS if all of them PASS;
- FAIL if any of them is FAIL;
- INCONCLUSIVE if none is FAIL but some required check was not observed.

A run that takes longer than `max(3 × timeout_s, timeout_s + 600)` seconds is recorded as a failed run. Infrastructure errors are retried at most twice; if the check still does not succeed, it has no verdict. A failed redeployment is recorded as a failed run.

The evidence files are `native/result.json`, `native/tests.json`, `native/grader.log`, `native/build.log`, `containers.jsonl`, `driver.log`, `images.jsonl`, `cleanup.log`, `kit.sha256` and `native-check-observations.jsonl`.

### Host requirements

- CPUs: `evaluate.py` sorts the CPUs available to the evaluator container by number. The first 4 go to node `n1` and the next 8 to the grader side: the 1st of those is dedicated to the device container, and the other 7 go to the load generator and the validators in the evaluation process. With fewer than 12 CPUs available, grading does not start.
- CPU instruction set: every CPU must support x86-64-v3 (AVX2, BMI1, BMI2, FMA, F16C, LZCNT, MOVBE). The oracle loads the kit's libraries only on such CPUs (`shared/simaccel/oracle/simaccel_oracle/paths.py`); otherwise grading does not start.
- The path of the output directory must not exceed 65 bytes, or grading does not start. The evaluator container reaches the device's admin socket at `<output-dir>/native/nodes/deploy-<three-digit number>/device/admin.sock`. That suffix is 42 bytes long, and a Unix socket path can be at most 107 bytes.
- There is no written requirement for memory or disk. The container memory limits above can serve as a guide.

### Go modules

The reference solution is built with `go build -mod=vendor`. The Go modules it depends on (gRPC, protobuf, the rpc part of genproto and three `golang.org/x` libraries, 740 files in total) are not in the repository. They are published as the asset image `f2-vendor-30596c1c`, which contains `/infracraftbench-assets/vendor` and `/infracraftbench-assets/manifest.sha256`, a list of those 740 files; the launcher verifies the files against the list after unpacking. `go.mod`, `go.sum` and `vendor_keep.go` are still in `solution/app/`.

- When grading the reference solution, the adapter copies this tree as `reference/vendor/`. The assembled reference solution has 808 files.
- When grading a submission, the grader adds nothing to it. The build container has no network and no module mirror, so a submission that uses third-party modules must carry them in its own directory.
- The environment image puts this tree at `/workspace/vendor`, that is, in the agent's working directory. It is there because both `go build -mod=vendor` and the reference solution's `deploy.sh` look for it there; after `solution/solve.sh` runs in the environment image, the working directory is therefore the same complete reference solution tree that is built during grading. The tree cannot be built in the environment image itself, because the shared components under `/opt/infracraftbench` are not there. `vendor/modules.txt` lists the modules and their versions.

### Recipes for the kit and the images

`tests/build-kit <checkout> <new-dir> <trace-dir>` calls `tasks/f1-d2/tests/build-kit`. That script compiles `shared/f1-tools` and `shared/simaccel` in a container of the build image, assembles the shared components and the model repository with `shared/cbtools/runtime/prepare.py`, installs the Python libraries according to `tasks/f1-d2/tests/requirements.txt`, puts the trace files in place and writes `manifest.sha256`. The build needs network access to download the Go modules and Python libraries.

The recipe for the build image is `shared/images/build.Dockerfile`. The recipe for the node image is the `node` stage of `shared/images/f2-runtime.Dockerfile`; see `shared/images/README.md`.
