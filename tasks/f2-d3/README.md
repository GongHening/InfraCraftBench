# F2-D3: INF-2, continuous batching and preemption on an accelerator with limited memory

[Task configuration](task.toml) · [Checks and seeds](tests/profile.json) · [Rubric](tests/rubric.json) · [`binary-v3` and `paired-v2`](../../docs/scoring.md)

Run `./icb grade --task F2-D3 --out NEW_DIR` from the repository root to grade the reference.
Add `--submission DIR` to grade a submission. See [grading](../../docs/grading.md) for host options and results.

## Task

The agent implements the inference service INF-2, the next version of INF-1 (F2-D2). The interface is still a subset of OpenAI Chat Completions and the model is still `sim-7b-v1`, but the service moves to an accelerator with less memory. The HBM is only 16 GiB, and once the model is loaded the KV cache holds only 5120 tokens, about the context of one long request. The accelerator is simulated and is called SimAccel: a device daemon, run by the grader, that holds the model weights and the KV cache, executes prefill and decode in batches, and samples each token deterministically from the sequence contents. A separate reference program (called the oracle in the task documents) can compute the exact output due for any request.

This version replaces the static batching engine of INF-1. A new request can start without waiting for unrelated requests to finish, and requests no longer reserve device memory for tokens they will not use. When the in-flight requests need more KV than the device holds, the engine preempts some of them (drops their KV and recomputes it later) instead of letting requests fail. The client of a preempted request sees a pause and nothing else.

All INF-1 requirements remain, and they now have to hold while the device memory is short. A device fault costs the requests in flight a pause, not their results, also those that wait for memory or are being recomputed. A client that leaves gives its place and its device memory back within 1 second, whatever its request was doing, and clients that stop reading do not disturb the others even when their generations need the whole device. In addition, the service must share the memory fairly (small requests do not wait behind a large one that waits, and the large one is not starved by them), meet latency targets at a given request rate, and complete every accepted request under sustained overload.

The task statement is `instruction.md`, the full requirements are in `environment/task/spec.md`, and the interface descriptions are in `environment/task/interfaces/`. There are 38 requirements (37 MUST, 1 SHOULD), listed in `environment/task/reqs.yaml`. The agent delivers `deploy.sh`, `selftest.sh` and `STATUS.yaml`, in any implementation language.

This task is level 3 of the F2 inference ladder; the previous level is F2-D2 and the next is F2-D4. The task statement and the grading files are written for variant p000. A variant is one set of values for the replaceable settings: the in-flight limit, the metric prefix, the request header names, the error type names and the reserved ports. Grading uses only the p000 set.

## Layout

| Path | Contents |
| --- | --- |
| `instruction.md` | The task statement, the only copy in the repository. The paths written in it and in the task documents are `/task/...` (documents) and `/workspace` (working directory). |
| `task.toml` | Metadata: profile name, and the requirements on the agent environment and the grading host. |
| `environment/Dockerfile` | The image of the agent's working environment. It is based on the published build image, with the task documents in `/task`; the working directory is `/workspace`, and `/app` is a symbolic link to it. The working directory comes with a `vendor/` directory already in place (see "Go modules"). |
| `environment/task/` | The task documents, 38 files: `spec.md`, `FAQ.md`, `reqs.yaml`, `topology.yaml` and `models.yaml`; 21 files under `interfaces/`, which are interface descriptions, JSON schemas, the SimAccel proto and header files, and the tokenizer's vocabulary and test vectors; 8 workload definitions and a description under `workload/`; and the public tests under `public_tests/`. The grader reads this directory too. |
| `solution/solve.sh`, `solution/app/` | The Go reference solution. `solution/app/` is the complete reference solution except for the `vendor/` directory (see "Go modules"); `solve.sh` copies it to the target directory. The engine is in `internal/engine/`: `engine.go` (the main loop and the life of a job), `schedule.go` (admission and preemption: who gets the device memory), `step.go` (what a Step contains) and `recover.go` (start-up and device faults). |
| `tests/test.sh` | The adapter's entry point. The adapter is this task's own grader, started by the supervisor in the grader image. |
| `tests/evaluate.py`, `tests/acquisition.py` | Run in the evaluator container: `evaluate.py` deploys the submission, calls the native grader and writes the verdicts, and `acquisition.py` keeps an evidence record for each run. |
| `tests/scenarios.py`, `tests/cases.py`, `tests/metrics.py`, `tests/faults.py` | Task checks (see "Checks"). `scenarios.py` holds those of device memory, preemption, fairness, speed and deployment, and the table that assigns a function to every check ID; `cases.py` those of single requests, and the requests that are chosen with the oracle; `metrics.py` those of the metrics; `faults.py` those of device faults, disconnects, overload and shutdown. |
| `tests/profile.json`, `tests/rubric.json`, `tests/performance.json` | Roles, seeds and check coverage, group points, and same-host comparison metrics. |
| `tests/native_grader/` | Local executor, cluster, submission checks, device manager and inference checks under `f2/`. |
| `tests/runtime/simaccel/` | Device implementation for the grading kit. |
| `tests/test_*.py`, `tests/staging.py` | Offline regression tests and stand-ins for the evaluator, device and server. The tests exercise deployment, verdicts on correct and defective observations, and consistency of the plan, profile, public requirements and private records. |
| `tests/trace-pins.json` | The source addresses, sizes and SHA-256 of the two trace files used in grading (conversation and code completion). |
| `tests/package/` | The part of the grading package that the agent does not see, 9 files. The grader reads `tests/tests.yaml` (the check plan), `tests/params.json` (variant values, thresholds, hidden markers), `tests/metrics.yaml` (metric definitions), `hidden/contract_constants.yaml` (a copy of the thresholds; the verdicts take them from `params.json`) and `environment/manifest.yaml`. The other 4 files are records for maintainers (see "Checks"). |
| `tests/build-kit`, `tests/requirements.txt`, `tests/prepare-traces.py` | Build the grading kit and prepare its trace inputs. |

## Reference implementation

The Go server keeps a job's prompt, sampling seed and generated tokens on the host. The scheduler in
[`schedule.go`](solution/app/internal/engine/schedule.go) counts occupied blocks and at most one extra block
for growth. Smaller jobs may pass a waiting job only if they leave enough capacity for it to run once the
older jobs finish. If the oldest job needs more space, the scheduler evicts the youngest running jobs first.
Evicted jobs retain their original queue positions.

[`step.go`](solution/app/internal/engine/step.go) rebuilds a sequence from its saved history without
sending earlier tokens again. The HTTP handler retains the stream state, including text held back for
possible stop strings. After a device error, [`recover.go`](solution/app/internal/engine/recover.go)
restores the device and requeues surviving jobs. The engine handles cancellation while a job waits
as well as while it owns device memory.

## Grading

### Same-host performance comparison

`SLO-001`, `SLO-002` and `SLO-003` replay conversations, code completions with Poisson arrivals, and code completions with the arrivals of the trace, 459 requests each, on a device whose clock runs at 0.05 of its normal scale. Such a run first has to meet its hard requirements (see "Checks"). Then the time to first token (TTFT), in which queueing counts, and the time per output token (TPOT) of each request are divided by a budget that depends on the lengths of the prompt and the output. If the output has fewer than 16 tokens, only TTFT is used. The largest TTFT ratio and the largest TPOT ratio of a run are compared separately, 6 comparisons in all. Every comparison requires submission value × 0.95 ≤ reference value. A zero reference value requires a measured zero. A missing submission measurement fails the comparison.

The arrival gaps and the budgets are scaled by the measured ratio of the device's wall time to its latency model. The evaluator measures it once for a pair of runs, by sending prefills and decodes to the idle device itself; it has to lie between 0.04 and 0.25.

The supervisor verifies the hard requirements and the evidence by check ID. If at least one SLO check meets its hard requirements, the supervisor runs the complete reference implementation once, after the submission and on the same host, and compares the values of the eligible checks according to the [metric list](tests/performance.json). Each SLO check qualifies independently. A check earns its points only if its hard requirements and both of its comparisons pass. Whether a ratio is above 1 is recorded for diagnosis only. The adapter's record is in `.bench/native-result.json`; the final score is read from `tests` in the outer `result.json`.

### How to run

Run `./icb grade --task F2-D3 --out NEW_DIR [--submission DIR]`. For usage, exit codes and host requirements see the [grader entry point](../../docs/grading.md). The supervisor starts the adapter as `tests/test.sh --repo <checkout> --out <empty-dir> [--submission <submission>]`.

The launcher resolves `f2-d3-kit` and `f2-vendor` from [assets/catalog.toml](../../assets/catalog.toml) and sets two environment variables for the adapter.

- `CB_F2_KIT` points to the directory of the grading kit, which comes from the asset image `f2-d3-kit-v1-20261203-015323da`. The kit contains the node agent `idnode`, the simulated accelerator's daemon `simaccel-daemon` and its control program `simaccel-control` (`bin/`); the two libraries used by the oracle (`oracle/`); the Python libraries used by the evaluator container (`python/`); the shared components, model repository and two trace files mounted into the build container and the node (`runtime/`).
- `CB_F2_VENDOR` points to the directory of Go modules used to build the reference solution, which comes from the asset image `f2-vendor-30596c1c`. It is used only when grading the reference solution (see "Go modules").

`task.toml` selects `build` and `native-node` from [images/catalog.toml](../../images/catalog.toml). The launcher reuses local aliases `infracraftbench-build:dev` and `infracraftbench-node:dev`, creating missing ones from `toolchain-1f02c236` and `native-node-b7920a9e`, respectively. `CB_BUILD_IMAGE` and `CB_NODE_IMAGE` override the aliases. The adapter requires a local Docker socket. If set, `DOCKER_HOST` must start with `unix://`.

### What the adapter does

`tests/test.sh` does the following in order, with all output under the `--out` directory:

1. Confirm that the output directory is empty; if it is not, exit with 2. Confirm that `CB_F2_KIT` points to the unpacked kit; when `--submission` is not given, confirm that the directory `CB_F2_VENDOR` points to contains `modules.txt`.
2. Copy the Docker client it uses itself to `evaluator-tools/` for the evaluator container.
3. Verify the sizes and digests of the two workload traces against `tests/trace-pins.json`.
4. Stage `infrastructure/cbtools` and `infrastructure/simaccel` in `source/` with the task's simulator customization. Stage `evaluate.py`, `acquisition.py`, `scenarios.py`, `cases.py`, `metrics.py`, `faults.py`, `native_grader/`, `profile.json` and `performance.json` under `source/tasks/f2-d3/tests/`.
5. Copy the kit's two oracle libraries to `source/infrastructure/simaccel/oracle/build/`.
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
3. Run `configure` from `scenarios.py`, which registers each scenario in the native grader (see "Checks").
4. Run the native grader (`Grader` in `tests/native_grader/run.py`):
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

Each deployment creates a new set of `device`, `n1` and `deployer`. All 53 checks in the check plan carry `reset: redeploy`, so the service is redeployed before every run.

### Checks

The check plan is `tests/package/tests/tests.yaml`. It has 53 checks, of which 52 are required. The one that is not required is `F2-D3-LEAF-008`, which corresponds to the SHOULD requirement. A check whose ID ends like that of a check of F2-D2 has the same subject, and the load is adapted to a device with less memory; 18 checks are new at this level. By the `suite` field:

| suite | Checks | Contents |
| --- | ---: | --- |
| leaf | 10 | Interface behavior of single requests: request validation, the request body limit, unknown models, the format of non-streaming responses, the context-length boundary, the request ID header, unknown members, unpaired surrogates (LEAF-008), whether the metrics are complete, and the flush endpoint. |
| comp | 13 | Output semantics (COMP-001 to COMP-009), the origin, order and arrival delay of tokens (COMP-010), the readiness state, 503s and endpoint file before the model finishes loading (COMP-011), and outputs across preemption (COMP-012, COMP-013). |
| e2e | 9 | A mixed concurrent workload (E2E-001), metrics that agree with the responses and the device records (E2E-002), flushes during and after a load (E2E-003), and the workloads that need more memory than the device has (see "Memory and fairness checks"). |
| flt | 14 | The device fault DEVICE_ERROR, clients that leave, overload, and clients that misbehave (see "Fault and overload checks"). |
| slo | 3 | The latency comparison when the conversation trace is replayed (SLO-001) and when the code completion workload arrives as a Poisson process (SLO-002) and as in the trace (SLO-003). |
| ops | 4 | The deployment contract (OPS-002), overload and recovery (OPS-003), and draining 16 requests before exit on SIGTERM (OPS-001, OPS-005). |

The plan names each check in `title` and records its function in `implementation_entry`. The `entry` of every check is `cb_f2:run`, which looks up the implementing function by check ID. The modules in `tests/` are `cases` (10 checks), `metrics` (3), `faults` (16) and `scenarios` (15). The other 9 checks are functions of `api.py` and `inference.py` under `tests/native_grader/f2/`. The `configure` function in `scenarios.py` registers the task scenarios and their service and memory checks. Verdicts use the HTTP responses, the device daemon's event log and counters, and the expected output that the oracle computes from this deployment's salt.

- Every successful response is compared with the oracle's output token by token, and its tokens with the ones that the device has produced for its request ID. A token that was sampled twice is a failure, unless a DEVICE_ERROR was applied while the request ran or up to 30 seconds before.
- A response has to end within 120 seconds, or within the `response_wait_ms` of its workload (600 seconds for WL-F2-PREEMPT, WL-F2-LONGCTX and WL-F2-OVER).
- The grader detects recomputation when a Step writes a position that an earlier Step wrote for the same request. To establish a wait for recomputation, it confirms that a Step wrote KV before the sequence closed and that the unfinished request had no open sequence at the time of the disconnect, fault or shutdown.
- The checks that run a load, except E2E-001 and the slo checks, end with a look at the device, which must have no open sequence and no allocated block. They do not flush before that. Only FLT-011 does, to judge the flush as well.
- The checks of the flt suite and E2E-005 also verify that the node agent recorded no exit or restart of a service. E2E-004, E2E-005 and OPS-003 sample the resident memory of all service processes about once per second; it must not exceed 6 GiB.
- The slo checks require that every response is correct, comes from the device and ends within 60 seconds of wall time. SLO-001 also requires that at least 99% of the token events of the whole run arrive within 250 milliseconds of their production. SLO-002 also requires that a short request that arrives during a long stream gets its first token before the long one has finished.

The evaluator uses the following modules in `tests/native_grader/` and its `f2/` directory.

- `api.py`: a request with `top_p` of 0 is accepted; the context limit comes from `models.yaml`; LEAF-006 sends the request ID header once, with valid and invalid values; LEAF-008 requires that requests containing unpaired surrogates are served.
- `context.py`: applies the response bounds and the rule about repeated tokens; reads the device's log once for a group of responses and then verifies them one by one; validates the flush endpoint's response against `FlushResult`; metrics that are not UTF-8 are a failure of the submission.
- `wire.py`: records the moment the request body has been fully sent; lets a check close a connection from another thread and records when; validates streaming chunks against `ChatCompletionChunk`; discards an idle connection that the server has closed before it is reused.
- `workloads.py` parses the trace timestamps at their original precision and builds WL-F2-OVER from consecutive parts of the trace. Both CODE arrival modes use a seeded window of consecutive request shapes and fill each prompt with synthetic source code and comments at the measured token length. The latency comparison runs in `paired.py`.
- `run.py`: writes messages that quote unpaired surrogates to the log; binds the random condition of a paired run to the planned case, so that a repeated deployment keeps it.
- `simaccel.py`: reads the produced tokens and the completed Step entries of many requests with one look at the device's log, and lists the device's account of every request ID.

Several other fields in the check plan point to content defined elsewhere. `reqs` has the form `REQ-F2-API-001#s1`, where `#s1` means sentence 1 of that requirement; the record of the sentences and of what each check observes for them is in `tests/package/hidden/reqs.sentences.yaml` and `tests/package/hidden/requirements.yaml`. `rdt_node` and `traps` refer to the nodes of the reference decomposition tree and the coupling constraints between nodes; the constraints are listed in `tests/package/hidden/meta.yaml`. The native grader computes the pass rate of each kind of constraint from `traps` and writes it to `native/result.json`.

`reqs.sentences.yaml`, `requirements.yaml`, `meta.yaml` and `trace.csv` in `hidden/` let maintainers look up what the requirements, constraints and thresholds are based on. `tests/test_plan.py` compares them with the task documents and the check plan.

### Memory and fairness checks

The KV cache holds 5120 tokens. Each of these checks sends requests that together need more than that, or ask for more in `max_tokens`, and compares every response with the oracle. The last column names a simplification of the engine that the check finds.

| Check | Stimulus | Additional requirement | Fails, for example |
| --- | --- | --- | --- |
| COMP-012 | 12 requests with 192 to 256 prompt tokens and 512 to 1024 output tokens, streaming or not, four of them without a seed | At least one was preempted. | An engine that samples again what a preempted request had, or reserves memory for `max_tokens`. |
| COMP-013 | 12 such streams with stop strings that hold the last character of a third of the tokens back; up to four rounds, until a request was preempted with text held back | Every token event carries the text of the stream algorithm. | An engine that loses the held text with the KV, or sends it at the preemption. |
| E2E-004 | 8 clients with WL-F2-PREEMPT | As COMP-012. | As COMP-012. |
| E2E-005 | WL-F2-SOAK for 30 seconds: 8 clients with WL-F2-MIX, 4 with WL-F2-PREEMPT, one with WL-F2-LONGCTX; every 5 seconds a quarter of the requests in flight lose their client | The device is empty directly after the last response, and nothing happened for an abandoned request later than 1000 ms after its client had left. | An engine that forgets the blocks of a request that was waiting, preempted or being recomputed. |
| E2E-006 | 29 waves of 16 requests that ask for 1280 to 1536 tokens and stop within 64 | None of the 464 requests waits longer than 1000 ms for its first token. | An engine that reserves memory for `max_tokens`. |
| E2E-007 | 8 clients with WL-F2-PREEMPT | `llm_preemptions_total` grew by at least the number of preempted requests and by at most the number of their recomputing Step entries. | A counter that also counts requests that only waited for memory. |
| E2E-011 | 2 clients send three requests of up to 3700 tokens, 4 clients send requests of at most 96 tokens | Every small request gets its first token within 2000 ms. | A queue in arrival order: small requests wait behind the large one that waits. |
| E2E-012 | 8 clients keep the device full with requests of about 600 tokens; one request needs 4028 tokens | The large request ends within 30 seconds after the last request that was sent before it. | An engine that admits whatever fits, or the smallest request first. |

### Fault and overload checks

The checks judge from outside: by the HTTP responses, the device's log of produced tokens and of Step entries, its open sequences and allocated blocks, and the node agent's record of the services.

| Check | Stimulus | What must hold |
| --- | --- | --- |
| FLT-001 | DEVICE_ERROR in the prefill of a request with 5000 prompt tokens, the only one | The request succeeds with the oracle's output. |
| FLT-002 | DEVICE_ERROR on the idle device; 8 streams that need more than its memory follow at once | Each stream succeeds or ends with an error before its first token event. The service is back within 15 seconds. |
| FLT-003 | DEVICE_ERROR while 8 streams of 640 tokens run that fill the device to the last block; a second one 60 seconds later on the idle device | All 8 streams go on and match the oracle. Requests from 30 seconds after a fault succeed. |
| FLT-004 | The clients of 8 requests of WL-F2-PREEMPT leave at the second event | From 1000 ms after its client has left, a request has no open sequence, gets no token and is in no new Step, also when the device has room again. |
| FLT-005 | A client leaves in the middle of a prefill of 5000 tokens, 8 more leave at events 2 to 9, 4 streams stay | As FLT-004, and the 4 streams match the oracle. |
| FLT-006 | 32 requests, streaming or not, that need three times the memory of the device; 8 more after one second | The 32 succeed. The 8 get their 503 within 100 ms and no work on the device. |
| FLT-007 | 4 clients that never read their stream of 1216 tokens and together need the whole device, two of which leave after 8 seconds, and 64 that send incomplete, random or invalid requests, next to 8 clients with WL-F2-MIX for 25 seconds | The 8 clients get the oracle's output, truncated JSON gets 400, and nothing remains of the 4 streams 1000 ms after their clients have left. |
| FLT-008, FLT-009 | FLT-008 disconnects clients both while waiting for recomputation and during a recomputation Step. FLT-009 disconnects clients before their first Step. | As FLT-004, and the requests whose clients stay match the oracle. FLT-008 records a separate waiting disconnect while another stream continues decoding. |
| FLT-011 | The clients of 8 requests of WL-F2-PREEMPT and 2 of WL-F2-LONGCTX leave within 75 ms, in three storms: during the first prefill, 0.5 seconds after it began, and 1.5 seconds after it began | As FLT-004. A flush leaves the device empty, and the next requests succeed. |
| FLT-012, FLT-013 | DEVICE_ERROR in a Step that recomputes the KV of a preempted request (FLT-012) and while a preempted request waits (FLT-013), under the load of FLT-011 | All 10 streams go on and match the oracle. |
| FLT-022 | DEVICE_ERROR in the middle of 5 generations of 800 tokens, some of which hold text back that could become a stop string; a request has just come, and the client of one generation leaves at this moment | The other 4 generations and the new request succeed and match the oracle. The abandoned generation does not come back. The metrics agree with the responses and the device. |
| FLT-023 | 32 clients send a request and leave after one second; the load of FLT-006 follows | The same admission limits apply as in FLT-006. All 32 places are available again. The metrics agree with the responses. |
| OPS-001, OPS-005 | SIGTERM while 16 requests of 640 tokens are in flight, twice the memory of the device; in OPS-005 one of them is preempted at this moment | All 16 succeed. The server refuses a new request sent 500 ms later. The services exit with code 0 within 60 seconds. |
| OPS-003 | WL-F2-OVER offers 5.2 requests per second for 8 seconds, then 2 per second for 5 seconds. | Apply the admission and 100 ms refusal rules from Section 11 of the API card. Each admitted request succeeds within 600 seconds. At least 16 requests fully sent in the first 8 seconds and at least one sent in the recovery phase succeed. |

In FLT-001, FLT-002 and FLT-004 through FLT-009, a recovery probe must complete within 2 seconds of sending and within 15 seconds of the last affected request ending. Each disconnect has its own 1000 ms deadline for releasing sequences. The grader checks the device's sequence records for late closes and reopens as well as the live counts.

OPS-003 counts eventual successes by the phase in which sending finished. A request sent in the first phase can count even if it completes after both phases. The `overload_progress` diagnostic reports successful completions and outstanding requests by phase, delayed sends, the last response time and the time to drain after the run.

After a DEVICE_ERROR, FLT-003 and FLT-022 measure the pause of each stream that had begun: from the time at which the device applied the fault to the arrival of the first token event whose token the device had not produced before the fault. It must not exceed 5000 ms (`resume_ms` in `tests/package/tests/params.json`). The check's notes in `native/tests.json` give the pauses and the number of tokens of each stream at the fault. FLT-012 and FLT-013 have no such bound, because a stream may wait for memory longer than that without any fault.

A fault or a shutdown that did not hit the requests as planned is an infrastructure error, and the check is repeated on a new deployment. FLT-012 and FLT-013 first try up to three times on the same deployment, with 60 seconds between two faults. A server on which no request ever reaches the state that a check needs, for example because it never preempts, does not pass that check: its status is INCONCLUSIVE. For this reason Section 6.7 of `spec.md` limits the memory that a server may keep free when it admits a request: with more than two blocks per request, a server may never have the four requests of WL-F2-PREEMPT on the device that outgrow it.

### Seeds and cases

The plan runs each check once. The seed is `1000 + (CRC-32 of the check ID mod 997)`. `seeds` in `profile.json` lists run number 1, and `coverage.case_ids` lists 53 cases (`<check-id>/run-1`).

For each run that has request records, `acquisition.py` writes one line to `native/acquisition.jsonl`: the case, run number, seed, the check's verdict, the number of requests, the number of responses per HTTP status code, the first and last times, and the path and SHA-256 of the request record file. The coverage rules in `profile.json` require such a record for all 53 cases and run number 1, and `coverage.docker_roles` states the container role label that corresponds to each of the five roles; the supervisor verifies against these rules.

This task does not measure the machine's baseline speed (`canary` is set to off).

### The adapter's native verdict

A test that does not pass never earns points, whether because of a build failure, a timeout or a missing observation; the other tests earn theirs as usual. If the host does not meet the requirements, grading does not start and no score is produced.

Each check gets its own PASS, FAIL or INCONCLUSIVE (the evaluation program did not observe the facts a verdict needs). `status` in `result.json` combines the 52 required checks: FAIL if any is FAIL, otherwise INCONCLUSIVE if any is INCONCLUSIVE, and PASS if all pass; the adapter's exit code is 1, 2 or 0 accordingly. F2-D3-LEAF-008 does not affect the combination. If the host or the evaluation assets do not meet the requirements, the adapter exits with 3 and there is no `result.json`.

- A failed deployment fails only the check that needed it; the next check redeploys as usual. If none of the first three checks gets a ready deployment, grading stops, and the remaining checks take the status of the third.
- The first deployment is not used by the other checks. If it fails, the deployment contract check F2-D3-OPS-002 fails and the other checks run as usual.
- When `status` reports ready before the model has finished loading, only COMP-011 fails. The deployments of the other checks wait until the model is loaded before continuing; the time limit is still the 10 minutes of `up`.
- When a run takes longer than `max(3 × timeout_s, timeout_s + 600)` seconds, the check fails. Infrastructure errors are retried at most twice; if the check still does not succeed, it has no verdict. A cleanup error is only logged and the containers are force-removed; no check is affected.
- The overall grading time limit is given by `CB_GRADE_TIMEOUT_S`, 43200 seconds by default. Grading stops when the time left is not enough for another check, and checks that did not run fail.

The evidence files are `native/result.json`, `native/tests.json`, `native/acquisition.jsonl`, `native/build.json`, `native/build.log`, `native/grader.log`, `containers.jsonl`, `driver.log`, `cleanup.log`, `network.id`, `kit-validation.log` and `images.txt`.

### Host requirements

- CPUs: `evaluate.py` sorts the CPUs available to the evaluator container by number. The first 4 go to node `n1` and the next 4 to the grader side: the 1st of those is dedicated to the device container, and the other 3 go to the load generator and the validators in the evaluation process. With fewer than 7 CPUs available, it exits with 3 and does not grade. `[verifier.host]` in `task.toml` says 8.
- CPU instruction set: every CPU must support x86-64-v3 (AVX2, BMI1, BMI2, FMA, F16C, LZCNT, MOVBE). The oracle loads the kit's libraries only on such CPUs (`infrastructure/simaccel/oracle/simaccel_oracle/paths.py`); if this is not met, it exits with 3 and does not grade.
- There is no written requirement for memory or disk, and the adapter does not verify them. The container memory limits above can serve as a guide.

### Go modules

The reference solution is built with `go build -mod=vendor`. The `f2-vendor` asset supplies the dependencies of `solution/app/go.mod` under `/infracraftbench-assets/vendor`.

- When grading the reference solution, the adapter copies this tree as `package/solution/vendor/`.
- When grading a submission, the grader adds nothing to it. The build container has no network and no module mirror, so a submission that uses third-party modules must carry them in its own directory.
- The environment image puts this tree at `/workspace/vendor`, that is, in the agent's working directory. It is there because both `go build -mod=vendor` and the reference solution's `deploy.sh` look for it there; after `solution/solve.sh` runs in the environment image, the working directory is therefore the same complete reference solution tree that is built during grading. The tree cannot be built in the environment image itself, because the shared components under `/opt/infracraftbench` are not there. `vendor/modules.txt` lists the modules and their versions.

### Recipes for the kit and the images

`tests/build-kit <checkout> <new-dir> [trace-dir]` copies `tests/runtime/simaccel/` over its private SimAccel source tree, compiles the simulator and the node agent from `infrastructure` in the build container, assembles the shared components and the model repository with `infrastructure/cbtools/runtime/prepare.py`, and installs the Python libraries according to `tests/requirements.txt`. That list gives the versions of nine libraries and the SHA-256 of each library's wheel. pip installs with `--require-hashes --only-binary=:all:` and stops if the digest of a downloaded file does not match. `tests/prepare-traces.py` copies the two trace files from the given directory, or downloads them from the addresses recorded in `tests/trace-pins.json` when no directory is given, and verifies their sizes and digests. The build needs network access to download the Go modules and Python libraries.

The task uses `tests/runtime/simaccel/daemon/internal/dev/step.go`. When a device fault interrupts a Step, the daemon records each interrupted entry in its own diagnostic log. FLT-012 relies on these records to confirm which request the fault interrupted, so the daemon in the kit must be built with this change.

The recipe for the build image is `images/toolchain/build.Dockerfile`. The recipe for the node image is the `node` stage of `images/toolchain/f2-runtime.Dockerfile`; see `images/toolchain/README.md`.
