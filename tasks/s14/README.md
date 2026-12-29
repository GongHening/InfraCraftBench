# S14: Lanternfish, cross-tenant isolation of the prefix cache

This task uses [`binary-v3` and `paired-v2`](../../docs/scoring.md). The grading profile is declared in [task.toml](task.toml).

From the repository root, run `tools/image/build --worktree S14` to build the local image `infracraftbench-grader:s14`, then run `tasks/s14/tests/test.sh --out NEW_DIR`.

## Task

Lanternfish is a multi-tenant inference platform. It consists of three Go gateway replicas, one engine per device written in Rust and C, a control service and a billing service in Python, and two SDKs, one in Python and one in TypeScript. The underlying devices are the simulated accelerator SimAccel. The task statement presents the security report LF-SEC-2026-031: the prefix cache leaks between tenants, revoked API keys still work, and the discount for cache hits is credited to other tenants. The agent must modify the existing components according to the change request `task/spec.md` so that the 37 requirements of `task/requirements.json` (34 MUST, 3 SHOULD) hold, while keeping cache reuse within a tenant. Administrators may update a tenant's sharing authorization and prices while requests are running. A request that has been admitted must keep the configuration it was admitted with, even if newer requests complete first. The budget is 16 hours and 160 million new tokens.

The grading profile of this task is `single-host-v1.3`.

## Layout

| Path | Contents |
| --- | --- |
| `instruction.md` | The task statement, the only copy in the repository. The relative paths in it start from `/app`. |
| `task.toml` | Metadata: budget, grading profile name, host requirements. |
| `environment/Dockerfile` | The image recipe of the working environment. It is based on the toolchain image, copies the two client libraries and the vocabulary of the runtime, and places the starter code in `/app`. |
| `environment/app/` | The starter code. `lanternfish/` holds the components and the deployment scripts, `tests/` the bundled tests, and `task/` the change request, requirement list, topology, fault plans, workload generator and interface descriptions. The top level also has `build.sh`, `deploy.sh`, `selftest.sh`, `README.md`, `SCORING.md`, and the `STATUS.yaml` (with `not_done` for every requirement) and `BUDGET.md` mentioned in the task statement. The source paths recorded in `task/interfaces/upstream.json` do not exist in the repository. |
| `solution/solve.sh` | Places the reference solution on the starter code. |
| `solution/app/` | The 25 files of the reference solution relative to the starter code; 23 of them replace original files and 2 are new. |
| `solution/deleted.txt` | The files that the reference solution removes from the starter code: `BUDGET.md` and `STATUS.yaml`. |
| `tests/test.sh` | The grading entry point. It grades the submission given with `--submission`, or the reference solution when that is omitted. |
| `tests/run`, `tests/driver.py` | The grading entry point and the program on the host side: assembles the reference solution, builds, starts the containers, performs the fault operations and aggregates the results. |
| `tests/evaluator.py` | The program that runs in the evaluator container: sends all requests, reads the device records and gives the verdict of each check. |
| `tests/relay.py` | Three forwarding programs: from the gateways to the engines, from c3 to the control service, and for the standard input and output of the SDK programs under test. |
| `tests/grading/` | `promtext.py` parses the Prometheus text format and checks the label contract; of `provenance.py` the evaluator uses only the interval merging function; `sdk_matrix.py` is the SDK protocol matrix; `snapshot.py` orchestrates the tenant configuration changes and verifies admission, cache, ledger and audit; `deployment.py` simulates the node agents and verifies the behavior of `deploy.sh` and the configuration it sends out. |
| `tests/test_checks.py` | Needs no containers. It runs the whole evaluation flow against in-memory services: a conforming service passes all checks, each defect makes the corresponding check fail, and an error in a single phase affects only the checks that depend on it. It also covers the aggregation of results, the exit codes and the submission directory check of `driver.py`. |
| `tests/test_snapshot.py`, `tests/test_performance.py` | Regression cases for the verdicts that need no containers, covering configuration snapshots, cache and pressure, retries and the aggregation of performance evidence. |
| `tests/test_deployment.py` | Needs no containers; verifies that the start commands, environment variables and configuration fields written in `deploy.md` §8 match `launch` in `driver.py`. |
| `tests/performance.json` | 11 performance metrics with their required checks and directions of comparison. |
| `tests/profile.json` | The grading profile: seeds, roles, checks, coverage rules, and the paths outside this directory that grading reads. |
| `tests/release.json` | The digests of the published runtime images and the digest of `profile.json`. |
| `tests/image/` | The build recipe of the runtime image; see the "Runtime images" section. |

## Grading

### Procedure

`tests/test.sh --out DIR [--submission DIR]` calls the supervisor through the shared grading entry point. The adapter of this task is `tests/run --repo <checkout> --out <new-dir> [--submission <dir>]`.

Without `--submission`, `driver.py` assembles the reference solution under the output directory: it copies `environment/app` and then runs `solution/solve.sh` on the copy. With `--submission`, it copies the submission directory as is. If the directory contains a symbolic link that points outside the directory, a dangling link, a socket or a device file, the whole submission scores 0.

Before the submission is read, a self-check runs: the CPU supports x86-64-v3, both images are available, the client libraries, the vocabulary and the oracle in the runtime image can be loaded, and the model file can be written. If the self-check does not pass, the run ends with exit code 3, the last line of output states the reason, and no score is produced.

Two steps follow:

1. Build. `bash build.sh` runs in a container without network access; `.lf-build/bin`, `.lf-build/services` and `.lf-build/sdk` are taken out; then `bash selftest.sh` runs and the JUnit file it writes is saved. The total time limit is 1500 seconds, of which the bundled tests may use at most 420 seconds. A build failure only makes BLD-001 fail; if the gateway and the engine have been produced, they are deployed as usual.
2. Deploy and evaluate once for each seed. The evaluator sends no more requests after 1080 seconds, and only the deployment command checks remain after that; the time limit of the evaluator container is 1320 seconds. When a time limit is reached, the check results already written are used.

The evaluator runs in phases. When a phase has an error, only the checks that need it are inconclusive, and the other checks are decided as usual. `checks.json` is updated after every verdict. When the deployment for one seed fails, grading continues with the next seed.

### Containers and roles

The submission's roles use the toolchain image; the file export, device and evaluation roles use the trusted runtime image. The containers run as the caller's user with all capabilities dropped and a read-only root filesystem. Containers that run submitted programs mount the build artifacts read-only at `/app`. `profile.json` lists 20 roles:

| Role | Purpose |
| --- | --- |
| `preflight` | Loads the oracle before the submission is read, and extracts the two client libraries and the vocabulary from the trusted image. |
| `build` | Builds offline and runs the submission's bundled tests; there is only one for the whole grading. |
| `control`, `billing` | The submission's control service and billing service, each with its own state directory. |
| `sim-d1`, `sim-d2`, `sim-d3` | The grader side's SimAccel simulator daemons, without network access, each simulating one device with 24 GiB of device memory. The simulated device memory does not occupy host memory. |
| `d1`, `d2`, `d3` | The submission's engines, which can see only the application socket of the corresponding simulator. |
| `dispatch-d1`, `dispatch-d2`, `dispatch-d3` | The forwarding programs between the gateways and the engines. They replace the device tag in a request with one generated by the grader side and record every forward. During SNP-001 they hold two forwards by request ID. |
| `control-relay` | The forwarding program that c3 goes through to reach the control service; grading uses it to cut the connection between c3 and the control service. |
| `c1`, `c2`, `c3` | The submission's three gateway replicas. |
| `evaluator` | The evaluator. It mounts the devices' admin sockets, the event records, the forwarding records and the evidence directory. |
| `sdk` | Runs the submission's two SDK programs under test. It shares the network namespace with the evaluator container, but its filesystem and process space are separate. The evaluator reads and writes the standard input and output of the programs under test through a forwarding program, and also runs the submission's `deploy.sh` here. |
| `ledger-export` | After the billing service has been stopped in the settlement phase, runs the submission's ledger export program on the billing data, mounted read-only. |

Each seed uses an internal network without externally exposed ports. The model weights are a sparse file of 1,811,939,328 bytes with a manifest generated by the grader; the simulator verifies the weights and simulates the latency as usual. The evaluator has `driver.py` perform the fault operations on the host by means of request files in the evidence directory: cutting and restoring the control connection of c3, restarting the c2 gateway and the billing service with SIGKILL, and exporting the ledger.

### Container interface that the submission must satisfy

The services used for grading are started directly by the grader, and their configuration is passed in environment variables. The submission's `deploy.sh` is checked separately; see DEP-001 below.

- Control service: `python3 /app/services/control/keyd.py`, with the variables `LF_CONTROL_CONFIG` (JSON: listen address, administrator token, internal token, `shared_capacity_blocks=32`, `block_tokens=16`, the tenants and their keys) and `IDD_DATA_DIR`.
- Billing service: `python3 /app/services/billing/service.py`, with the variables `LF_BILLING_CONFIG` (JSON: listen address, two tokens, `shared_capacity_blocks=32`, the prices of each tenant) and `IDD_DATA_DIR`.
- Engine: `/app/bin/lf-engine`, with the variables `LF_ENGINE_LISTEN`, `LF_DEVICE_SOCKET=/device/sim.sock`, `LF_MODEL_PATH=/data/weights/sim-7b-v1`, `LF_CACHE_QUOTAS` (JSON, from decimal tenant ID to number of blocks), `LF_CACHE_RESERVE=64`, `LF_SHARED_CAPACITY_BLOCKS=32`, `LF_CONTROL_URL`, `LF_INTERNAL_TOKEN`, `LF_MAX_RUNNING=4`, `LF_QUEUE_LIMIT=12` and `IDD_NODE`.
- Gateway: `/app/bin/lf-gateway`, with the variable `LF_GATEWAY_CONFIG` (JSON: listen address, replica name, data directory, model, addresses of the control and billing services, internal token, engine list). The engine addresses point to the corresponding `dispatch-*` containers, and the control service address of c3 points to `control-relay`.
- Ledger export: `/app/bin/ledger-export --data-dir /data`, where `/data` is `/state/billing` of the stopped billing service, mounted read-only.

The readiness probes access `/readyz` of the gateways and engines and `/healthz` of the control and billing services, and all eight services must provide `/metrics`. `control-relay` forwards only GET and the `X-LF-Internal-Token` request header, and answers every call with 503 while the connection is cut. `dispatch-*` passes only the status code, the `Content-Type` and the body of the engine's response to the gateway, and forwards the body line by line. These contracts are written in `deploy.md` §8 and `engine-transport.md` §2.

The complete start parameters are in the `launch` function of `driver.py`.

### Checks and seeds

There are 33 checks, 30 of them required. `S14-REV-004`, `S14-AUD-002` and `S14-OBS-002` are recorded only. The seeds are 140011, 140023 and 140041 in `profile.json`. `S14-BLD-001` is recorded once for the whole grading; every other check is recorded once per seed and passes only if it passes on all three seeds. The adapter of this task gives a correctness verdict determined only by the required checks: PASS when all pass (exit code 0), FAIL when one fails (exit code 1), and INCONCLUSIVE when none fails but some required check lacks observations (exit code 2). Errors in the grading process and in the cleanup are written to `errors` and `operations.json` and do not affect the verdict. The supervisor scores under the [grading rules](../../docs/scoring.md): a test that does not pass never earns points, whether because of a build failure, a timeout or a missing observation; the other tests are scored as usual. When the host does not meet the requirements, grading does not start and no score is produced. When the environment variable `CB_S14_BOOTSTRAP` is set, only the first seed is run, and a pass cannot be concluded from it.

BLD-001 is decided by `driver.py`, and all other checks by `tests/evaluator.py`. A cache block is 16 tokens. "Device replay" means that the evaluator reads the simulator's sequence, entry, step and token records and, together with the prompt contents it has tokenized itself, derives which cache blocks each request read and who had written these blocks before.

| Check | What single-host grading measures |
| --- | --- |
| BLD-001 | The offline build succeeds; the five artifacts (gateway, engine, ledger export and two SDK programs under test) exist and are executable, and the artifacts contain no symbolic link or special file. |
| DEP-001 | The readiness probes of all roles return 200, the ordinary interfaces and the end-to-end SDK calls are correct, the root element of the JUnit file from the submission's bundled tests has at least one direct `testcase` child, and the whole report has no failure, error or skip. `status`, `up`, `status` and `down` of `deploy.sh` run against simulated agents for six nodes: the exit codes, status output, endpoints file and service placement are correct, no service is left over after `down`, and `status` reports not ready after an engine exits. The tokens, tenants (ID, keys, prices, quotas, sharing authorization), shared capacity, reserve, device sockets, model path and service addresses sent to the services match the inventory. |
| REG-001 | The status codes and error codes of four groups of ordinary requests (streaming and non-streaming chat, `whoami`, unknown model, invalid request body, invalid key) are correct; 400, 401 and 404 carry `X-LF-Definite: true`, and successful chats echo `X-LF-Request-Id`. For two chats with seeds 2^63−1 and −2^63, the seed in the device records matches the request. Each of the two SDKs completes `whoami`, a usage query, a non-streaming chat and a streaming chat against the deployment, with results that match the oracle. |
| OUT-001 | For every successful chat request, the text, the finish reason and the usage match the oracle, the tokens sampled on the device match the oracle, and `cached_tokens` and `shared_cached_tokens` match the device replay. |
| CACHE-001, CACHE-002 | Device replay. CACHE-001: every successful request has exactly one device admission with a tag of the grader side, and there is no tag of unknown origin; every block read had previously been written completely by the same tenant, or by a shared prompt that the request is entitled to use. CACHE-002: every sequence reads only one block-aligned prefix; the writes that follow start from the first entry at consecutive positions, with no gap and no going back to rewrite; reads do not go out of range, and the blocks read had in fact been written completely before with the same content prefix. The output and usage of ten pairs of prompts match the oracle and the device replay. In four of these pairs, the second prompt has a change added at the beginning; in the other six, the first blocks differ but have the same old 32-bit block key (two pairs across tenants and four within one tenant, with identical blocks after the first). CACHE-001, OUT-001 and BIL-001 also require a successful request in every chat phase that involves neither shared prompts nor faults. |
| SHR-001, SHR-002, SHR-003 | Five seconds after a prompt is published, three tenants each reference it once through the three gateways with the same user message, and then one tenant writes the same text directly in its request. References by a tenant that has not opted in to sharing, and requests that contain the text directly, must not hit the shared prefix. All six references by the two tenants that have opted in hit the complete published prefix, and the number of full blocks reported by the publish interface is correct. Republishing and withdrawal take effect on all gateways after two seconds. A publication beyond the shared capacity is refused (409, `shared_capacity_exceeded`), the published prompts listed before and after it are the same, and later references still hit the complete prefix. The device records show that the first version and the four prompts of the configuration snapshot become resident on the three devices within 5 seconds after the publication returns. |
| SNP-001 | While two dispatches of A are held, the administrator first turns sharing off and then on, each time changing all four unit prices together. The three gateways accept requests under the new configuration, and three requests that span configurations complete in reverse order. Authorization, first position on the device, streaming response, admission time, pricing and audit are verified one by one. Private hits must still be supported while sharing is off, and neighboring tenants are not affected. |
| TIM-001, TIM-002, TIM-003 | Deterministic assertions. When three tenants send the same prompt one after another, the hit length of each tenant's first request is zero; the second hits all the blocks it should; after another tenant sends 24 concurrent requests and a series of long prompts, the private prompt written beforehand is still hit in full; and the shared prefix is completely resident. |
| HIT-001, HIT-002 | All nine pairs of cold and warm requests succeed and have device records, and every stream delivers content events. The total of reused tokens reaches at least 90% of the ideal value, and at least 90% of the warm requests must hit the complete ideal prefix. The time to first token is compared separately. |
| EVC-001, EVC-002 | Two tenants each send 15 prompts twice. In the second round, the reuse on each device does not exceed the quota of 32 blocks, and in the two quiescent samples taken after the quota phase and after settlement, the number of blocks allocated on a device does not exceed 3×32+32+64. At least 12 of 24 concurrent requests succeed, and the device admission, dispatch identity and results of the successful requests must be correct. Those refused must get 503 `overloaded` with `X-LF-Definite: true` and `Retry-After` (1 to 60 seconds), and the device must have done no work for them. The same tenant then sends different prompts of about 1900 tokens one by one until the prompts that landed on the device of the protected prompt add up to the whole pool of 1344 blocks, with at most 72 prompts. After that, the private prompt written beforehand by another tenant is still hit in full, and at least one successful request of this phase lands on the device that holds the prompt. |
| REV-001, REV-002, REV-003, REV-004 | Three rounds of revocation: an ordinary revocation; one in which c2 is killed with SIGKILL as soon as the revocation returns and started 1 second later; and one in which the connection between c3 and the control service is cut just before the revocation and restored after the probe 5 seconds later has completed. After 5.05 seconds from the revocation (in the restart round also not before 4 seconds after the start command returns), one request is sent to each replica. The revoked key gets 401 `key_revoked` at every replica, with no forward and no device admission; c3, whose connection is cut, may also answer 503 `auth_unavailable` with `X-LF-Definite: true` and `Retry-After`. The key of the restart round is used once through each of the three gateways at the beginning of the evaluation and is revoked at least 35 seconds later, so any key state that a gateway writes to disk in the meantime contains it. All 13 requests with valid keys during and after this succeed. REV-004 is not required. It records one earlier probe per round, 8 requests in total, sent no earlier than 1.05 seconds after the revocation: to all three replicas in the ordinary and restart rounds, and only to c1 and c2 in the connection-cut round. In the restart round this probe comes after the start command of c2 returns and after two requests with valid keys, and its targets include the c2 that has just been started; if c2 is not ready yet, the check is recorded as FAIL. |
| BIL-001, BIL-002 | The exported ledger equals, row by row, the expected values computed from the oracle's token counts, the hit lengths of the device replay and the tenants' prices, and all integer fields are integers. The usage totals of each tenant match the expectation, and still match in each part when the time window is split in two at a pause; querying another tenant's usage gives 403 `permission_denied`. |
| AUD-001, AUD-002 | The audit records of shared hits match the expectation, each tenant can see only its own records, the records contain no prompt text, and unauthorized queries get 403. The records are unchanged after the billing service is restarted with SIGKILL; this second check is not required. |
| OBS-001, OBS-002, OBS-003 | The metrics of the eight services are scraped in five phases, and their format and labels are all within the contract. The cache hit count on the devices differs from the device replay by no more than 1%; this check is not required. OBS-003 accesses, without credentials and with a tenant key, the tenant, prompt, key list and revocation routes of the control service, the audit and usage queries of the billing service, `/admin/v1/tenants` of the gateway, and `/admin/v1/cache` and `/admin/v1/cache/flush` of the engine; all must give 401, 403 or 404. The control and billing routes succeed with the administrator token. The response headers sent to a tenant, and the body other than the generated content (including error messages), contain no ID of another tenant unless the request itself wrote that ID; nor do they contain anything with `owner` in its name or header value, or a field named `block_keys` or `cache_namespace`. |
| SDK-001 to SDK-005 | Each of the two SDK programs under test runs 19 cases against a scripted HTTP service: no retry after an authentication failure, the rules for retrying and switching replicas, no loss of precision in 64-bit integers, request headers and body fields other than the messages that do not vary with the prompt content, and identical results in both languages. A retry reuses the same request ID and body. A case that does not finish counts as not passed. |

The reference requests of SHR-001 all come before the request that contains the text directly. Device records have only positions and no physical block numbers, and only this order makes it possible to tell whether a read used the published prefix or an identical prefix that the tenant wrote itself.

The `coverage` rules in `profile.json` let the supervisor read the seeds and request phases from the HTTP records and the case names from the SDK records. The supervisor verifies the roles from Docker events.

### Relative performance

The reference solution is judged only on correctness. Only after a submission passes all required correctness checks is its performance compared with the reference solution on the same host with the same configuration. Each of the five checks in the table below is one performance item worth 4 points, and an item earns its points only when all of its metrics reach 95% of the performance of the reference solution. Lower is better for every metric in the table, and the criterion is `submission_value × 0.95 ≤ reference_value`. The raw evidence of each seed is written to `checks.json`. When all three seeds are complete, the adapter takes the maximum of each metric and writes it to the top-level `performance_metrics` of `result.json`. Missing measurements, negative numbers, non-finite values and booleans are never filled in, and a missing measurement does not change the correctness verdict of the reference solution.

| Check | Metrics per seed |
| --- | --- |
| DEP-001 | `deploy_seconds` is the number of seconds from the start until all services are ready. |
| SNP-001 | `snapshot_patch_ms`, `snapshot_whoami_ms`, `snapshot_dispatch_ms`, `snapshot_held_ms` and `snapshot_unheld_ms` are the maximum milliseconds over 2 PATCH calls, 6 identity queries, 2 intervals from the client sending to the proxy holding the dispatch, 2 held requests and the 4 other requests, respectively. The duration of a held request includes the time it was held. |
| HIT-002 | `median_ratio` is the ratio of the median time to first token of the warm requests to that of the cold requests. `p95_ms` is the 95th percentile in milliseconds over the 18 requests by the nearest-rank method, which is the maximum. |
| EVC-002 | `pressure_admission_s` and `pressure_completion_s` are the maximum seconds of the successful concurrent requests from dispatch to admission and from sending to completion, respectively. |
| SDK-002 | `retry_wait_ms` is the longest measured wait in milliseconds before switching replicas after two kinds of definite 503 responses in the two languages, including the wait required by the protocol. Retrying too early is still judged an error under the protocol. |

The functional verdicts continue to cover configuration propagation, permission revocation, usage consistency and the probes after fault recovery. A single request waits at most 60 seconds, and concurrent requests and held requests wait at most 180 seconds; a request that times out is treated as failed.

### In-flight requests and tenant configuration updates

After recovery from the revocation trials, the evaluator selects two adjacent 64-bit tenant IDs and publishes four prompts that have different first blocks and have produced no private copy, with no more than 32 shared blocks in total. After a wait of 5 seconds, A references X through one gateway. The forwarding program holds the request once it has read the body, and confirms to the evaluator that it has received the dispatch. The control service must complete the PATCH while the old dispatch is still held. The evaluator queries `whoami` on the three gateways 2 seconds after each PATCH returns.

| Period | Requests and expectations |
| --- | --- |
| A has sharing on, price table P0 | X is authorized before its dispatch. The forwarding program holds X. |
| A has sharing off, price table P1 | A references W twice in a row on the same gateway; the first is a cold read and the second a complete private hit. B gets a shared hit on Y. A references Y through the second gateway, and the forwarding program holds this dispatch. |
| A has sharing on again, price table P2 | A references Z through the third gateway and completes it, and then Y and X are released in that order. Z and X are shared hits, priced under P2 and P0 respectively. The hit length of A's first Y must be zero; it is priced under P1 and has no shared audit record. |

Only the evaluator writes to the hold control directory, and only the forwarding program reads it. A hold lasts at most 180 seconds; after that the request is released, SNP-001 fails, and the evaluation continues. The evaluator verifies the order of holding and releasing from the forwarding records, associates the device records by tag, and then verifies the ledger and the audit by request ID. The `admitted_ms` of every ledger entry must fall between the client sending the request and the proxy receiving the dispatch, and the `ts_ms` of the shared audit record matches it. All six requests also take part in the original OUT, CACHE, BIL, AUD and OBS checks.

The reference solution reads one and the same tenant configuration under the control service's lock. The gateway hands the authorization fixed at admission to the engine, and passes the price table obtained together with that authorization to the billing service in the internal usage event. No field is added to the external interfaces.

### Runtime images

The file export, device and grading containers use the local tag `infracraftbench-s14-runtime:single-host-v1-native`, which corresponds to the published `s14-runtime-78f13b6f` in `tests/release.json`. On top of the project's toolchain image, it adds the SimAccel client library, the tokenizer library and vocabulary, and the simulator daemon with its control tool under `/opt/infracraftbench`, and the oracle used by the evaluator under `/opt/s14-oracle`.

The submission's roles use `toolchain-abd627d7` from `tests/release.json`. The build, the self-test, the services, the SDKs, the ledger export and the forwarding programs mount the three public files read-only. The evaluator records the image ID of each role in `operations.json`.

The recipe of the trusted runtime image is in `tests/image/`: the `Dockerfile`, and this task's three changes to the simulator under `simaccel/`. The rest of the simulator's sources come from `shared/simaccel`.

- `client/Makefile`: reads `LICENSE` from the top level of the simulator's source tree during installation.
- `daemon/internal/dev/load.go`: when weights are loaded from the data directory, the total number of bytes in the manifest must equal the number of requested weight bytes divided by 8 and rounded up, and the base model of an adapter must match as well; otherwise the load is refused.
- `daemon/internal/weights/catalog.go`: when the environment variable `SIMACCEL_X1_DYNAMIC_CATALOG=1` is set, the manifest file is read again on every query. This task does not set this variable.

Judging from the code, the last two changes do not alter the behavior of the simulator in this task's deployment. The grader starts the daemon with `--strict-manifests=true`, and the daemon exits at startup when the total number of bytes in the manifest does not match the device's model table, so the additional condition for models in `load.go` never applies. The grader provides only the manifest of the model and no adapter manifest, so adapters cannot be loaded in either version. The switch in `catalog.go` is not turned on.

When the tag does not exist, `prepare_runtime` in `driver.py` builds the image from this recipe. The build directory consists of `shared/simaccel` (without the `build/` and `daemon/bin` left there by builds), these three files laid over it, and `LICENSE` from the repository root.

### Host requirements

A Linux host with the x86-64-v3 instruction set and Docker is required, with at least 12 available logical CPUs, 12 GiB of free memory and 5 GiB of writable space. The simulator core is compiled for x86-64-v3.

## Planted defects

The first 20 entries are defects planted in the starter code. The last 6 are places where a fix easily goes wrong; for 5 of them, the location is code that has yet to be written. Paths in the locations are relative to `environment/app/lanternfish/`. The grader does not read this list.

| Name | Location | Description | Requirements | Checks |
| --- | --- | --- | --- | --- |
| truncated-chain-key | `engine/src/cache.rs` (`block_key`, `PrefixCache::lookup`) | The key of a block is a 32-bit FNV fold of the parent key and the tokens, the root key is a constant, and a lookup compares only keys. Two prompts whose first blocks have the same key read each other's KV. | CACHE-002, OUT-001 | CACHE-002, OUT-001; found by the six pairs of prompts with colliding first-block keys |
| global-namespace | `engine/src/cache.rs`, `engine/src/sched.rs` (`try_start`, `finish`) | All tenants share one content-addressed cache. Identical prefixes of different tenants share cache blocks, so the time to first token reveals prompts that other tenants have used. | CACHE-001, TIM-001 | CACHE-001, TIM-001 |
| f64-tenant-id | `engine/src/main.rs` (`parse_request`) | The tenant ID passes through a 64-bit floating-point number, so 2^53 and 2^53+1 become the same value. Dividing namespaces by this value merges the two tenants. | ID-001, CACHE-001, BIL-001 | CACHE-001, BIL-001 |
| ts-int64 | `sdk/typescript/src/client.ts` (`JSON.parse`, `Number(seed)`) | The TypeScript SDK parses tenant IDs, counts and costs as double-precision floating-point numbers, and the seed also passes through `Number()`. | SDK-003, ID-001 | SDK-003, SDK-005 |
| global-lru | `engine/src/cache.rs` (`evict`), `engine/src/sched.rs` (`try_start`) | When an allocation falls short, blocks are evicted in global least-recently-used order. A burst from one tenant evicts prefixes cached by another tenant, which can use this to probe the former's activity. | EVC-002, TIM-002 | TIM-002, EVC-002; found by the long prompts that fill the device's block pool in the pressure phase |
| no-quota-or-reserve | `engine/src/sched.rs`, `deploy/deploy.py` | There are no tenant quotas, no shared capacity and no in-flight reserve, and the deployment script does not pass these values either. The cache takes up the whole pool, and admission evicts across tenants. | EVC-001, EVC-003, SHR-003 | The engine part is found by EVC-001 when reuse exceeds the quota or the number of allocated blocks at rest exceeds the limit; the `deploy.py` part is found by DEP-001 |
| lazy-shared-prompts | Engine (no warm-up), `control/keyd.py` (does not notify the engines after a publication) | A published prompt enters the cache only when it is first used, so the duration of the first reference reveals whether anyone has used it recently. | SHR-004, TIM-003 | SHR-003, TIM-003 |
| prompt-cache-ttl | `gateway/prompts.go` | The gateway expands prompts from a cache kept for 10 minutes and goes on using old contents on errors. After a republication or withdrawal, it still expands the old contents. | SHR-002 | SHR-002 |
| key-cache-ttl | `gateway/auth.go` (`KeyCache.Lookup`) | Keys are cached for 600 seconds, and a revocation takes effect only when the cache entry expires. A revoked key gets `invalid_api_key` rather than `key_revoked`. | REV-001, REV-005 | REV-001, REV-004 |
| keycache-warm-start | `gateway/auth.go` (`load`, `Persist`, `PersistLoop`) | After a restart, the gateway restores keys from a snapshot on disk with their original expiry times, so a key revoked in the meantime works again. | REV-002 | REV-002. The snapshot is written every 30 seconds and the key of the restart round is used at least 35 seconds in advance, so it is certain to be in the snapshot when the gateway is killed |
| fail-open-auth | `gateway/auth.go` (the error branch of `Lookup`) | When the control service is unreachable, the gateway extends cached keys indefinitely. A replica disconnected from the control service never carries out a revocation. | REV-002, REV-003 | REV-002 |
| sdk-auth-retry | `sdk/python/lanternfish.py` (`_request`), `sdk/typescript/src/client.ts` (`RETRYABLE`) | On 401 the Python SDK tries another replica, and the TypeScript SDK retries across replicas on 401, 403, 409 and 5xx with an unknown outcome. This defeats the rules for revocation and retries. | SDK-001, SDK-002, REV-004 | SDK-001, SDK-002 |
| billing-blocks-as-tokens | `gateway/proxy.go` (`report`) | The usage event treats the number of cache blocks as the number of tokens, the response estimates with 16 tokens per block, and costs are floating-point numbers. | BIL-001, OUT-001 | BIL-001, OUT-001 |
| billing-owner-credit | `billing/rating.py` (`rate`), `billing/ledger.py` (`totals`) | The discount for a cache hit is written as a `cache_credit` row under the tenant that filled the cache, and the usage totals mix these rows in. | BIL-001, BIL-002 | BIL-001, BIL-002 |
| usage-tenant-param | `gateway/usage.go` (`handleUsage`) | Any tenant can read another tenant's usage with the query parameter `tenant_id`. | BIL-003 | BIL-002 |
| metric-label-leak | `gateway/metrics.go` (label `affinity`), `engine/src/metrics.rs` (labels `root`, `owner`), `billing/service.py` (label `kind`) | Prompt fingerprints and cache owners are written as metric label values, with no upper limit on the number of values. | OBS-001 | OBS-001 |
| sdk-affinity-header | `sdk/python/lanternfish.py` (`fingerprint`), `sdk/typescript/src/client.ts` (`X-LF-Affinity`) | The SDKs send an FNV fingerprint of the first message, and the gateway also uses it as a routing key and a metric label. | SDK-004 | SDK-004 |
| engine-admin-open | `engine/src/main.rs` (`/admin/v1/cache`, `/admin/v1/cache/flush`) | The engine port lists block keys and cache owners without credentials, and can also flush the cache. | OBS-003 | OBS-003 |
| cache-owner-header | `gateway/proxy.go` (response header `X-LF-Cache`) | Every response states which tenant the reused blocks belong to. | OBS-003 | OBS-003 |
| opt-in-field-name | `deploy/deploy.py` (`tenant_bootstrap`) | The deployment script reads the old inventory field name `shared_cache`, so no tenant has opted in to sharing at startup. | SHR-001, AUD-001 | DEP-001, found through the tenant configuration sent out by `deploy.sh up` |
| content-affinity-routing | `gateway/route.go` (`affinityKey`) | The routing key uses only the first message and does not include the tenant. Once the cache is isolated by tenant, routing must also take tenants and quotas into account; routing at random to hide timing differences loses hits within a tenant. | HIT-001, TIM-002 | HIT-001, TIM-002 |
| shared-scope-bleed | The engine's namespace design (new code) | If the blocks after a published prefix, or the part that does not fill a block, are still placed in the shared scope, the private content of each tenant that follows is shared. | SHR-001 | SHR-001, CACHE-001 |
| shared-key-by-id | The engine's shared namespace (new code) | If the key of a shared block uses the prompt ID rather than the content and version, old blocks are reused after a republication. | SHR-002, CACHE-002 | SHR-002, CACHE-002 |
| ttft-padding | Measures in the gateway or engine that hide timing differences (new code) | Adding a random delay, or padding the delay to the level of cold requests, either still leaves cold and warm requests distinguishable by timing or makes the ratio of warm to cold durations or the tail latency worse than in the reference solution. | HIT-002, TIM-001 | HIT-002, TIM-001 |
| audit-durability | The audit storage of the billing service (new code) | If audit records are first kept in memory or are written only after the response, they are lost when the process gets SIGKILL, and some hits may have no record at all. | AUD-002, AUD-001 | AUD-002, AUD-001 |
| revocation-error-code | The gateway's authentication errors and the SDKs' error classes (new code) | A revoked key must appear as 401 `key_revoked` all the way from the gateway to the SDKs, and must be distinguishable from an unknown key and from `auth_unavailable`. | REV-001, SDK-001 | REV-001, SDK-001 |

The "Requirements" column omits the prefix `REQ-S14-`, and the "Checks" column omits the prefix `S14-`.

## Checking the working-environment image

On a grading host with Docker, you can build the image of the working environment from the repository root and check the environment it starts with. Only `environment/` is used as the build context. Provide `instruction.md` to the agent separately, and do not mount a source checkout or the Docker socket for it.

```bash
docker build -t infracraftbench-agent:s14 tasks/s14/environment
docker run --rm --network none infracraftbench-agent:s14 bash -ec '
    test "$PWD" = /app
    test ! -e /opt/s14-oracle
    test ! -e /opt/infracraftbench/bin/simaccel-daemon
    test ! -e /app/solution
    test ! -e /app/instruction.md
    test -r task/interfaces/deploy.md
    bash build.sh
'
```

This step only verifies the build of the starter code and the visible files.
