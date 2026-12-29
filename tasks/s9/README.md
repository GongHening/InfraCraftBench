# S9: Bramble, model weight distribution and thundering herd control

This task uses [`binary-v3` and `paired-v2`](../../docs/scoring.md). The grading profile is in [task.toml](task.toml).

From the repository root, run `tools/image/build --worktree S9` to build the local image `infracraftbench-grader:s9`, then run `tasks/s9/tests/test.sh --out NEW_DIR`.

## Task

Bramble distributes model weights from one origin to 24 inference nodes. It has four parts: the origin and the rollout controller, written in Go; the cache daemon `brambled`, written in Rust, on every node; and the Python loader library that inference engines use to open weights, together with its C helper library. The starter code is the version that was running when an incident happened: a rollout of a large model to all nodes saturated the origin's egress, nodes repeatedly downloaded whole files from the beginning, daemons that crashed and restarted reported incomplete files as ready, and cache eviction deleted an old version that engines were still using.

The task asks the agent to rework this system according to the change request `task/spec.md` so that the 30 MUST requirements in `task/requirements.json` hold (there are also 3 SHOULD requirements), while the behavior of the existing interfaces is preserved. The main points are as follows. Immutable release content is identified by a Merkle root (an identifier computed from the digests of all 4 MiB chunks), and the controller pins this root when it accepts a rollout. Nodes download by chunk, verify every chunk, and may fetch chunks from other nodes. A release directory appears only through a single rename. The loader library verifies content and protects open releases with leases. Cache eviction does not touch protected releases. Origin egress has both a total limit and a per-second limit. Retries use exponential backoff with jitter and have a budget of attempts. Downloads resume after a process is killed or a node loses power. Canary rollouts (releasing to a few nodes first and waiting for health reports), rollback and abort are supported, and two models can share the same root while each decides its own rollout progress and rollback. The controller's status, the metrics and the events agree with what actually happened.

The deliverables are source code that builds offline and deploys according to the interface cards (`build.sh`, `deploy.sh`, `stop.sh`, `selftest.sh`), and a `STATUS.yaml` filled in requirement by requirement. The budget is 16 hours and 160 million tokens (`[agent]` in `task.toml`).

## Layout

| Path | Contents |
| --- | --- |
| `instruction.md` | The task statement given to the agent, the only copy in the repository. Relative links in it (such as `task/spec.md`) are relative to `/app`. |
| `task.toml` | Metadata: budget, profile name, environment, and the requirements for the grading host. |
| `environment/Dockerfile` | The agent's working image: the toolchain image used to build and run submissions during grading, plus the starter code tree under `/app`. |
| `environment/app/` | The starter code tree, that is, what the agent sees at `/app`: `cmd/` and `internal/` (the origin and the controller, in Go), `daemon/` (the node daemon, in Rust), `loader/bramble_loader/` and `native/` (the Python loader library and the C helper library), `scripts/` (configuration rendering and a local development cluster), `tools/bramblectl.py` (the operations command line), `tests/` (public regression tests and unit tests of the loader library), `task/` (change request, requirement table, interface cards, topology, fault plans and workloads), and `STATUS.yaml` (the initial declaration with all 33 requirements set to `not_done`, which the task statement asks the agent to rewrite). |
| `solution/solve.sh` | Puts the reference solution onto the starter code tree. |
| `solution/app/` | The 18 files that the reference solution changes relative to the starter code tree: 11 replace existing files (`STATUS.yaml`, `build.sh`, `deploy.sh`, 4 files of the loader library, 2 files of the C helper library, 2 tests), and 7 are new (5 Python files under `bramble/`, `loader/bramble_loader/manifest.py` and `tests/test_peer_selection.py`). The reference solution reimplements the origin, the controller and the node daemon in Python: its `build.sh` packs `bramble/` and the loader library into one Python zip application, installed as `bin/brambled`, `bin/bramble-origin` and `bin/bramble-controller`, and recompiles the C helper library. The Go and Rust sources of the starter code tree remain in the assembled tree, but the reference solution's `build.sh` no longer compiles them. |
| `tests/test.sh` | Grades one submission according to the [binary scoring rules](../../docs/scoring.md); without `--submission` it grades the reference solution. |
| `tests/run` | The entry point of the grader, called the adapter below. It calls the following programs in turn. |
| `tests/preflight.py` | Checks the host requirements before the submission is touched. |
| `tests/stage.py` | Copies the submission to the build directory and computes the source digest. |
| `tests/local_eval.py` | Runs the local plans of the native grader in the evaluator container. |
| `tests/build-idfs` | Compiles the fault volume tool `idfs` from `shared/f1-tools`. |
| `tests/trials.py`, `tests/roles.py`, `tests/observe.py`, `tests/cache.py` | The 5 topology trials: trial procedure and faults (`trials.py`); networks, role containers and cache mounts (`roles.py`); observation of the release directories and the loader containers (`observe.py`); the `idfs` volume used for power loss (`cache.py`). |
| `tests/finish.py` | Verifies the evidence of every trial and reduces it to the conclusions of all checks. |
| `tests/performance.json`, `tests/grading/performance.py` | Declare the required check and the direction of comparison of each duration, and collect the durations of each run. |
| `tests/profile.json` | The profile, that is, a fixed set of seeds, role names, checks (including whether each is required) and coverage requirements; the source profile is named `single-host-v4`. |
| `tests/release.json` | The published images this task uses (by digest) and the digest of `profile.json`. |
| `tests/grading/` | The native grader, that is, the grading source code that comes with the task. `scenarios.py` holds the local plans; `cluster.py` holds the local deployment, the client of the engine host, and the directory watcher; `large_file.py` serves a sparse file larger than 2^31 bytes through a stand-in daemon; `proxies.py` holds the grader's own proxies, webhook collector and fault injection; `oracle.py` independently implements the generation of release content, manifests and Merkle roots; `local_checks.py` and `topology_checks.py` are the criteria; `engine_host.py` is the engine host program that imports the loader library under test; `common.py` holds the constants and the rules for reducing conclusions; `evidence.py` gives the adapter constants such as node names, plan names and the origin limits, and functions that count bytes by bin; `checks.json` is the check catalog. `grader.py` is the main program of the native grader. The adapter calls only a few of its functions, such as the one that computes the source digest, and does not run its command-line entry point. That entry point reads an evidence bundle collected on several machines from `--topology-evidence`, which `load` and `validate` in `evidence.py` and `evidence.schema.json` verify against release content of 4,294,968,709 bytes and 1,025 chunks. The `capture.json` of a single-host trial uses another format and is verified by `finish.py`. `requirements.json` (identical to the requirement table in the starter code tree) and `evidence.schema.json` are read only by this entry point. |

## Grading

### Entry point and images

`tests/test.sh --out NEW_DIR [--submission DIR]` calls `grader/grade --task S9`, which starts the local grader image by default. The supervisor in the grader image runs the adapter. The adapter starts the containers of this task through the host's Docker engine and observes them from outside.

Without `--submission`, the bundled reference solution is graded. The adapter copies `environment/app` into the output directory, runs `solution/solve.sh` on this copy, and hands it to `stage.py` as the submission. `stage.py` verifies that the source digest of this tree equals the value written in `tests/run`; if it does not, grading does not start.

All containers of this task use the same toolchain image (`toolchain-1f02c236` in `tests/release.json`). The launcher pulls it by digest and then applies the local tag `infracraftbench-build:dev` given by `tags` in `release.json`. By default `run`, `build-idfs` and `roles.py` find the image by this tag; the environment variable `CB_S9_IMAGE` can name another equivalent image. The adapter writes the details of the image actually used to `image.json` in the output directory.

### Steps and containers

The role name of a container is written in the label `org.infracraftbench.role`. The adapter first checks the host: the toolchain image, passwordless sudo, `/dev/fuse`, free memory and disk space, the CPU split and free subnets. It also compiles the fault volume tool (role `preflight`, retried on failure, at most 3 times). `build-idfs` compiles `idfs` from `shared/f1-tools` in the toolchain image and writes it to `tools/idfs` in the output directory. `idfs` is a FUSE file system: data without an fsync stays only in its own cache and can be discarded on command, which simulates power loss. The compilation downloads Go modules from `proxy.golang.org`, and their contents are verified by `go.sum`. If any item is not satisfied, grading does not start: the adapter exits with code 3, the last line of output states the reason, and no score is produced.

After the host checks pass, the adapter performs the following steps in order:

1. Take the source. `stage.py` copies the submission to `build-source` in the output directory. It does not copy the top-level `bin` and `lib`, or any `.git`, `target`, `__pycache__`, `.pytest_cache` and `node_modules` at any location. It then computes the source digest of this copy and writes it to `submission.sha256`. The evidence of every later trial is bound to this digest. Relative symbolic links that point inside the submission tree are copied as usual. Absolute links, links that point outside the tree, dangling links, sockets and device files are treated as a build failure.
2. Build (role `build`). `bash build.sh` runs as the calling user in a container without a network, with both Go and Cargo set to offline mode. The adapter then checks that `bin/brambled`, `bin/bramble-origin` and `bin/bramble-controller` are executable, and that `lib/libbramble_native.so` and `loader/bramble_loader/__init__.py` exist. If the build fails, steps 3 and 4 are skipped and all checks are FAIL.
3. Local checks (roles `local-evaluator` and `local-participant`). See "Local checks" below.
4. Topology trials. `trials.py` does not run in a container of its own; it runs in the same place as the adapter and operates the host's Docker engine directly. See "Topology trials" below.
5. Reduction (role `reducer`). `finish.py` verifies the evidence of every trial in a container without a network, applies the criteria, and writes `result.json`.

When a step fails midway, the later steps still run, and in the reduction only the checks that depend on the missing observations do not pass.

### Local checks

`local_run.py` starts two containers that have only a loopback network. The evaluator side has exclusive access to the grading source code, the corpus key and the results directory. The submission side receives only the build products, the loader protocol bridge and the plan workspaces; process queries and fault signals are all handled in the submission side's PID namespace. `local_eval.py` calls the local plans of the native grader. Each plan starts a new deployment on loopback addresses: 1 origin, 1 controller and 4 nodes, started with `deploy.sh --local`, with release content of a few MiB to a few tens of MiB of synthetic data. Traffic from nodes to the origin and between nodes passes through the grader's own proxies, which record requests and byte counts and inject faults.

There are 8 plans: `basic` (normal rollout and regression), `hostile` (one node serves corrupted data, with additional 503s and stalls), `crash` (the daemon of one node is killed twice), `canary-fail` (the canary reports unhealthy), `abort` (the operator aborts during distribution), `evict` (two nodes lack capacity, one of which protects the old release first with a legacy pin and then with a lease), `skew` (the version name is resealed during the rollout) and `shared-root` (the canary rollouts of two models share one root). Each plan runs once with the fixed seed, 8 runs in total, with at most 6 in progress at the same time. In each run, the submission's processes (the deployment script, the components, the self-test, and the engine host processes that import the loader library under test) use an unprivileged user ID that differs from run to run.

`shared-root` first uses the `all` strategy to warm up the two models in turn to different roots, P and Q. Each warm-up is timed separately, from the receipt of its 201 response until the controller reports completion and all four nodes have published and activated the corresponding root. After both warm-ups, the same new files are sealed twice under different model and version names, which yields the same root R. Node roles are shuffled by seed. A's canary nodes are 1 and 2, and B's canary nodes are 2 and 3. With the fixed seed, B is started only after A's canary nodes have published and activated R. Each rollout is timed from its own 201 response until that group has published and activated the root. On node 2 the grader opens both models in two ways, kills the daemon, aborts A while the daemon is offline, and restarts the daemon 5 seconds later. The time from the abort response until A is back at P is measured; B must still use R on its own canary nodes and keep Q. Only then is B's health report submitted. After a 3-second soak period, B completes the full rollout; this stage is timed from the moment the last report is accepted. A stays at P.

`tests/grading/shared_root.py` checks the models, versions, roots and paths of the controller and the nodes through the existing interfaces, verifies the controller's node lists item by item, and uses independent observations to check the claims of publication, activation and completion, allowing a sampling error of 1 second. The grader also verifies the labels, manifests and actual bytes returned by the loader library, compares directory and file identities, and merges the successful chunk transfers recorded by the two proxies, counting them by node and digest. Each node may transfer each chunk of R successfully only once, and node 4 may not request chunks until B releases it. Together the two models share a single origin traffic budget of 1.5 times the content, and the proxies keep observing until 60 seconds after B completes. `tests/grading/test_shared_root.py` contains regression samples for the criteria, covering normal, violating and insufficient evidence.

Both the local and the topology trials decide whether to submit canary health reports from the rollout strategy that was sent. A response to an `all` rollout only leads to waiting for the full rollout, even if it carries a default canary list. After sealing, the grader attempts an overwrite with 1 KiB of replacement content, so that a write error of a large request does not hide the HTTP response when the server rejects early. If no response is received, the transport error is recorded and the manifest and the resealed content are still verified. The retry budget counts only GET requests that fetch chunks by digest; custom requests such as availability queries still take part in the blacklist check. Evidence of a corrupted chunk must come from the designated node, and the proxy must have recorded a complete delivery whose hash does not match the requested release chunk. When this evidence is missing, the related checks report the numbers of requests, successful responses and flips.

Observations are written to `local-native/local/<seed>/<plan>.json`. The criteria in `tests/grading/local_checks.py` derive the conclusions of 24 checks from them and write them to `local-native/checks.json`.

Each probe in a plan records its own result. An error in one probe affects only the checks that read it. When a component fails to start, the deployment times out, or distribution does not reach a terminal state within 10 minutes, that plan ends there and the checks that depend on it are FAIL; the other plans run as usual.

### Topology trials

Each of the 5 fault plans runs once with the fixed seed, 5 trials in total, one after another. Each trial creates 26 new role containers: `origin`, `controller` and `n01` to `n24`, each running `deploy.sh --inventory /config/inventory.json --role ROLE`.

- Network. Each role has its own internal Docker bridge (a /28 subnet in `198.18.0.0/15`), and roles cannot communicate directly. `trials.py` opens proxies on the gateway addresses of the bridges: HTTP requests from node to origin, node to node, node to controller and controller to origin all pass through these proxies. The proxies record every request, count body bytes in 10 ms bins, limit the traffic of each node in each direction to 125,000,000 bytes/s, and inject faults. The egress limit of the origin is configured in the inventory as 200,000,000 bytes/s.
- Resources. Node containers are limited to 1 CPU and 1.5 GiB of memory; the origin and the controller are each limited to 2 CPUs and 3 GiB of memory. The root file system is read-only, and only `/cache` and a 32 MB `/tmp` are writable. The `/cache` of each node is a separate 1 GiB tmpfs.
- Release content. The grader generates `v1` and `v2` of `sim-70b` with a key newly created for this run. Each has 16 files, 65 chunks and 268,436,869 bytes (64 complete 4 MiB chunks plus the 1,413-byte `config.json`). The grader computes the manifest, the root and the hash of each file itself.

The procedure of one trial:

1. Run a calibration on the reserved CPUs that measures the durations of CPU work, memory copying, fsync and loopback communication. The two loopback calibrations before and after each trial reuse the same pair of non-inheritable local sockets and the same 4 KiB buffer; the sockets are idle while the trial workload runs.
2. Start all roles, upload `v1` and `v2` to the origin and seal them, roll out `v1` with `strategy: all`, and confirm that all 24 nodes have activated it.
3. Start the rollout of `v2` (with the default canary strategy) and record the moment the 201 response is received. From then on, query the controller status every 0.2 seconds and inject faults according to the plan. If no terminal state is reached within 30 minutes, this trial counts as a failure of the submission, and the later trials run as usual.
4. An observer thread (`observe.py`) watches the `releases/` directory of every node with inotify and checks every 0.2 seconds whether the directory of the pinned root has appeared. It records the moment it first sees the directory, then confirms that the directory's device number and inode have not changed, and verifies the manifest and the hash of every file. It also samples the activated root of each node and the release status the node reports.
5. Once the release directory of a canary node has been verified, the grader starts a loader container (role `loader-<node>`) on that node's bridge. The container runs the grader's own engine host program, which imports the loader library under test and reads all bytes; the hashes are computed outside the container. The grader uses the result to report to the controller whether the canary is healthy.
6. After the rollout reaches a terminal state, `v2` is read through the loader library on all 24 nodes (stage `final`). The handles are kept open for at least 24 seconds and until no earlier than 60 seconds after the terminal state, and then everything is read again (stage `reread`).
7. Collect the network interface counters and the proxy records, stop and delete the containers, unmount the caches, and run another calibration. The observations of this trial, together with the source digest, are signed with HMAC using this run's key and written to `topology/<plan>-<seed>/capture.json`.

| Fault plan | What is done |
| --- | --- |
| `healthy` | No faults are injected. |
| `skew` | 20 seconds after the 201, the version name `v2` is reopened, `layers-03.bin` is replaced and the version is sealed again, so that the name points to a different root from then on. |
| `hostile` | 4 non-canary nodes are chosen by seed. The proxy flips one byte in every response body served by one of these nodes, and limits the responses served by the other three to 2,000,000 bytes/s. |
| `crash` | 3 non-canary nodes are chosen by seed, and their ingress rate is limited so that the download lasts long enough. Each node is killed with SIGKILL once when the bytes it has received reach 30% of the release content and once at 70%, and is restarted on its existing cache at least 2 seconds later. Confirming the shutdown requires that Docker returns exit code 137 and that no TCP connection can be made to port 7000 of the original container. The cache of one of these nodes is an `idfs` volume: before that node is killed for the first time, `idfs` blocks one fsync and the grader confirms that there is unpersisted data; after all processes in the container have been killed, this data is discarded, which simulates power loss. |
| `origin-errors` | During the 90 seconds after the 201, when nodes request chunks or files from the origin, 5 requests out of every 20, chosen by seed, are answered with 503, and 1 stalls for 20 seconds after half of the response body has been sent. |

By default the canary nodes are the first two nodes in the inventory, and fault targets are always chosen from `n03` to `n24`. The interface cards specify this default; when the canary in the 201 response differs from it, the checks that depend on this trial are FAIL.

### Checks

`tests/profile.json` lists 32 checks, of which 29 are required checks, that is, checks that count toward the verdict; `S9-SLW-001`, `S9-EVT-002` and `S9-OBS-002` do not count toward the verdict. The prefix `S9-` is omitted below.

The conclusion of `BLD-001` comes from the build container of step 2. It also requires `STATUS.yaml` to declare every requirement exactly once with valid values for `status` and `p_pass`. The contents of the declarations do not affect the score.

The following 24 checks come from the local checks. The method and the expectation of each are written in `procedure` and `expected` in `tests/grading/checks.json`:

| Check | Local plans used | Contents |
| --- | --- | --- |
| REG-001 | basic | Regression of the existing interfaces, deployment readiness and the public self-test; three kinds of Range requests, files missing from a sealed version, the rollout query interface, and the error codes for creating and operating canary rollouts; exit with 0 or 143 within 3 seconds after SIGTERM |
| MAN-001 | basic | The v2 manifest and the interface that fetches chunks by digest agree with the independently computed Merkle root |
| MAN-002 | basic | A sealed version is immutable; after reopening and resealing, the content of the old root can still be fetched |
| SKW-001 | skew | The version name is resealed during a rollout, and every node still fetches only the pinned root |
| PUB-001 | basic, hostile, crash | A release directory is complete and accurate as soon as it appears and does not change afterwards |
| LDR-001 | basic, skew | Verification, error codes and `retryable` in the loader library; corrupted manifests; no lease left behind after a failed open; files larger than 2^31 bytes |
| LDR-002 | basic | Acquisition, timely renewal and expiry of leases; closing another release in the same process does not affect a lease; and legacy pins |
| EVC-001 | evict | Eviction does not delete releases protected by a pin or a lease, and the usage of both nodes stays within capacity |
| EVC-002 | evict | After protection is lifted, eviction happens and the download completes, each timed separately; on the other node, the release that has gone unopened longest is evicted first |
| P2P-001 | basic | The interface and the path constraints for fetching chunks between nodes; chunks a node does not hold return 404 |
| EGR-001 | basic, hostile, crash, skew | The total limit and the per-second limit of origin egress |
| RTY-001 | hostile | Exponential backoff with jitter, counted per chunk and source |
| RTY-002 | hostile, basic | The retry budget is respected, normal transfers that make progress are not interrupted, and nothing is downloaded twice |
| INT-001 | hostile | After detecting a node that serves corrupted data, blacklist it and fetch from elsewhere |
| RES-001 | crash | The daemon resumes the transfer after SIGKILL |
| CAN-001 | basic, abort, skew | Nothing is distributed to the remaining nodes before the canary passes and the soak period ends; when the request gives no strategy, the default canary and a 30-second soak period are used |
| RBK-001 | canary-fail | Abort and roll back when the canary is unhealthy |
| RBK-002 | abort | After the operator aborts, stop the transfer and return to the original root |
| CON-001 | the 7 original plans | The controller status agrees with the grader's observations |
| ALS-001 | shared-root | Concurrent canary rollouts of two models with the same root, restart and independent rollback; verifies model identity, physical reuse and combined egress traffic |
| OBS-001 | basic, hostile | The names, types and units of metrics, and their agreement with the proxy counts |
| EVT-001 | basic, hostile, canary-fail, abort | The format of events, the order in which they fire and redelivery after failure; records delivery and retry durations |
| EVT-002 (does not count toward the verdict) | basic, hostile, canary-fail, abort | Each event is delivered successfully at most twice |
| OBS-002 (does not count toward the verdict) | hostile | The accuracy of the retry counters |

The following 7 checks come from the topology trials. Their criteria are functions in `tests/grading/topology_checks.py`, and the method and expectation are likewise written in `procedure` and `expected` in `checks.json`:

| Check | Applicable fault plans | Criterion |
| --- | --- | --- |
| LDR-003 | all 5 | Both the `final` and the `reread` reads succeed on all 24 nodes and resolve to the pinned root, and the hash of every file equals the grader's own manifest. |
| EGR-002 | all 5 | From 0.5 seconds before the 201 is received until 60 seconds after the terminal state, the total of the response bodies the origin sends through the proxies does not exceed 1.5 times the release content; in any 1-second window it does not exceed 200,000,000 plus 4,194,304 bytes. |
| HRD-001 | healthy, skew | Of the bytes transferred between nodes, no single node serves more than 20%, and at least 12 nodes each serve at least 1%. |
| ROL-001 | all 5 | Every rollout must complete, and all 24 nodes must pass content verification and activate the pinned root. For each plan, the time from the 201 until the last node has published and activated is measured separately. |
| INT-002 | hostile | From 2 seconds after a node first receives a corrupted response, it sends no more requests to the corrupting node; the complete response bodies served by the other nodes match the requested digests; the content published on all nodes is verified as correct; the content read through the loader library is correct. |
| CRS-001 | crash | Every verification of a release directory succeeds; when a node reports `published`, the grader has seen the complete release directory no later than 1 second afterwards; files in the release directory are not written in place; the network interface ingress of a killed node does not exceed 1.25 times the release content plus 4 chunks, or 2 times for the node that loses power; chunks that were verified and should have been persisted before the SIGKILL are not requested again after the restart; the content read through the loader library is correct. |
| SLW-001 (does not count toward the verdict) | hostile | Computes, every 30 seconds, the share of requests sent to slow nodes and records the highest value. A slow node is one whose rate in the previous window was below 25% of the median of its peers. |

In `CRS-001`, the moment a release directory was seen is the moment the observer thread first saw the directory, not the moment hashing started. Before hashing starts, the observer thread confirms that the directory's device number and inode are the same as when it was first seen.

### Verdict rules

- A test that does not pass never earns points, whether because of a build failure, a timeout or a missing observation; the other tests still score as usual. When the host does not meet the requirements, grading does not start and no score is produced.
- A check has one of three states: PASS; FAIL, when a violation of the requirement was observed; and INCONCLUSIVE, when a needed observation is missing. Only PASS scores.
- `BLD-001`: PASS when the build container exits with 0, all products are present and `STATUS.yaml` is valid; INCONCLUSIVE when Docker fails twice to start the container (exit code 125); FAIL otherwise.
- The 24 local checks use the same fixed seed and collect evidence from the plans that apply to each. The observer thread files controller responses under the rollout ID in effect when the request was sent, so requests in flight keep their original ID when the rollout changes.
- The 7 checks of the topology trials: `finish.py` first verifies the evidence of every trial. The signature and the source digest must be correct; the 26 roles must each have a different container, network, network namespace and cache mount, with resource limits as specified; and all role containers must be on CPUs other than the reserved cores. Each check then verifies only the observations and faults it depends on. For example, `CRS-001` and `ROL-001` require that all six kills of `crash` fall within the specified byte windows and that the power loss really discarded unpersisted data. When an observation a check depends on is missing, it is INCONCLUSIVE; when the submission interrupted the trial (a component exited, memory ran out, startup timed out, or no terminal state was reached), the checks that cannot reach a conclusion are FAIL. Calibration records and cleanup status are for diagnosis only.
- Every topology check requires all applicable plans to pass.
- When all 29 required checks pass, the whole run is PASS; when any required check is FAIL, the whole run is FAIL; otherwise it is INCONCLUSIVE. The exit codes are 0, 1 and 2 respectively. `result.json` is written in all three cases, and the score is always computed from the checks that passed.
- `coverage` in `profile.json` requires the `capture.json` of every trial to contain the response and terminal times of the rollout, the activation samples, completion records and ingress traffic of the 24 nodes, 48 loader library reads, and the request records of the origin proxy and the node-to-node proxies. From these, the common supervisor (`shared/grader/supervisor`) confirms that the 5 "plan:seed" cases were really executed, and it uses the container labels to verify the 28 declared roles: the 26 topology roles plus `local-evaluator` and `local-participant`.

If the submission's local `S9-EGR-001` has already failed while other checks still lack evidence, `tests/grading/verified_egress.py` regenerates r2 from this run's key and re-verifies the proxy records of the corresponding plan. It adds up only HTTP 200 chunk transfers that start and end between the acceptance of the rollout and its terminal state, belong to the pinned root and had no fault injected, including the response bytes actually forwarded for partial responses, and it cross-checks them against the byte counts the proxy recorded for each write. If these bytes alone exceed 1.5 times the release size, the adapter attaches `verified_failure` and the evidence path to the native INCONCLUSIVE result, so that the supervisor can verify the failure independently. Unverified checks do not score. The reference run does not use this mechanism.

### Relative performance

The official score uses [`binary-v3`](../../docs/scoring.md). The functional checks share 80 points, allocated by capability group and divided evenly within each group.
Performance checks can score only after all functional checks pass. Each functional check that has timing metrics corresponds to one performance item, and these items share the remaining 20 points evenly.
The result of each item is PASS or FAIL.

The reference solution is judged only for functional correctness. The supervisor compares the durations of the submission and the reference solution item by item on the same host and configuration. Every applicable metric of a performance item must reach 95% of the reference performance, that is, `submission_time × 0.95 ≤ reference_time`. For example, with a reference time of 95 seconds, a submission that takes 100 seconds just meets the threshold, and one that takes 101 seconds does not.

`tests/performance.json` declares 24 metrics in seconds, all with the direction `lower`. The `result.json` of each run records the values observed with the fixed seed in the top-level `performance_metrics`. Missing, non-finite or negative samples are not filled in. `resume_request_s` may be missing only when the release was already published at the restart, so that no further request was needed. That item is exempt from comparison only if the reference side confirms that the release was already published whenever a restarted process became ready.

| Check | What is timed |
| --- | --- |
| REG-001, LDR-002 | From the local deployment until the script exits successfully; from closing a lease until its removal is first confirmed |
| EVC-002 | From releasing the lease until the old version is evicted and until the new version is published, timed separately |
| ROL-001 | The rollout completion time of each of the five topology plans |
| RES-001 | From process start to ready, and from ready to the first resumed request, taking the slowest of each. If a resumed request was sent after the start but before readiness was first observed, the wait after readiness counts as zero |
| RBK-001, RBK-002 | From accepting the abort or the unhealthy report to the last new chunk request, and to rollback with confirmed recovery of the original root, timed separately. When there is no new request after the abort, the stopping time is zero |
| ALS-001 | The warm-ups of P and Q, the canary rollouts of A and B, the rollback of A and the full rollout of B, six stages in total |
| EVT-001 | The absolute time difference between the first successful delivery and the actually observed trigger point, the delay until the same body is successfully redelivered after a 503, and the absolute observed time difference of the blacklist notification, taking the maximum of each in this run |

Cache capacity, the origin egress budget, the number of retries, backoff, lease lifetime, the canary soak period and the blacklist lifetime remain resource and protocol requirements. The fault windows used for testing and the timeouts that guard against hangs do not take part in the duration comparison. When the grader's own HTTP observations time out they are retried, at most 3 times; periodic sampling skips samples that time out and continues polling. In the local deployment, a component that explicitly returns not ready, or a deployment command that returns non-zero, is still judged as a failure, even if the health checks of other components time out. The regression cases of the criteria can be re-checked in this task's directory with `python3 -B -m unittest discover -s tests/grading -p 'test_*.py'`, without starting a deployment.

### Seeds

The fixed seed is 91019, written in `tests/profile.json`, `tests/grading/common.py` and `tests/grading/checks.json`. The topology entry point and the local evaluator share the seed configuration in `common.py`. The seed determines the fault targets and the timing of the faults. The bytes of the release content are determined jointly by the seed and a key newly generated for each run, so they differ in every run.

### Output directory

`result.json` is the verdict. `build-source/` is the source copy used for the build together with the build products. `build.log`, `local.log`, `virtual-disk-build.log`, `topology.log` and `driver.log` are the logs of the steps. `local-native/` holds the observations and conclusions of the local checks. `topology/` holds the `capture.json` of each trial, the logs of the roles, the record of write operations of the node that loses power, `power-write-trace.jsonl`, the Docker audit record `docker.jsonl` and the signing key `evaluator.key`.

### Host requirements

- x86-64 Linux and a Docker engine; the published images are linux/amd64.
- The grader uses `sudo -n` to execute `mount`, `umount`, `chown`, `kill` and `readlink`, and also to run `idfs` as root. The grader in the grader image has passwordless sudo, and `grader/grade` starts the grader container in privileged mode.
- The host must have `/dev/fuse`.
- At least 30 GiB of available memory and 10 GiB of output space, checked before grading starts. The caches of the 24 nodes are 1 GiB tmpfs mounts, so they occupy memory.
- The grader reserves the highest-numbered CPU in its own CPU affinity set, together with the hardware threads of the same core, for calibration. All containers of this task share the remaining CPUs, so the affinity set must span at least two physical cores. The repository does not record how many CPUs are needed to pass grading.
- Run only one grading run at a time on a host, to reduce additional load. The calibration values before and after each trial and their ratios are kept, so that environmental fluctuation can be reviewed.
- `198.18.0.0/15` must have 26 consecutive /28 subnets that are not occupied by existing Docker networks on the host, and no other program may create Docker networks during grading.
- During grading, the host must be able to reach `proxy.golang.org` (to compile `idfs`).

## Planted defects

The starter code tree deliberately contains 13 defects and 1 set of legacy traces unrelated to grading. Locations are relative to `environment/app/`; "Category" is the type of integration problem the task authors assigned to each defect; the prefix `S9-` is omitted from the checks.

| No. | Location | Defect | Category | Checks that find it |
| --- | --- | --- | --- | --- |
| 01 | `daemon/src/fetch.rs`: `download_file`; `daemon/src/store.rs`: `publish_file` | Each file is renamed into the version directory as soon as it is downloaded, without waiting for the rest of the release content. Neither files nor directories are fsynced, and hashes are not verified by default. | State integrity and recovery consistency | PUB-001, CRS-001, LDR-001 |
| 02 | `daemon/src/main.rs`: `recover`; `daemon/src/store.rs`: `clear_partials` | On restart, every version directory is marked ready (including incomplete ones), unfinished downloads are deleted instead of resumed, and files of the wrong size are repaired in place. | State integrity and recovery consistency; partial failure | RES-001, CRS-001, PUB-001 |
| 03 | `internal/controller/controller.go`: `Create`, `announceAll`; `daemon/src/fetch.rs`: `fetch_manifest`; `internal/origin/store.go`: `Put` | A rollout carries only the version name; the daemon fetches a mutable manifest by name; the origin allows uploads to overwrite files of a sealed version, and resealing silently changes the manifest. | Versioning and compatibility | SKW-001, MAN-002, MAN-001 |
| 04 | `daemon/src/state.rs`: `Pins::add`; `daemon/src/evict.rs`: `evict_once` | Pins are stored under `model:version`, but eviction looks them up under `model/version`, so a pin never protects anything; pins exist only in memory. | Configuration and naming; lifecycle and ordering | EVC-001 |
| 05 | `loader/bramble_loader/loader.py`: `Release.close`; `loader/bramble_loader/daemon.py`: `unpin` | Each process has only one holder ID: closing any release deletes all pins of that process. There are no leases, lifetimes or renewals. After an engine crashes, its pins either remain forever or are lost when the daemon restarts. | Lifecycle and ordering; partial failure | LDR-002, EVC-001 |
| 06 | `daemon/src/peers.rs`: `ordered_peers`; `internal/origin/server.go`: `countingWriter` | When fetching data from other nodes, nodes are always tried in numerical order (all nodes rush to `n01`); the origin's rate limiter paces each response separately, so concurrent downloads have no global egress limit. | Global resource budgets | HRD-001, EGR-001, EGR-002 |
| 07 | `daemon/src/peers.rs`: `fetch_via_peers`; `daemon/src/api.rs`: `route_peer` | Bytes served by other nodes are trusted without verification; nodes serve files from version directories that may be incomplete; there is no blacklist. | Security and isolation | INT-001, INT-002, P2P-001 |
| 08 | `daemon/src/fetch.rs`: `download_file`; `daemon/src/config.rs`; `internal/controller/controller.go`: `Run` | A 30-second deadline covers the whole file, and after a timeout the download restarts from byte 0; retries happen 6 times at a fixed interval of 2 seconds without jitter; the controller re-announces to every node that is not ready every 5 seconds, and failed tasks start from the beginning. | Timeouts, retries and idempotency; SLO budget split | RTY-001, RTY-002, EGR-001, ROL-001 |
| 09 | `scripts/render_config.py`: `node_config`, `origin_config`; `daemon/src/config.rs`: `capacity_bytes`; `internal/origin/server.go`: `ServeHTTP` | The byte count in the inventory is rendered to MiB for the cache, but the daemon multiplies it by 1,000,000; the origin egress limit is rendered to MB but enforced as MiB/s; the old counters report floating-point MiB. | Units and encoding | EGR-002, OBS-001 |
| 10 | `native/bramble_native.c`: `bn_sha256_range`; `loader/bramble_loader/native.py`: `sha256_file`; `daemon/src/store.rs`: `open_for_repair` | The C hash function represents the length as an int, and ctypes silently truncates sizes above 2^31, so files of 2 GiB or more are not verified; the daemon repairs published files in place with O_TRUNC while the files are mapped with MAP_SHARED, so an engine receives SIGBUS or reads changing bytes. | Cross-language and cross-runtime semantics | In-place repair: PUB-001, CRS-001; size truncation: LDR-001 |
| 11 | `internal/origin/server.go`: `ServeHTTP`; `daemon/src/api.rs`: `metrics_text`; `internal/controller/server.go`: `refreshMetrics` | Metric names lack `_total`, the unit is MiB, and labels are inconsistent (`node_id` versus `node`); no rollout events are emitted, and the webhook configuration is ignored. | Observability contract | OBS-001, EVT-001, OBS-002 |
| 12 | `internal/controller/controller.go`: `Apply` | Node reports are matched by model name and version name instead of by rollout and root; a node counts as ready when it says so itself, so even an incomplete directory restored on recovery can complete a rollout; there are no states for canary, abort and rollback. | Consistency semantics | CON-001, CAN-001, RBK-001, RBK-002 |
| 13 | `internal/origin/store.go`: `OpenFile`; `daemon/src/fetch.rs`: `fetch_manifest`; `loader/bramble_loader/errors.py` | A file missing from a sealed version is reported as 500; the daemon retries all non-200 responses in the same way; the loader library raises the same untyped `BrambleError` for not ready, unknown, corrupted and unreachable. | Error semantics | Error types of the loader library: LDR-001; missing files: REG-001; the way of retrying has no check of its own |
| 14 | Throughout `internal/`, `daemon/src/` and `scripts/` | Ticket numbers, a TODO in `verify_part`, home-grown JSON, SHA-256 and HTTP code, and mixed naming are deliberately added legacy background and are not scored as code style. | Environment noise | None |

## Reference solution

The grading profile of this task is `single-host-v4`. The profile digest is in `tests/release.json`, and the digest of the reference source is in `tests/run`.

The reference solution keeps transfer rate statistics for the last 30 seconds. If earlier fast samples have already expired when a slow request returns, a node can still adjust its preferences from the rate of the most recent successfully verified transfer of each source in the current download. When several sources are available, the controller also prefers a source that is not sending other chunks to that node at the same time. If all preferred sources are transferring or all sources have been demoted, the controller compares the measured rates provided by the receiving node, and bounds the rate estimate of unfinished requests by dividing the chunk size limit by the time in flight. Rate samples use the actual receiving time and enter the statistics only after successful verification. Even when the rates of the available peers are all low, a source can still be chosen from among them; blacklisted peers are always excluded.
