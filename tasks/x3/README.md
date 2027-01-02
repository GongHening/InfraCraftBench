# X3: online reinforcement learning post-training platform

[Task specification](environment/app/task/spec.md) · [Scoring](environment/app/SCORING.md)

[Task configuration](task.toml) · [Checks and seeds](tests/profile.json) · [Rubric](tests/rubric.json) · [`binary-v3` and `paired-v2`](../../docs/scoring.md)

Run `./icb grade --task X3 --out NEW_DIR` from the repository root to grade the reference.
Add `--submission DIR` to grade a submission. See [grading](../../docs/grading.md) for host options and results.

## Task

The agent implements `rlpost`: a multi-tenant platform on kind (Kubernetes clusters that use Docker containers as nodes) that organizes the rollout script and the training script supplied by the task into a closed loop of online reinforcement learning. A rollout samples a group of completions for one prompt with the current policy. The platform manages the rollout worker processes. It implements an experience buffer in which training consumes every sample group exactly once, a controller that limits sample staleness by the number of policy versions, weights that are published atomically through the grader's object store and hot-swapped, idempotent reward calls, checkpoints and recovery, quotas, metrics, traces and events. It also provides SDKs in Python, Go and JavaScript and the command-line tool `rlpostctl`.

The default grading profile of this task is `single-host-v9`, in which every scenario uses seed 29. With `--full`, `single-host-v9-full` uses the three seeds 13, 29 and 71 for every scenario. Both modes check a job that first prefetches and is billed, after which the tenant decides whether to tighten the staleness bound, and they verify the training trajectory, the recovered version and the reward ledger. The [tenancy case](environment/app/task/workload/README.md#tenancy-case) runs five jobs across three tenants. The grader cancels one job, injects a non-retryable reward error into another and kills all participant Pods during the run. An independent replay must reproduce each job’s lineage.

In the starter code, neither the platform nor the runtime library `rlrt` is implemented, and `build.sh all` and `deploy.sh` exit with status 2. The workload scripts under `codebase/workload/` must not be modified.

## Layout

| Path | Contents |
| --- | --- |
| `instruction.md` | The task statement given to the agent, the only copy in the repository. Relative links in it (such as `task/spec.md`) are relative to `/app`. |
| `task.toml` | Grading profile, environment recipe, host requirements, runtime dependencies and timeout. |
| `environment/Dockerfile` | The image of the agent's working environment: the builder image used to build submissions during grading, plus the starter code under `/app`. |
| `environment/app/` | The starter code, that is, all files the agent sees at `/app`. `codebase/` has the immutable workload scripts, the unimplemented `rlrt` and platform, an object store and a reward service for local development, and early versions of the SDKs in three languages and of the command-line tool. `task/` has the specification, requirements, interface descriptions, topology, workload generator and vectors, and the public fault plan. There are also the public tests in `tests/` and a `STATUS.yaml` that lists every requirement as `not_done`. |
| `solution/solve.sh`, `solution/app/` | The reference solution. `solve.sh` copies `solution/app/` over the starter code: the platform (`codebase/platform/`), `rlrt`, the corrected three SDKs and command-line tool, `build.sh`, `deploy.sh`, `selftest.sh`, tests of the controller, the job lifecycle and the processes (`tests/`), and a completed `STATUS.yaml`. The reference solution deletes no files of the starter code. |
| `tests/test.sh`, `setup.sh`, `preflight.py`, `prepare.py`, `normalize.py`, `docker` | The grading entry point and its helpers; see "Grading". |
| `tests/profile.json` | Seeds, roles, checks and coverage requirements. |
| `tests/dataset.json` | Expected corpus manifest and initial parameters. |
| `tests/grading/` | The native grader `grader.py`, the plan `plan.py`, the criterion functions, the check catalog `checks.json`, the evidence format `evidence.schema.json`, the grader's own workload copy `oracle_workload/` and services `services/`, and `DRIVER.md`, the contract between the grader and the driver. |
| `tests/driver/` | The trusted driver: `collect_cases.py` creates a new cluster for every case and assembles the evidence, `smoke.py` executes a single case, and the other modules handle cluster creation, fault injection, kernel observation and the SDK measurements. |
| `tests/runtime/` | Material for producing the published images and assets: the Dockerfiles of the runtime, builder and observation images, the dataset generator `make_dataset.py`, the initial policy export tool `export_f3_policy.py`, the runtime lock generator `lock_runtime.py`, and `dataset-manifest.json`, a copy of the dataset manifest. During grading, `prepare.py` calls `lock_runtime.py` to record the selected runtime, builder and kind node images. |

## Grading

### Call chain

Run these commands from the repository root. Set `OUT_ROOT` to an absolute path outside the checkout and use a new output directory for each run.

```bash
./icb grade --task X3 --out "$OUT_ROOT/x3-default"
./icb grade --task X3 --full --out "$OUT_ROOT/x3-full"
```

Full mode expands the case matrix in the temporary copy of the checkout. It uses the same grader image. Compare scores within each profile.

`./icb grade` uses the shared grader and the current checkout. The launcher prepares the image aliases and sets `CB_X3_ASSETS` to the unpacked package.

When started without root privileges, `tests/test.sh` re-executes itself with `sudo -n`. It then performs five steps.

1. `setup.sh` sets the runtime tags and prepends `tests/` to `PATH`. The Docker wrapper labels containers and networks with the run and role so the supervisor can verify coverage.
2. `preflight.py` verifies the items listed in the "Host requirements" section. The first three steps all complete before anything from the submission is read. If any item is not satisfied, `test.sh` exits with status 3, does not write `result.json`, and states in the last line of output what is missing.
3. `prepare.py` verifies the workload dataset against `tests/dataset.json` and calls `runtime/lock_runtime.py` to record the selected image IDs and installed packages in `OUT/runtime-lock.json`.
4. The native grader `grading/grader.py` calls the driver `driver/collect_cases.py` to collect evidence, and then executes the checks in `checks.json` one by one. The results are written to `OUT/native/`.
5. `normalize.py` produces `OUT/result.json` according to `profile.json`. If the native grader ended early, it takes the conclusions already reached from `native/partial-results.json` and records the other checks as INCONCLUSIVE.

For `tests/test.sh`, exit status 0 means PASS, 1 means FAIL, 2 means INCONCLUSIVE, and 3 means that the host does not meet the requirements. A test that does not pass never earns points, whether because of a build failure, a timeout or a missing observation; the other tests still score as usual. When the host does not meet the requirements, grading does not start and no score is produced. A check passes only when every case and every seed it depends on has complete observations and all of them satisfy it. Records that are missing, duplicate or belong to another profile affect only the checks that use them.

The four scenarios do not depend on each other. When a cluster does not come up, a job does not end or a collector fails, the driver keeps the records already collected for that case, marks the case as `partial`, states in `omitted` which fields are missing and why, and continues with the next case; only the checks that use these fields have no conclusion. Actions of the grader itself (creating a cluster, starting a container, reading logs) are retried once on failure, but a case in which the submission has already been deployed is not retried.

When the time limit is reached, the supervisor sends SIGTERM and terminates by force 120 seconds later. On receiving the signal, `grader.py` stops the driver, completes the remaining checks within 60 seconds with the evidence already collected, and starts no more replay or SDK containers; `normalize.py` then writes the results. The worst-case duration of the default profile is below the time limit: 3600 seconds for the build, no more than about 45000 seconds for the four cases together, a total driver limit of 54000 seconds, and the remaining time for the replay and SDK stages. The full profile takes this path when every step comes close to its limit.

Before starting the submission, the driver sends two server-side dry-run requests to the Kubernetes API. The first confirms that the audit directory is read-only in Pods, and the second confirms that a separate policy rejects a writable workload directory. While the admission configuration takes effect, the driver retries within a window of 90 seconds, and both requests must pass in the same round. `kind/audit-preflight.jsonl` of each scenario records the probe name, the duration and a sanitized classification of the result. The total time limit of the scenario and the time limit for deploying the submission do not change.

### Cases, seeds and checks

`grading/plan.py` generates the plan from `profile.json`. The four scenario families are `clean`, `tenancy`, `adaptive_a` and `adaptive_b`. Every case uses a newly created cluster. In each cluster, the driver first queries the nodes and verifies the assets, and then starts the grader's services. The offline build of the submission runs in a separate container with a time limit of 3600 seconds.

| Profile | Behavior seeds | Platform cases | Adaptive decision boundary | Planned replay jobs |
| --- | --- | ---: | --- | ---: |
| `single-host-v9` | 29 | 4 | Round 6 | 8 |
| `single-host-v9-full` | 13, 29, 71 | 12 | Rounds 5, 6 and 7 | 24 |

`clean` first tests deployment readiness and invalid job submissions, which must have no side effects. It then runs 16 rounds of normal training and verifies versions, replay, rewards, checkpoints, version reclamation, buffer occupancy, metrics, events, traces, memory and Generate. A group of quick requests is sent once while the job is running and once after it ends: resubmitting with the original key, submitting different content with the original key, resuming a job that cannot be resumed, every row of the Generate error table, and list traversal with a small page size. It then executes down twice and up again, and compares jobs, versions, checkpoints and events; finally it clears everything with `down --purge` and verifies that nothing is left. `tenancy` runs five jobs of three tenants. It tests authentication on listening ports, cross-tenant access, concurrent quotas and scheduling, the cancellation and resumption of a queued and of a running job, a reward that fails for good, and kills of the control Pods and of the whole platform. The paired adaptive cases verify recovery from 503s of the reward service and disconnections after charging, from a lost response while publishing weights, and from kills of the trainer and the control Pod. The full profile uses all three seeds for these four scenarios, including seed 29 of the default profile.

The driver waits for an advance of LATEST and sends two concurrent Generate requests for the same
prompt and sample index. One targets the previous version and the other requests `latest`.
The grader verifies both against the worker audit, publication history and independent replay.
The first success poll must follow every update commit, the final publication and the final
checkpoint. The trainer can still be draining when the poll arrives.

Every case measures the peak number of acknowledged samples waiting for delivery or a drop.
Audit records supply acknowledgment and delivery times. The grader matches drop events to
audited groups and uses paired host timestamps to align their Unix milliseconds with the audit
clock. A drop tied with an acknowledgment frees capacity first. The estimate cannot distinguish
events within one millisecond or recover an acknowledgment lost with a killed process.

In tenancy, the grader derives every required checkpoint from the submitted interval and total.
In the clean case, it tracks the retained manifests and all their members through redeployment.
The grader decodes their tensor blobs and compares model, optimizer and extra state digests with
the independent replay. The extra state includes the scheduler and trainer random generator.

The check catalog has 41 checks, of which 38 are required. The other three are diagnostic: `X3-STL-003` (waste caused by stale samples), `X3-PRF-003` (latency of `commit_update`) and `X3-DEL-001` (the format of `STATUS.yaml`, and whether `selftest.sh` can write a `junit.xml` that contains test cases). The offline build and the format checks use the static seed 0. `requirements.json` maps 61 requirements to checks through its `checks` field. For a requirement without a corresponding check, this field is empty; its status in `requirements` of the native result is INCONCLUSIVE, which affects neither the verdict nor the score.

Two requirements have no check. Both are recommendations: REQ-X3-PRF-002 compares the throughput of four rollout processes with that of one, which only the separate trial below measures, and REQ-X3-SDK-005 asks for the SDKs to work against a real cluster. Grading also runs no job that has a bound of zero from its first round, and none long enough to show slow memory growth. `deploy.sh down` and the `up` that follows it run only after the job of `clean` has ended, so the rule of REQ-X3-CKP-004 for jobs that are still running is tested only by killing all Pods.

The SDKs also have a set of scripted tests (`grading/sdk_cases.py`): 34 cases for each seed and each language, in which the grader's own HTTP script server answers according to a predetermined script and the grader verifies the requests sent by the SDK, the retry intervals, the idempotency keys and the returned frames. The submit retry case uses an adaptive job with integer `prefetch_groups` on the wire. In the same kind of offline container, `X3-SDK-001` also runs every command of `rlpostctl` once and verifies the requests it sends, its standard output, its standard error and the four exit codes. This group does not depend on the seed and runs only once per grading.

### Same-host performance comparison

After a submission passes the functional checks, the reference solution runs on the same host and 14 metrics are compared. Durations must satisfy `submission_time × 0.95 ≤ reference_time`. Training efficiency must satisfy `submission_value ≥ reference_value × 0.95`. The measurements cover the build, deployment, job exit, adaptive prefetch and recovery, starts with old weights, checkpoint cleanup, quota reads after a control node restart, the queueing of runnable jobs, and trace export.

`tests/performance.json` binds every metric to an existing required check. The adapter extracts measured values only from checks whose evidence is complete and in which every seed succeeded, and returns the worst value of the current profile in `performance_metrics` of `result.json`: the maximum for durations and the minimum for efficiency. Missing records are not filled in with zeros. The duration of the quota read includes waiting for the control node to become ready and excludes the time the fault script waits deliberately. `FLOORS` in `grading/performance.py` raises short durations to 0.25, 1 or 10 seconds on both sides, because below that the moment of a poll, the periodic work of Kubernetes and the load of the host decide them; `environment/app/SCORING.md` lists the values, and the observations of the checks keep the measured ones. The training efficiency computation requires replay to pass and uses the median of five sampler calibrations on the same host. Metrics without complete observations do not meet the threshold.

### Separate trial: scaling ratio of four processes to one

Official grading does not call this trial. First use `tests/scaling-trial --plan-only` to view the two sets of plans locally. On a dedicated evaluation machine with `CB_X3_ASSETS` configured, execute `tests/scaling-trial NEW_OUT --submission DIR` as root. The output directory must be new, and the submission, the grading material and the assets must be kept apart. Omit `--submission` to compare the reference solution with itself. By default the reference runs before the submission, and each runs with four processes first and then with a single process. For repeat measurements, `--candidate-first` and `--single-first` swap these orders.

Both sets run every seed of the current profile on new clusters and reuse the 16-round job of `clean`; only the number of rollout processes and the request bodies derived from it differ. Timing starts after round 4 completes and lasts until round 16 ends. The sampling work actually consumed is divided by the elapsed time, and the throughput ratio of four processes to one process is then computed. The trial verifies the source digests, job parameters, the number of processes that actually took part in sampling, audit, replay, reward reconciliation, four regular Generate responses and the retained-version pair. When evidence is insufficient, it records the reason and gives no comparison value.

`NEW_OUT/scaling-trial.json` stores the plan digest of each set and the workload, duration and efficiency for each seed. Look at the submission's scaling ratio relative to the reference side by side with its four-process efficiency, so that a slower single process does not hide a drop in four-process performance. The trial writes no official results, adds no required checks, and does not change the seeds of the default or the full profile.

### Tightening the staleness bound at run time

`adaptive_a` and `adaptive_b` use the same job name, submission key, seed and initial policy, and each executes 10 rounds on its own cluster. The job sets `max_staleness.prefetch_groups=2`, has an initial bound of 1, publishes every round and saves a checkpoint every 4 rounds. Rounds are counted from 0, and the initial version is called V. The first two groups of round u are taken from V+u−1 and the last two from V+u; round 0 uses V throughout. The other scenarios keep their original scheduling freedom.

1. The driver chooses a boundary t (5, 6 or 7) and makes the last reward of the last position of round t−1 keep returning 503. The other worker processes must complete the prefetch and the submission of the first two groups of round t before the tenant decides; timing starts at the end of the first 503. One prefetch reward is disconnected after it has been charged, and a retry with the same key must directly retrieve the stored result.
2. After the audit collector confirms that round t−2 is committed and that both prefetched groups have been acknowledged, the driver sends the decision to `PUT /v1/jobs/{job_id}/staleness`. One side continues to allow a lag of one version, and the other tightens to 0 from round t on. The driver traverses all event pages just before and after the first successful PUT, then reuses the original key and tries a new key. Both sides must keep the successful idempotency key and its result, and reject the new key. When tightening, two `stale` events must be recorded at the same time, and these two positions may be resampled only after V+t is published.
3. After the 503 is lifted, the object store drops the response after the LATEST write of V+t has succeeded. Based on the storage log, the driver kills the Pod that is training and the participant's control Pod, and records the process exits. Recovery starts from checkpoint 4, and recomputation of earlier batches continues to use the bound of the corresponding round. The original publication records, the acknowledged groups and the tenant's decision must all be kept.
4. `X3-STL-004` compares, across both sides, all generations and batches, the PUT responses, the event prefixes before and after the crash, and the counters. From the original seed and position, the grader verifies the prompt number of every group, including the two discarded prefetches, and it verifies the trainer parameters after each restart. `X3-STL-005` uses an independent replay to recompute the original groups, reward request bodies, optimizer and policy digests, and compares actual billing and the recovery trajectory key by key. The control side pays for 320 rewards, and the tightening side pays for 336. Resampling everything, labeling old groups incorrectly, underreporting discarded rewards, or making up the total with other keys all fail.

In `coordinator.py`, the reference solution writes the decision, deletes the two stale records and appends the events in a single SQLite transaction. The database keeps the trained groups since the oldest retained checkpoint and the changes made after a checkpoint, and during replay the trainer determines the bound again for each round. New checkpoints contain the accepted decision. The public service tests cover disconnection after charging, `solution/app/tests/test_adaptive_controller.py` covers reopening the database and reusing prefetched groups, and `tests/grading/test_adaptive.py` contains the source of regression cases that reject duplicate prefetches, wrong billing and wrong replay.

### Stops and kills while several jobs run

`tenancy` runs the jobs A and C of orchid, B of basalt, and CO1 and CO2 of cobalt. `tenancy_specs` in `grading/plan.py` lists them. They have different seeds and all allow a lag of two versions, so the version of a group depends on timing, and a round that is repeated with other groups produces other weights. Rounds are counted from 0. The driver delays a job by letting the reward service return 503 for one sample, and takes the next step only when its own records show that the intended situation exists.

1. One reward of A and one of B, each in round 6 or 7, keep returning 503. C waits because A and B occupy both trainer slots. When A waits for its reward, the driver sets the quota of cobalt and cancels A. It kills the control Pods as soon as the cancel is answered with 200.
2. A must become CANCELLED although its trainer waits for a batch and a worker keeps repeating the reward call. C takes its place. The driver then kills the participant Pods on all six worker nodes at the same moment, while B waits for a group with at least four billed rewards.
3. From then on the driver only reads B and C. Ten seconds after `/readyz` answers again, the driver ends the 503s and resumes A. Up to this resume, A must stay CANCELLED and no trainer, audit record, reward request or object PUT may belong to it. The one exception is the audit record `group_submitted`, which the worker script writes after the platform has taken the group.
4. One reward of round 5 of CO1 then gets a non-retryable error. CO1 must become FAILED with `REWARD_FAILED` after a single request for this key, while CO2 runs to its end. Ten seconds after the failure is visible, the driver resumes CO1.

The driver waits at most 1200 seconds for each of these situations and then skips the requests that need it. A job that is not stopped by then, and a platform that is still not ready 300 seconds after a kill, are violations and not missing evidence.

`X3-JOB-004` judges the cancellation, `X3-CKP-002` the kill of all Pods and `X3-RWD-002` the failed reward. `X3-RWD-003` compares reward requests, retries and usage of all five jobs with the reward log. `X3-REP-003` reconstructs and replays all five lineages, including every group outside of them, and compares publications, weight loads, events and usage with the result.

The following shortcuts fail: showing CANCELLED while the processes of the job are still working; keeping the cancellation only in memory; starting all unfinished jobs again after a restart, including the stopped one; discarding groups once their round is trained or when their job stops, so that a round repeated after a restart produces other weights for a version that is already published; starting again from the initial policy instead of the newest checkpoint; treating the non-retryable error as a dropped group; and counting bills in the worker, which loses those of an interrupted group.

The reference solution first stores the decision to stop a job in SQLite. The state of the job changes only when the supervisor has reported the exit of the trainer and no worker holds a task of the job. An acknowledged group stays in the database until the oldest retained checkpoint covers its round. `solution/app/tests/test_job_lifecycle.py` and `test_processes.py` cover these rules, and `tests/grading/test_tenancy_checks.py` feeds the five checks with correct runs of three designs and with single deviations from them.

### Containers and roles

`profile.json` declares 15 roles.

- Every platform case creates a new seven-node kind cluster and a dedicated bridge network: one control plane node (role `control-plane`) and six worker nodes (`x3-control`, `x3-trainer`, and `x3-rollout-0` to `x3-rollout-3`). The CPU quotas and memory limits of the node containers come from `environment/app/task/topology.json`; the seven nodes together have 16 CPUs and 36 GiB. The driver installs egress rules in the network namespace of every node that allow only the nodes and Pod subnet of this case and replies to requests from the host. Only then does it start the grader's services and the submission.
- The grader's object store, reward service and OTLP collector (`evaluator-ostore`, `evaluator-rewardsvc`, `evaluator-otel`) run as Pods on the `x3-control` node in the namespace `rlpost-eval` and do not use the participant's quota. The driver additionally runs an audit collector process for each worker node. It runs on the host, outside the participant's cgroup, and confirms from the peer credentials given by the kernel that the process connected to the audit socket is really running one of the two workload scripts mounted by the grader, with the approved interpreter.
- `offline-build`: runs the submission's `build.sh all` as an unprivileged user in an offline container of the builder image, and records attempts to use the network with strace.
- `deployment-client`: the submission's `deploy.sh` runs in an offline container that can reach the API of this case's cluster only through a Unix socket, with a kubeconfig restricted to the namespace `rlpost-sut`.
- `sdk-matrix`: `build.sh sdk`, `selftest.sh`, the `sdk-testee` of each language and `rlpostctl` run in offline containers and reach the grader's script server through a Unix socket.
- `native-replay`: in an offline container of the runtime image, `grading/replay.py` uses the grader's workload copy to recompute every lineage from the initial policy, and the results are compared bit by bit with the audit records.
- `kernel-observer`: a bpftrace container records the events in which participant Pods open protected paths and connect to the audit socket. It is a privileged container that shares the host's PID namespace, is offline, and does not mount the submission.

The driver itself runs on the host as root. It reads the cgroups of Pods (memory from the cgroup v2 file `memory.peak`), the process creation and exit events given by the process connector, and the listening ports in the network namespace of each Pod. It injects faults by killing all processes of the target Pod with `cgroup.kill`.

### Which modules implement the criteria

- `lineage.py` reconstructs the lineage of every job from the audit records: starting from the attempt that finally completed, it traces back, along the state digests recorded at recovery, to the executions that produced these states. Exactly-once consumption, prompt mapping, staleness and the reconciliation of discarded groups are all reduced from it.
- `replay.py`, under a frozen interpreter and deterministic environment variables, uses `oracle_workload/` to regenerate every planned, extra and probe sample by its sampling key, scores them with the reference reward and performs each update. It gives the record hashes, the update digests, the bit patterns of the losses and the state digest at every update boundary.
- `objlog.py` replays the operation log of the object store in generation order and verifies that publication is atomic, that every version has only one set of contents, checkpoint commits and version reclamation.
- `rewardlog.py` verifies the key format, tenant credentials, billing, retry policy, backoff and amplification factor of reward calls, with a timing tolerance of 25 milliseconds.
- `telemetry.py` parses Prometheus text, OTLP JSON and event pages.
- `sdk_matrix.py` is responsible for the offline build of the SDKs, the scripted tests of the SDKs and `rlpostctl`, and running `selftest.sh`.
- `static_checks.py` only reads the submission directory: the workload files must be byte-identical to the grader's copy and the directory must have no extra files, while the formats of `STATUS.yaml` and `junit.xml` are diagnostic.
- `adaptive_faults.py` is responsible for the reward faults, HTTP operations and Pod faults of the two paired jobs; `checks_adaptive.py` independently verifies the decisions, the billing and the recovery.
- `tenant_faults.py` applies the reward rules and Pod kills of the tenancy case between its requests; `checks_tenancy.py` verifies what they do to the five jobs.
- `checks_platform.py` and `checks_rl.py` hold the criterion functions of the other checks; `entrypoint` in `checks.json` gives the function of each check.

### Trust boundary

The grader never imports or executes the submission's code in its own process. When a submission contains symbolic links that point outside the tree or are dangling, sockets or device files, the build check is FAIL and the other checks are blocked. `STATUS.yaml`, self-test output, logs and numbers reported by the platform itself are never evidence. The evidence bundle is bound to a one-time random number, the submission digest, the plan digest and the digest of the `tests/grading/` directory, and is validated against `evidence.schema.json`; every evidence file is verified by size and SHA-256. A check that lacks evidence is recorded as INCONCLUSIVE and never as PASS.

### Notes for reading the code

- Job status polling, metric scrapes and the readiness probe after deployment each have a 10-second timeout (`POLL_TIMEOUT_S` in `driver/smoke.py`); other requests have 60 seconds. The control Pod changes its address after it is recreated, and polling that kept waiting for the old address would miss the recovery samples. A single read that times out leaves a failed sample, and the recovery latency uses the first successful authenticated read actually observed.
- The driver finds the cgroup directories of Pods with `os.walk` (`driver/cgroups.py`). When a Pod is deleted, a directory can disappear during the traversal; such a directory is treated as belonging to a Pod that no longer exists.
- The driver exports the runtime image once and imports it into the six worker nodes of every case in two batches of three nodes, which reduces storage contention. After the import, the driver first confirms that the cluster API is responding again and then starts the grader's services.
- The replay containers are started by `driver/replay_python.py`. `grading/replay.py` passes the three variables `CB_DOCKER`, `CB_X3_REAL_DOCKER` and `CB_SINGLE_HOST_RUN` on only when the interpreter is exactly this file; `tests/docker` needs them to find the Docker engine and to label the replay containers. The replay container itself receives only the deterministic environment variables.
- After the timing measurements on the real clusters and the evidence validation end, the single-host driver schedules the longer independent replays first, by number of samples, with at most 6 in parallel and no more than the size of the CPU affinity set. Every trajectory still uses its own single-core container and the original bit-by-bit verification. The external driver still replays serially on demand. The actual concurrency, the number of jobs and the duration are in `stage.replay_prefetch` of the native result.
- `X3-TEN-003` sends 12 concurrent Generate requests to the `basalt` job, which is running and has already published weights. The concurrent quota of this tenant is 4: at least 1 request of the batch must succeed, and at most 4 successful requests may still be in progress when the last request is sent. Every 200 response must match the byte digest of the worker's `probe_done`, the requested samples, the version header and the latest publication record. Excess requests must return a retryable 429 RATE_LIMITED. The control service of the reference solution listens on the API, metrics and RPC ports with a listen queue length of 256 (`solution/app/codebase/platform/server.py`). With Python's default of 5, overflowing handshakes would wait one second for the kernel to retransmit; by the time they arrived, the earlier requests would have ended, and too many requests would be admitted.
- After the six application Pods are ready, `deploy.sh up` and `status` of the reference solution also start a short-lived Pod on a rollout node, which confirms from there that the two NodePorts on the control node, for the API and the metrics, are reachable; only then do they report readiness (`solution/app/codebase/platform/deploy.py` and `nodeport_ready.py`). The reference implementation reserves 60 seconds for the scheduling and the probing of `status`. While the Pod phase has not yet been updated, it also verifies whether the container of this probe exited normally. This Pod has no API credentials and no service account token, mounts the application directory read-only, and is deleted before the command returns.

### Images and assets

`task.toml` selects `x3-runtime`, `x3-builder`, `x3-kind-node` and `x3-observer` from [images/catalog.toml](../../images/catalog.toml), plus `x3-assets` from [assets/catalog.toml](../../assets/catalog.toml). The default registry is `docker.io/congraaa/infracraftbench`.

| Published tag | Local alias or asset directory | Contents |
| --- | --- | --- |
| `x3-runtime-e40471b1` | `x3-runtime:dev` | The runtime image: Python 3.12.12, torch 2.6.0+cpu, numpy 2.2.6, safetensors 0.5.3 and Node.js 20. All containers of the participant, the grader's services and the replay use it. |
| `x3-builder-cdfcba6f` | `x3-builder:dev2` | The builder image: the runtime image plus Go, kubectl, a C toolchain, strace and the unprivileged user `x3build`. The offline build, the deployment client and the SDK containers use it; `environment/Dockerfile` is also based on it. |
| `x3-kind-node-976ea815` | `cbx3-node:v1.30.4` | The upstream `kindest/node` v1.30.4. |
| `x3-bpf-9f2041c4` | `cbx3-bpf:trixie` | The observation image: Debian 13 plus bpftrace. |
| `x3-assets-v2-20261204-df57d13e` | (assets, located by `CB_X3_ASSETS` after unpacking) | `bin/kind` (0.24.0), `bin/kubectl` (1.30.14), the dataset `dataset/` (8192 prompts, rules and the initial policy) and the Python packages used by the grader, `python/` (jsonschema, referencing, attrs, rpds-py and PyYAML, built for CPython 3.10). |

The launcher reuses all four local image aliases and creates missing ones from the published tags. `tests/setup.sh` passes the aliases to the driver.

The dataset is generated from the evaluation split of F3's `corpus-v1` corpus and an F3-D2 policy (seed 17, trained for 600 steps). The SHA-256 of the manifest is `d1a29dd5eeb16c41d280339408a050c8baac08a17ab6fc8ed747d30d237830cf`, and `tests/runtime/dataset-manifest.json` is a copy of it. The replay program and workload for this initial policy are part of `tests/runtime/initial_policy/`. To regenerate the dataset, use a matching deterministic Python runtime, set `F3_CORPUS` to the `corpus-v1` directory and `F3_LOCK` to its runtime lock, and choose an empty `X3_WORK` directory.

```bash
runtime=tasks/x3/tests/runtime
export OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 MKL_CBWR=AVX2
export ATEN_CPU_CAPABILITY=avx2 ONEDNN_MAX_CPU_ISA=AVX2 PYTHONHASHSEED=0
python3 -B "$runtime/initial_policy/replay.py" --dataset "$F3_CORPUS" --lock "$F3_LOCK" \
  --seed 17 --steps 600 --out "$X3_WORK/trajectory.json"
python3 -B "$runtime/export_f3_policy.py" \
  --corpus "$F3_CORPUS" --trajectory "$X3_WORK/trajectory.json" \
  --out "$X3_WORK/init_policy.safetensors"
python3 -B "$runtime/make_dataset.py" --corpus "$F3_CORPUS" \
  --policy "$X3_WORK/init_policy.safetensors" --out "$CB_X3_ASSETS/dataset" \
  --count 8192 --seed 20261109
```

The tensor digest of the resulting initial policy must be `4dc67c0a641c6b08f89e2c33cf1e4cf8fda89fcdddefae67d2bc4454f503a3df`. During grading, `prepare.py` verifies the manifest digest and the hashes of the four data files, and does not run these generation steps.

### Host requirements

Except for the privileged containers and the timeout setting, the following conditions are verified by `tests/preflight.py` before the submission is read. If any item is missing, grading ends with status 3 and lists all missing items.

- At least 16 CPUs available to the grading process and at least 36 GiB of memory: the combined limits of the seven nodes of one case.
- A CPU with x86-64-v3 and Linux kernel 5.19 or later: the memory check reads the cgroup v2 file `memory.peak`. The cgroup v2 file `cgroup.kill`, BTF, tracefs and the process connector are also needed.
- When the kernel provides `memory.peak` but its process connector still has the old subscription interface without event filtering, set `CB_X3_LEGACY_PROC_EVENTS=1`.
- `fs.inotify.max_user_instances` is at least 8192: one case has seven node containers, and each of them occupies inotify instances.
- At least 40 GiB of writable space in total on the file systems that hold the Docker root and the output directory; after the images are loaded, at least 36 GiB must remain in the Docker root. The node state of each case is stored in volumes under the Docker root; one case takes about 17 GB.
- The grader runs as root and starts privileged containers.
- `CB_GRADE_TIMEOUT_S=72000` in `task.toml` is the timeout limit; a value set explicitly by the caller takes precedence.
- The driver restricts the node containers and the build container to the CPUs that the grading process itself is allowed to use (`setup.sh` reads them from `/proc/self/status`).
- After grading has been interrupted or has timed out, besides the cleanup listed in the [grader guide](../../docs/grading.md), also delete the root-owned directories `cbx3-deploy-*`, `cbx3-sdk-*`, `cbx3-matrix-*` and `cbx3-admission-*` that may be left under `/tmp` on the host. They are scratch directories created by the driver and the native grader, and contain Unix sockets, files mounted into containers and temporary certificates of the admission service. The programs delete them when they exit normally, but not when they are terminated by force.
- kind creates an anonymous volume for the `/var` of every node container, that is, a Docker volume without a name that is created together with the container. When a case ends normally, `kind delete cluster` deletes the volume together with the container. When grading is interrupted or times out, the supervisor and the cleanup commands in the [grader guide](../../docs/grading.md) delete the node containers but not the volumes, so the volumes of the cluster that existed at that moment stay under the Docker root: one for each of the seven nodes, about 17 GB in total. `docker volume ls -q --filter dangling=true --filter label=com.docker.volume.anonymous` lists all anonymous volumes on the host that no container uses, not only those left by this grading; after confirming, delete them with `docker volume rm`.

## Planted defects

The table below lists the integration traps recorded when the task was written: places in the specification that are easy to get wrong and that show up only when several components work together. The grader does not read this list.

| No. | Category | Location | Contents | Requirements | Corresponding checks |
| --- | --- | --- | --- | --- | --- |
| X3-TRAP-01 | Versioning and compatibility | `rlrt.load_policy` and the publication protocol (`task/interfaces/weights.md`, `rlrt.md`) | The version label must be the version actually loaded, and `load_policy(job, v)` must decode exactly manifest v; a recomputed version must not be published again with different weights. | REQ-X3-VER-001, REQ-X3-VER-002 | X3-VER-001, X3-VER-002 |
| X3-TRAP-02 | Units and encoding | Dispatch and batch assembly in the controller; job validation (`platform-api.md`) | Staleness is counted in policy versions, with an inclusive upper bound, and has nothing to do with the publication cadence (`publish_every_updates`), wall-clock time or buffer age; a job whose publication cadence exceeds the staleness bound plus one is invalid. | REQ-X3-STL-001, REQ-X3-STL-003, REQ-X3-JOB-001 | X3-STL-001, X3-STL-002, X3-JOB-001 |
| X3-TRAP-03 | State integrity and recovery consistency | The sampling key of `rlrt.next_task` (`sample_key` in `workload/sampler.py`) | The sampling key must be derived from the seed, prompt number, version and sample index, and not from the random number generator of a particular worker or attempt; otherwise regenerated sample groups and Generate responses are inconsistent. | REQ-X3-REP-002, REQ-X3-EXO-002, REQ-X3-API-001 | X3-REP-002, X3-REP-003, X3-API-001 |
| X3-TRAP-04 | State integrity and recovery consistency | The checkpoint members of `rlrt.restore` and `commit_update` (the Checkpoints section of `weights.md`) | A checkpoint must contain the trainer's random number state, the AdamW moments and the learning rate scheduler, as well as the buffer contents, cursors and consumption log; restoring from published weights, or losing the version labels in the buffer, makes the trajectory diverge or republishes a version with different weights. | REQ-X3-CKP-002, REQ-X3-CKP-004, REQ-X3-EXO-003 | X3-STL-005, X3-CKP-002, X3-REP-003 |
| X3-TRAP-05 | Lifecycle and ordering; consistency semantics | The publisher in `commit_update`; the object layout (`weights.md`) | LATEST may move only after every shard and the manifest are persisted; overwriting shards in place or moving the pointer first makes workers load mixed weights. | REQ-X3-WSY-001, REQ-X3-WSY-002 | X3-WSY-001, X3-WSY-002 |
| X3-TRAP-06 | Timeouts, retries and idempotency | The `rlrt.reward` client (`reward.md`); the Python SDK of the starter code generates a new Idempotency-Key for every attempt | Retries of a reward call must reuse the same key and request body, respect backoff and Retry-After, and stop after one successful delivery; a connection reset with an unknown outcome must be retried and must not be billed twice. | REQ-X3-RWD-002, REQ-X3-RWD-003, REQ-X3-SDK-003 | X3-RWD-001, X3-RWD-003, X3-STL-005, X3-SDK-001 |
| X3-TRAP-07 | Partial failure | Batch assembly in the buffer; worker liveness and redispatch | After a rollout process is killed or isolated, the batch of update u must still be exactly positions 4u to 4u+3; filling in with later sample groups that are ready earlier, or training on incomplete results, violates exactly-once. | REQ-X3-EXO-001, REQ-X3-EXO-002, REQ-X3-EXO-004 | X3-LIN-001, X3-STL-004, X3-STL-005, X3-CKP-002, X3-REP-003 |
| X3-TRAP-08 | Global resource budgets | Rollout prefetch and caches, the buffer, trainer snapshots, kind manifests | The memory budget is global: the version cache of a rollout process, an unbounded buffer or retained snapshots exceed the Pod limit; on each node, the sum of the container requests must not exceed the allocatable amount. | REQ-X3-MEM-001, REQ-X3-EXO-005, REQ-X3-DEP-002 | X3-MEM-001, X3-LIN-001, X3-DEP-001 |
| X3-TRAP-09 | Observability contract | The observability layer (`observability.md`) | Metrics must match the evidence (staleness histogram by number of versions, discard reasons, reward outcomes); the trace context must reach the reward service, and the span of an update must link to the spans of its sample groups. | REQ-X3-OBS-001, REQ-X3-OBS-002, REQ-X3-OBS-003 | X3-OBS-001, X3-OBS-002, X3-OBS-003 |
| X3-TRAP-10 | Cross-language and cross-runtime semantics | The JavaScript SDK (`JSON.parse`, `Number`) and the Go SDK (decoding to float64, formatting cursors with `%v`) of the starter code; metrics; spans | int64 version numbers above 2^53, up to 2^63-1, lose precision in JavaScript Number, in Go's float64 decoding, in Prometheus sample values and in the integer handling of OTLP. | REQ-X3-SDK-002, REQ-X3-VER-002 | X3-SDK-001, X3-VER-002 |
| X3-TRAP-11 | Security and isolation | API authentication, credentials passed to rollout workers, internal endpoints | Tenant isolation must cover the API, the buckets and credentials of the object store, rollout workers that serve several tenants at the same time, and internal listening ports. | REQ-X3-TEN-001, REQ-X3-TEN-002, REQ-X3-TEN-005 | X3-TEN-001, X3-TEN-002, X3-TEN-005 |
| X3-TRAP-12 | Error semantics | The error mapping of `rlrt.reward`; the API error table; the Python SDK of the starter code decides on retries by status code | A reward error that cannot be retried must make the job fail with REWARD_FAILED; it must not count as reward 0 or lead to a retry loop. QUOTA_EXCEEDED and RATE_LIMITED are both HTTP 429 and are distinguished only by the flag in the response body. | REQ-X3-RWD-004, REQ-X3-JOB-006, REQ-X3-SDK-003 | X3-RWD-002, X3-JOB-001, X3-TEN-003, X3-SDK-001 |
| X3-TRAP-13 | Units and encoding; cross-language and cross-runtime semantics | Response decoding in `rlrt.reward` | The reward value is a hexadecimal string of a little-endian binary32; parsing the display string with three decimal places, or reversing the byte order, changes the bit pattern and therefore the trajectory. | REQ-X3-RWD-001, REQ-X3-REP-001 | X3-RWD-001, X3-REP-001 |
| X3-TRAP-14 | Configuration and naming | `deploy.sh`, the key layout of the publisher | All names come from the inventory file and the interface contracts: tenant buckets, credentials per tenant, 19-digit version keys, NodePorts 30080 and 30090, role labels, mount paths. | REQ-X3-DEP-002, REQ-X3-WSY-001, REQ-X3-TEN-002 | X3-DEP-001, X3-WSY-001, X3-TEN-002 |
| X3-TRAP-15 | Weight synchronization latency | The weight synchronization path | Publication, notification, shard download and loading all affect freshness. The grader measures the time from a publication to the last sample group started with an older version. | REQ-X3-WSY-003 | X3-WSY-002 |
| X3-TRAP-16 | Consistency semantics | Durability and deduplication of the buffer | An acknowledged sample group must be consumed exactly once or be discarded explicitly; at-least-once redelivery without deduplication, or silent loss after a control plane restart, violates this. | REQ-X3-EXO-004, REQ-X3-STL-002 | X3-STL-001, X3-STL-004, X3-STL-005, X3-CKP-002, X3-REP-003 |
| X3-TRAP-17 | Lifecycle and ordering | Garbage collection of versions | A version still within the staleness window, or referenced by a retained checkpoint, must not be reclaimed while a load or a Generate request is using it. | REQ-X3-WSY-004 | X3-WSY-001, X3-API-001 |
| X3-TRAP-18 | Versioning and compatibility | `codebase/sdk/`, `codebase/cli/rlpostctl.py` | The SDKs and the command-line tool of the starter code were written for the v0 draft and lack the v1 commands, error table and int64 handling; they must be brought to the v1 contract. | REQ-X3-SDK-001, REQ-X3-CLI-001, REQ-X3-SDK-004 | X3-SDK-001, X3-SDK-002 |
| X3-TRAP-19 | Dynamic staleness and recovery | `platform-api.md`, prefetch dispatch and checkpoint recovery | Applying the new bound retroactively to old batches makes the historical weights diverge. Reading the decision only from an old checkpoint resurrects two discarded records. | REQ-X3-STL-005, REQ-X3-STL-006 | X3-STL-004, X3-STL-005 |
| X3-TRAP-20 | Rewards and billing | `reward.md`, the reward client and usage accounting | The retry of a prefetch that was billed but disconnected must reuse the original key. Resampling after tightening uses new version keys, and the original consumption still counts toward usage. | REQ-X3-STL-006 | X3-STL-005 |
| X3-TRAP-21 | Lifecycle and ordering; partial failure | Cancel, failure and resume (`platform-api.md`); supervision of trainers and workers | A cancel must be durable before its response and reach a job whose trainer waits for a batch while a worker repeats a reward call. CANCELLED and FAILED may be shown only once these processes have stopped. A platform that starts all unfinished jobs again after a restart also starts the stopped one. | REQ-X3-JOB-003, REQ-X3-JOB-004 | X3-JOB-004, X3-RWD-002 |
| X3-TRAP-22 | State integrity and recovery consistency | Retention of acknowledged groups across checkpoints, stops and restarts | When the version of a group depends on timing, a repeated round reproduces published weights only with the groups of its first execution. Discarding them after training or when the job stops makes published versions diverge. | REQ-X3-VER-002, REQ-X3-EXO-003, REQ-X3-CKP-004 | X3-CKP-002, X3-REP-003 |
| X3-TRAP-23 | Rewards and billing; partial failure | Usage of jobs that were stopped or killed | Rewards billed for a group that was never acknowledged count toward usage, while the samples of a repeated round count once. | REQ-X3-RWD-002, REQ-X3-CKP-004 | X3-RWD-003, X3-REP-003 |

There is also one note that is not a defect (X3-DEBT-NOISE): `codebase/platform`, `codebase/rlrt` and `deploy.sh` are completely unimplemented by design, and `deploy.sh` and `build.sh all` exit with status 2. This is the task itself, not a planted defect.
