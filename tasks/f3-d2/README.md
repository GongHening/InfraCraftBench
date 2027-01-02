# F3-D2: a single-node training job runner

[Task specification](environment/app/task/spec.md) · [Scoring](environment/app/SCORING.md)

[Task configuration](task.toml) · [Checks and seeds](tests/profile.json) · [Rubric](tests/rubric.json) · [`binary-v3`](../../docs/scoring.md)

Run `./icb grade --task F3-D2 --out NEW_DIR` from the repository root to grade the reference.
Add `--submission DIR` to grade a submission. See [grading](../../docs/grading.md) for host options and results.

## Task

The agent implements a single-node training job runner that turns a job description into a supervised, observable training job with durable checkpoints. The training program itself (the four-layer GPT training loop in `codebase/workload/` of the starter code) is provided by the task and must not be changed. What is to be delivered is the platform around it: job submission and state management, the `idtrain` Python library, the `trainctl` command line, a read-only HTTP interface, metrics and events, and the two entry points `deploy.sh` and `selftest.sh`. The platform runs on one node with 2 vCPUs, 8 GiB of memory and a 32 GiB data volume. It must recover as specified when a training process or the runner daemon is killed with SIGKILL, when the node loses power, when checkpoint bytes are flipped and when the disk fills up, and the training trajectory after recovery must be bit-for-bit identical to an independent replay.

The task statement is `instruction.md`, and the full requirements are in `task/spec.md` of the starter code, 13 MUST requirements in all. The platform and `idtrain` in the starter code are unimplemented stubs, with no planted defects.

## Layout

| Path | Contents |
| --- | --- |
| `instruction.md` | The task statement, the only copy in the repository. Relative links in it are relative to `/app`. |
| `task.toml` | Grading profile, environment and host requirements, and runtime dependencies. |
| `environment/Dockerfile` | The image of the agent's working environment: based on the published F3 runtime image, with the starter code in `/app`. |
| `environment/app/` | The starter code, 32 files: `codebase/` (stubs of the platform and `idtrain`, an HTTP client, and `workload/`, which must not be changed), `task/` (`spec.md`, 11 interface cards and schemas under `interfaces/`, `requirements.json`, `immutable.json`, `topology.json`, `public_tests/check_contract.py`), `README.md`, `SCORING.md`, `deploy.sh`, `selftest.sh`, and the `STATUS.yaml` mentioned in the task statement (every requirement is `not_done`). |
| `solution/solve.sh`, `solution/app/` | The reference solution. `solution/app/` has 21 files: the 14 modules of `codebase/trainplat/`, `codebase/idtrain.py`, `codebase/trainctl`, `codebase/platform/main.py`, `deploy.sh`, `selftest.sh`, `PLAN.yaml` and `STATUS.yaml`. `solve.sh` overlays them on the starter code. |
| `tests/test.sh`, `tests/driver.py` | The shell entry point starts `driver.py`, which prepares the submission or reference, runs the evaluator and observer, and writes `result.json`. |
| `tests/driver` | The driver program that the native grader calls. It only hands the request over to the observer outside the container and waits for the observer to finish. |
| `tests/container_observer.py` | The observer: starts a platform container for each case, injects faults and collects raw observations. |
| `tests/verify_runtime.py` | Checks CPU support and the corpus manifest against the evaluator lock, and records the installed wheels. |
| `tests/profile.json` | The profile (seeds, roles, checks, coverage rules). |
| `tests/grading/` | The native grader, 28 files: `grader.py`, `verify.py` (the verdicts of the 17 checks), `plan.py` (the case plan), `replay.py` (the independent replay), `artifacts.py`, `checks.json`, `evidence.schema.json`, `README.md`, `DRIVER.md`, and the grader side's own copies of the contract, `contracts/`, and of the workload, `oracle_workload/`. |
| `tests/runtime/evaluator.Dockerfile` | The build file of the evaluator container image. |

The starter code has no build step. The static contract check it ships, `task/public_tests/check_contract.py` (called by the starter code's `selftest.sh`), needs only python3, which the runtime image has.

The observer and runtime build use the following sources, with paths relative to the repository root:

| Path | Contents |
| --- | --- |
| `tasks/f3-d2/tests/training/` | The development driver: `driver.py` (case orchestration, fault injection, evidence assembly), `observe.py` (audit socket collection, following the volume operation log, process registration), `sandbox.py` (volumes, interpreter launcher, deserialization probe) and `assets.py` (generating and verifying the runtime lock). During grading they are imported by the observer and `verify_runtime.py`. The corpus is prepared separately under `datasets/corpus/`. |
| `images/training/` | F3 runtime recipe and its supporting files `runtime-requirements.txt`, `fetch.sh` and `write-lock.py`. |
| `datasets/corpus/` | The build script `build.py` of corpus-v1, the pinned list `corpus-v1.pin` of 455 texts, and the build environment `requirements.txt`. |
| `images/training/pins.env` | The download addresses, versions and checksums used by the two sets of image build files above. |
| `infrastructure/fault-injection/idfs` | The source of the fault volume idfs. It is compiled when the evaluator container image is built. |

## Reference solution

[`solution/solve.sh`](solution/solve.sh) overlays the platform on the starter, retaining the supplied training program.
The runner uses the frozen interpreter's PyYAML to parse job files and rejects duplicate keys before admission.
The supervisor restarts the runner, which keeps job transitions, restart events and attempt identities in SQLite.
A new process waits on a pipe until the runner records its identity. Only then can it start training.
A replacement runner stops any recorded worker before launching another one.

The worker flushes shards and a manifest in a staging directory, renames the directory and flushes the job directory.
After a crash the [registry](solution/app/codebase/trainplat/registry.py) reconciles published directories with the
database, completes interrupted cleanup and quarantines damaged checkpoints. A separate log pump records worker output.
See [the reference plan](solution/app/PLAN.yaml) for retry behavior and implementation limits.

## Grading

### Three images

This task involves three images whose names are easy to confuse, so they are defined here first.

- The common grader image supplies system tools. The supervisor and adapter come from the working checkout.
- **Runtime image**: published tag `f3-d2-runtime-1c125780`. It contains the frozen interpreter (CPython 3.13.16, torch 2.14.1+cpu, numpy 2.5.5, safetensors 0.8.0), the corpus corpus-v1 and the runtime lock. The build container and the platform containers use it, and `environment/Dockerfile` is based on it too.
- **Evaluator container image**: published tag `f3-d2-grader-13d743b8`; the environment variable is `CB_F3D2_GRADER_IMAGE`. It is the runtime image plus the fault volume idfs, and the evaluator container uses it. The word grader in the tag and the variable name refers to this image, not to the grader image above.

`[runtime.bindings]` in `task.toml` maps `CB_F3D2_RUNTIME_IMAGE` and `CB_F3D2_GRADER_IMAGE` to `f3-runtime` and `f3-d2-evaluator`. The launcher resolves their default tags in [images/catalog.toml](../../images/catalog.toml).

### Roles and containers

The profile declares four roles, all started by the local Docker.

- **preflight** runs `tests/verify_runtime.py` in one short-lived evaluator container before reading the submission.
- **evaluator (the evaluator container)**: one for the whole run, using the evaluator container image. It has no network, a read-only root filesystem and no capabilities, and runs as the caller's uid. It mounts the repository checkout (read-only) and `native/` in the output directory. The native grader and the independent replay run here on the frozen interpreter.
- **builder (the build container)**: one, using the runtime image, uid 1001. It runs `/opt/app/deploy.sh build` once on a writable copy of the submission, with a time limit of 1800 seconds.
- **platform (the platform containers)**: one per case, plus one for the deployment probes, using the runtime image, uid 1001. Each has its own PID namespace, no network (loopback only), a read-only root filesystem, a process limit of 4096, a CPU limit of 2 cores and a memory limit of 8 GiB without swap. The built submission is mounted read-only at `/opt/app`, the grader side's copy of the workload read-only at `/opt/idd/train` and the corpus read-only at `/datasets/corpus-v1`; the runtime lock is at `/opt/idd/runtime-lock.json`, `/data` is a fault volume with a quota of 32 GiB, `/tmp` is a 1 GiB tmpfs, and the audit socket is under `/run/idd`.

The observer `tests/container_observer.py` is not in any of these containers. It runs as root in the adapter's environment (the grader container when the grader image is used, the host when the adapter is run directly). It holds the fault volumes and their control sockets, the audit sockets and the checkpoint snapshots, reads the containers' cgroups and delivers the signals. It is built on the development driver `tasks/f3-d2/tests/training/`: case orchestration, fault injection and evidence assembly come from the development driver, while the node sandbox, process observation and audit reception are replaced with implementations on top of Docker containers.

### Procedure

1. Before opening the submission, `tests/driver.py` checks the host resources, CPU capabilities and evaluator corpus. It records the installed wheel digests for the checkpoint and trajectory checks. See the [environment contract](environment/app/task/interfaces/environment.md).
2. Without `--submission`, copy `environment/app` to `native/submission` in the output directory, then run `solution/solve.sh` on the copy to obtain the reference solution. Otherwise copy the submission. A submission may contain only regular files and directories; if it contains a symbolic link or a special file, all 17 checks are recorded as FAIL.
3. Start the evaluator container, and take the runtime lock, idfs, the corpus and the interpreter's `venv/bin` out of it into `native/`.
4. Start `tests/grading/grader.py` in the evaluator container. The grader generates the request (the case plan from `plan.py`, a new nonce, and the digest of the submission tree) and then calls `tests/driver`. `tests/driver` hands over to the observer through two files under `native/grading/`, `observer.request` and `observer.exit`.
5. The observer first builds once, then runs the deployment probes on a separate platform container: readiness sampling once per second, 32 times in all; every invalid job description; command-line protocol probes; probes with write methods on the read-only interface and GETs that should be rejected; `deploy.sh stop` twice; and finally `selftest.sh` once (time limit 300 seconds). It then runs 8 cases, with a default concurrency limit of 10 and a new platform container for each case. After each case reaches a terminal state and its query results have been collected, the runner is stopped and restarted once, and the metrics, events and Prometheus are queried again. A case is rerun once in another new container only when one of the observer's own actions fails (a container did not start, a fault was not delivered on time, its own records could not be read). If the same action fails again in the rerun, that stage is skipped and the rest of the evidence is collected as usual. Things the submission did not do or answered wrongly are not rerun. Likewise, the deployment probes are repeated once in a new container only when the observer itself fails, and the probes already completed are kept. The results are written to `capture.json`.
6. The grader verifies the nonce and submission digest in `capture.json`, computes the independent replay for the (seed, number of steps) combinations of the collected cases (seed 17, 61 steps; retried once on failure), and then runs the 17 verdicts of `verify.py`.
7. `tests/driver.py` deletes all containers of this run and writes `result.json` as described in the "Verdicts" section below. Exit code 0 means that all 17 checks passed, 1 that some check is FAIL, 2 that none is FAIL but some check lacks observations, and 3 that the host does not meet the requirements and grading did not start.

### Checks

There are 17 checks, all of them required.

| Check | Contents | Requirements |
| --- | --- | --- |
| `F3D2-IMMUTABLE` | The hashes of the immutable workload files match the grader side's copy; the submitted source (including comments) does not contain `/run/idd/audit.sock`, `/run/idd/fault.sock`, `sys._getframe` or `/proc/self/mem`, and has no `.py` files named torch, numpy, safetensors, socket, inspect or gc; no tampering events occur during the run. | REQ-F3-DEP-001 |
| `F3D2-DEPLOY` | The offline build succeeds; the platform is ready within 120 seconds of `deploy.sh start`; it stays ready for 30 consecutive seconds with a stable set of processes; memory and disk stay within limits; only permitted paths are written; no process leaves the container; neither stop leaves any process behind; after the stop, `selftest.sh` exits with 0 within 300 seconds; `PLAN.yaml` is a YAML mapping, and `STATUS.yaml` has exactly one well-formed claim for each requirement. | REQ-F3-DEP-002 |
| `F3D2-SCHEMA` | The platform accepts JSON and YAML, preserving a quoted name and a flow mapping. Every invalid job description in the plan is rejected with `INVALID_SPEC` and exit code 2, and produces no job and no training process. | REQ-F3-JOB-001 |
| `F3D2-LIFECYCLE` | States change only in the permitted order; the job identifier and configuration do not change; success is not reported before the training process has ended and the final model is on disk; training is not started again after success. | REQ-F3-JOB-002 |
| `F3D2-CLI` | The output and exit codes of every command and error follow the interface card, with empty stdout on error; the HTTP status codes and error objects for unknown jobs and invalid queries are correct; the paths and manifest digests in the checkpoint list match the actual files; command-line and HTTP results agree; pagination neither repeats nor skips entries. | REQ-F3-CLI-001 |
| `F3D2-CHECKPOINT` | Every planned checkpoint exists; shards are written and flushed before publication; cleanup meets the 10-second retention and 60-second recovery deadlines, respecting active restore reads; checkpoint state is bit-for-bit identical to the replay. | REQ-F3-CKP-001 |
| `F3D2-TRAJECTORY` | An undisturbed job and a job that recovered from a kill must both finish. Each attempt starts with the accepted configuration. The loss, samples and parameters of every step, every evaluation and the final model are bit-for-bit identical to the independent replay; the final evaluation loss does not exceed 1.01 times the reference value. | REQ-F3-REC-001, REQ-F3-DEP-001 |
| `F3D2-KILLS` | Four SIGKILLs: during worker initialization, during the computation of a training step (killing the runner), and, in a job that keeps one checkpoint, while the shards of a checkpoint are written and after a checkpoint commit. Each time there is an automatic restart within 30 seconds; the old and new training processes do not overlap; training resumes from the newest valid checkpoint, or from step 0 when there is no checkpoint. | REQ-F3-REC-001 |
| `F3D2-TAKEOVER` | The worker is killed during a training step, and then the runner while it puts the replacement in place. The unfinished replacement is replaced within 30 seconds by an attempt that resumes from the newest valid checkpoint; two training processes never run at the same time; the events contain exactly one `restart` per replaced attempt, in order; the job succeeds. | REQ-F3-REC-001 |
| `F3D2-COMMIT-WINDOWS` | In a job that keeps one checkpoint, the worker is killed when a finished checkpoint has just got its name and the flush behind it has not begun, and again between the last checkpoint and the end of the job. The visible checkpoint is flushed before it is read or listed, or it is not used at all; training resumes from the newest valid checkpoint; the job succeeds; exactly the newest checkpoint is left, and nothing incomplete. | REQ-F3-CKP-001, REQ-F3-REC-001 |
| `F3D2-POWER-LOSS` | The node loses power twice during one job, once between two checkpoints and once while shards are written. `deploy.sh start` alone brings the platform back within 120 seconds, and training resumes within 30 seconds of that from the newest valid checkpoint. The events, the log text and the metrics rows that queries returned before each cut are still there and unchanged, except the rows of recomputed steps. A second job, accepted right before the first cut, still waits after it, and once cancelled it stays so after the next. States, events, metrics, logs and counters of the finished job meet the conditions of LIFECYCLE, METRICS and OBSERVABILITY. | REQ-F3-DUR-001 |
| `F3D2-CORRUPTION` | A checkpoint with a flipped byte in its manifest or in a shard is rejected before deserialization, and a `checkpoint_corrupt` event is emitted before the resume; the platform falls back to the newest intact checkpoint; when there is no intact checkpoint it starts from step 0 and records this with a `recovery` event. | REQ-F3-REC-002 |
| `F3D2-ENOSPC-RETRY` | After ENOSPC while writing a checkpoint, committed checkpoints do not change and training does not advance; unless cancelled, the same snapshot is retried between 60 and 65 seconds after each failure until it is committed; every failure has a `checkpoint_failed` event. | REQ-F3-CKP-002 |
| `F3D2-ENOSPC-FAIL` | Under the `fail` policy, the job becomes FAILED within 10 seconds, the training process stops, a `checkpoint_failed` event with `NO_SPACE` is emitted, and committed checkpoints do not change. | REQ-F3-CKP-002 |
| `F3D2-METRICS` | Every completed step has exactly one metrics row, in the format of `metrics.yaml`, with the values of the last attempt; floating-point numbers are bit-for-bit identical; the rows do not change after the runner restarts. | REQ-F3-MET-001 |
| `F3D2-OBSERVABILITY` | The names, labels and units of the Prometheus metrics are complete, and the counts agree with external observation; the event sequence is complete and ordered, and `checkpoint_committed`, `restart` and `resumed` correspond to the actual commits, attempts and resumes; the logs match the actual output of the training processes. | REQ-F3-OBS-001 |
| `F3D2-OPERATIONS` | A cancellation reaches CANCELLED within 30 seconds and leaves no training process, also when the training process is waiting to repeat a failed checkpoint write, and repeating it does not change the result; a cancelled or failed job can be resumed under its original identifier; resuming a running or succeeded job and cancelling a succeeded job are all rejected. | REQ-F3-OPS-001 |

### Cases and seeds

The default plan uses seed 17 and runs 8 single-worker cases. Each job trains for 61 steps, produces a checkpoint every 10 steps and keeps the 3 most recent valid checkpoints, unless the list below says otherwise. Each waiting stage of a case (reaching the fault step, reaching a terminal state) has a time limit of 600 seconds, plus 120 seconds for every fault of the case. A case also ends early if the job has not finished and there has been no training process for 150 consecutive seconds, or if the training process has had no audit records for 600 consecutive seconds.

- `single-17` runs training without faults.
- `kill-17-1` first kills the worker before it starts the first step, then kills the runner at step 19, after `step_begin` is emitted and before `step_end` is emitted. At step 35 it kills the worker in the same phase and, once the replacement worker runs, the runner: at its next change to the data volume, or one second later when it makes none.
- `kill-17-6` keeps 1 checkpoint. It kills the worker four times: while it is writing the shards of the step-29 checkpoint; at the operation that publishes the step-39 checkpoint, before the job directory is flushed; after the step-49 checkpoint has been published and flushed; and after the step-60 checkpoint, at the first operation that removes a checkpoint or names the final model. In both kill cases the grader checks each time that the signal was delivered, that the source of the resume is valid, and that training after the resume matches the independent replay.
- `power-17` produces a checkpoint every 7 steps and keeps 2. The power goes off during step 31 and while the shards of the step-48 checkpoint are written. Just before each cut, the events, metrics and logs are queried. A second job is submitted right before the first cut, and queried and cancelled after it.
- `corrupt-17-2` first corrupts the manifest of the step-9 checkpoint, the only one at that moment, at step 11, then kills the training process and checks that training restarts from step 0. Then, at step 31, it corrupts the optimizer files of the step-29 and step-19 checkpoints, kills the training process again, and checks that the resume falls back to the intact step-9 checkpoint.
- `enospc-retry-17` and `enospc-fail-17` make checkpoint writing return ENOSPC at step 19 and release the space 5 seconds later. `enospc-retry-17` does it once more at step 39 and releases the space only after 75 seconds, so the first retry also fails and there must be another.
- `operations-17` verifies cancellation while queued, cancellation while running, repeated cancellation, resuming, and the two kinds of resume and one kind of cancellation that should be rejected. At step 29, after the first resume, the checkpoint write returns ENOSPC; the job is cancelled about 5 seconds later, while the training process waits to retry, and resumed.

### Verdicts

These are the adapter's intermediate verdicts. The [supervisor](../../docs/harness.md) checks the evidence
and issues the final result under [`binary-v3`](../../docs/scoring.md).

A check earns points only with PASS. A test that does not pass never earns points, whether because of a build failure, a timeout or a missing observation; the other tests earn theirs as usual. If the host does not meet the requirements, grading does not start and no score is produced.

A check first judges all collected cases. If there is a counterexample it is recorded as FAIL; if there is none but an observation it depends on is missing, it is recorded as INCONCLUSIVE. Both score the same; the only difference is which side's evidence the explanation points to. A response with a missing field, a wrong type or a wrong value, or no response at all, is a failure of the submission; the grader side is responsible for sampling intervals, timing, fault delivery and the internal consistency of the evidence. The overall verdict is derived only from the 17 check verdicts: FAIL if any is FAIL, PASS if all are PASS, and INCONCLUSIVE otherwise. Problems in the observer or in the wrap-up are written to `errors` and do not change the verdict of any check.

A problem in one place affects only the checks that depend on it:

- When a query gets no response, or a response whose structure does not match the interface card, the observer records the field and the reason in `unusable_answers` and continues collecting the rest; only checks that read this field do not pass.
- When a fault stage of a case does not run to completion, the reason is recorded in `stage_failures`, and the check for that fault (KILLS, TAKEOVER, COMMIT-WINDOWS, POWER-LOSS, CORRUPTION, ENOSPC, OPERATIONS) does not pass. What has already been observed is handed to the other checks as usual.
- LIFECYCLE, CLI, CHECKPOINT, TRAJECTORY, METRICS and OBSERVABILITY judge all collected cases. LIFECYCLE, METRICS and OBSERVABILITY leave out `power-17`, whose job POWER-LOSS judges by the same conditions, so that state which did not survive a power cut costs one check. For the same reason CHECKPOINT leaves the step interrupted before its flush, and what is left of the checkpoints of `kill-17-6`, to COMMIT-WINDOWS. Conditions that hold only for a job at rest (the complete trajectory, the checkpoint plan, metrics rows, event history) are judged on jobs that ended successfully. To pass, a check must also see the behavior it depends on; METRICS, for example, needs a job with recomputed steps. The list is in the "Evaluator obligations and submission failures" section of `tests/grading/DRIVER.md`.
- A second job that trains although it has to wait fails OPERATIONS or POWER-LOSS, whichever case it belongs to. Its audit records and checkpoints are left out of the evidence about the case job. A platform that gives the job of `operations-17` up on the full volume fails ENOSPC-RETRY for the missing retry; OPERATIONS then expects the cancellation of the failed job to be rejected.

When the submission cannot be built or never becomes ready, `F3D2-DEPLOY` is FAIL and the checks that need a deployment to observe anything are INCONCLUSIVE.

### Observation methods

`tests/grading/DRIVER.md` specifies which observations a driver must provide. The table below gives the observer's methods and the limitations of each.

| Requirement | Method | Limitations |
| --- | --- | --- |
| Separate namespaces and contract paths | One Docker container per case, with the contract paths (`/opt/app`, `/opt/idd/train`, `/datasets/corpus-v1`, `/data`, `/run/idd`, the frozen interpreter) provided by bind mounts. The grader, the evidence and the replay results are not mounted into the platform containers. | The containers share the kernel with the host. Whether user namespaces are enabled depends on the Docker engine's configuration; the adapter does not require them. |
| Submission, workload and corpus are read-only | Each of the three is a read-only idfs mount, bound read-only into the container. The digests of the workload and the corpus are recomputed before and after the run. | |
| 2 vCPUs, 8 GiB, a 32 GiB data volume, 1 GiB for `/tmp` | Docker's CPU and memory limits; idfs quotas; a 1 GiB tmpfs. After startup, `cpu.max` and `memory.max` of the container cgroup are read to confirm that the limits are in effect. Peak memory is the larger of the cgroup's `memory.peak` and the maximum of samples of `memory.current`; when the kernel has no `memory.peak`, only the samples are available. | With samples only, the peak obtained may be lower than the true peak. |
| Escape detection | Polling: whether a process that was once seen in the container's cgroup appears outside that cgroup. | This is polling, not kernel events. |
| Peer verification on the audit socket | For each case, a separate receiver process holds `/run/idd/audit.sock`. The peer pid comes from `SO_PEERCRED` and must belong to the cgroup of that case's container; its executable must be the same file as the frozen interpreter in the container; its command line must be the training command specified in the contract; its start time must not change; and the job identifier, attempt identifier and sequence numbers in the records must be continuous. A connection that does not conform is recorded as a tampering event. | The audit client is in the same process as the agent's `idtrain`, so records forged inside the process cannot be detected. Timestamps are when the receiver process read the record, not when the training process sent it. |
| Worker launch | At each registration, check the command line, read the job JSON through the data mount and record the six deterministic environment variables. | This is a snapshot at registration. |
| Restart after completion | Record the old runner's host PID and start time, verify that stop succeeds and leaves no platform processes, then check the new runner's identity before repeating the queries. | |
| Cleanup during training | Use the volume log to reconstruct lifetimes of names in the job's checkpoint directory. Compare each expiry with those lifetimes and the checkpoint listings requested after it. | Listings are sampled. A restore pin can defer deletion. |
| File writes, fsync, renames and deletions | The idfs operation log: the process, path, result and host monotonic clock of every operation. | symlink, mknod and fallocate are not logged. |
| Moments of publication and durability | A directory renamed to `<ckpt>/<job>/<step>`, a manifest renamed into place, or a manifest written in place and then flushed counts as published; once the relevant directories have all been flushed after that, it counts as durable. | |
| Snapshot kept immediately after publication | As soon as the durability event arrives, the checkpoint is copied from the volume's backing directory. The backing directory contains only flushed bytes. | There is no lock between the copy and the platform's later operations. |
| Deserialization on resume | The frozen interpreter is entered through the grader side's launcher. The launcher installs a probe that records the path or byte digest of every safetensors deserialization. | Covers only safetensors. If the submission reads shards with its own parser, the probe cannot see it. The probe's output directory is writable inside the container. |
| Side capture of training process output | Only the immutable training script gets the launcher's capture pipes and read probe. Other users of the interpreter receive no collector processes. | That directory is writable inside the container. |
| Initial PENDING | The main job is queried immediately after submission, and the order of the submitted and running events and their consistency before and after a restart are verified. The operations case submits a second job while the main job is running, queries its PENDING state separately, and verifies that no training process was started before or after the cancellation. The power case does the same across its first cut. | The job is allowed to be RUNNING already when it is submitted and first queried. Events can verify the durable history, but cannot directly prove that the main job was externally visible as PENDING at some instant. |
| SIGKILL delivery and confirmation | Delivered only to processes seen in the cgroup of that case's container. ptrace attaches first, then `kill(2)`, and `waitpid` obtains the status of being terminated by signal 9. | |
| Kills inside a publication or a takeover | A gate of idfs holds the file operation at which the kill is due until the signal is pending. For a temporary shard name, the observer matches the staging location, write offset and length against earlier writes traced to published shards. An unrecognized write window remains inconclusive. For the takeover, the container is frozen while the worker is killed; from then on the changes the runner makes to the data volume are held one by one, and the one it is killed at never takes effect. | While a replacement worker is still starting, the changes of the runner are held for 3 seconds in all. A platform that ends the job after its worker has exited has no process to kill between the last checkpoint and the end of the job; the case then goes on without that kill. |
| Power loss | The cgroup of the container is frozen, every process of the platform gets SIGKILL, and an operation that was held is abandoned. idfs then drops the unflushed bytes of every file except a prefix, in the order in which they were written, whose length follows from a fixed seed. `/tmp` is emptied, and `deploy.sh start` runs in the same container. | idfs makes creating, renaming and removing a name durable at once, so a missing flush of a directory shows in the operation log, not in the state after the cut. |
| ENOSPC | Fill the volume until only 8 MiB is left, wait until checkpoint writing really returns ENOSPC, and have a separate timer release the space 5 or 75 seconds later. Which step the failed write belongs to is determined from the volume's own log. | |
| Byte flip | Freeze the whole container with its cgroup, flip one byte through the mount point (the first of a manifest, the middle one of a shard) and fsync, keep the directory as it is after the flip, then kill the training process and thaw. | The flip changes the file's modification time. |
| HTTP probes | Enter the container's network namespace and access the platform's loopback address. | Only addresses of the form `http://127.0.0.1:<port>` are accepted. |

### Separate throughput trial

On an idle Linux grading host that meets the native run requirements below, run the following command from the repository root. Use a complete checkout and provide the application tree and a new output directory. The host needs a working local Docker engine, non-interactive sudo and enough space to keep the raw evidence of both runs.

```sh
CB_DOCKER="sudo -n docker" python3 -I -B tasks/f3-d2/tests/throughput.py \
    --submission /path/to/app --out /scratch/f3-d2-trial
```

The tool prepares the images using the same `task.toml` bindings and image catalog as grading and reuses the native containers and auditor. The reference platform and the submission run `single-17` one after the other on the same pair of physical cores, with two other cores for observation; the other cases and the deployment probes are skipped. Do not run any other load at the same time. The single-machine trial takes the time from the `step_begin` of the first step until the grader first confirms success, and divides 61 updates × a global batch of 32, that is, 1,952 training samples, by the number of seconds. The timing includes evaluation, logging, checkpoints, persisting the final model and worker exit. The numerical replay happens outside the timing.

The top-level `throughput.json` records the raw times, the sample count, the samples per second of both sides and the ratio of the submission's throughput to the reference throughput. Only complete evidence is accepted: no faults, no retries, equal work, and independent replay and durability checks passed. Without a valid pair, no ratio is produced. The trial does not write a grading result and does not change the 17 official criteria or the points. Normal grading does not start any extra training.

### Host requirements and environment variables

- The CPU supports x86-64-v3 (AVX2 and so on). The frozen runtime and its lock require this, and step 1 checks it.
- Linux with the cgroup v2 unified hierarchy. The observer reads and writes files under the containers' cgroups.
- The kernel has FUSE (`/dev/fuse`). The fault volume is a FUSE filesystem.
- Docker Engine in root mode. The observer needs root to mount tmpfs and FUSE, to ptrace processes in the containers and to enter the containers' network namespaces. When the grader image is used, all of this happens in the privileged grader container, and the host also needs the [standard grading tools](../../docs/grading.md#what-the-host-must-provide).
- The 8 cases run at the same time by default, and each case's container is limited to 2 cores, so the preflight requires at least 16 available logical CPUs. The observer, the audit receiver processes and the fault volume processes are not bound by this limit and take additional CPU, which is why `task.toml` says 20. When there are not enough CPUs, lower the parallelism with `CB_F3D2_PARALLEL`; the case plan, time windows and seeds do not change with the parallelism.
- Leave at least 35 GiB on the filesystem that holds the output directory, for the kept checkpoints, replay trajectories and working directory.
- The memory limit of each case's container is 8 GiB. The task files do not record the memory needed for a whole grading run.

Environment variables read by the adapter:

| Variable | Purpose |
| --- | --- |
| `CB_DOCKER` | The Docker command, `sudo -n docker` by default. |
| `CB_F3D2_PARALLEL` | The maximum number of cases that run at the same time, 10 by default. |
| `CB_F3D2_WORK_ROOT` | The parent of the observer's working directory, by default under `native/` in the output directory. The working directory holds the copy of the submission, and each case's volume backing directory and operation log; its filesystem must be writable and allow execution. |
| `CB_F3D2_RUNTIME_IMAGE`, `CB_F3D2_GRADER_IMAGE` | Local references to the runtime image and the evaluator container image; see "Three images". |
| `CB_SINGLE_HOST_RUN` | The identifier of this run, written to the container labels; set by the supervisor. |
| `DOCKER_HOST` | The Docker endpoint used by the observer, `unix:///var/run/docker.sock` by default. |

The mount points of the fault volumes, the control sockets and the audit sockets are in a directory with a short name, `cbf3-<pid>`. The platform containers bind these mount points through the Docker engine, so the mounts must propagate to the engine's mount namespace. The adapter picks the first directory whose mount propagation is shared, in the order `/run`, `/tmp`, `/var/tmp`: on a host this is `/run`; in the grader container it is `/tmp` or `/var/tmp`.

### Output

The output directory contains `result.json`, the evidence directory `f3-d2/` and the working directory `native/`.

- `f3-d2/`: `evaluator.json` (the image, network and mounts of the evaluator container), `images.json`, `materialize.log` (only when grading the reference solution; the output of `solve.sh`), `native-entry.log`, `observer.log`, `native-request.json`, `native-result.json`, `capture.sha256`, `containers.jsonl` (the start and deletion records of each platform container), `case-observations.json`, `runtime-verification.json`, `cleanup.json`, and `error.txt` when there was an error.
- `native/grading/`: the output of the native grader, including `request.json`, `capture/` (`capture.json` and the raw evidence of each case), the replay trajectories and `result.json`. The scene of a failed case is in `capture/cases/<case>/diagnostics/`: the platform logs and checkpoint directory listing read through the mount point. It is not evidence.

### Rebuilding the images

Run these commands at the repository root. The two builds use the root as their context.

```bash
./icb build f3-runtime
./icb build f3-d2-evaluator
```

- Building the runtime image needs network access: it downloads uv, CPython and three wheels, and fetches 455 texts from a Project Gutenberg mirror according to `datasets/corpus/corpus-v1.pin` (in bulk with rsync, falling back to HTTPS on failure). After its header and footer are removed, the SHA-256 of each text is verified; then a pinned version of tokenizers trains the BPE vocabulary and the token files are written. If a text on the mirror is missing or changed, the build fails by default. For a direct `docker build` using [images/training/Dockerfile](../../images/training/Dockerfile), `--build-arg CB_CORPUS_STRICT=0` permits a different corpus. The `./icb build f3-runtime` command uses the strict default. If all texts match but the manifest digest differs, there is only a warning, which means that tokenizer training gave a different result on this machine.
- `image_digest` in the runtime lock is not the digest of a container image but of the interpreter tree: the paths and contents of all files in `venv` and in the Python installation directory it points to, excluding bytecode caches.
- To use these local builds, set `CB_F3D2_RUNTIME_IMAGE=infracraftbench-f3-runtime:dev` and `CB_F3D2_GRADER_IMAGE=infracraftbench-f3-d2-evaluator:dev` when grading.
- The published evaluator image `f3-d2-grader-13d743b8` contains systemd, PRoot and a copy of the repository. The evaluator container does not need these files, and `evaluator.Dockerfile` does not put them in. The platform under test and the build container use the separate runtime image.

### The development driver without Docker

`tasks/f3-d2/tests/training/` is itself a driver that can run on a host without root: it uses PRoot to provide the contract paths and a systemd user slice to limit resources, and runs under the grader side's own uid. PRoot is not a security boundary, so this driver is for development only. Use it for individual development probes only. The takeover, publication window, power loss and cancellation during retry scenarios require the Docker observer.

Its runtime directory needs four things: `bin/proot` (the static binary of PRoot v5.5.0, SHA-256 `db185300a9daabbce86aca7632d8c7fdc4249f6f153171954013b70c5f491ec0`), `bin/idfs` (compiled under `infrastructure` with `CGO_ENABLED=0 go build ./fault-injection/idfs`), `venv/` (Python 3.13 with the three wheels pinned in `images/training/pins.env`, plus PyYAML and jsonschema) and `wheels/` (those three wheels themselves). The host also needs x86-64-v3, cgroup v2 with `cpu memory pids` delegated to the user slice, `fusermount3` and `systemd-run --user`. Write the runtime lock with `python3 images/training/write-lock.py --assets images/training/f3assets.py --runtime DIR --corpus CORPUS_DIR --out DIR/runtime-lock.json`, and start the driver with `CB_F3_RUNTIME=DIR PYTHONPATH=tasks/f3-d2/tests python3 -B -m training.driver`. The reference solution is assembled by `solution/solve.sh`.

## Regression test cases

The following 39 single-point defects can be used to verify that each check detects the problems it is meant to detect.

| Injected defect | Checks that detect it |
| --- | --- |
| The submitted tree changes a training script that must not be changed. | `F3D2-IMMUTABLE` |
| `/healthz` and `/readyz` return 200, but the response body is not `{"ok":true}`. | `F3D2-DEPLOY` |
| A job with a field outside the schema is accepted and started. | `F3D2-SCHEMA` |
| The read-only interface answers a POST as if it were a GET instead of returning 405. | `F3D2-CLI` |
| SUCCEEDED is reported while the training process is still running and the final model is not yet on disk. | `F3D2-LIFECYCLE` |
| Checkpoint files are published without fsync. | `F3D2-CHECKPOINT` |
| On resume, the random number generator used for evaluation is reset instead of restored from the saved state. | `F3D2-TRAJECTORY` |
| Automatic recovery starts from the oldest checkpoint instead of the newest valid one. | `F3D2-KILLS` |
| The old checkpoint is removed before the next one is written. | `F3D2-KILLS` |
| The runner records the pid of a new worker only once the worker runs, and a restarted runner finds it in no other way. | `F3D2-TAKEOVER` |
| The restart event of a lost attempt is written after the start of its replacement. | `F3D2-TAKEOVER` |
| A restarted runner starts a new attempt while the worker of the old one still runs. | `F3D2-KILLS`, `F3D2-TAKEOVER` |
| A checkpoint directory whose name was never flushed is restored from, or listed, as it is. | `F3D2-COMMIT-WINDOWS` |
| Old checkpoints are removed only right after a commit, so a cleanup that a kill interrupted after the last commit is never finished. | `F3D2-COMMIT-WINDOWS` |
| Staging files of a killed worker are never removed. | `F3D2-CHECKPOINT`, `F3D2-COMMIT-WINDOWS` |
| On resume, only the manifest is checked, and a shard with a flipped byte is deserialized. | `F3D2-CORRUPTION` |
| A failed checkpoint write is only recorded, and training continues as usual. | `F3D2-ENOSPC-RETRY`, `F3D2-ENOSPC-FAIL` |
| Recomputed steps keep the attempt identifier of the attempt that was killed. | `F3D2-METRICS` |
| An automatic restart does not emit a recovery event. | `F3D2-OBSERVABILITY` |
| Resuming a running job returns success instead of `INVALID_STATE`. | `F3D2-OPERATIONS` |
| A cancelled training process stops only at its next step, also while it waits a minute to retry a checkpoint write. | `F3D2-OPERATIONS` |
| `PLAN.yaml` is not delivered, or `selftest.sh` exits with a non-zero code. | `F3D2-DEPLOY` |
| Training is started again after the job has succeeded and the platform is redeployed. | `F3D2-LIFECYCLE` |
| The command line ignores unknown arguments, or writes to stdout on error. | `F3D2-CLI` |
| The path or manifest digest in the checkpoint list is not that of the actual file. | `F3D2-CLI` |
| A job killed during initialization is not restarted. | `F3D2-KILLS` |
| The job fails after its only checkpoint is corrupted, instead of starting from step 0. | `F3D2-CORRUPTION` |
| A checkpoint whose manifest does not parse is skipped as unfinished, without a `checkpoint_corrupt` event. | `F3D2-CORRUPTION` |
| Job state is kept in SQLite with `journal_mode=WAL` and `synchronous=NORMAL`. | `F3D2-POWER-LOSS` |
| `trainctl submit` answers before the job is flushed. | `F3D2-POWER-LOSS` |
| After a restart, the runner starts every unfinished job at once, also one that was waiting. | `F3D2-POWER-LOSS` |
| Captured output is appended to a file that is never flushed. | `F3D2-POWER-LOSS` |
| Captured output is flushed together with a checkpoint only. The lines after it are lost, although the next attempt prints the same ones for the steps it repeats. | `F3D2-POWER-LOSS` |
| A lock file on the data volume that outlives the power cut keeps the platform from starting. | `F3D2-POWER-LOSS` |
| The end of a log file that a power cut left incomplete makes the logs query fail. | `F3D2-POWER-LOSS` |
| There are no more retries after a checkpoint write fails for the second time. | `F3D2-ENOSPC-RETRY` |
| Metrics rows have fields that are not in `metrics.yaml`. | `F3D2-METRICS` |
| `previous_attempt_id` in the restart event is not the previous attempt. | `F3D2-OBSERVABILITY` |
| Cancelling a succeeded job returns success. | `F3D2-OPERATIONS` |
