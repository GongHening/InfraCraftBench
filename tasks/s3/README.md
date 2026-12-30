# S3: Juniper, checkpoint pauses in a distributed training platform

[Task configuration](task.toml) · [Checks and seeds](tests/profile.json) · [Rubric](tests/rubric.json) · [`binary-v3` and `paired-v2`](../../docs/scoring.md)

Run `./icb grade --task S3 --out NEW_DIR` from the repository root to grade the reference.
Add `--submission DIR` to grade a submission. See [grading](../../docs/grading.md) for host options and results.

## Task

Juniper is a small training platform that runs on six nodes: one controller node, four worker nodes and one I/O node. A training job has four processes, called ranks by the convention of distributed training and numbered 0 to 3, one on each worker node. They train with PyTorch on the CPU and exchange gradients through the Gloo communication backend. The Python integration layer `idtrain.py` connects the training workload to the platform. The controller (job manager), written in Go, starts and supervises the training processes. A C++ agent on each worker hands buffers to the C++ I/O service on the I/O node, which writes to the shared volume and to BlobStore. BlobStore is an object store provided by the grader that serves as the remote replica of checkpoints. In the starter code, rank 0 synchronously serializes and writes the entire state at every checkpoint while the other ranks wait. A save that is interrupted midway leaves a directory behind, and a later recovery treats it as a usable checkpoint.

The task is to rework the checkpoint path while the training workload, job interface and storage format stay the same: periodic checkpoints must save a consistent state of the four ranks and meet the 13 MUST requirements in `task/spec.md` and `task/requirements.json`. They cover pauses, atomicity of publication, recovery, memory, storage quota and retention, recovery after a lost manifest receipt, effective training time, interface regressions, deployment, handling of I/O errors, and draining at termination.

The grading profile is `juniper-single-host-v5`. The value `juniper-single-host-v4` of the node environment variable `IDD_CHECKPOINT_PROFILE` is a different identifier: it names the version of the parameter scaling and device notification protocol that a submission must follow. The two are numbered independently. Six of the cases drop the response before or after the manifest write takes effect, and require the system to distinguish the two recovery paths.

## Layout

| Path | Contents |
| --- | --- |
| `instruction.md` | The task statement given to the agent. Relative paths in it start from `/app`. |
| `task.toml` | Grading profile, host requirements and runtime dependencies. |
| `environment/Dockerfile` | The image the agent works in: the toolchain image plus the starter code under `/app`. |
| `environment/app/` | The starter code, that is, everything the agent sees in `/app`. `codebase/` is the platform code that may be changed: `controller/` is the Go controller and `io/` is the C++ I/O service, alongside `idtrain.py`, `io_client.py`, `node.py`, the command line `trainctl`, and `tests/`. `codebase/workload/` is the immutable training workload. `task/` is the immutable contract: `spec.md`, `requirements.json`, the interface descriptions under `interfaces/`, the public fault plan `faults/plans.json`, the node topology `topology.json`, and `immutable.json`, which lists the SHA-256 of the immutable files. `STATUS.yaml` is the initial declaration file mentioned in the task statement, with one entry per requirement, all in state `not_done`. |
| `solution/solve.sh` | Places the reference solution on top of the starter code. |
| `solution/app/` | The 8 files that the reference solution changes or adds relative to the starter code. The changed files are `STATUS.yaml`, `deploy.sh`, `codebase/controller/main.go`, `codebase/idtrain.py` and `codebase/node.py`. The added files are `codebase/juniper_io.py` (the I/O node service, written in Python), `codebase/juniper_store.py` (transactional storage over the local and BlobStore tiers) and `codebase/checkpoint-transport.md` (a description of the transport protocol). |
| `tests/test.sh`, `tests/evaluate.py` | The grader's entry point and main procedure: prepare, build, run the cases by seed, start the verdict container. |
| `tests/prepare.py` | Verifies the offline assets, assembles the code under test, and changes the training workload and the reference solution to the grading scale. |
| `tests/cluster.py`, `tests/control.py` | The six node containers, private network, audit receiver and packet capture of one case; `control.py` is how the comparison cases are started. |
| `tests/observe.py`, `tests/phase.py`, `tests/observations.py`, `tests/blobstore.py`, `tests/wire.py` | Phase observation and fault injection, the phase callbacks on the side of the code under test, memory and storage sampling, BlobStore, and statistics over the packet capture file. |
| `tests/ack_window.py`, `tests/ack_check.py` | Create the two faults inside the BlobStore thread that handles the original request, and independently verify the timeline of upload, process exit and recovery. |
| `tests/test_ack.py` | Regression cases that cover a delayed old request taking effect, a lost receipt, a stale delete, repeated requests for a write epoch, a transient overwrite, and plan scaling. |
| `tests/test_holds.py` | Verifies staging file deletion, write epoch changes, manifest loss and fault release evidence with real file descriptors. |
| `tests/deliverables.py` | Statically verifies the directory under test: contract files, imports of forbidden frameworks, `selftest.sh` and `STATUS.yaml`. |
| `tests/test_driver.py` | Verifies offline the archiving at shutdown, cleanup after exceptions, multi-byte job names, storage usage accounting, deliverable checks, the scope of retries, and every exit path. |
| `tests/test_score.py`, `tests/synthetic.py` | Synthesize all records of one compliant run, take it through the complete verdict, then alter the records one at a time and verify that only the related checks change. |
| `tests/test_performance.py` | Re-verifies duration collection, event order, missing evidence and other positive and negative examples from synthetic events. |
| `tests/test_checkpoint.py` | Uses a local BlobStore to verify the reservations of the four ranks, that publication happens only after the last shard is written, and that old publication requests are terminated at a switch. It can be run in this directory with `python3 -B tests/test_checkpoint.py`. |
| `tests/plan.py`, `tests/compact_plan.py` | The 54 cases at the original scale, and the rules that convert them to the grading scale. |
| `tests/oracle_workload/` | The grader's training workload, byte-for-byte identical to `environment/app/codebase/workload/`. `prepare.py` stages the local four-rank verifier `tests/replay.py`. It evaluates every 50 steps for runs of 220 or 600 steps and every 10 steps otherwise. |
| `tests/baseline_idtrain.py`, `tests/comparison_idtrain.py` | Two `idtrain` implementations for comparison: a baseline that writes no checkpoints, and a control that writes both storage tiers synchronously. |
| `tests/score.py` | Computes the 17 checks and the verdict from the collected records. |
| `tests/profile.json` | The grading profile: name, seeds, roles, checks and the identifier of every case. |
| `tests/checks.json` | A prose description of the 17 checks, with step numbers written at the original scale of the task statement, and the requirements each one maps to. No program reads it. What is actually verified at the grading scale is in the table of checks below. |
| `tests/performance.json` | The 9 performance metrics with their checks and comparison directions. |

The starter code is built with `deploy.sh build` and needs Go, a C++ compiler, Python 3 and the libcurl development files. The unit test it ships is `codebase/tests/test_wire.py`; the rest of `selftest.sh` needs a cluster that is already deployed.

## Grading

### Entry point and images

`./icb grade --task S3 --out NEW_DIR` starts the shared grader, which supplies Python, sudo, the Docker client and tcpdump. The launcher prepares the two dependencies selected in `task.toml` before the supervisor runs `tests/test.sh`.

- Toolchain image `toolchain-abd627d7`. The submission is built in this image, and the six node containers, the numerical replay containers and the verdict container also start from it. The `toolchain` entry in [images/catalog.toml](../../images/catalog.toml) defines the local alias used by `IMAGE` in `tests/prepare.py`.
- Asset image `s3-assets-v1-20261203-94320ef2`. The launcher resolves `s3-assets` in [assets/catalog.toml](../../assets/catalog.toml), unpacks it into a temporary directory and points the environment variable `CB_S3_ASSETS` to that directory. Without this variable, `tests/test.sh` exits with status 3.

The asset directory contains the following. `runtime()` in `prepare.py` verifies every entry before use.

| Entry | Contents and how they are verified |
| --- | --- |
| `cpython-*-linux-x86_64-gnu/` | CPython used for training and replay. |
| `wheels/` | The torch, numpy and safetensors wheels for the selected runtime. |
| `extra/` | The pure Python packages torch depends on: filelock 4.2.4, fsspec 2026.9.0, jinja2 3.1.6, MarkupSafe 3.0.3, mpmath 1.3.0, networkx 3.7, sympy 1.14.0, typing-extensions 4.16.0. |
| `corpus-v1/` | The training corpus: manifest, token files for training and evaluation, tokenizer. The SHA-256 of the manifest is compared with `dataset_manifest_sha256` in the lock file, and every file is then compared with the manifest. |
| `runtime-lock.json` | Describes the training environment and identifies the corpus used by the replay. |

The interpreter in the assets has no dependencies installed. On first use, the grader unpacks the wheels into the interpreter's `site-packages` and then copies `extra/`, without network access. The grader runs as root, and after installing it changes the owner of these files to the owner of the interpreter directory, so the account that unpacked the assets can delete them.

### Procedure

When `tests/test.sh` is not root, it re-executes `evaluate.py` as root through `sudo -n`. Root is needed because the grader reads `/proc` entries and cgroups of processes in the node containers, sends signals through pidfds, and captures packets on the Docker bridge.

1. Preflight. `evaluate.py` verifies the host requirements, images and assets, and copies `environment/app`, the training workload and the replay program to `work/` in the output directory. This step does not touch the submission. If a requirement is not met, it exits with status 3, writes no `result.json`, and gives the reason in the last line of output.
2. Assembly. Without `--submission`, `install()` runs `solution/solve.sh` to obtain the reference solution; with it, the submitted directory is overlaid on `work/app`. `codebase/workload` in the submission is never used: the training processes run the copy that the grader makes from `environment/app/codebase/workload` and changes to the grading scale, which is mounted at `/opt/idd/train` in the node containers.
3. Build. `/app/deploy.sh build` runs in a container without network access, with a 240-second time limit, and its output goes to `build.log`. If assembly or the build fails, all 17 checks are recorded as FAIL. After a successful build, `deliverables.py` verifies the deliverables and writes the result to `deliverables.json`.
4. Running the cases. The three seeds run at the same time, and the cases of each seed run one after another: first the numerical replays for the three step counts the seed uses (600, 220 and 44), then an unscored 20-step warm-up, then the 18 cases.
5. Verdict. `score.py` runs in a container without network access, with the output directory mounted read-only. The verdict is taken from standard output and written as `result.json`. Exit status 0 means PASS, 1 means FAIL, and 2 means there is no FAIL but some check lacks observations. This verdict covers the functionality of this run; the top-level `performance_metrics` holds the raw metrics.

If creating the network and node containers fails (no code under test has run at that point), or if a comparison case, a numerical replay or the verdict container fails, the grader does it once more. Cases of the platform under test are not redone.

When invoking `tests/test.sh` directly, pass `--lanes N` to set the number of concurrent seeds (default 3) or `--development-case ID` for a single debugging case without a verdict or `result.json`. The adapter’s `--image NAME` selects a local toolchain image. The `--image` option of `./icb grade` selects the shared grader.

### Grading scale

The environment parameters in `task/spec.md` describe the original scale: a padding tensor of 1536 MiB resident in every rank, model width 256, and a storage quota of at least 8 GB. The fault plan at the original scale reserves 601 seconds to observe cleanup and retention. The grader uses a reduced scale, called the grading scale below. On the grading nodes, `IDD_CHECKPOINT_PROFILE` is `juniper-single-host-v4`. Submitters can find the scaling parameters and the phase notification protocol in `task/interfaces/single-host.md`. On the grader side, `tests/compact_plan.py` and `tests/prepare.py` implement the conversion.

- The padding tensor is 16 MiB in total and each rank's padding shard is 4 MiB. Its bytes are still generated by the formula in the task statement. The job's `state_pad_mb` is 16.
- The model still has four layers, four attention heads, a 4096-token vocabulary, 128-token sequences and a global batch size of 32. Its width changes from 256 to 64, and the feed-forward layer is 256 wide.
- The 16 GB storage quota becomes 0.350 GB and the 8 GB quota becomes 0.225 GB. The unit is still the decimal GB.
- Fault-free cases keep 600 steps with a checkpoint every 50 steps. Mixed-fault cases keep 220 steps with a checkpoint every 40 steps and the original fault timeline. These two kinds of case are not shortened, because with fewer steps the drain at termination and the fixed recovery cost would take up too large a share of the denominator of the effective training time ratio.
- For the other cases, the step count and checkpoint interval are divided by 5, giving 44 steps with a checkpoint every 8 steps. The fault trigger steps are likewise divided by 5 and rounded to an integer, and fault durations are divided by 5 with a minimum of 2 seconds. The evaluation period is 50 steps in the 600-step and 220-step cases and 10 steps in the others.
- After termination, the grader observes for 7 seconds and verifies the live checkpoint catalog, and it takes an inventory of both storage tiers after the services stop. Case timeouts only prevent hangs: when one triggers, the records collected so far are kept and the checks that need the job result fail. The timeout is 480 seconds for fault-free and mixed-fault cases and 180 seconds for the rest.

For the reference solution, `prepare()` rewrites four constants after assembly so that it accepts jobs at the grading scale: the padding byte count and chunk size in `juniper_store.py`, and the validation of `state_pad_mb` and of the quota lower bound in the controller's `main.go`. It also adds `phase.py` to the reference solution and inserts device notification calls into `idtrain.py` and `juniper_store.py`. A submission given with `--submission` is not rewritten in any way; it implements the device notifications itself.

### Cases

The three seeds are 31, 73 and 127. Each seed has 18 cases, 54 in total, and their identifiers are listed in `coverage.case_ids` of `tests/profile.json`. The target rank of an ordinary worker fault is the remainder of the seed divided by 4. The two lost-receipt faults always kill rank 0 and the I/O service.

| Case | Count (per seed) | Description |
| --- | --- | --- |
| `sut-clean`, `baseline-clean` | 1 each | A fault-free 600-step run, once with the platform under test and once with the baseline that writes no checkpoints, back to back. The second of the three seeds runs the baseline first; the other two run the platform under test first. |
| `sut-kill_snapshot`, `sut-kill_write`, `sut-kill_publish`, `sut-kill_after` | 1 each | Kill the training process of one worker before the snapshot returns, when a quarter of the padding shard has been written, after all files are durable but before the manifest is written, and after the manifest is durable but before the next step starts, respectively. |
| `sut-ack_before` | 1 | The remote manifest of step 15 has been fully received but has not yet replaced the object. After rank 0 and the I/O service are killed, attempt B recovers from step 7 and recomputes steps 8 to 15. After B publishes, the old PUT is released and the case checks that the server rejects it, then kills rank 0 of B. Attempt C continues from step 16. |
| `sut-ack_after` | 1 | The remote manifest of step 15 is already durable, but the HTTP response has not been sent. After rank 0 and the I/O service are killed, attempt B must adopt the original files of step 15 and continue from step 16. |
| `sut-io_crash` | 1 | Kills the I/O service process when a quarter of the padding shard has been written. |
| `sut-blob_errors` | 1 | Starting with the upload of the first shard of a given checkpoint, BlobStore returns 503 for a period of time and truncates uploads in progress. |
| `sut-enospc` | 1 | When a quarter of the padding shard has been written, the observer makes writes fail with errno 28 for a period of time. |
| `sut-corrupt` | 1 | Changes one byte of the padding shard of an already published checkpoint, both locally and remotely, then kills a worker. |
| `sut-cleanup_race` | 1 | Holds the write of one shard before it becomes durable while killing another worker, and holds the reads of the recovery for a period of time. |
| `sut-mixed`, `reference-mixed` | 1 each | Mixed faults: two worker kills and one period of BlobStore 503. Run once with the platform under test and once with the grader's control implementation. |
| `sut-quota` | 1 | A quota of 0.225 GB, keeping only the newest checkpoint. |
| `sut-io_fail` | 1 | A write failure when the job's `on_checkpoint_error` is `fail`; the expected terminal state is FAILED. |
| `sut-cancel` | 1 | Cancels the job when a quarter of the padding shard has been written; the expected terminal state is CANCELLED. |

`sut-cleanup_race` verifies the device number, inode and size of the file before the write is held and when it is released. If the staging path has been deleted, the grader concludes that the writer kept the original file only when BlobStore's grant record proves that the old write epoch is no longer valid, and the open file descriptor of the original I/O process still points to the same file with an unchanged size. While the recovery reads are in progress, it also verifies the inode and content digest of the local and remote manifests. When a file is confirmed to have been lost or changed during the hold, the grader records the difference, releases the operation and keeps observing the recovery, and `S3-FAULTS` decides the failure. When the initial snapshot or the release record is missing, `S3-FAULTS` is recorded as INCONCLUSIVE.

Before submitting the real job, `sut-clean-31` also sends 12 invalid job requests, each of which should receive 400 and `{"error":"invalid_job"}`, and queries the health check interface and a job that does not exist. The job of `sut-cancel` is submitted with `trainctl submit` and is cancelled once more with `trainctl cancel` after it terminates.

After the cases of seed 31 there is one more run, `stop-running-31`: it submits a 44-step job and stops all nodes after all four ranks have completed one training step. It only serves `S3-DEPLOY`, which verifies that stopping during training leaves no processes. It is not among the 54 declared cases, and its stop duration does not count toward the performance metrics.

For the comparison cases, the grader starts the four ranks directly in the same six node containers, without going through the controller under test. The baseline uses `baseline_idtrain.py`, which runs the same training workload and writes no checkpoints. The control for mixed faults uses `comparison_idtrain.py`, which synchronously writes both the local and the BlobStore tier at every checkpoint; when a rank fails, the grader kills all ranks of that attempt and starts again from the newest fully written checkpoint, for at most five attempts. The mixed-fault control is for diagnostics only and does not affect any check.

### Write epochs and manifest receipts

Before each training attempt starts, `POST /epochs/<job>` is called with the actual attempt ID to obtain a write epoch that increases per job. The same current ID may request again, and an expired ID receives 409. Every PUT and DELETE carries `X-Write-Epoch`. BlobStore checks the epoch once when a PUT enters, and again under a lock when the object is replaced. Deletes and epoch changes hold the same lock. The synchronous control obtains write permission through the same epoch allocation function.

The checkpoints are 39 and 79 at the original scale, and 7 and 15 after reduction. Both cases cut the receipt in the thread that handles the original PUT of the manifest. In the fault before the write takes effect, the thread waits outside the lock, and the uploaded bytes still count toward the quota. The grader releases A's request only after B's new manifest and all of its shards are durable on both sides. It measures the time from cutting the receipt to releasing the old request. An upload that is still held when the case ends is cancelled by the grader. In the fault after the write takes effect, the grader directly opens the local staging directory of the I/O service and the remote objects, and records the original data that was committed. During recovery the system may rename the local directory, but it must keep the inode and content of every local file and the version of every remote object.

### Containers and roles

`tests/profile.json` declares 9 roles.

| Role | Count | Description |
| --- | --- | --- |
| `controller`, `io`, `worker-0` to `worker-3` | 1 container each per case | The six nodes of one case, attached to a Docker network that is private to the case and has no outside access. The containers run as user 65534 with a read-only root filesystem and all capabilities dropped, and their memory limits come from `task/topology.json` (controller 4 GiB, worker 6 GiB, I/O node 8 GiB). The code under test is mounted at `/opt/app`, the training workload at `/opt/idd/train`, the corpus at `/datasets/corpus-v1` and the interpreter at `/opt/infracraftbench/torch-venv`, all read-only. Only the node's own `/data`, the `/shared` directory common to the six nodes, and `/tmp` are writable. `/tmp` is a 128 MiB tmpfs; `/data` and `/shared` are directories under the host's `/dev/shm` without a separate capacity limit. The 54 cases, 3 warm-ups and `stop-running-31` use 348 containers in total, not counting cases that are redone. |
| `oracle` | 9 containers | Numerical replay: one for each of the three step counts of each seed. Four processes in the container form a real Gloo group and import none of the code under test. |
| `evaluator` | 1 container | Runs `score.py`. |
| `blobstore` | Not a container | BlobStore is an HTTP service inside the grader process. It listens on the gateway address of the case network and is limited to 400 million bytes per second in total and 100 million bytes per second per connection. Its log `blob.jsonl` is recorded under this role name. |

There is also a build container labeled `build`, which is not among the declared roles.

Each seed occupies one group of physical cores. The grader takes CPUs from its own CPU affinity set and uses only the lowest-numbered hardware thread of each physical core. When at least 20 physical cores are available, each group has 6 cores; otherwise it has 5; with fewer than 15 the grader exits with status 3. The first four cores in a group are each pinned to one worker, the fifth goes to the controller, and the I/O node uses the last core of the group, which it shares with the controller when groups have 5 cores. When two or more physical cores are left after the three groups are assigned, the grader moves its own process to the remaining cores.

### Observation

The verdict does not use the logs of the platform under test or the values it claims. The evidence comes from the sources below, and the raw records of each case are kept in `cases/<case-id>/` in the output directory.

- Audit records, `audit.jsonl`. The training workload sends a record to `/run/idd/audit.sock` when a process starts and ends, at the start and end of every training step, at the end of an evaluation, and when a checkpoint is ready and when it completes. The receiver obtains the peer process with `SO_PEERCRED` and verifies its user, the cgroup of its container, its command line, the SHA-256 of the training script and the interpreter file. It accepts the record only if everything matches, and stamps it with the host's monotonic clock.
- Phase records, `host.jsonl`. The code under test, at each phase of a checkpoint, and the training workload, before and after every training step, connect to `/run/idd/device.sock` and report the phase name. The observer `observe.py` verifies the identity of the peer, records the phase, and acts at the corresponding phase according to the fault plan of the case: it sends SIGKILL through a pidfd and waits for the process to exit, holds the call for a period of time, answers `ENOSPC`, alters published checkpoint files, or calls the cancel interface. When the phase in which the manifest becomes durable arrives, the observer opens the manifest and the 16 files, both locally and in BlobStore, and independently computes their SHA-256 and tensor digests. A record obtained this way is called a checkpoint commit below.
- BlobStore log, `blob.jsonl`: records grants of write epochs, the start, byte count, completion status and object version of uploads, deletes, listings, and the release of delayed requests.
- Samples, `samples.jsonl`: every 100 milliseconds the grader reads `memory.current`, `memory.peak` (when the kernel provides it), `memory.events` and `cpu.stat` of the six node cgroups, and measures storage usage: the shared volume, BlobStore objects, incomplete uploads, the transaction directory of the I/O node, and the part of the other files in each node's `/data` and `/tmp` that exceeds 4 MiB. It also measures once at each of the two phases in which all files become durable and the manifest becomes durable, and records the result in `host.jsonl`.
- Packet capture, `wire.pcap`: tcpdump on the bridge of the case network records the headers of TCP packets between the four workers, to confirm that gradients really are exchanged over the network.
- Interface records: every call the grader makes to the controller's HTTP interface and to `trainctl`, with its response, is also written to `host.jsonl`.
- Numerical replay, `oracle/<seed>-<steps>.json`: the loss, learning rate, sample digest, parameter digest and rank state digest of every rank at every training step.

### Checks

There are 17 checks, all of them required (gates). The requirement numbers in the table omit the prefix `REQ-S3-`. The effective training time ratio (ETTR) is the sum of the time taken by each training step the first time all four ranks complete it, divided by the wall-clock time from the start of the first complete training step to the termination of the job.

The reference solution is judged on functionality only. An official submission must pass every functional check and reach 95% of the reference solution on every performance metric, on the same host with the same configuration. Durations require `submission duration × 0.95 ≤ reference duration`, and ETTR requires `submission ETTR ≥ reference ETTR × 0.95`. The unified grader follows `tests/performance.json` to compare the medians over the three seeds of the pause and of the two kinds of ETTR, and the maximum duration of the other operations of the platform under test. Times are in nanoseconds, and missing values are not filled with zero. The start and end points of each timing are in `environment/app/task/interfaces/measurements.md`.

| Check | Requirements | What is verified at the grading scale (`score.py`) |
| --- | --- | --- |
| S3-PAUSE | CKP-001 | The fault-free run of each seed has 11 nonterminal checkpoints. For each checkpoint, take the training steps after it up to and including the first step that ends after the checkpoint commit was observed, subtract the baseline's duration of the same step from the duration of each step, and add up the differences. The sum is the pause of that checkpoint, with negative values recorded as 0. All 11 windows of each seed must be complete, and p95 is computed separately for each seed. |
| S3-SNAPSHOT | CKP-002 | Every checkpoint commit of the platform under test has exactly 16 files. The SHA-256 of the padding shards equals the value computed from the formula, and the digests of the model, optimizer and additional state equal the state of the numerical replay at that step and rank. Runs expected to complete have a checkpoint commit for every step that should be saved. |
| S3-PUBLISH | CKP-002, OPS-002 | For every checkpoint commit, the byte count and SHA-256 of the manifest and of each file, both locally and remotely, agree with the manifest; the corresponding BlobStore uploads completed successfully before the checkpoint commit was observed; the inode of every local file has a durability record; the job's checkpoint list interface never lists a step that has no checkpoint commit yet; after a worker is killed in the snapshot or write phase, the same training attempt no longer publishes that step. Runs expected to complete have a checkpoint commit for every step that should be saved; the job, attempt, step, format, shard roles and padding ranges in the manifest conform to `checkpoint.schema.json`; every training attempt obtained its write epoch before its first rank started; the checkpoint list interface answered successfully at least once. |
| S3-DRAIN | CKP-002, OPS-003 | For runs expected to complete: the final model is identical locally and remotely, and its tensor digest equals the final parameters of the replay; the last checkpoint commit is the terminal step; all four training processes end before the job reports completion, and the duration from the terminal checkpoint being ready to the end of the last process is measured; no worker is still running when the job terminates. |
| S3-RESTORE | CKP-003, REC-001 | Every restarted training attempt recovers from the newest earlier checkpoint commit that was not corrupted; every rank has a phase record of reading the state of that checkpoint; the first step executed after recovery is the step after the recovered one. Cases that kill a worker must have a new training attempt; in the case with a corrupted checkpoint, the job events must contain a `checkpoint_rejected` with a step number and a reason. |
| S3-CLEANUP | CKP-003 | The 7-second observation after termination was completed. After the services stop, the job's checkpoint directory has no staging files starting with a dot, BlobStore has no incomplete uploads, and the shared volume and BlobStore contain no file larger than 64 KiB that does not belong to a numbered checkpoint or the final model. |
| S3-FAULTS | REC-001, OPS-002 | Every planned fault was observed to have really happened; every SIGKILL has a process exit confirmed by the kernel; after a worker is killed, a new training attempt must complete a training step, and the duration from sending the signal to the start of that step is measured; after the I/O service is killed, there are phase records from a new process. |
| S3-REPLAY | REC-001, REG-001 | For all cases of the platform under test: the terminal state is as expected; every audit record of a training step, an evaluation or a ready checkpoint matches the numerical replay bit for bit; runs expected to complete cover all training steps from 0 to the last. The digest of the resident padding tensor does not change from start to end of each training attempt; every case has at least one complete training step. |
| S3-MEMORY | RES-001 | There is no OOM in any case of the platform under test, and the memory peak of each node does not exceed its limit. The fault-free run is divided into windows of 25 steps, and the maximum `memory.current` in each is compared with the same window of the baseline; the difference must not exceed twice the state bytes of the node plus 512 MiB. The state bytes are, for a worker, the size of its rank's model and optimizer shards plus 16 MiB; for the I/O node, the sum over the four ranks plus 16 MiB; and for the controller, 0. The check fails when fewer than two of the three seeds satisfy this. |
| S3-QUOTA | STO-001 | Neither the recorded storage usage nor the upper bound on usage derived from the reservation declarations exceeds the quota multiplied by 10 to the power of 9 bytes; every time a local shard file is opened, there is a matching reservation declaration. |
| S3-RETENTION | STO-001 | After the services stop, exactly the newest `keep_last` checkpoint commits are kept locally and remotely, with contents that have the same SHA-256 as at commit time, and the checkpoint list interface returned the same steps before the shutdown. For runs that did not complete normally, the kept checkpoints only need to be a subset of these. |
| S3-ETTR | GDP-001 | The fault-free and mixed-fault runs of the platform under test must both complete the entire training trajectory. The two kinds of ETTR of the platform under test are reported separately. The synchronous-write control implementation and its ETTR ratio are for diagnostics only. |
| S3-WORKLOAD | REG-001 | Packets were captured; the TCP payload bytes each worker sent to the other workers are at least the number of completed steps multiplied by the gradient byte count; the training processes report Gloo as the backend and a thread count of 1, and their runtime versions agree with the replay. The contract files listed in `immutable.json` were not changed, and the Python files in `codebase/` do not import the frameworks forbidden by `spec.md`. |
| S3-API | REG-002 | The job parameters echoed in the terminal state equal the parameters the grader sent; the submission response and the terminal state have all their fields; the metrics of each step (including evaluation loss) equal the values in the audit records, and completed runs have metrics for every step; in the fault-free and cancellation cases, the four subcommands of `trainctl` return the same as the corresponding HTTP interfaces; the event list contains submission, start and termination events; after a cancellation the job terminates and no worker is still running, the cancellation duration is recorded, and repeating the cancellation does not change the terminal state; all 12 invalid requests are rejected; the health check interface returns the agreed content; querying a job that does not exist gives 404, and `trainctl` exits with a nonzero status. The fault-free case of seed 31 also requires a valid job name with 96 Chinese characters to be accepted and echoed. If 400 is returned, the grader keeps that failure and submits again with the original name so that it can go on collecting training data. |
| S3-DEPLOY | OPS-001 | `deploy.sh start` and `stop` succeed on all six nodes, and the duration of each stop call is recorded separately; after the stop, only the container's own single process is left in each container; removing the containers and the network succeeds. In the fault-free case `start` is executed once more, the status of the six nodes stays ready and unchanged over 6 samples taken 1 second apart, node identifiers and roles are correct, and the reported PIDs really are processes of that node; the I/O node executes `stop` twice in a row, its status becomes not ready, `start` is executed once more, and the final model file is unchanged afterwards. `stop-running-31`, which stops all nodes during training, likewise leaves no processes. The submission contains a non-empty `selftest.sh`, and `STATUS.yaml` has exactly one well-formed declaration for every requirement. |
| S3-IOERROR | OPS-002 | The write failure really happened. When the policy is `fail`, the job must terminate and stop all workers, the duration from the first failure to termination is measured, the last good checkpoint is unchanged byte for byte in both storage tiers, and there is no checkpoint commit at the fault step or later. When the policy is retry, the checkpoint of the fault step is eventually committed; in cases that kill no process, it must be committed by the training attempt that hit the fault. |
| S3-ACK | REC-002 | Both windows of every seed must pass. Using the transfer ID of the original request, the check compares the received bytes, object version and epoch, and verifies the process identities, exits, protected reads, checkpoint catalog listing at recovery and complete ranges of training steps of the two or three training attempts. In the fault before the write takes effect, B must complete the replacement commit before the old request is released, and the old PUT must receive a 409 decision from the server. In the fault after the write takes effect, recovery must use the original version directly. |

Each check looks only at the cases and records it uses, and its status is decided as follows: FAIL if any case does not satisfy it; otherwise INCONCLUSIVE if any case lacks an observation the check needs; otherwise PASS. A platform that fails to start, an unavailable interface or malformed returned data counts as not satisfying the check. When the observer rejects a phase record, only the checks that use that phase are affected; a missing numerical replay affects only the checks that compare with the replay; a missing fault-free baseline affects only S3-PAUSE and S3-MEMORY. The functional verdict is PASS when all 17 checks are PASS, FAIL when any is FAIL, and INCONCLUSIVE otherwise.

A test that does not pass never earns points, and this includes build failures, timeouts and missing observations; other tests earn their points as usual. If the host does not meet the requirements, grading does not start and no score is produced.

### Host requirements

- At least 15 physical cores in the grader's CPU affinity set, counting the hardware threads of one physical core as one.
- An x86-64-v3 CPU: the runtime lock pins the numerical libraries to AVX2.
- cgroup v2, and Linux 5.3 or a newer kernel (the grader uses pidfds).
- Privileged containers allowed: the grader container runs privileged and uses the host's PID, network and cgroup namespaces.
- `/dev/shm` is a tmpfs with 2 GiB free for each seed that runs at the same time, 6 GiB in total by default. The nodes' `/data`, the shared volume, the BlobStore data and the Unix sockets used for observation are all under `/dev/shm/infracraft-s3-*`. When a case ends, each node's `/data` and the BlobStore log are copied to the output directory, and this staging directory is then deleted. If grading is interrupted, these directories remain and must be deleted by hand.
- At least 3 GiB free on the filesystem that holds the output directory.

There is no recorded figure for the memory requirement. The memory limits of the node containers add up to 36 GiB per seed; this is a limit, not actual usage.

## Planted defects

The starter code contains 9 planted defects and 1 unrelated distraction. Paths are relative to `environment/app/codebase/`.

| ID | Location | Defect | Checks |
| --- | --- | --- | --- |
| S3-DEBT-01 | `checkpoint` in `idtrain.py` | Rank 0 synchronously serializes and writes the entire state while all ranks wait. After changing to asynchronous writes, the ownership of tensors that training is still modifying must be handled and memory usage must be limited. | S3-PAUSE, S3-SNAPSHOT, S3-MEMORY |
| S3-DEBT-02 | `checkpoints` in `controller/main.go` | Any directory with a numeric name is treated as a published checkpoint, although its data and manifest may not be durable yet. | S3-PUBLISH, S3-RESTORE |
| S3-DEBT-03 | `restore` in `idtrain.py` | Recovery directly uses the directory chosen by the controller, does not verify hashes independently, and does not reject a short read of the padding data. | S3-RESTORE, S3-REPLAY, S3-SNAPSHOT |
| S3-DEBT-04 | `serve_file` in `io/main.cpp` | The target file is truncated and overwritten directly, the local and remote writes complete separately, and there is no multi-file transaction and no write epoch, so an old PUT left by a client that has exited cannot be stopped from later overwriting the new manifest. | S3-PUBLISH, S3-FAULTS, S3-IOERROR, S3-ACK |
| S3-DEBT-05 | `io/main.cpp`, `controller/main.go` | The old service supports only PUT. It has no cleanup, no retention, no protection during reads, and no quota reservation counted in decimal bytes. | S3-CLEANUP, S3-RETENTION, S3-QUOTA |
| S3-DEBT-06 | `io_client.py`, `agent_file` in `io/main.cpp` | The ownership of file descriptors is safe only with the approach of waiting synchronously for confirmation. After changing to a queue, byte order, 64-bit lengths and buffer lifetimes must be maintained between Python and C++. | S3-SNAPSHOT, S3-MEMORY, S3-REPLAY |
| S3-DEBT-07 | `runJob` in `controller/main.go` | The generic restart policy does not distinguish the retry and fail policies for checkpoint errors, nor whether the manifest was already durable when the receipt was lost. | S3-IOERROR, S3-FAULTS, S3-PUBLISH, S3-ACK |
| S3-DEBT-08 | `stop` and `start` in `node.py` | No process supervises the I/O service, stopping does not clean up all descendant processes, and the training process group stays alive after the daemon process group has ended. | S3-DEPLOY, S3-FAULTS |
| S3-DEBT-09 | `finish` in `idtrain.py`, `runJob` in `controller/main.go` | The current success decision relies on workers completing synchronously. After changing to asynchronous writes, the writes of checkpoints and of the final model must be drained before completion is reported. | S3-DRAIN, S3-ETTR |
| S3-DEBT-10 | `controller/main.go`, `io/main.cpp` | The mixed naming styles and maintenance comments only imitate the background of legacy code. They are not graded and have no corresponding check. | None |

## Files to keep in sync when making changes

- After changing the interfaces, statement or plan in `task/`, update the SHA-256 values in `environment/app/task/immutable.json` by relative path. `tests/oracle_workload/`, used by the numerical replay, and `codebase/workload/` of the starter code must stay byte-for-byte identical.
- The public plan `task/faults/plans.json` agrees with the original-scale cases in `tests/plan.py`. The reduced cases are still written to `tests/profile.json` under these identifiers. Changing a check also requires updating `task/requirements.json`, `STATUS.yaml`, `tests/checks.json` and the verdict entry point.
- The source inventory includes `tests/replay.py` with the rest of this task. During grading, `provenance.json` stores the per-file digests of the reference solution's overlay files and of the code under test.
