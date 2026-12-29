# Grader

Everything here is shared by all 25 tasks. What is specific to a task is in its own `tests/` directory, as in
[Terminal-Bench](https://github.com/harbor-framework/terminal-bench-2-1).

| Path | Purpose |
| --- | --- |
| [`grade`](grade) | Grades one submission: checks the grader image and starts it. `tasks/<task>/tests/test.sh` calls it |
| [`summarize`](summarize) | Verifies the results of a suite run and computes the scores |
| [`ranking.json`](ranking.json) | Points of each capability group in the `weighted-v2` ranking |
| [`scoring/rubric.py`](scoring/rubric.py) | Reads and validates `tests/rubric.json` |
| [`scoring/checks.py`](scoring/checks.py) | Raw score `binary-v3` from passed and failed checks |
| [`scoring/comparison.py`](scoring/comparison.py) | Same-host comparison `paired-v2` with the reference |
| [`scoring/verified_failure.py`](scoring/verified_failure.py) | Validates the evidence of a proven failure |
| [`scoring/replay.py`](scoring/replay.py) | Recomputes a result from its receipt and evidence. Host only |
| [`scoring/ranking.py`](scoring/ranking.py) | Ranking score `weighted-v2`. Host only |

The files that define the grading of one task:

| File in `tasks/<task>/tests/` | Content |
| --- | --- |
| `test.sh` | Entry point |
| `run` | Adapter: builds, starts and checks the submission |
| `profile.json` | Required and diagnostic checks, seeds, roles and coverage |
| `rubric.json` | Capability groups, their points and checks |
| `performance.json` | Metrics of the same-host comparison (not in F3) |
| `release.json` | Images and assets the adapter needs |

`grade` needs only Bash and a Docker engine, `summarize` Python 3.10 or newer. Both read the files above and each task's `task.toml`
from the checkout, but no Git history, so a shallow clone is enough.

Task IDs are always uppercase in data (`S14`, `F1-D2`); only directory names are lowercase (`tasks/s14`, `tasks/f1-d2`). `--task` on the command line accepts both forms.

## What makes up a grading run

A grading run takes place on one host. Paths inside the image are rooted at `/opt/infracraftbench/repo/`. The digests of published images are registered in the `[grader]` table of each task's `task.toml`.

| Part | Location | What it does |
| --- | --- | --- |
| `grade` | `grader/grade`, runs on the host | Checks the local grader image, starts the grader container with the mounts and privileges grading needs, and reduces the exit code to 0, 1 or 2 |
| Grader image | Recipe in [tools/image](../tools/image/) | Pins the grader's runtime environment: Ubuntu 22.04, CPython 3.10.12, the Docker client and common system tools, plus a checkout of the repository (at `/opt/infracraftbench/repo` in the image). The entry script copies the checkout next to the output directory and then runs `launch` as the calling user |
| `launch` (the launcher) | `shared/grader/launch` in the image | Reads `tasks/<task-lowercase>/tests/release.json`, pulls the task's images by digest and checks their image IDs, binds the local tags the adapter uses, unpacks the asset images next to the output directory, and then starts the supervisor |
| Supervisor | `shared/grader/supervisor/` in the image, `python3 -m supervisor` | Digests the source files used for grading, starts the adapter, records the container events and image IDs of this run throughout, checks that the adapter's verdict agrees with what was actually observed, and writes `result.json` and the receipt |
| Adapter | `tasks/<task-lowercase>/tests/run` | The task's own grader: builds the submission, starts the task's containers, runs the checks, and writes its own verdicts and evidence |
| The task's containers | Started by the adapter through the host's Docker | The roles of the system under test (replicas, training processes, simulated devices, load and so on) |

The task's containers and the grader container are started by the same Docker engine on the host. The grader container is privileged and shares the host's PID, network, IPC, UTS and cgroup namespaces. It can access the Docker engine, `/dev`, `/sys` and `/run`, and shares `/tmp`, `/var/tmp`, the parent of the output directory and any extra mounted directories in both directions. Run only reviewed grader images, and only on a trusted, dedicated host that can be reset. How each task executes the submission is described in [environment isolation](../docs/harness.md#isolation).

`grade` requests read-only mounts for the kernel modules and headers, the Docker root directory, `/etc/machine-id` and the submission directory. If one of these paths is already inside a shared directory listed above, `grade` skips its separate mount. Put the submission outside the shared directories, for example at `/srv/cb-inputs/<submission-id>`, and prepare a separate output parent directory for every grading run. This describes the mounts of the outer grader container; each adapter prepares the file systems of the containers under test separately.

The supervisor starts the adapter like this:

```text
<checkout>/tasks/<task-lowercase>/tests/run --repo <checkout> --out <new-empty-dir> [--submission <submission>]
```

The working directory is the root of the checkout. The environment is the caller's without the model credential variables, plus `DOCKER_HOST` (the Unix socket of the local Docker), `CB_DOCKER` (the complete command for reaching that socket) and `CB_SINGLE_HOST_RUN` (the ID of this run). Every container and network the adapter starts must carry the label `org.infracraftbench.run=<run-id>`. The supervisor uses this label to recognize the events of this run and to remove leftover containers and networks after the adapter ends. The supervisor does not set `PYTHONPATH` for the adapter; the adapter sets the import paths it needs.

For a pair, the supervisor clears any `ICB_PAIR_*` variables passed in from outside and gives the trusted adapter the pair's own `ICB_PAIR_SEED` and `ICB_PAIR_DIR`, and the `ICB_PAIR_SIDE` of this side (`submission` or `reference`). Corresponding workloads within one pair share the private random conditions, and F2-D3 also shares the trusted clock calibration. The adapter must not pass these variables, the private seed or the directory to the submission. The receipt records only the digest of the random conditions.

### Image manifest

`launch` reads `tests/release.json`. `repository`, `platform`, `images` and `profile_sha256` are mandatory. The launcher first checks the digest of `tests/profile.json`, then pulls each image in `images` by its `manifest` and checks the local image ID.

- For an ordinary image, `manifest` is the expected image ID by default; `image_id` is written separately only when the two differ. The local tags named in `tags` must point to this ID as well.
- `archives` names the archives that need `docker image load`. The images in an archive have their own `image_id`, checked separately from the asset image that carries the archive.
- `assets` passes the unpacked paths to the adapter. `image_environment` passes image references, and `environment` sets environment variables directly.

The adapters of F1-D2, F1-D3, F2-D2 and F2-D3 verify the `manifest.sha256` at the root of the kit and save the manifest as evidence, so the launcher skips the duplicate check when it unpacks the kits of these four tasks. For other assets, the launcher still checks the manifest after unpacking if there is one.

### F1 load generator

When the grader image of F1-D2, F1-D3 or F1-D4 is built, [build-idload](../tools/image/build-idload) compiles the `linux/amd64` version of `idload` on the build host with **Go 1.27.3**. `GO` can name the executable of that version. If you already have a binary of this version, set `ICB_IDLOAD_BINARY` to its absolute path before building to avoid compiling locally. Both paths must pass the check against the SHA-256 pinned in `shared/f1-tools/idload.sha256` of the assembly directory; the list is in the [load generator patch](../tools/image/patches/paired-idload.patch).

At run time the adapter automatically replaces the program of the same name from the old kit with the new `idload`, in a separate tool directory, and checks the digest. The original asset is left unchanged. F1-D2/D3 save the digests of the tools actually used in `paired-tools.sha256` in the output directory; F1-D4 writes them to `tools.sha256`. Running an already built grader image does not require Go on the host. F1-D5 uses its own load driver instead.

### Process isolation for local checks

X2, S9, S8, S5, S13 and X5 use [cb_sandbox.py](../tools/inputs/shared/grader/cb_sandbox.py) to start separate containers for the code under test. The adapter specifies the mounts of each side separately. In the container under test, the launcher receives requests over a Unix socket that only root can use, starts programs under an unprivileged UID, and handles signals inside the container's PID namespace. The grader side keeps the verdict criteria, the signing material and the result directory. The scope of loopback protocols and shared workspaces is in the [per-task list](../docs/harness.md#isolation). The control volume is created for each run and removed together with the container when it exits.

S18 has a FUSE 3 file system that the grader side compiles and runs. The host must provide `/dev/fuse`, support `openat2` and pidfd, and allow mounts in the grading directory to propagate to the Docker engine. Nodes verify the mount when they start; if the mount is abnormal, the checks that depend on it do not pass.

## Binary scoring and summaries

`binary-v3` gives each scored item a PASS or a FAIL, and only a pass earns the full weight of the item. The whole task passes only if every item in `tests` passes. Keep one complete output directory per task for each set of answers, including the hidden `.bench/` directory. Pass only submission results to the summarizer; leave out standalone references and directories that must be rerun.

```bash
grader/summarize --ranking weighted-v2 /var/tmp/cb/results/*
```

The summarizer first checks the rubric, the task configurations, the receipts and the pairing evidence, recomputes the comparisons and the raw scores, and then hands them to [ranking.py](scoring/ranking.py), which computes `ranking_score` from [`ranking.json`](ranking.json). Each task's `ranking_tests` can be used to re-verify the four parts: individual checks, complete groups, performance, and strict pass. A full-set ranking needs all 25 tasks; when tasks are missing, look at `provisional.ranking_score`. Without `--ranking` it summarizes only the raw score rate `mean_partial_score` and the strict pass rate `strict_pass_rate`. To re-verify historical `binary-v2` results, use the original version of the summarizer.

## Same-host reference and evidence

- **Standalone reference.** Without `--submission`, only the reference solution and its evidence are verified, and usable measurements are kept. A successful standalone run does not mean that a pair has been completed. A missing required reference measurement makes the corresponding pair invalid.
- **F1/F2.** Each of the 21 SLOs becomes eligible for comparison by its own hard requirements and case evidence. If at least one item is eligible, one complete reference is run. `checks` keeps the hard verdicts, and `tests` gives the combined verdicts. An ID earns its original weight only when all of its applicable metrics pass. The W workload of F1-D5 is judged jointly over windows in the same order; see the [scoring rules](../docs/scoring.md).
- **S/X.** The reference runs only after all required functional checks pass, and performance scores separately as `perf:<ID>`. Without eligibility the performance status is `NOT_RUN` and the performance score is zero. F3 does not use formal performance pairing.
- **Comparison.** The submission and the reference run one after the other on the same dedicated host in the same grading environment. `tests/performance.json` maps each metric to a check ID (`check`) and a direction (`direction`). With submission value C and reference value R, `higher` requires `100 × C ≥ 95 × R` and `lower` requires `95 × C ≤ 100 × R`. If the submission lacks a required value or a value is invalid, the item is FAIL. `optional: true` waives the comparison only when the reference side provides explicit evidence that the event did not occur.
- **Reruns.** If the reference does not pass a hard check, lacks a required measurement, or does not match in pairing conditions or amount of work, the reference is retried once. If it is still invalid, the receipt is kept, the exit code is 2, and the task must be rerun. Each side has its own adapter timeout budget, so an external scheduler must reserve time for the submission, the reference and one possible retry of the reference. After troubleshooting, run the complete pair again in a new output directory.
- **Re-verification.** The result and the receipt keep the raw measurements, their applicability and the identity of the run. The summarizer rereads the native records of both sides, the result of the selected reference and its receipt, checks the digests, host, engine, pairing environment and run order, and then recomputes the verdict with [comparison.py](scoring/comparison.py). A pair cannot be reproduced by calling only the adapter or by keeping only the outer score.

## How to grade

Each task calls `grade` through `tests/test.sh`. By default this entry point uses the local tag `infracraftbench-grader:<task-lowercase>`, which must be [built locally](../tools/README.md#building-and-registering-grader-images) first. If `task.toml` has the image of this version registered, `[grader].image` can be passed to `--image`.

```bash
export CB_DOCKER='sudo -n docker'
tools/image/build --worktree S14
tasks/s14/tests/test.sh --out /var/tmp/cb/s14-out
tasks/s14/tests/test.sh --out /var/tmp/cb/s14-mine --submission /srv/cb-inputs/my-s14
```

To call `grade` directly:

```text
grader/grade --task TASK --out DIR [--submission DIR] [--image IMAGE] [--full] [--mount DIR]...
grader/grade --task TASK --pull-only [--image IMAGE] [--full]
```

| Argument or variable | Meaning |
| --- | --- |
| `--out DIR` | The output directory. It must not exist yet and must not be directly under `/`. The result is `result.json` in it |
| `--submission DIR` | The submission to grade. Without it, the task's bundled reference solution is graded (the task's starter code plus `solution/`) |
| `--image IMAGE` | Names the grader image. For every task the image's `org.infracraftbench.grader.profile` label is checked. The image must match the task ID and carry `org.infracraftbench.grader.rubric=binary-v3`. For F1/F2 and S/X tasks it must also carry `org.infracraftbench.grader.scoring=paired-v2`. After verification it is started by image ID |
| `--full` | Only for X3. By default the 4 scenarios use seed 29. This option runs the 4 scenarios with each of the seeds 13, 29 and 71, 12 runs in total; it does not bring back scenarios removed since the old version |
| `--mount DIR` | Mounts an additional directory at its own path; repeatable |
| `--pull-only` | Prepares the grader image and the task's images and checks the image IDs, without grading |
| `CB_DOCKER` | The command for reaching the local Docker, `docker` by default; use `sudo -n docker` when elevated privileges are needed |
| Other `CB_*` variables | Passed unchanged to the grader. If the value is an existing directory, that directory is mounted at its own path (write the resolved real path). Model credential variables (`CB_API_KEY`, `CB_BASE_URL`, `CB_MODEL` and so on) are not passed; grading does not use them |
| `CB_GRADE_TIMEOUT_S` | The supervisor's time limit for each adapter call, 43200 seconds (12 hours) by default. At the limit the adapter receives SIGTERM, and verdicts it writes within 120 seconds still count. F1-D4 and X3 set 72000 seconds in `environment` of `tests/release.json`. A value set explicitly by the caller takes precedence |
| `CB_PYTHON` | In the grader image, the launcher and the supervisor always run with the image's `python3` and do not read this variable. Like the other `CB_*` variables it is passed to the adapter; at present only the S19 adapter reads it. |

When a submission is graded, exit code **0** means PASS and **1** means FAIL; both come with a `result.json` and a score. **2** means there is no valid result for the submission: possible causes are wrong arguments, a Docker error, a host that does not meet the requirements, an interrupted run, or a paired reference still invalid after the retry. If the supervisor has written a receipt, the reason is in `.bench/receipt.json`. A standalone reference does not count toward a submission's score, and can also return 2 when its own verification cannot be completed. `--pull-only` returns only 0 or 2.

Other variables, grading times and concurrency settings of each task are in its `tasks/<task-lowercase>/README.md`.

## What the host must provide

- Linux x86-64 with bash, awk and coreutils. The host needs no Python, sudo rules or other tools; the grader's dependencies are all in the grader image.
- A local Docker Engine (rootful). The supervisor accepts only a local Unix socket, which must be visible under `/run` (`/var/run/docker.sock`). The caller must be able to start privileged containers with the command given in `CB_DOCKER`.
- The release records use the containerd image store of Docker Engine 29. If the image ID the engine reports differs from the expected value, the launcher exits with 2.
- Access to `docker.io`. The image repository is `docker.io/congraaa/infracraftbench` and can be pulled anonymously.
- Before restricting outbound network access, check the task's build dependencies. Every S9 grading run fetches Go modules from `proxy.golang.org` through [build-idfs](../tasks/s9/tests/build-idfs), even when the published images have already been pulled. Building the S2, S18 and S20 grader images from source also needs access to the Ubuntu package mirrors.
- The parent of the output directory needs enough space: during grading it holds, besides the output directory, a copy of the checkout (`.cb-grader.*`) and the unpacked assets (`cb-assets-*`). Both are deleted when the run ends normally.
- Tasks differ in their requirements on CPU, memory, disk and kernel. These are in the `[verifier.host]` table of the task's `task.toml` and in its README.

A paired reference run creates a temporary subdirectory inside this run's output directory. When an adapter uses Unix sockets, the limit on absolute path length applies to that directory too, so leave room for both sides, for example by choosing a short output path such as `/var/tmp/cb/f2d2-run`.

A grading run needs the host to itself; do not run another grading or any other load on the host at the same time. The supervisor records changes to other containers on the host during the run in the receipt, and the manual cleanup commands below do not distinguish which grading run left a container behind.

## Interrupting a grading run

Send SIGTERM to `grade`, or run `docker stop cb-grader-<task-lowercase>-<grade-pid>` (the grader container can also be found with `docker ps --filter label=org.infracraftbench.grader=<task-uppercase>`). A `grade` running in the foreground also responds to SIGINT and SIGHUP; one that a script put in the background with `&` ignores SIGINT, and one started with nohup ignores SIGHUP, because a shell cannot trap signals that were already ignored when it started. The stop request travels through the entry script, the launcher and the supervisor to the adapter. The supervisor first lets the adapter clean up after itself, terminates its whole process group if that takes too long, and then removes the containers and networks left by this run; the launcher deletes the unpacked assets; the entry script unmounts the mounts left under the output directory and deletes the copy of the checkout. The whole process can take a few minutes, and `grade` ends with 2.

If processes are killed forcibly or the host goes down unexpectedly, containers, networks, mounts and staging directories may remain. First make sure that every grading run on the host has stopped, then check the paths and labels in the cleanup commands below.

```bash
docker ps -aq --filter label=org.infracraftbench.run | xargs -r docker rm -f
docker ps -aq --filter label=org.infracraftbench.role=release-asset-import | xargs -r docker rm -f
docker network ls -q --filter label=org.infracraftbench.run | xargs -r docker network rm
# Unmount the mounts left under the output directory and the copy of the checkout, deepest first
awk -v out=OUT_DIR -v stage=OUT_PARENT/.cb-grader. \
    'index($5, out "/") == 1 || index($5, stage) == 1 { print $5 }' /proc/self/mountinfo \
    | sort -r | xargs -r -n 1 sudo umount
rm -rf --one-file-system OUT_PARENT/.cb-grader.* OUT_PARENT/cb-assets-* OUT_PARENT/.*.bench-*
```

The first three commands delete every container and network on this machine that carries these labels; do not run them while another grading run is active on the same host. `rm` has `--one-file-system`: a directory with another file system still mounted under it is skipped with an error, and the content of the mount is not deleted. A few adapters create staging directories elsewhere, which also have to be deleted by hand after an interruption; their locations are in the task's README.

## Results and receipts

The output directory of a valid submission usually contains the following files.

| File | Contents |
| --- | --- |
| `result.json` | The verdict of this grading run, written by the supervisor |
| `.bench/receipt.json` | The receipt: the facts the supervisor observed itself |
| `.bench/native-result.json` | The original verdicts and measurements written by the adapter |
| `.bench/reference/` | The reference evidence of an executed pair, including `result.json` and the inner `.bench/receipt.json`, `.bench/native-result.json` and so on |
| `.bench/reference-first/` | The record of the first reference, kept when a retry took place; an early failure may have no result file |
| `.bench/source-inputs.json` | The manifest of the source files used for grading, with the SHA-256 and the executable bit of each file |
| `.bench/driver.log` | The adapter's standard output and standard error |
| `.bench/docker-events.*.jsonl`, `.bench/docker-image-observations.json` | The container events of this run, and how the image ID of each container was confirmed |
| Other files | Evidence written by the adapter, different for each task |

The main fields of `result.json` are the following.

| Field | Meaning |
| --- | --- |
| `task`, `profile`, `seeds` | The task ID, the configuration version and the seeds, taken from `profile.json` |
| `status` | `PASS` or `FAIL`. When only the reference solution is graded it can also be `INCONCLUSIVE`, meaning that the grader found a problem of its own |
| `success` | `true` or `false`, or `null` for `INCONCLUSIVE` |
| `tests`, `score` | The ID, weight and final PASS/FAIL of each item, and the raw total score from 0 to 100. For F1/F2, the SLOs already include the same-host verdict |
| `partial_score`, `base_points`, `group_scores` | The submission's partial score (0 to 1), the base points on a 100-point scale, and the number passed, the points and the failed IDs of each capability group |
| `performance_score`, `performance_score_status`, `performance_points`, `performance_by_check` | The pass ratio of the separate performance items, their scoring status, their separate contribution, and a 0 or 1 for each applicable check. For F1/F2 with eligible items the status is `INLINE`: the points are already counted in `base_points`, the separate ratio is `null` and the contribution is 0 |
| `performance` | The pairing strategy `strategy`, the eligibility list `eligible`, the overall status `status`, the per-metric `metrics` and the per-ID verdicts `owners`. When pairing took place, it records `attempts` and the path, run ID and digest of the selected reference |
| `performance_metrics`, `performance_workloads` | The adapter's raw measurements, and for F1/F2 the SHA-256 of the amount of work, stored by full check ID |
| `performance_windows` | The three W windows of F1-D5, each with `w_put_ops_s`, `w_put_p99_ms` and `errors`. `performance.windows` gives the verdicts of the pairs in the same order |
| `performance_exemptions` | When an optional event did not occur, the trusted adapter on the reference side fills in a map from metric name to a non-empty reason string. That metric must then have no measured value |
| `rubric_version`, `rubric_sha256`, `performance_policy_sha256` | The rubric version, the digest of `tests/rubric.json` (of the combined table in images built before that file existed), and the digest of the same-host performance rules (`null` for F3) |
| `complete`, `score_valid` | Whether all scored items were judged and whether the score is valid; always `true` in the result of a submission. The coverage actually collected is in `coverage_attested` |
| `verified_failure` | Optional independent evidence of a proven failure, with its reason and path |
| `checks` | Each check: `id`, `gate` (whether it is required), `status`, and the observations given by the adapter |
| `errors` | In a valid submission result, a global error makes all tests FAIL. An invalid paired reference goes through the rerun procedure |
| `warnings` | Other anomalies, such as leftover containers, coverage gaps and errors the adapter reported itself. They do not affect the score by themselves |
| `run_id` | The ID of this run, of the form `single-host-<task-lowercase>-<32 hex digits>` |
| `profile_sha256`, `source_inputs_sha256` | The digest of `profile.json`, and the digest of the source file manifest |
| `image_ids` | The IDs of the images used by the containers actually started in this run |
| `coverage_attested` | Whether the adapter's evidence proves that all roles, seeds and cases declared in the configuration were actually executed |
| `evidence`, `receipt`, `receipt_sha256` | The list of evidence files, and the path and digest of the receipt |

`.bench/receipt.json` also records the following.

| Field | Meaning |
| --- | --- |
| `run_id`, `started`, `finished`, `source` | The run ID, the start and end time (in seconds, with nanoseconds), and whether `bundled-reference` or `submission` was graded |
| `strict_status` and the binary scoring fields | The final strict verdict, and the partial score, groups, performance details, rubric version and digests, which match `result.json` |
| `host`, `engine` | The host name, architecture and kernel, and digests of machine-id and boot_id; the endpoint, version and system information of Docker |
| `pair_environment` | The digests `seed_sha256` and `resources_sha256` of the pair's private random conditions and of the host's resources |
| `performance` | The pairing verdict and the retry record. For a rerun, the failure reasons are in `attempts` |
| `profile_sha256`, `source_inputs_sha256` | As above |
| `driver_exit` | The adapter's exit code; `null` after a timeout or an interruption |
| `containers` | Every container of this run: role label, name, image, the time of each event, the image ID and how it was confirmed |
| `declared_roles`, `observed_roles` | The roles declared in the configuration, and the roles of the containers actually started |
| `coverage` | The coverage of roles, seeds and cases: which were proven, by which evidence files, and what is still missing |
| `adapter_leftovers`, `remaining` | The containers and networks left when the adapter ended, and those still present after the supervisor's cleanup |
| `foreign_before`, `foreign_after`, `foreign_lifecycle_changes`, `foreign_inventory_changed` | The containers and networks on the host before and after the run that do not belong to it, and the changes in between |
| `raw_evidence_sha256`, `supervisor_artifacts_sha256`, `native_result_sha256` | The digests of the evidence files, of the supervisor's own files, and of the adapter's original verdicts |
| `errors`, `warnings` | Same as in `result.json` |

The source file manifest covers four parts: the whole `tasks/<task-lowercase>/` directory, the supervisor's own source files, the paths listed in `inputs` of `profile.json` (files outside the task directory that grading reads), and the submission. The manifest is checked before and after grading. A change of inputs during the submission stage makes the evidence of the whole submission invalid; if inputs change during pairing, grading must be done again. The output directory therefore must not be inside any of these paths, and the task directory must not contain symbolic links that point outside it.

The source file manifest reflects the directories actually assembled in the grader image. The current [build script](../tools/image/build) excludes each task's `task.toml` and top-level `README.md` from the Docker build context and keeps `instruction.md`. Task configuration and image registration are maintained on the host side. To re-verify the inputs of a run, compare against `.bench/source-inputs.json` in the output directory and the image IDs actually used.

How the supervisor derives the result of each test from the adapter's observations is described in the [scoring rules](../docs/scoring.md#tests-that-do-not-pass). When the adapter finds, before touching the submission, that the host does not meet the requirements, it exits with code 3 and writes no `result.json`; the supervisor verifies that no task container was started and stops grading.

## Maintenance

After changing only the host-side ranking rules or ranking weights, run the offline checks and summarize again from the original results and receipts. After changing the grading code in the image or a `rubric.json`, first run the [offline checks](../tools/README.md#unit-tests), then [build and verify a new image](../tools/README.md#building-and-registering-grader-images). The scoring logic and the points in a published image are fixed by the image digest.
