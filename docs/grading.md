# Grader

Use `./icb grade` for a single run and `./icb summarize` to verify a suite of completed submission runs.
The same [Python package](../src/infracraftbench/) provides the live and replay scoring code.

| Source | Purpose |
| --- | --- |
| [grade.sh](../src/infracraftbench/runner/grade.sh) | Start one privileged grader container from the host |
| [entrypoint.sh](../src/infracraftbench/runner/entrypoint.sh) and [stage.sh](../src/infracraftbench/runner/stage.sh) | Prepare a private checkout, drop privileges and supervise cleanup |
| [launch.py](../src/infracraftbench/runner/launch.py) and [resources.py](../src/infracraftbench/runner/resources.py) | Resolve task dependencies and run the supervisor |
| [single_host.py](../src/infracraftbench/runner/single_host.py) | Observe containers, collect evidence, arrange paired measurements and issue a receipt |
| [checks.py](../src/infracraftbench/scoring/checks.py) and [rubric.py](../src/infracraftbench/scoring/rubric.py) | Compute `binary-v3` scores |
| [comparison.py](../src/infracraftbench/scoring/comparison.py) | Compare same-host workloads under `paired-v2` |
| [verified_failure.py](../src/infracraftbench/scoring/verified_failure.py) | Verify evidence of a failed attempt |
| [replay.py](../src/infracraftbench/scoring/replay.py) | Recompute a result from its receipt and observations |
| [ranking.py](../src/infracraftbench/scoring/ranking.py) and [ranking.json](../src/infracraftbench/reporting/ranking.json) | Compute `weighted-v2` scores for reports |

## What makes up a grading run

The [common image](../images/grader/Dockerfile) supplies the environment for all 25 tasks. The host mounts the selected
task, runner package, license, catalogs and [declared inputs](../src/infracraftbench/runner/sources.py) read-only.
Both sides of a comparison use the same private copy. The receipt covers both dependency catalogs.
See [task layout](tasks.md#anatomy-of-a-task) for the adapter interface and the files supplying each rule.

The task's containers and the grader container are started by the same Docker engine on the host. The grader container is privileged and shares the host's PID, network, IPC, UTS and cgroup namespaces. It can access the Docker engine, `/dev`, `/sys` and `/run`, and shares `/tmp`, `/var/tmp`, the parent of the output directory and any extra mounted directories in both directions. Run only reviewed grader images, and only on a trusted, dedicated host that can be reset. How each task executes the submission is described in [environment isolation](harness.md#isolation).

`grade` requests read-only mounts for the kernel modules and headers, the Docker root directory, `/etc/machine-id` and the submission directory. If one of these paths is already inside a shared directory listed above, `grade` skips its separate mount. Put the submission outside the shared directories, for example at `/srv/cb-inputs/<submission-id>`, and prepare a separate output parent directory for every grading run. This describes the mounts of the outer grader container; each adapter prepares the file systems of the containers under test separately.

The supervisor starts the adapter like this:

```text
<checkout>/tasks/<task-lowercase>/tests/test.sh --repo <checkout> --out <new-empty-dir> [--submission <submission>]
```

The working directory is the root of the checkout. The environment is the caller's without the model credential variables, plus `DOCKER_HOST` (the Unix socket of the local Docker), `CB_DOCKER` (the complete command for reaching that socket) and `CB_SINGLE_HOST_RUN` (the ID of this run). Every container and network the adapter starts must carry the label `org.infracraftbench.run=<run-id>`. The supervisor uses this label to recognize the events of this run and to remove leftover containers and networks after the adapter ends. The supervisor does not set `PYTHONPATH` for the adapter; the adapter sets the import paths it needs.

For a pair, the supervisor clears any `ICB_PAIR_*` variables passed in from outside and gives the trusted adapter the pair's own `ICB_PAIR_SEED` and `ICB_PAIR_DIR`, and the `ICB_PAIR_SIDE` of this side (`submission` or `reference`). Corresponding workloads within one pair share the private random conditions, and F2-D3 also shares the trusted clock calibration. The adapter must not pass these variables, the private seed or the directory to the submission. The receipt records only the digest of the random conditions.

For SimAccel workloads, corresponding devices on the two sides use the same sampling conditions.
An independent pair receives fresh conditions. S14 explicitly uses the fixed development device
described in its [scoring guide](../tasks/s14/environment/app/SCORING.md).

### Runtime dependencies

The `[runtime]` table in `task.toml` selects the dependencies described in [images/catalog.toml](../images/catalog.toml)
and [assets/catalog.toml](../assets/catalog.toml). Existing local aliases and explicit `CB_*` overrides take priority.
Missing tags come from the configured repository. The launcher unpacks packages into private directories and loads
a saved Docker archive only if the corresponding target image is missing. See [images](../images/README.md)
and [assets](../assets/README.md) for the names and overrides.

### F1 load generator

F1-D2, F1-D3 and F1-D4 request the [idload package](../infrastructure/loadgen/Dockerfile) in `task.toml`.
The [installer](../infrastructure/loadgen/install-paired-idload) uses the package's `idload` and `idcheck`
with the kit's `idnode` on both sides of the comparison. F1-D3 and F1-D4 also use the package's `idfs`
for the persistent volume. F1-D2 keeps the kit's volume tool. Rebuild the package with `./icb build loadgen`
after editing the Go sources. An unpacked `CB_IDLOAD_DIR` or a prepared `CB_ASSET_DIR/idload` takes precedence
over the local image. Replace all three executables together when using either override.

### Process isolation for local checks

X2, S9, S8, S5, S13 and X5 use [cb_sandbox.py](../src/infracraftbench/runner/cb_sandbox.py) to start separate containers for the code under test. The adapter specifies the mounts of each side separately. In the container under test, the launcher receives requests over a Unix socket that only root can use, starts programs under an unprivileged UID, and handles signals inside the container's PID namespace. The grader side keeps the verdict criteria, the signing material and the result directory. The scope of loopback protocols and shared workspaces is in the [per-task list](harness.md#isolation). The control volume is created for each run and removed together with the container when it exits.

S18 has a FUSE 3 file system that the grader side compiles and runs. The host must provide `/dev/fuse`, support `openat2` and pidfd, and allow mounts in the grading directory to propagate to the Docker engine. Nodes verify the mount when they start; if the mount is abnormal, the checks that depend on it do not pass.

## Binary scoring and summaries

`binary-v3` gives each scored item a PASS or a FAIL, and only a pass earns the full weight of the item. The whole task passes only if every item in `tests` passes. Keep one complete output directory per task for each set of answers, including the hidden `.bench/` directory. Pass only submission results to the summarizer; leave out standalone references and directories that must be rerun.

```bash
./icb summarize --ranking weighted-v2 /var/tmp/cb/results/*
```

Some task-specific evaluators also accept standalone inputs. Their `release_eligible` and `release_blockers`
fields describe the scope of those reports. For benchmark results use the supervisor's top-level `result.json`.
The supervisor applies the task rubric and the applicable same-host comparisons.

The summarizer first checks the rubric, the task configurations, the receipts and the pairing evidence, recomputes the comparisons and the raw scores, and then hands them to [ranking.py](../src/infracraftbench/scoring/ranking.py), which computes `ranking_score` from [`ranking.json`](../src/infracraftbench/reporting/ranking.json). Each task's `ranking_tests` can be used to re-verify the four parts: individual checks, complete groups, performance, and strict pass. A full-set ranking needs all 25 tasks; when tasks are missing, look at `provisional.ranking_score`. Without `--ranking` it summarizes only the raw score rate `mean_partial_score` and the strict pass rate `strict_pass_rate`.

## Same-host reference and evidence

- **Standalone reference.** Without `--submission`, only the reference solution and its evidence are verified, and usable measurements are kept. A successful standalone run does not mean that a pair has been completed. A missing required reference measurement makes the corresponding pair invalid.
- **F1/F2.** Each of the 20 SLOs becomes eligible for comparison by its own hard requirements and case evidence. If at least one item is eligible, the supervisor runs a live reference. The default plan is complete. `checks` keeps the hard verdicts, and `tests` gives the combined verdicts. An ID earns its assigned weight only when all of its applicable metrics pass. The W workload of F1-D5 is judged jointly over windows in the same order; see the [scoring rules](scoring.md).
- **S/X.** The reference runs only after all required functional checks pass, and performance scores separately as `perf:<ID>`. Without eligibility the performance status is `NOT_RUN` and the performance score is zero. F3 does not use formal performance pairing.
- **Comparison.** The submission and the reference run one after the other on the same dedicated host in the same grading environment. `tests/performance.json` maps each metric to a check ID (`check`) and a direction (`direction`). With submission value C and reference value R, `higher` requires `100 × C ≥ 95 × R` and `lower` requires `95 × C ≤ 100 × R`. If the submission lacks a required value or a value is invalid, the item is FAIL. `optional: true` waives the comparison only when the reference side provides explicit evidence that the event did not occur.
- **Reruns.** If the reference does not pass a hard check, lacks a required measurement, or does not match in pairing conditions or amount of work, the reference is retried once. If it is still invalid, the receipt is kept, the exit code is 2, and the task must be rerun. Each side has its own adapter timeout budget, so an external scheduler must reserve time for the submission, the reference and one possible retry of the reference. After troubleshooting, run the complete pair again in a new output directory.
- **Re-verification.** The result and the receipt keep the raw measurements, their applicability and the identity of the run. The summarizer rereads the native records of both sides, the result of the selected reference and its receipt, checks the digests, host, engine, pairing environment and run order, and then recomputes the verdict with [comparison.py](../src/infracraftbench/scoring/comparison.py). A pair cannot be reproduced by calling only the adapter or by keeping only the outer score.

### Qualified reference measurements

An operator running repeated evaluations may set `CB_REFERENCE_CACHE` to an existing private directory
(absolute path, owned by the grader user, mode 0700) on the dedicated host. Keep it separate from
submissions and run outputs. Leave it unset to require a complete reference on every pair.
Standalone references and submission plans always run in full. The cache is used only for these paired references.

| Task | Live checks after a full qualification |
| --- | --- |
| F1-D2, F1-D3, F1-D4 | Every performance owner and B-OPS-001, which judges initial readiness |
| F2-D4 | Every performance owner, COMP-011, OPS-002, E2E-006 and OPS-003 |

The first eligible pair uses the complete reference. Only a successful, attested reference with a valid
comparison can populate the cache. The supervisor checks the full reference's hard verdicts, cases, seeds,
roles, inputs, policy, rubric, image identities, engine, host boot and resource limits before reuse.
It ignores stale, incomplete or unreadable qualifications. Mutable local kits disable reuse.
F2-D2 and F2-D3 retain the full run because their simulator uses the pair's private conditions for every case.

The `reference-measurement-v1` plan preserves the native order, fresh deployments, seed identities,
workloads and windows of its live checks. It includes every F2-D4 case using pair-specific randomness.
Both sides execute sequentially with the current pair's conditions. Only live measurements enter the comparison.
A failed measurement consumes the first attempt and forces a full second attempt. An invalid second attempt
leaves the submission unscored.

The inner result names the derived profile with a `+reference-measurement-v1` suffix. Its PASS and coverage
apply only to that plan. The profile digest still identifies the input declaration. The inner receipt binds
`.bench/qualification.json` by digest. This file contains the previous full reference result, receipt and native
observations for independent verification. Keep it when exporting the reference. The summarizer derives the
measurement plan again and verifies both records without consulting the host cache.

## How to grade

```bash
./icb grade --task S14 --out /var/tmp/cb/s14-reference
./icb grade --task S14 --out /var/tmp/cb/s14-mine --submission /srv/cb-inputs/my-s14
./icb grade --task X3 --pull-only
```

| Argument or variable | Meaning |
| --- | --- |
| `--out DIR` | The output directory. It must not exist yet and must not be directly under `/`. The result is `result.json` in it |
| `--submission DIR` | The submission to grade. Without it, the task's bundled reference solution is graded (the task's starter code plus `solution/`) |
| `--image IMAGE` | Override `CB_GRADER_IMAGE` and the default `infracraftbench-grader:local` for this invocation |
| `CB_IMAGE_REPOSITORY` | Registry repository for task containers and packages |
| `CB_ASSET_DIR` | Optional directory of prepared [packages](../assets/README.md) |
| `--full` | For X3, expand the four scenarios to seeds 13, 29 and 71 in the temporary copy. The default uses seed 29 |
| `--mount DIR` | Mounts an additional directory at its own path; repeatable |
| `--pull-only` | Cache dependencies without grading, including a local build of a missing source-only package |
| `CB_DOCKER` | The command for reaching the local Docker, `docker` by default; use `sudo -n docker` when elevated privileges are needed |
| Other `CB_*` variables | Passed unchanged to the grader. If the value is an existing directory, that directory is mounted at its own path (write the resolved real path). Model credential variables (`CB_API_KEY`, `CB_BASE_URL`, `CB_MODEL` and so on) are not passed; grading does not use them |
| `CB_GRADE_TIMEOUT_S` | The supervisor's time limit for each adapter call, 43200 seconds (12 hours) by default. At the limit the adapter receives SIGTERM, and verdicts it writes within 120 seconds still count. F1-D4 and X3 set 72000 seconds in `[runtime.env]` of `task.toml`. A value set explicitly by the caller takes precedence |
| `CB_PYTHON` | In the grader image, the launcher and the supervisor always run with the image's `python3` and do not read this variable. Like the other `CB_*` variables it is passed to the adapter; at present only the S19 adapter reads it. |

When a submission is graded, exit code **0** means PASS and **1** means FAIL; both come with a `result.json` and a score. **2** means there is no valid result for the submission: possible causes are wrong arguments, a Docker error, a host that does not meet the requirements, an interrupted run, or a paired reference still invalid after the retry. If the supervisor has written a receipt, the reason is in `.bench/receipt.json`. A standalone reference does not count toward a submission's score, and can also return 2 when its own verification cannot be completed. `--pull-only` returns only 0 or 2.

Other variables, grading times and concurrency settings of each task are in its `tasks/<task-lowercase>/README.md`.

## What the host must provide

- Linux x86-64 with Bash, awk, coreutils and Python 3.10 or newer. See [installation](installation.md).
- A local Docker Engine (rootful). The supervisor accepts only a local Unix socket, which must be visible under `/run` (`/var/run/docker.sock`). The caller must be able to start privileged containers with the command given in `CB_DOCKER`.
- Access to `docker.io`. The image repository is `docker.io/congraaa/infracraftbench` and can be pulled anonymously.
- Before restricting outbound network access, check the task's build dependencies. Every S9 grading run fetches Go modules from `proxy.golang.org` through [build-idfs](../tasks/s9/tests/build-idfs), even when the published images have already been pulled. The grader build uses Ubuntu mirrors and base images. The separate load generator build needs a Go image and access to the Go modules.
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
| `.bench/native-result.json` | The adapter's verdicts and measurements. Read the top-level `result.json` for the official score |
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
| `rubric_version`, `rubric_sha256`, `performance_policy_sha256` | The rubric version, the digest of `tests/rubric.json`, and the digest of the same-host performance rules (`null` for F3) |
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

The source manifest records the staged files used for this run. Use `.bench/source-inputs.json` and the observed image IDs to trace an experiment. The entry point removes the temporary copy on exit.

How the supervisor derives the result of each test from the adapter's observations is described in the [scoring rules](scoring.md#tests-that-do-not-pass). When the adapter finds, before touching the submission, that the host does not meet the requirements, it exits with code 3 and writes no `result.json`; the supervisor verifies that no task container was started and stops grading.

## Maintenance

Rerun the grading command after editing a task, reference solution or scoring rule. Ordinary source edits need no image rebuild. [Build a new environment](../images/README.md) only when its system dependencies or compiled tools change. Ranking changes alone need only a fresh summary.
