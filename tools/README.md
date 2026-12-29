# Grading maintenance tools

[Everyday grading and result summaries](../grader/README.md) use `grader/`. This directory is for changing tasks, verifying the grading logic and rebuilding images.

## Shared sources

The offline checks and the image build share one [preparation script](image/stage-inputs). It reads the [shared dependencies](inputs/shared/), the [launcher](inputs/shared/grader/launch), the [supervisor](inputs/shared/grader/supervisor/) and the [isolation code](inputs/shared/grader/cb_sandbox.py) from the current directory tree. These files work in both shallow clones and exported sources.

The script uses GNU tar to normalize directory order, times, ownership and permissions, verifies the [source digest](inputs/shared.sha256), applies the [common patches](image/patches/) in a temporary directory, and then installs the shared scoring modules from [grader/scoring/](../grader/scoring/) into the supervisor. Paths inside the image are still under `shared/`. The SimAccel v0 test vectors, the UUID of the public canary, the corpus domain separator of S9 and the weight generation seed of S13 stay unchanged.

After an intentional update of the shared dependencies, first check the files and executable permissions in `tools/inputs/shared/`. Make sure there are no locally generated files or credentials, then refresh the digest from the repository root and run the checks.

```bash
tar --format=gnu --sort=name --mtime=@0 --numeric-owner --owner=0 --group=0 \
    --mode='u+rwX,go+rX,go-w' --exclude=__pycache__ --exclude='*.py[co]' \
    -C tools/inputs -cf - shared | sha256sum | cut -d' ' -f1 >tools/inputs/shared.sha256
bash tools/check-offline
```

## Building and registering grader images

To verify local changes, build manually first. The grader entry point selects the locally built task tag by default; another compatible image can be given with `--image`.

```bash
tools/image/build base       # the base image, tagged infracraftbench-grader-base:dev
tools/image/build S14        # the grader image of one task, tagged infracraftbench-grader:s14
```

- To verify uncommitted changes, use `tools/image/build --worktree S14` (needs Python 3 and Git). It copies only the following: version-controlled worktree files under `grader/`, `tools/image/` and the given task; the test files of other tasks listed in `inputs` of the task's `tests/profile.json`, and the root `LICENSE`; and new source files (`.py`, `.sh`, `.h`, `.c`, `.cpp`) in the task's `tests/` that are not ignored and have no hidden component in their path. The build also verifies and unpacks the shared sources, and includes the task's `tests/performance.json` and `tests/rubric.json`, the scoring modules that the supervisor uses from `grader/scoring/`, and the [common code patches](image/patches/) that [build](image/build) lists explicitly. Any other new file must first be registered with `git add`. Before building, check that these sources contain no credentials. The image identifies its checkout as `worktree-` plus the digest of the prepared sources and is for local verification only. Before formal registration, rebuild and verify from a clean commit.
- Building F1-D2, F1-D3 and F1-D4 also needs Go 1.27.3 or an `ICB_IDLOAD_BINARY` with a matching SHA-256; see [F1 load generator](../grader/README.md#f1-load-generator).
- The entry point compares the image's `org.infracraftbench.grader.profile` label with the task's `[verifier].profile` and refuses to run if the label is missing or different. After changing sources under the same configuration name, you still have to rebuild.
- Task images are based on the published base image recorded in `tools/image/base.ref`. `CB_GRADER_BASE` can select another base image, for example a local tag that has not been published yet.
- A grader image contains only the task files, shared dependencies, license and entry script needed at run time. The host-side summary tool, the build scripts, and each task's `task.toml` and top-level documentation stay in the checkout. A build in a Git worktree exports `HEAD`, and the worktree must have no uncommitted changes. A directory without Git is used as is, except for what `tools/image/dockerignore` lists: local environments, caches, build outputs, and the run output (`runs`) and model configuration (`bench.env`, which contains API keys) that agent-running tools may leave in the directory. A `.cb-checkout` file at the root of the directory can state which commit it was exported from.
- When a grader needs further system tools on the host side, list the Ubuntu package names one per line in `tasks/<task-lowercase>/tests/grader.apt` (lines starting with `#` are comments); they are installed into the image at build time.
- `docker run --rm infracraftbench-grader:s14 --versions` prints the image's operating system, the Python and library versions, the Docker client version, the extra packages installed, the task ID and the commit of the checkout.

On a dedicated host, grade the task's bundled reference solution once in full with the new image.

```bash
grader/grade --task S14 --image infracraftbench-grader:s14 --out NEW_DIR
```

Push the image only after getting PASS (exit code 0), and write the digest, the Python version and the commit ID to the `[grader]` table of the task's `task.toml`.

```toml
[grader]
image = "docker.io/congraaa/infracraftbench@sha256:<digest after push>"
python = "3.10.12"
commit = "<commit of the checkout in the image>"
```

`python` and `commit` come from the image's `--versions` output. Without a record of the reference solution passing, do not write the `reference_run` and `reference_duration_sec` described below. `grade` selects the locally built task tag by default; to use the registered image, pass its digest to `--image`.

The build identifier `commit` records the image's `checkout` field verbatim, to help trace where the image came from. Some identifiers come from build environments that predate the archive; to rebuild, just use the current sources and the pinned dependencies. To reproduce an experiment, pull the image by the digest in `image`. To re-verify the sources with the bundled reference solution, compare `source_inputs_sha256` in `.bench/receipt.json` with the registered value described below. The content of the submission is also part of the input digest, so compare only between runs of the reference solution.

Write this grading run of the reference solution to the `[verifier]` table of the same file. `reference_run` is the ID of the run (`run_id` in `result.json`), and `reference_duration_sec` is its duration (`finished` minus `started` in `.bench/receipt.json`, rounded to the second). `reference_inputs_sha256` records the `source_inputs_sha256` of the same receipt. Update the grader image label in the task table of the root README at the same time. If the sources no longer match the registered version, remove the outdated image and verification fields and keep the current `profile` and host requirements. Runtime dependencies are still pinned by `tests/release.json`.

## Unit tests

Run `bash tools/check-offline` in the root of a Linux checkout. The [offline checks](../.github/workflows/offline.yml) of pull requests use the same entry point. The full checks need Python 3.11 or later, PyYAML, jsonschema 4 with support for Draft 2020-12, Git, Bash, GNU patch and a C compiler. They build no images and run no real submissions. If you already have verified simulator libraries, you can set `SIMACCEL_LIB` and `SIMTOK_LIB` before the run to the absolute paths of `libsimaccel.so` and `libsimtok.so` to also run the search tests of the F2-D2 reference implementation.

The script copies the current tasks, grading tools and tests to a temporary directory and adds the pinned dependencies the same way the build does. It then runs the shared tests, applies and compiles the local patches of F2-D2 and F2-D3 separately, checks the digests of the grading sources and the F2-D4 manifest, assembles and compiles the S11 collector and the reduced plan through the entry point used for real measurements, and finally runs the Python unit tests in each task's `tests/`. S14 uses a mock container launcher to check the actual service command, environment variables and configuration fields. The binary scoring tests use the real rubric, task configurations and performance rules from the repository and simulate the adapter output.

| File | What it covers |
| --- | --- |
| `test_materials.py` | The task table, budgets, grading profile digests, cross-task dependency paths, files that must not be changed, grader-side copies and the F2 concurrency parameters |
| `test_isolation.py` | The hidden marker in the agent's material, symbolic links, what is copied across image build stages, and the verification of external dependencies |
| `test_image_build.py` | The file scope and source digest of worktree builds |
| `test_grade.py` | Selection of the grader image, version checks and the full mode of X3 |
| `test_comparison.py` | Same-host comparison: boundaries, missing measurements, F1-D5 windows and pairing errors |
| `test_performance.py` | The 95% verdict, optional metrics, zero-value boundaries and the pairing procedure |
| `test_scoring.py` | The deduction for each required check, simulated results of the 25 tasks, receipts, summaries and the worked examples in the documentation |
| `test_verified_failure.py` | Independent evidence of proven failures, roles and coverage, receipt conflicts, and binary scoring with evidence gaps |
| `test_summarize.py` | Identical scoring modules on the host and in the image, results of images with the combined rubric, standalone summaries, full-set and per-family statistics, provisional means and duplicate inputs |
