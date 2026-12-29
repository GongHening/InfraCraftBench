# Contributing

We welcome bug reports, fixes and new tasks. This guide explains how to contribute and which parts of the repository have to change
together. The [README](README.md) describes the layout, the [grader reference](grader/README.md) the grading process, and the
[maintainer tools](tools/README.md) how images are built and registered.

## Ways to contribute

- **Report a problem.** Open an [issue](https://github.com/GongHening/InfraCraftBench/issues) with the task ID, the grader image digest,
  the expected and the actual behavior. Attach `result.json` and the receipt if you have a run, after removing anything private. Say
  whether you observed the problem or inferred it from the code.
- **Improve a task or the grader.** Keep the change small and explain what it does to existing results.
- **Propose a new task.** Read the [task guidelines](docs/task-guidelines.md) and open an issue with the idea before you build it.

You are responsible for what you submit. Use coding agents as you like, but understand and check the result.

## Before you open a pull request

Run the offline checks from the repository root. They need no Docker and take several minutes:

```bash
bash tools/check-offline
```

[Unit tests](tools/README.md#unit-tests) lists the dependencies. Pull requests run the same command. The offline checks do not build
images or grade anything, so a change to a grader or reference solution also needs a real run. See
[what evidence to provide](docs/reviewing.md#what-evidence-to-ask-for).

## What has to stay consistent

Each task's `README.md` describes how it is graded.

- **Grading profile and image list.** After changing `tests/profile.json`, write its SHA-256 to `profile_sha256` in `release.json` in the
  same directory. If checks, verdict rules, seeds or thresholds change, also update `profile` in `tests/profile.json`,
  `[verifier].profile` in `task.toml` and the profile name in the task table of the main README.
- **Image identity.** Set `manifest` for each entry of `images` in `tests/release.json`. Add `image_id` only if the expected image ID
  differs from it. Images in `archives` always keep their own `image_id`.
- **Digest lists.** Many graders verify digests of the grading sources or the reference solution before they start
  (`evaluator-lock.json`, `*.sha256`, constants in the grader). Recompute them after changing a covered file. Never loosen the
  verification to make it pass.
- **Reference solution.** The grader copies the starter code `environment/app` and runs `solution/solve.sh`, which adds the files of
  `solution/app` and removes those listed in `solution/deleted.txt`, if that file exists. The ladder tasks generated
  from the template have no starter code, so `solution/app` is the whole reference. F2-D2, F2-D3 and F2-D4 also need the Go module
  directory `vendor/`. It is not in the repository: the grader takes it from the asset image `f2-vendor-30596c1c` (variable
  `CB_F2_VENDOR`), and `tests/evaluate.py` of F2-D4 includes it in the digest of the reference. After changing starter code, confirm that
  the reference still works and recompute the digests that cover it.
- **One task statement.** `tasks/<task>/instruction.md` is the only copy. Do not put it into `environment/app`, and do not let a grader
  require it in a submission.
- **Copies on the grader side.** Some tasks keep copies of interface files from the starter code in `tests/`. Both must be identical
  byte for byte.
- **Shared sources.** The offline checks and the image build both take dependencies from the [shared sources](tools/inputs/shared/). Before
  changing one, check the [patches](tools/image/patches/) and the lock files of the tasks. Then
  [update the digest](tools/README.md#shared-sources).
- **Grader images.** After changing a grader, a reference solution or a dependency, remove `[grader]` and the `reference_run`,
  `reference_duration_sec` and `reference_inputs_sha256` of `[verifier]` from the `task.toml` of the affected tasks if they no longer
  match the source. Keep the grading profile, the host requirements and the list of runtime dependencies. Build and verify a new image, then
  [register it](tools/README.md#building-and-registering-grader-images).
- **Rubric.** `tests/rubric.json` assigns the points of a task and is part of its grader image. Changing it invalidates the image and the
  existing results of that task. Ranking points are in `grader/ranking.json`, which affects only summaries. After changing either,
  update the [rubric page](docs/rubric.md) too.
- **Planted defects.** If you change a defect in the starter code of a scenario or composite task, update the "Planted defects" section of
  its README.

## Style

- **No dependence on one machine.** Do not write host names, site names, user names, home directories, absolute checkout paths or CPU
  numbers of a particular machine into files. Programs derive paths from their own location, and compute CPU assignments from the
  available CPUs or take them from environment variables. Documentation states requirements, not machines.
- **Grading does not write to the task directory.** The supervisor records the content of `tasks/<task>/` before and after grading. If it
  changed while the submission was running, every test is a FAIL. A change during the paired reference run leaves the task without a score. Graders write to the output directory or to temporary directories they create.
- **No run records.** Agent transcripts, logs with account identifiers and grading output do not belong in the repository.
- **Public canary.** The `instruction.md` of every task and most files of the starter code and reference solutions contain the
  [public canary](tools/inputs/shared/canary.yaml). Add it to new files of these kinds if their format allows comments.
- **Language.** Write documentation, task materials and code comments in English. Text in other languages is fine as test data, for
  example for tokenizers and Unicode handling.

## Pull requests and sign-off

Sign your commits under the [DCO 1.1](https://developercertificate.org/) with `git commit -s`. In the pull request, say what changed,
which checks you ran and what they showed. If nothing was graded again, say so.

Reviewers follow the [review guide](docs/reviewing.md).
