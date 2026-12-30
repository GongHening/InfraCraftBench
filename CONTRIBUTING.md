# Contributing

We welcome bug reports, fixes and new tasks. This guide explains how to contribute and which parts of the repository have to change
together. The [README](README.md) describes the layout, the [grader reference](docs/grading.md) the grading process, and the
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

F1-D4 ships three templates for `tests/materialize.py`. Keep one `@F1_D4_PRIVATE_MARKER@`
in each of `tests/package/hidden/contract_constants.yaml`, `tests/package/hidden/meta.yaml`
and `tests/package/tests/params.json`. Read `contract_constants.yaml` as YAML only after
substitution in the private working copy.

- **Grading profile.** If checks, verdict rules, seeds or thresholds change, update `profile` in `tests/profile.json`,
  `[verifier].profile` in `task.toml` and the profile name in the task table of the main README.
- **Runtime images.** Select logical names in `[runtime]` in `task.toml`. Put shared image settings in
  [images/catalog.toml](images/catalog.toml) and data or tool paths in [assets/catalog.toml](assets/catalog.toml).
- **Reference solution.** The grader copies the starter code `environment/app` and runs `solution/solve.sh`, which adds the files of
  `solution/app` and removes those listed in `solution/deleted.txt`, if that file exists. For F1-D2 through F1-D4 and F2-D2 through F2-D4,
  there is no starter code and `solution/app` is the whole reference. F2-D2, F2-D3 and F2-D4 also need the Go module
  directory `vendor/`. It is not in the repository: the grader takes it from the asset image `f2-vendor-30596c1c` (variable
  `CB_F2_VENDOR`), and `tests/evaluate.py` of F2-D4 includes it in the digest of the reference. After changing starter code, confirm that
  the reference still works.
- **One task statement.** `tasks/<task>/instruction.md` is the only copy. Do not put it into `environment/app`, and do not let a grader
  require it in a submission.
- **Copies on the grader side.** Some tasks keep copies of interface files from the starter code in `tests/`. Both must be identical
  byte for byte.
- **Independent tasks.** Keep all checks and diagnostics under the task's `tests/`. Declare required
  [infrastructure](infrastructure/README.md) in `tests/profile.json`. The launcher mounts only the selected task.
  Do not refer to other task directories in loaders, grading profiles or build recipes.
- **Grader environment.** Rebuild [the common image](images/grader/Dockerfile) when system packages change.
  Rebuild the [paired load generator](infrastructure/loadgen/) separately. Python and Bash edits take effect on the next run.
- **Rubric.** `tests/rubric.json` assigns the points of a task. Grade affected submissions again when the rules change. After a ranking-only change in `src/infracraftbench/reporting/ranking.json`, summarize the existing results. Keep the [rubric page](docs/rubric.md) up to date.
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
  [public canary](docs/canary.yaml). Add it to new files of these kinds if their format allows comments.
- **Language.** Write documentation, task materials and code comments in English. Text in other languages is fine as test data, for
  example for tokenizers and Unicode handling.

## Pull requests and sign-off

Sign your commits under the [DCO 1.1](https://developercertificate.org/) with `git commit -s`. In the pull request, say what changed,
which checks you ran and what they showed. If nothing was graded again, say so.

Reviewers follow the [review guide](docs/reviewing.md).
