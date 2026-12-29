# Evaluation guide

This guide explains how to evaluate an agent on InfraCraftBench: what the agent may see, how to grade its work and how to
report the outcome. If you have not graded anything yet, start with the [quickstart](quickstart.md).

## Overview

Evaluating one task has two separate halves:

1. **The agent run.** The agent gets `instruction.md` and a container built from `environment/`. It works until it finishes or
   runs out of budget. You provide the runner.
2. **The grading run.** The grader copies the submission, builds it offline, starts the system it describes, applies load and
   faults, and writes `result.json` and a receipt. Nothing that was still running in the agent's container is graded.

Keep the halves on separate machines if you can. The grading host holds the reference solution and the grader.

## Run the agent

Build the agent image from `tasks/<task>/environment/` alone, and pass `tasks/<task>/instruction.md` as the prompt. Relative
paths in the instruction start at the image's working directory:

| Tasks | Working directory | Initial content |
| --- | --- | --- |
| F1-D2, F1-D3, F1-D4 | `/workspace` | Empty. The task documents are in `/task` |
| F2-D2, F2-D3, F2-D4 | `/workspace` | Go modules in `vendor/`. The task documents are in `/task` |
| All others | `/app` | Starter code and task documents |

Your runner is responsible for the following:

- **Budgets.** `[agent]` in `task.toml` sets `timeout_sec` and `token_budget`. The budget table is in
  [Tasks](tasks.md#budgets-and-host-requirements).
- **Resources.** Give the container the `cpus` and `memory` of `[environment]` in `task.toml` where they are set. The F1 and F2 ladder
  tasks with `/workspace` promise the agent 16 vCPUs and 58 GiB.
- **Isolation.** Expose only the instruction and the agent image. Do not mount the checkout, a build cache, the Docker socket or
  model credentials.
- **Network.** The graders and reference solutions are public. Restrict internet access so that an agent cannot read them, and
  say in your report what was reachable.

## Prepare the submission

A submission is a directory with the content of the agent's working directory. The instruction and the interface
documents name the files it must contain, usually `deploy.sh`, `selftest.sh`, `STATUS.yaml` and often `build.sh`. These rules apply:

- The build has no network access. Dependencies must be inside the submission.
- Symbolic links must stay inside the submission. A link that leaves it, a dangling link, a socket or a device file fails
  every check.
- The account that runs `grade` must be able to read every file. An unreadable file fails every check. Files copied with
  `sudo docker cp` belong to root, so change their owner.
- For F2-D2, F2-D3 and F2-D4, keep `vendor/`. The grader does not add it back.

## Grade a submission

```bash
image=$(awk -F'"' '/^image[[:space:]]*=/ {print $2; exit}' tasks/s14/task.toml)
tasks/s14/tests/test.sh --image "$image" --submission /srv/cb-inputs/my-s14 --out /var/tmp/cb/results/s14
```

- Run one grading at a time and keep the host otherwise idle. Timings are compared, and leftovers of another run confuse the
  observations.
- Prefer a short output path such as `/var/tmp/cb/results/s14`. Unix socket paths are limited to 107 characters, and some tasks
  create sockets below it.
- Leave time for more than one pass. When performance is compared, the reference runs after the submission, and once more if
  the first reference run is unusable.
- X3 grades 4 scenarios with one seed by default. `--full` runs them with three seeds. Use one mode for all results you compare.

Some tasks read additional `CB_*` variables or need a scratch directory. Their `README.md` and `task.toml` say so.

### Grade a whole suite

Give every task its own output directory below one parent:

```bash
for dir in /srv/cb-inputs/run-1/*/; do
    task=$(basename "$dir")                       # s14, f1-d2, ...
    image=$(awk -F'"' '/^image[[:space:]]*=/ {print $2; exit}' "tasks/$task/task.toml")
    "tasks/$task/tests/test.sh" --image "$image" --submission "$dir" --out "/var/tmp/cb/run-1/$task"
    echo "$task exit $?"
done
```

Few hosts satisfy all 25 tasks. You can split them over several machines and copy the complete output directories together
afterwards.

## Understand the results

A graded submission leaves these files in its output directory:

| File | What it holds |
| --- | --- |
| `result.json` | The verdict, the score and every scored item |
| `.bench/receipt.json` | What the supervisor observed: containers, images, coverage, digests |
| `.bench/native-result.json` | The adapter's own verdicts and measurements |
| `.bench/driver.log` | Output of the grading program. Look here first when something went wrong |
| `.bench/reference/` | The paired reference run, when there was one |

The most useful fields of `result.json`:

| Field | Meaning |
| --- | --- |
| `status` | `PASS` if every scored item passed, otherwise `FAIL` |
| `score`, `partial_score` | Points earned, from 0 to 100 and from 0 to 1 |
| `tests` | Every scored item with its `id`, `weight` and `status` |
| `group_scores` | Passed checks and points for each capability group |
| `checks` | All declared checks, required and diagnostic, with the adapter's observations |
| `performance` | The same-host comparison, metric by metric |
| `errors`, `warnings` | Problems that invalidated checks, and irregularities that did not |

The [grader reference](../grader/README.md) documents all fields. Keep the complete directory, including the hidden `.bench/`:
`summarize` verifies the evidence in it.

### Summarize

```bash
grader/summarize --ranking weighted-v2 /var/tmp/cb/run-1/*
```

Pass exactly one submission result per task, and no reference runs. The report contains:

| Field | Meaning |
| --- | --- |
| `ranking_score` | The [weighted-v2](scoring.md#ranking-score) mean over the tasks |
| `mean_partial_score` | Mean raw score, from 0 to 1 |
| `strict_pass_rate` | Share of tasks that passed completely |
| `groups` | The same figures for the F, S and X tasks |
| `ranking_eligible` | `true` only when all 25 tasks have a valid result |
| `missing_tasks`, `provisional` | What is missing, and the means over what exists |

## When a run is not graded

Exit code 2 means that there is no score, which is different from a score of 0. Read `errors` in `.bench/receipt.json` if the
file exists. Typical reasons are a host that lacks a requirement, an interrupted run, or a reference run that stayed invalid
after its retry. Fix the cause and grade the same submission again with a new output directory. Rerunning because a valid score
is low is not a rerun: report it as another trial.

## Clean up

`grade` removes its containers, networks and temporary directories when it ends. To stop a run, send SIGTERM to `grade` and give
it a few minutes. After a crash or a forced kill, follow the
[manual cleanup steps](../grader/README.md#interrupting-a-grading-run).

## Report your results

InfraCraftBench has no hosted leaderboard. To make a result comparable and reproducible, publish:

- the agent and its version, the model, and the reasoning or sampling settings
- the commit of this repository and the grader image digests
- `ranking_score`, `mean_partial_score` and `strict_pass_rate`, with the number of valid tasks and the X3 mode
- how many trials you ran per task, and how you chose the reported one
- the budgets you enforced and the network access the agent had
- whether the agent, the model or its developers had seen the task statements, graders or reference solutions

A score obtained after exposure to the grading material is not evidence of independent problem solving. Compare results only
when they use the same rubric version, ranking weights, grading profiles and X3 mode.
