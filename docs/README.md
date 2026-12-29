# InfraCraftBench documentation

InfraCraftBench measures how well AI agents build and repair infrastructure systems: distributed storage, model serving and
distributed training. An agent receives a task statement, interface contracts and, in most tasks, starter code. It hands back a
source tree, which the grader builds, deploys in containers on one host, loads, and breaks on purpose.

## Overview

- **25 tasks in three domains**, from a two-hour single-node service to a 48-hour platform that spans two regions.
- **Behavior is what counts.** Checks observe the running system. How the agent arrived at it is not graded.
- **Partial credit and a strict pass.** Each check is PASS or FAIL and carries a fixed weight. A task is passed only if
  every scored item passes.
- **Speed is judged on your own host.** Where performance is scored, the submission is compared with the reference solution
  running on the same machine under the same load.
- **Pinned environments.** Agent images, grader images and runtime images are identified by digest.

## Quick start

Grade the reference solution of S14 with its published grader image. [Installation](installation.md) lists what the host
needs.

```bash
export CB_DOCKER='sudo -n docker'
image=$(awk -F'"' '/^image[[:space:]]*=/ {print $2; exit}' tasks/s14/task.toml)
tasks/s14/tests/test.sh --image "$image" --out /var/tmp/cb/s14-reference
```

The [quickstart](quickstart.md) continues from here to a graded agent run.

## Documentation structure

**Getting started**

- [Installation](installation.md): host requirements, Docker access, image downloads
- [Quickstart](quickstart.md): from a clone to a first graded submission
- [FAQ](faq.md): common questions and troubleshooting

**Guides**

- [Evaluation](evaluation.md): run an agent, grade its work, read the results, report a score
- [Tasks](tasks.md): the task families, budgets, host needs and the anatomy of a task

**Reference**

- [Scoring](scoring.md): raw score, strict pass, same-host comparison and ranking score
- [Rubric](rubric.md): the capability groups of every task and their points
- [Harness](harness.md): how a grading run works, what it trusts and how it isolates a submission
- [Grader command line](../grader/README.md): every option, environment variable and result field

**Contributing**

- [Contributing guide](../CONTRIBUTING.md): how to propose and submit a change
- [Task guidelines](task-guidelines.md): what makes a good InfraCraftBench task
- [Reviewing](reviewing.md): how a task change is reviewed
- [Maintainer tools](../tools/README.md): build and register grader images, run the offline checks
