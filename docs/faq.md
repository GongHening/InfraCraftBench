# Frequently asked questions

## General

### What is InfraCraftBench?

A benchmark of 25 infrastructure engineering tasks for AI agents. The agent builds or repairs a system for storage, inference or
training. The grader deploys the result in containers on one host, with several nodes in most tasks, and tests its function, its behavior under faults, and
in most tasks its performance.

### How is it different from SWE-bench and Terminal-Bench?

SWE-bench asks for a patch that resolves a GitHub issue and runs the repository's tests. Terminal-Bench covers a wide range of
tasks in a terminal. InfraCraftBench is narrower and deeper: each task is a whole system, and grading includes
deployment, load and injected faults. The task layout follows Terminal-Bench 2.1.

### Do I need a GPU?

No. Inference tasks use a simulated accelerator, and training tasks run PyTorch on CPUs.

### Is there a leaderboard?

There is no hosted leaderboard. `./icb summarize` computes the ranking score locally. [Report your
results](evaluation.md#report-your-results) lists what to publish with it.

### Which tasks should I start with?

Start with [S14](../tasks/s14/). The [quickstart](quickstart.md) walks through grading its reference solution and reading the result.

## Running an evaluation

### Can I run it without Docker, on macOS or in a Kubernetes pod?

No. Grading needs a rootful Docker engine on a Linux x86-64 host and starts privileged containers. Several tasks also need kernel
features such as FUSE, cgroup v2 or tracefs.

### Can I grade several tasks at once on one host?

No. Runs compare timings and observe the whole host. Use one host per run.

### Can I run the tasks with Harbor?

The task directory needs a supervisor, a private working copy and access to the host Docker engine. Use `./icb grade` for this run.

### Does the agent have to work in the provided image?

It should. The image has the toolchains that the offline build uses, and the instruction refers to its paths.

### How long does grading take?

Duration depends on the host, workload and submission. Allow time for a full reference run after the submission
when performance checks qualify for comparison. The supervisor can retry an unusable reference run once.

## Results

### Why is the status FAIL although the score is high?

`status` is strict: one failed item is enough. Use `score` or `partial_score` for partial credit.

### Why did I get exit code 2 and no result?

The submission was not graded. Read `errors` in `.bench/receipt.json` and the end of `.bench/driver.log`. This is not a score of
zero. See [When a run is not graded](evaluation.md#when-a-run-is-not-graded).

### Why is `partial_score` null?

You graded the reference solution. Pass `--submission` to grade your own code.

### Why did all performance items of an S or X task fail?

They are only compared after every required functional check has passed. Fix the functional failures first.

### Why does `summarize` reject my result?

- `inconsistent rubric or unsupported scoring format` means the result and receipt disagree or the scoring format is unsupported. The summary recomputes points from the current rules.
- `only submissions can be summarized`: the directory contains a reference run.
- `expected a regular .bench/receipt.json`: the hidden `.bench/` directory was not copied along.
- `duplicate task`: you passed two results of one task. Choose one.

### Where can I find the groups and points for a task?

The [rubric](rubric.md) lists each group, its required check count and its raw and ranking points.
See `tasks/<task>/tests/rubric.json` for the corresponding check IDs.

## Troubleshooting

### The grader says that the output directory must be new

Choose a path for `--out` that does not exist. Results are never overwritten.

### A run was killed and left containers behind

Make sure that no other grading is running, then follow the
[manual cleanup steps](grading.md#interrupting-a-grading-run).

### The host is missing something

Compare it with `[verifier.host]` in the task's `task.toml` and the host section of the task's `README.md`. The receipt names the
requirement that failed.

## Data and contributions

### May I train on the tasks?

Please do not. Most task files contain a canary string with the prefix `INFRACRAFTBENCH-CANARY` so that you can filter them out. This is
a request and does not change the license.

### Which license applies?

Apache-2.0 for code, CC-BY-4.0 for documentation and task texts, and the original terms for third-party material. Part A of
[LICENSE](../LICENSE) defines the scope, and [PROVENANCE.yaml](../PROVENANCE.yaml) lists the sources.

### How do I report a bug in a task?

Open an [issue](https://github.com/GongHening/InfraCraftBench/issues) with the task ID, the grader image digest, what you expected and
what happened. Say whether you observed the problem in a run or found it by reading the code.
