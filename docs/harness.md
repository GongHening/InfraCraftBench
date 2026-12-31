# Harness reference

This page describes how a grading run works and which parts of it can be trusted. For options, environment variables and result
fields, see the [grader command line](grading.md).

## Architecture

```text
Host                         Privileged grader                  Task containers
./icb grade  ────────────▶   launch.py
                                └─ single_host.py
                                   └─ tests/test.sh  ────────▶  build, services, load, devices
./icb summarize  ◀────────   result.json and .bench/receipt.json
```

| Component | Implementation | Responsibility |
| --- | --- | --- |
| Host CLI | [cli.py](../src/infracraftbench/cli.py), [grade.sh](../src/infracraftbench/runner/grade.sh) | Select a task and bind current sources read-only |
| Grader environment | [Dockerfile](../images/grader/Dockerfile) | Supply the tools needed by all 25 tasks |
| Launcher | [launch.py](../src/infracraftbench/runner/launch.py), [resources.py](../src/infracraftbench/runner/resources.py) | Reuse local images, pull missing dependencies and unpack assets |
| Supervisor | [single_host.py](../src/infracraftbench/runner/single_host.py) | Run adapters, observe Docker events and handle reference comparisons |
| Task adapter | `tasks/<id>/tests/test.sh` | Build the submission, exercise the system and record observations |
| Scoring | [scoring/](../src/infracraftbench/scoring/) | Apply the same rules to live results and retained evidence |
| Reporting | [summary.py](../src/infracraftbench/reporting/summary.py) | Aggregate verified results and compute suite scores |

The host Docker engine starts the grader and the task containers as siblings.

## What happens in a run

1. **Choose the environment.** `--image` takes precedence over `CB_GRADER_IMAGE`. The default is
   `infracraftbench-grader:local`, built on first use.
2. **Prepare.** The [source selector](../src/infracraftbench/runner/sources.py) lists the task, runner package,
   catalogs, license and declared infrastructure. The [staging script](../src/infracraftbench/runner/stage.sh)
   copies those inputs to a private directory. The launcher resolves runtime dependencies there.
3. **Build.** The submission is copied and built from scratch without network access.
4. **Exercise.** The adapter deploys the system, sends requests, injects faults and records what happens, for each seed and case
   of the profile.
5. **Compare.** If the submission is eligible, the supervisor runs the [live reference plan](grading.md#qualified-reference-measurements)
   on the same host and compares the metrics.
6. **Decide.** The supervisor confronts the adapter's verdicts with its own observations, applies the
   [scoring rules](scoring.md), writes the results and removes leftovers.

## Reproducibility

- **Images.** Local aliases and registry tags can change. Keep the image IDs from each run when comparing experiments.
- **Profiles.** `profile.json` fixes checks, seeds and coverage. Its digest is part of every result.
- **Private conditions.** Some tasks add random conditions drawn for each pair. Submission and reference see the same ones, and
  the receipt records only their digest.
- **Receipts.** The supervisor hashes the grading inputs before and after the run and records every container with its image ID.
  `summarize` recomputes scores from this evidence.

Digests reveal inconsistent records. They cannot prove that files from an untrusted party are genuine. If results come from
someone else, grade the submission yourself.

## Isolation

Three environments matter, and they need different protection.

| Environment | Who provides it | What it must not contain |
| --- | --- | --- |
| Agent run | You | Graders, reference solutions, planted-defect notes, Docker access, credentials |
| System under test | The adapter | Management interfaces, private seeds, evidence that the submission could rewrite |
| Grader | Trusted checkout and grader image | Untrusted code running with the grader's privileges |

**Agent run.** The build contexts in `environment/` contain only public material, and the
[offline checks](../tests/test_isolation.py) verify this for every task. The repository cannot enforce network, mount and
credential rules on your platform. See [Run the agent](evaluation.md#run-the-agent).

**System under test.** Everything the submission provides counts as untrusted, including its build scripts, self-tests, SDKs and
operator tools. Adapters run these programs in containers of their own. Six tasks (S5, S8, S9, S13, X2, X5) use the shared
[sandbox launcher](../src/infracraftbench/runner/cb_sandbox.py), which starts programs as an unprivileged user in separate mount and
PID namespaces and does not give them Docker access. Where trusted and submitted code have to share a process, as in several
training tasks, the verdict relies on external records or an independent replay and not on what the process says about itself.

**Grader.** The grader container is privileged. It shares the host's PID, network, IPC, UTS and cgroup namespaces and can control the
Docker engine. Use a dedicated, resettable host and run only grader images from a source you trust.

The grader shares `/tmp`, `/var/tmp`, the parent of the output directory, `--mount` directories and any directory named by a `CB_*`
variable with the host. A submission inside
one of them is reachable through a writable mount. Store submissions elsewhere, for example in `/srv/cb-inputs`, and they are
mounted read-only.

Report a way to read grading material or to change a verdict from inside a submission through
[Issues](https://github.com/GongHening/InfraCraftBench/issues).
