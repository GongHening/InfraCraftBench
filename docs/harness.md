# Harness reference

This page describes how a grading run works and which parts of it can be trusted. For options, environment variables and result
fields, see the [grader command line](../grader/README.md).

## Architecture

```text
 host                         grader container (one per run, privileged)        task containers
┌──────────────┐             ┌──────────────────────────────────────┐          ┌──────────────────────┐
│ test.sh      │             │ launcher    images and assets        │          │ build                │
│   └─ grade   │── starts ──▶│   └─ supervisor   verdict, receipt   │          │ system under test    │
│              │             │        └─ adapter  build, load,      │─ starts ▶│ load generators      │
│ summarize    │◀─ results ──│                    faults, checks    │          │ simulated devices    │
└──────────────┘             └──────────────────────────────────────┘          └──────────────────────┘
```

| Part | Location | Role |
| --- | --- | --- |
| `grade` | [`grader/grade`](../grader/grade) | Checks the grader image, starts it with the required mounts, and maps the outcome to exit code 0, 1 or 2 |
| Launcher | [`shared/grader/launch`](../tools/inputs/shared/grader/launch) | Pulls the images in `release.json`, verifies their IDs and unpacks assets |
| Supervisor | [`shared/grader/supervisor/`](../tools/inputs/shared/grader/supervisor/) | Runs the adapter, watches Docker events, runs the paired reference, and writes `result.json` and the receipt |
| Adapter | `tasks/<task>/tests/run` | Builds the submission, starts the system, applies load and faults, and records observations |
| Scoring rules | [`grader/scoring/`](../grader/scoring/) | Shared by the supervisor and `summarize` |
| `summarize` | [`grader/summarize`](../grader/summarize) | Verifies complete output directories and computes suite scores |

All containers are started by the host's Docker engine, so task containers are siblings of the grader container.

## What happens in a run

1. **Check the image.** `grade` compares the labels of the grader image with the task, the rubric version and the profile in
   `task.toml`, then starts the image by its ID.
2. **Prepare.** The launcher pulls the pinned runtime images. The adapter checks the host. If something is missing, the run ends
   here without a score.
3. **Build.** The submission is copied and built from scratch without network access.
4. **Exercise.** The adapter deploys the system, sends requests, injects faults and records what happens, for each seed and case
   of the profile.
5. **Compare.** If the submission is eligible, the supervisor runs the reference solution in the same way and compares the
   metrics.
6. **Decide.** The supervisor confronts the adapter's verdicts with its own observations, applies the
   [scoring rules](scoring.md), writes the results and removes leftovers.

## Reproducibility

- **Images.** Agent images, grader images and runtime images are referenced by SHA-256 digest.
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
| Grader | The grader image | Untrusted code running with the grader's privileges |

**Agent run.** The build contexts in `environment/` contain only public material, and the
[offline checks](../tools/tests/test_isolation.py) verify this for every task. The repository cannot enforce network, mount and
credential rules on your platform. See [Run the agent](evaluation.md#run-the-agent).

**System under test.** Everything the submission provides counts as untrusted, including its build scripts, self-tests, SDKs and
operator tools. Adapters run these programs in containers of their own. Six tasks (S5, S8, S9, S13, X2, X5) use the shared
[sandbox launcher](../tools/inputs/shared/grader/cb_sandbox.py), which starts programs as an unprivileged user in separate mount and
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
