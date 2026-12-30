# Working on InfraCraftBench

These instructions apply to the entire repository. A clean checkout lets an agent understand the task, an evaluator
reproduce a verdict and a maintainer trace each rule to its implementation. Each should be able to work with the
checkout and declared dependencies alone.

## Before editing

- Read [CONTRIBUTING.md](CONTRIBUTING.md) and inspect the working tree, including untracked files. Preserve unrelated
  changes. Integrate incoming changes one task at a time into the current layout. Review shared changes separately.
- For task work, read the [task guidelines](docs/task-guidelines.md), then `instruction.md` and the public environment
  before looking at the grader and solution. Identify what the agent can actually know.
- Keep editorial changes and refactors behavior-preserving. Preserve task meaning, difficulty, public interfaces,
  planted defects, inputs, resource limits, check IDs, evidence requirements, verdicts and scores. If the specification
  and grader disagree and the intended behavior is unclear, report the conflict with paths. Do not silently pick a rule.

## Where changes belong

Use [the task layout](docs/tasks.md#anatomy-of-a-task). Write task IDs as `F1-D4` or `S14` in commands and reports,
and use lowercase directories such as `tasks/f1-d4/`. Paths in the table are relative to a task.

| File or directory | Responsibility |
| --- | --- |
| `instruction.md` | The only task statement. Give the goal, deliverable and links to the public contracts. |
| `environment/` | Agent image with starter code in `app/` or public specifications in `task/`. |
| `task.toml` | Identity, verifier profile, host requirements and logical runtime dependencies. |
| `solution/` | Reference source in `app/`, applied by `solve.sh` with optional removals in `deleted.txt`. |
| `tests/` | The private adapter `test.sh`, workload, evidence collection, checks, fixtures and scoring configuration. |
| `README.md` | How maintainers run and grade the task, how the reference works and where defects are planted. |

- Give the agent only the statement and built environment. Describe symptoms without revealing causes. Keep
  solutions, hidden checks, private seeds and grading evidence out. Never require the statement in a submission.
- Review the reference as assembled on top of the starter tree. A task without starter code needs a complete
  implementation in `solution/app/`. Keep the task README's planted defects in sync with the starter.
- Use [`./icb`](icb) as the public entry point. Keep orchestration, scoring and reporting in
  [`src/infracraftbench/`](src/infracraftbench/), cross-task tests in `tests/` at the root and maintenance tools in
  [`tools/`](tools/README.md). Link from the root README to [the guides](docs/README.md) for details.
- Keep every check, workload, fixture, scoring policy and diagnostic in its task. Never import, copy or mount
  files from another task. Edit F1 and F2 native checks under the task's `tests/native_grader/` and S11
  collectors under `tests/evaluator/driver/`. Keep only reusable equipment and protocols in
  [infrastructure/](infrastructure/README.md). Review its consumers when changing a runtime interface.
- Use the [common grader image](images/grader/Dockerfile) for system packages. Resolve `[runtime]` names through
  [images/catalog.toml](images/catalog.toml) and [assets/catalog.toml](assets/catalog.toml). Declare the external
  sources needed for grading in `tests/profile.json`. Rebuild system dependencies with `./icb build grader` and
  the paired load generator separately with `./icb build loadgen`. Graders write only to output or temporary directories.

## What a clean change looks like

- Write documentation, task text and comments in English. Preserve other languages in test data. Match nearby
  formatting, file modes and naming. Keep diffs focused and avoid unrelated reformatting.
- Give each rule one authoritative home. State its scope, condition, observable outcome and exceptions together.
  Replace obsolete wording in place. Never append a correction that asks readers to disregard an earlier paragraph.
  Link to the definition from summaries. Keep public requirements accessible from inside the agent environment.
  For example, the [F2-D2 interface](tasks/f2-d2/environment/task/interfaces/openai-subset.md) defines which tokens
  count toward `completion_tokens`. The grader's requirement map refers to that rule by ID, `REQ-F2-USG-001`.
- Distinguish pass criteria, workload parameters and diagnostics. Include units, comparison direction and boundary
  behavior where relevant. For a lower-is-better latency metric, write “If the reference measures zero, only a
  measured zero passes. A missing submission measurement fails the comparison.”
- Keep comments that explain an invariant, a failure mode or a design constraint. Remove edit dates, merge notes,
  review transcripts, decision logs, resolved questions and release to-do lists. Apply this rule to
  code, generated headers, hidden metadata, requirement tables and diagnostic messages. Describe real limitations
  explicitly. Label synthetic inputs and uncalibrated measurements accurately.
- Inspect each match before removing historical language. Preserve scenario timelines, deliberate starter clues,
  compatibility fixtures, protocol identifiers, attribution, licenses and [third-party provenance](PROVENANCE.yaml).
  A literal used to derive a seed determines the workload. Renaming it changes the task. Regenerate derived files
  from their sources.
- Use repository-relative links and portable commands. Resolve paths in task instructions from the agent's working
  directory. Derive host paths and CPU assignments at runtime. Keep personal paths, hostnames and machine-specific
  settings out of examples and defaults.
- Keep review notes, handoffs, backups, transcripts, results, receipts and logs outside the checkout. Put change
  history in Git and review discussions. Document resource requirements and timeouts without embedding timings or
  pass counts from individual runs. Exclude build products and caches from commits. Never rely on local Git excludes
  to hide extra files.

## Keep requirements, evidence and scores aligned

1. Trace each required check from a public mandatory requirement through the workload and independent observation to
   the verdict. Confirm that injected faults occurred. Missing submission evidence cannot earn a pass. Protect the
   private conditions shared by paired runs. Add difficulty through realistic interactions and failures within the resource
   budget. Avoid hidden assumptions, tighter machine-speed cutoffs and solutions tailored to fixed cases.
2. Keep `tests/profile.json` checks, seeds, roles and coverage in sync with the adapter and requirement mappings. Each
   required check belongs to exactly one group in `tests/rubric.json`. Diagnostics carry zero points. Map performance
   metrics to their owning checks in `tests/performance.json` where applicable.
3. Keep the [scoring rules](docs/scoring.md) distinct. `binary-v3` determines raw points and strict pass,
   `paired-v2` compares measurements on the same host, and `weighted-v2` ranks submissions. F1 and F2 score
   performance inline. F3 throughput is diagnostic. S and X require all functional gates to pass before the separate
   comparison. Only reference evidence can exempt an optional metric. Use the same scoring code for live runs and
   replay. The [supervisor](docs/harness.md) issues the final result. Adapter reports are intermediate evidence.
4. When checks, verdict rules, seeds or thresholds change, bump the profile in `tests/profile.json`, `[verifier].profile`
   in `task.toml` and the root [task table](README.md#tasks) together. Reconcile affected task documents, host tables,
   check counts, [rubric](docs/rubric.md) and [ranking groups](src/infracraftbench/reporting/ranking.json) against
   their sources. Preserve weights unless a scoring change is requested.
5. Keep mirrored interface files byte-identical. Update affected manifests and digests from the actual inputs.
   Follow [the canary and template rules](CONTRIBUTING.md) for new files and F1-D4. Preserve one placeholder in each
   of its three templates and materialize private values only in the grader's working copy.

## Before handing off

- Inspect staged and unstaged diffs and `git status --short --untracked-files=all`. Check new and deleted paths,
  links, stale identifiers, duplicate rules and missing dependencies. During cleanup, compare the affected profiles,
  rubrics, performance definitions and ranking data before and after the edit.
- Follow the requested validation scope. For static review only, inspect files and diffs without executing project
  code. Otherwise follow [the review guide](docs/reviewing.md). The pre-PR command is `bash tools/check-offline`.
  It covers offline checks and unit tests. Real grading requires a dedicated [grading host](docs/installation.md).
- Use `./icb grade --task S14 --out NEW_DIR` for a reference run, substituting the affected task and a fresh absolute
  output path outside the checkout. Add `--submission DIR` for a submission. For a new task, check the reference
  both ways and confirm defective variants fail the intended checks.
- Explain the effect on earlier results. Rerun the agent for changes to what it must solve or the environment it
  receives. Regrade affected submissions for grading rule changes. For ranking-only changes, use `./icb summarize`
  on saved submission results. Documentation-only edits need no regrading.
- Structure the handoff or pull request under **Scope**, **Effect on results** and **Verification**. Identify the
  affected tasks, commands run, observed outcomes and checks skipped. Link to external evidence if available.
  Follow the [sign-off policy](CONTRIBUTING.md#pull-requests-and-sign-off) when committing.
