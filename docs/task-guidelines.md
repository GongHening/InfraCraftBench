# Task guidelines

These guidelines describe what we look for in a new task or a change to an existing one. An InfraCraftBench task must be:

1. **Verifiable.** A program can tell a correct system from an incorrect one, reliably and repeatedly.
2. **Well specified.** Everything the grader checks follows from documents the agent can read.
3. **Solvable.** A reference solution passes every required check within the published host requirements.
4. **Difficult for a good reason.** The challenge is in system design, integration and failure handling.
5. **Realistic.** An infrastructure team could plausibly face this problem.
6. **Graded by outcome.** Checks observe the behavior of the running system, not the way it was written.

## Verifiable

Observe the system from outside: responses, durable files, device records, container events, independent replay. Never base a
verdict on what a submission reports about itself.

- Injected faults must be confirmed. If a process was supposed to die, record that it did.
- Give every check an ID and make it test one capability, so that a failure means something.
- Rerunning the grader on the same correct system must give the same verdicts. If a check depends on timing, compare with the
  reference on the same host rather than with a constant.
- Decide in advance what missing evidence means. For a submission it is a failure. For the reference it invalidates the run.

## Well specified

Two engineers who read the task independently should write graders that accept the same systems.

- State requirements in `task/`, with IDs and a level such as MUST or SHOULD. Only MUST requirements may become required checks.
- Put everything the grader depends on into interface documents: ports, paths, environment variables, file layouts, commands,
  timeouts.
- Do not reveal causes. A scenario describes symptoms and required behavior. Finding the defect is part of the task.
- Say which rules win when documents overlap, for example when single-host grading adjusts a value of the specification.

## Solvable

Provide the reference as source in `solution/`. Run it through the normal entry point, `./icb grade --task ID --out DIR` without `--submission`, on a
host with the documented resources. Also grade it as a submission: the paired comparison must work with two equal systems.

## Difficult for a good reason

Good sources of difficulty are concurrency, partial failure, recovery, consistency across components, and compatibility with
existing clients and data. Poor ones are obscure facts, long lists of formatting rules, or sheer volume.

For ladder tasks, each level should add a new kind of problem and keep the earlier requirements. For scenario tasks, plant defects
that interact across component boundaries and that a passing public test does not reveal.

## Realistic

Use the components, protocols and operational constraints that a real system would have. When something has to be simulated, such as
an accelerator or a slow disk, document how it behaves and keep that behavior consistent. Label invented incidents and numbers as
authored scenarios.

## Graded by outcome

Let agents restructure code and choose languages as long as the external contracts hold. Restrict the approach only where it protects
the measurement, for example by keeping a supplied training program unchanged.

## Resistant to shortcuts

Assume that the agent is capable and will find whatever is easier than solving the task.

- Keep tests, reference solutions and hidden markers out of `environment/`.
- Do not let submitted code reach management interfaces, expected results or evidence files.
- Vary private conditions where a submission could otherwise recognize a workload.
- Try to cheat yourself: hard-code outputs, skip work, forge metrics, leave processes behind. Add a regression test for each
  weakness you close.

## Cover the parts that break

At least one incorrect system should fail each required check, and for the reason the check names. Write unit tests in `tests/` that
feed the verdict code with correct and defective observations. `tools/check-offline` discovers files named `test_*.py`.

## Checklist

- [ ] `instruction.md` is complete and starts with the public canary
- [ ] `task.toml` has metadata, the profile name and honest host requirements
- [ ] The base images are available and the submission builds offline
- [ ] `profile.json` lists every check, seed and coverage rule, and `[runtime]` in `task.toml` selects the required images and assets
- [ ] `tests/rubric.json` gives every required check a group and points, and `src/infracraftbench/reporting/ranking.json` weights each group
- [ ] The reference passes on a clean host, alone and as a submission
- [ ] Known defective variants fail the intended checks
- [ ] `README.md` explains grading, planted defects and the reference solution to maintainers
- [ ] `bash tools/check-offline` passes

[CONTRIBUTING.md](../CONTRIBUTING.md) explains which files have to change together. [Reviewing](reviewing.md) shows how a reviewer
will look at the result.
