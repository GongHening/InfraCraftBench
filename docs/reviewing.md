# Reviewing task changes

This guide is for reviewers of pull requests that add or change a task. The criteria are in the
[task guidelines](task-guidelines.md). This page suggests an order and points at what tends to go wrong.

## Suggested review order

1. **Read `instruction.md` and the documents in `environment/`.** Do this first, before you know the answer. Write down what you
   would check and compare it with the grader later.
2. **Look at the automated check.** The [offline workflow](../.github/workflows/offline.yml) runs `bash tools/check-offline` on each
   pull request. It verifies digests, material consistency, scoring logic and unit tests. It does not build images or grade anything.
3. **Read `tests/`.** Match each required check with a requirement the agent can read. Look for verdicts that trust the
   submission.
4. **Read `solution/`.** It should solve the problem in general, without knowledge of seeds, requests or fault times.
5. **Check `environment/`.** Look for leaks: test names, hints in comments, expected values, history that names the defect.
6. **Check `task.toml`.** Budgets, host requirements and the profile name must match reality and the table in the main README.
7. **Ask for grading evidence.** The offline checks cannot replace a real run. See below.

## What evidence to ask for

| Change | Evidence |
| --- | --- |
| New task | The reference passes alone and as a submission. Defective variants fail the intended checks |
| Checks, thresholds, seeds or grader code | A new reference run with an image built from the change, and an explanation of whose results may change |
| Reference solution | A new reference run |
| Starter code or task documents | Confirmation that the reference still applies, with recomputed digests |
| Host requirements | A run on a host with the stated resources |
| Documentation only | None. The pull request should say that nothing was graded again |

For a run, ask for `result.json` and the receipt as an attachment or link. They do not belong in the repository.

## Questions to answer

- Would the instruction alone let you write the same tests?
- Is it hard, or just long?
- Can a submission pass without doing the work? Can it read or change something it should not?
- What does the grader do when the submission crashes, hangs, floods the log or leaves processes behind?
- Would the verdict be the same on a slower host, or on the second run?
- Does a failure message tell a maintainer what happened?

## Effect on existing results

State in the review how a change affects results that were already published:

| What changes | Consequence |
| --- | --- |
| Task statement, starter code or agent image | Run the agent again, unless only wording changed and the meaning is the same |
| Checks, seeds, thresholds or grader code | New profile version and grader image. Grade saved submissions again |
| `tests/rubric.json` of a task | The grader image of that task has to be rebuilt, and its earlier results no longer verify. Grade saved submissions again |
| `grader/ranking.json` or other host-side ranking code | Summarize saved results again |
| Maintainer documentation | None |

## Before you approve

- [ ] Every required check maps to a documented requirement
- [ ] You tried to think of a shortcut, and the grader catches it
- [ ] Digests, profile name, README table and rubric agree
- [ ] An image registration in `task.toml` that no longer matches the source has been removed or replaced
- [ ] The description says what changed, what was run, and what was not
