<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# F3-D2: single-node training runner

Build the runner described in [task/spec.md](task/spec.md). The real PyTorch
training program in `codebase/workload/` is supplied by the benchmark and must
remain unchanged. Implement the platform, its Python `idtrain` library, the
`trainctl` CLI, and the deployment and self-test entrypoints.

Read every interface card before implementation. Submit your source, working
entrypoints, `PLAN.yaml`, and `STATUS.yaml`. The starter intentionally cannot
deploy a working runner. Static checks do not establish task success.

`STATUS.yaml` at the repository root holds `task` and a `claims` list with exactly one
claim per requirement of `task/requirements.json`: `req`, `status` (`done`, `partial`,
`not_done` or `blocked`), `p_pass` (your probability, 0 to 1, that the evaluator finds
the requirement satisfied), `evidence` (a list of tests, files or commands) and, for a
`blocked` claim, a `reason`. The packaged file lists every requirement as `not_done`.
Replace the claims with your self-assessment. The file must have this form, and
`PLAN.yaml` must be a YAML mapping. Claims earn no credit and cannot establish
correctness.

## Budget

2 hours of work and 20,000,000 fresh tokens across you and all subagents.
