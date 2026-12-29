<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# F3-D3: multi-node data-parallel training

Build the distributed platform described in [task/spec.md](task/spec.md). The real PyTorch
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
Replace the claims with your self-assessment. Claims earn no credit and cannot
establish correctness.

## Budget

4 hours of work and 40,000,000 fresh tokens across you and all subagents.

## Single-host grading

Preserve these interfaces, which the evaluator observes from outside your
processes. The cards in `task/interfaces/` define them in full.

- The controller keeps one row per accepted job in the SQLite table `jobs` of
  `/data/state/jobs.db`.
- The controller starts each rank with an HTTP request to the path `/launch` on
  the worker's advertised `api_url` port. Rank r runs on `worker-r`.
- Rank zero, on `worker-0`, writes every shared checkpoint file. It stages a
  checkpoint in `/shared/ckpt/<job_id>/.staging-<step>-<attempt_id>/` and publishes
  it by renaming that directory to `<step>`. Names starting with `.staging-` or
  ending in `.tmp` count as incomplete artifacts.

Another layout or launch path can leave a check without the evidence it needs,
and that check then earns no credit.

Each node has 4 GiB at `/data`, and the shared volume has 2 GiB. The frozen
workload is mounted under `/opt/idd/train` at grading time. Its copy in the
starter is `codebase/workload/`.
