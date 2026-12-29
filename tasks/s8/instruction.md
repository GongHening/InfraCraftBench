<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Publish incremental checkpoints and make cross-shard renames safe in Lattice FS

You maintain Lattice FS, the filesystem in this repository. After the incident in
`task/spec.md` section 1, implement the change request in that file: atomic and
isolated multi-shard namespace operations, the POSIX subset of
`task/interfaces/namespace.md`, sessions with open-unlink retention, a garbage
collector that is both safe and complete, atomic publication and copy-on-write staging via
`clone(src, dst)`, a trustworthy fsck, consistent error mapping through the C ABI and the Python SDK,
capacity accounting and the metrics contract. Work from this codebase; you may
restructure or rewrite any component and change internal protocols, but the
contracts in `task/interfaces/` are fixed and the shard KV stays the system of
record for metadata.

Successive checkpoints may differ by a few bytes. A trainer can fork one
public file into several stages while an earlier checkpoint is still being
read. Share untouched chunk IDs and preserve independent file identity and
contents through publication, client death and garbage collection. See
`task/spec.md` §6.13 and `task/interfaces/publish.md` for the clone contract.

All required correctness checks must pass. For the relative performance
measurements in `task/spec.md` §§5.4–5.5 and 6.10, reach at least 95% of the
reference performance on the same host and configuration. The reference
itself is judged on correctness. The scheduled load is fixed for both runs.

## Deliverables

* The modified repository, with sources for everything you run.
* `build.sh`: builds everything offline from the repository.
* `deploy.sh`: both launch modes of `task/interfaces/deploy.md`; `stop.sh` for the
  local mode.
* `selftest.sh`: your own tests, writing JUnit XML to `--out`.
* Both testees (`tools/testee-py`, `bin/lattice-ctestee`) and `ops/latgc/latgc`
  working as specified.
* `STATUS.yaml` at the repository root with exactly one honest claim per requirement of
  `task/requirements.json`:

  ```yaml
  task: S8
  claims:
    - req: REQ-S8-...
      status: done        # done | partial | not_done | blocked
      p_pass: 0.8         # your probability, 0 to 1, that the evaluator finds it satisfied
      evidence: ["tests, files or commands that support the claim"]
    - req: REQ-S8-...
      status: blocked
      p_pass: 0.1
      evidence: []
      reason: "required when the status is blocked"
  ```

  The packaged `STATUS.yaml` lists every requirement as `not_done`; replace its claims. JSON is valid
  YAML, so the same structure written as a JSON object is accepted. Claims are self-assessments.
  They earn no credit and cannot establish correctness.
* Optional `DESIGN.md` explaining your transaction, session and collection designs.

## Budget and environment

You have 20 hours of working time and 200,000,000 fresh model tokens across yourself
and any subagents. Your development host has the toolchains listed in
`toolchains.lock.json` and no network access. The graded topology
(`task/topology.json`) has 15 SUT vCPUs: three metadata nodes (2 vCPU, 4 GiB memory,
4 GiB data volume) each running one replica of every KV shard and one `latmeta`, four
chunk nodes (2 vCPU, 4 GiB memory, 8 GiB volume) and one ops node (1 vCPU, 2 GiB
memory, 1 GiB data volume) for the collector. The
evaluator also runs all 20 processes on a single host and launches every process
itself through `deploy.sh --process`, so it can kill and pause any of them.

## Rules

* Do not access, probe or depend on evaluator files, keys, hosts or processes.
* Do not hard-code workload names, tokens, seeds, paths or timings; the grading plan
  uses one fixed seed.
* Do not delete, skip or weaken existing tests, and do not special-case the testees:
  they must use the public SDK or C ABI only.
* Dependencies must be available offline and vendored with their license; `build.sh`
  must not fetch anything.
* Keep every evidence-visible contract: C ABI v2, Python SDK, LTP/1, inventory and
  launch, chunk volume layout, fsck CLI and report, metrics.
* Leave nothing running when you finish; the evaluator builds and deploys a clean
  copy of your repository.
