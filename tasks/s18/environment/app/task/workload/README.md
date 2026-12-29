<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Synthetic evaluation workload

The workload is the immutable OspreyLM training script driven through the job
API. Nothing here is production telemetry; the job mix is synthetic and was
written for this task.

* `jobgen.py` deterministically prints the job submissions and scripted actions
  of the public plan (`../faults/plans.json`) for a given seed:
  `python3 jobgen.py --seed 1`. Development seeds 1, 2 and 3 are public; the
  evaluator uses its own seeds with the same templates.
* `sizes.json` lists the per-configuration state sizes that follow from
  flat-layout.md (bytes of one float32 copy of the canonical vector and shard
  sizes per world size). They are derived values, not measurements.

The corpus (`/datasets/corpus-v1`) is a fixed synthetic set of uniformly drawn
token IDs with 8192 training and 4096 evaluation samples of 129 tokens
(`../interfaces/environment.md`). It is installed in the work environment and is
not part of this repository.
