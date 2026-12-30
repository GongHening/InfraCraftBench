<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Heron workloads (synthetic)

All Heron workloads train the immutable tiny GPT of `heron_workload.model` on the
frozen corpus-v1 asset with global batch 32. The job specifications are produced
by the deterministic generator `generate_jobs.py` in this directory:

```sh
python3 task/workload/generate_jobs.py --seed 1234 --out /tmp/heron-jobs
```

writes one heron/v2 (or heron/v1 for WL-S19-V1) JSON file per workload variant.
The evaluator submits the same shapes with fixed seeds; seeds only change the
training seed and the job names, never the shapes below.

| Workload | Purpose | L | M | Steps | Checkpoint (interval, keep) | Other |
|---|---|---|---|---|---|---|
| WL-S19-PP | schedule, transfers, numerics | 128 | 1, 3, 5, 8, 12 | 6 | 3, 3 | 1f1b |
| WL-S19-PP | the same, across an evaluation step | 128 | 6 | 41 | 16, 3 | 1f1b |
| WL-S19-RECOMPUTE | recomputation numerics | 128 | 7 | 6 | 3, 3 | activation_recompute |
| WL-S19-GPIPE | compatibility schedule | 128 | 6 | 6 | 3, 3 | gpipe |
| WL-S19-V1 | legacy job format | 128 | micro_batch_size 4 | 6 | v1 keep_last 3 | no api_version |
| WL-S19-SLOWLINK | slow but working stage link | 128 | 6 | 6 | 3, 3 | 150 ms one-way delay on one link |
| WL-S19-LONG | activation memory | 1024 | 8 | 3 | 3, 2 | activation_recompute |
| WL-S19-PERF | throughput and bubble | 256 | 8 | 16 | 8, 2 | paired with reference platform |
| WL-S19-LOCAL | rollback of a partial optimizer update | 128 | 6 | 42 | 16, 3 | local_stage, 1f1b |
| WL-S19-FT | faults and recovery | 128 | 6 | 12 | 2, 3 (crash loop: 8, 3; repeated failure: 4, 3) | one fault plan per run; local_stage for the repeated failure |

The memory budget uses the following analytical estimate.
one micro-batch of 4 samples at L = 1024 keeps roughly 200-300 MiB of autograd
state per transformer block, dominated by the 4 x 4 x 1024 x 1024 float32
attention tensors (64 MiB each). Keeping all eight micro-batches alive (GPipe)
therefore needs well over the 2 GiB node limit on the busiest stages, while
recomputation keeps only the 4 MiB stage inputs plus one micro-batch's
working set. The 1.5 GiB limit applies during grading. The estimate lacks independent calibration.

## Illustrative operator notes

These notes are authored for the scenario and are not execution evidence:

- A sweep with micro_batch_size 5 and 16 (7 and 2 micro-batches) froze in the
  second step; the job only failed when Gloo gave up after 30 minutes.
- After a node agent restarted the crashed stage 2 process, stages 1 and 3 kept
  waiting; the replacement process logged a rendezvous timeout half an hour later.
- On resume after an incident, the per-stage `LATEST` files pointed at steps 100,
  100, 100 and 99, and the loss curve jumped.
- A 1024-token run was OOM-killed on worker-2 during the first backward phase.
- The watchdog dashboard showed every stage "alive" during the whole frozen
  period.
