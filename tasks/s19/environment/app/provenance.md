<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Provenance

Heron, its incident notes, component names, code and numbers are original
synthetic material written for this benchmark task. The repository is not
derived from any real project, organization or incident, and there is no
fabricated commit history.

Public, general techniques that the scenario refers to:

- Fill-drain pipeline schedules with micro-batching, as described in Y. Huang et
  al., "GPipe: Efficient Training of Giant Neural Networks using Pipeline
  Parallelism", NeurIPS 2019.
- One-forward-one-backward pipeline schedules with a flush at the end of each
  step, as described for PipeDream-Flush in D. Narayanan et al., "Memory-Efficient
  Pipeline-Parallel DNN Training", ICML 2021, and in the Megatron-LM pipeline
  literature.
- Activation recomputation (gradient checkpointing), as in T. Chen et al.,
  "Training Deep Nets with Sublinear Memory Cost", 2016.

Only these widely known ideas are used; no source code, text or figures from
those works or their implementations is reproduced. The task's canonical 1F1B
operation order, numerical rules and contracts are defined independently in
`task/`. The model, sampler, numerical conventions and shard codec follow the
InfraCraftBench F3 training family conventions and are written for this task.

Realism limits: the system is compact (a few thousand lines in Python, Go and
C++) compared with production trainers; it runs a tiny CPU model; the incident
timeline in `task/workload/README.md` is illustrative, not measured; thresholds
are provisional. The maintainer README records subsequent evaluation of the
separate reference implementation.
