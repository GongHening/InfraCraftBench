# Tasks

InfraCraftBench has 25 tasks in three domains and three formats. This page helps you choose tasks and shows how a task is
built. The task table with links to each configuration is in the [main README](../README.md#tasks).

## Domains

| Domain | Tasks | What agents work on |
| --- | --- | --- |
| Storage | F1-D2 to F1-D5, S1, S5, S8, S9 | Durable key-value stores, consensus and sharding, erasure coding, distributed file systems, weight distribution |
| Inference | F2-D2 to F2-D4, S2, S11, S12, S13, S14 | OpenAI-compatible serving, batching and preemption, prefix caches, prefill/decode disaggregation, adapters, rolling upgrades |
| Training | F3-D2, F3-D3, S3, S18, S19, S20 | Job runners, data parallelism, checkpoints, sharded optimizer state, pipeline parallelism, data pipelines |
| Cross-domain | X2, X3, X5 | Platforms that combine several of the above |

Inference tasks run on SimAccel, a simulated accelerator that holds weights and KV caches and executes batches with modeled
timing. No GPU is needed. Training tasks run real PyTorch on CPUs.

## Formats

- **Ladder (F).** Build a system from a specification. Within a family, each level keeps the earlier requirements and adds new
  ones, so results show how far up an agent gets. Storage goes from D2 to D5, inference from D2 to D4, training from D2 to D3.
- **Scenario (S).** Repair or extend an existing multi-component codebase with planted defects. The agent has to find causes that
  cross component boundaries while clients and stored data keep working.
- **Composite (X).** Build a platform that integrates several systems.

The *depth* in `task.toml` rates difficulty from 2 to 6. Composite tasks have no rating.

## What each task asks for

| Task | Assignment |
| --- | --- |
| [F1-D2](../tasks/f1-d2/) | Build a single-node, in-memory key-value service |
| [F1-D3](../tasks/f1-d3/) | Make it durable: recovery, snapshots, and faults of power and disk |
| [F1-D4](../tasks/f1-d4/) | Replicate it over three nodes with leader election and membership changes |
| [F1-D5](../tasks/f1-d5/) | Shard it, move data between shards, and provide client SDKs |
| [F2-D2](../tasks/f2-d2/) | Serve one model on one accelerator through a subset of the OpenAI API |
| [F2-D3](../tasks/f2-d3/) | Add continuous batching and preemption on a device with little memory |
| [F2-D4](../tasks/f2-d4/) | Build a cluster with prefix caching, cache-aware routing and API-key tenants |
| [F3-D2](../tasks/f3-d2/) | Build a runner for training jobs with atomic checkpoints and exact resume |
| [F3-D3](../tasks/f3-d3/) | Extend it to data-parallel training on several nodes |
| [S1](../tasks/s1/) | Restore tail latency when a disk is slow but still sends heartbeats |
| [S2](../tasks/s2/) | Stop a retry storm that outlives the traffic spike that caused it |
| [S3](../tasks/s3/) | Remove checkpoint pauses from a training platform without losing consistency |
| [S5](../tasks/s5/) | Move live data from triple replication to erasure coding |
| [S8](../tasks/s8/) | Publish incremental checkpoints and make cross-shard renames atomic |
| [S9](../tasks/s9/) | Distribute model weights to 24 nodes without a thundering herd |
| [S11](../tasks/s11/) | Split a monolithic inference server into prefill and decode pools |
| [S12](../tasks/s12/) | Load and evict hundreds of LoRA adapters on devices with few slots |
| [S13](../tasks/s13/) | Make rolling model upgrades safe against version skew |
| [S14](../tasks/s14/) | Isolate tenants in a shared prefix cache and close a security report |
| [S18](../tasks/s18/) | Shard optimizer state and reshard checkpoints when a job is resized |
| [S19](../tasks/s19/) | Fix hangs and reduce activation memory in pipeline-parallel training |
| [S20](../tasks/s20/) | Make a streaming data pipeline deterministic and exactly-once |
| [X2](../tasks/x2/) | Build multi-tenant retrieval-augmented generation with verifiable freshness and deletion |
| [X3](../tasks/x3/) | Build an online RL post-training loop with rollouts and weight synchronization |
| [X5](../tasks/x5/) | Build disaster recovery for an AI platform across two regions |

## Host requirements

The grading requirements come from `[verifier.host]` in each `task.toml`. A dash indicates an unspecified value.
Some tasks require physical cores. See the comments and `requires` for the exact CPU requirements.

| Task | Depth | Host CPUs | Host memory | Host disk |
| --- | ---: | ---: | ---: | ---: |
| F1-D2 | 2 | 12 | – | – |
| F1-D3 | 3 | 12 | – | – |
| F1-D4 | 4 | 18 | – | – |
| F1-D5 | 5 | – | – | 10 GB |
| F2-D2 | 2 | 12 | – | – |
| F2-D3 | 3 | 8 | – | – |
| F2-D4 | 4 | 14 | 16 GB | 5 GB |
| F3-D2 | 2 | 20 | – | 35 GB |
| F3-D3 | 3 | 20 | – | 40 GB |
| S1 | 5 | 9 | 30 GB | 4 GB |
| S2 | 6 | 40 | 150 GB | 30 GB |
| S3 | 5 | 15 | – | 3 GB |
| S5 | 6 | – | – | 6 GB |
| S8 | 6 | 23 | – | 48 GB |
| S9 | 5 | – | 30 GB | 10 GB |
| S11 | 6 | 20 | – | – |
| S12 | 5 | 16 | – | – |
| S13 | 5 | 8 | – | – |
| S14 | 5 | 12 | 12 GB | 5 GB |
| S18 | 6 | 14 | – | – |
| S19 | 6 | 30 | – | – |
| S20 | 5 | 10 | – | 30 GB |
| X2 | – | 4 | – | 8 GB |
| X3 | – | 16 | 36 GB | 40 GB |
| X5 | – | 36 | – | 80 GB |

Read the whole `[verifier.host]` table before you grade a task for the first time. `kernel` sets a minimum kernel version for some
tasks. `requires` lists other needs, such as FUSE, cgroup v2, free subnets, physical cores, a tmpfs, or free space that the columns
above do not show. For example, F1-D3 needs 6 GiB free on its volume filesystem, S11 needs 12 GiB and S12 needs 16 GiB.

## Anatomy of a task

All tasks use the same public and private boundaries. S14 illustrates the [task directory](../tasks/s14/).

```text
tasks/<id>/
├── README.md                   Maintainer notes
├── task.toml                   Metadata, profile, scoring mode, host and runtime
├── instruction.md              Agent prompt
├── environment/
│   ├── Dockerfile              Agent image
│   └── app/ or task/           Starter tree or public specification
├── solution/
│   ├── solve.sh                Apply the reference solution
│   ├── app/                    Reference files
│   └── deleted.txt             Optional deletions from the starter
└── tests/
    ├── test.sh                 Executable adapter invoked by the supervisor
    ├── profile.json            Seeds, roles, coverage, checks and external inputs
    ├── rubric.json             Groups and binary point values
    ├── performance.json        Where the task measures performance
    ├── runtime/                Task-specific image or tool recipes when needed
    └── ...                     Drivers, evaluators, workloads and fixtures
```

Give the agent only `instruction.md` and the environment built from `environment/`. Six ladder tasks start
from documents under `/task` and work in `/workspace`. F2 supplies Go modules in `vendor/`. The other 19 start from code under `/app`.
The adapter may be a shell program or delegate to a Python driver. Its private interface is
`tests/test.sh --repo CHECKOUT --out DIR [--submission DIR]`. Use `./icb grade --task ID --out DIR`
to run the supervisor, obtain a verified result and preserve paired comparisons.

Each task contains its complete verifier, including checks inherited from earlier ladder levels. A task can be
graded with the runner and its declared dependencies even when no other task directory is present. The
[staging rules](../src/infracraftbench/runner/sources.py) reject paths into `tasks/` in `profile.json` inputs.

- `[verifier].performance` in `task.toml` selects `inline`, `separate` or `none`. Optional `positive_metrics`
  lists metric names or suffix patterns for which a zero observation is invalid.
- A task with `custom_comparison = true` supplies `tests/comparison.py`. Both live scoring and replay load it
  from the checkout. [F1-D5](../tasks/f1-d5/tests/comparison.py) applies a joint rule to paired windows.
- `tests/profile.json` lists the external source files and directories used at grading time. Keep workload
  preparation, test selection, verdicts, diagnostics and their fixtures inside the task.

Each `[runtime]` table selects names from the [image](../images/catalog.toml) and [asset](../assets/catalog.toml)
catalogs. A task can declare a missing interpreter symlink in `[runtime.missing_links]`. The launcher restores
it only in a private copy of the package, leaving caller overrides alone. Task IDs are uppercase in reports and lowercase in paths. The two F3 tasks have no performance policy. Their throughput trials remain independent diagnostics.

This layout requires the InfraCraftBench supervisor and a
local Docker engine. Running the task directory through the Harbor CLI alone cannot reproduce the supervisor's observations.
