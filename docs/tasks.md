# Tasks

InfraCraftBench has 25 tasks in three domains and three formats. This page helps you choose tasks and shows how a task is
built. The task table with the current grader images is in the [main README](../README.md#tasks).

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
- **Composite (X).** Build a platform that integrates several systems, with a budget of 48 hours.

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

## Budgets and host requirements

The agent budget is working time and fresh tokens, summed over the agent and its subagents. Each instruction has the exact wording.
Those of F1-D2 to F1-D4 and F2-D2 to F2-D4, for example, exclude waiting time caused by rate limits of the model provider. Host
figures are for grading and come from `[verifier.host]` in `task.toml`. A dash means that this table has no such key, not that the need
is zero. For several tasks the CPU figure means physical cores, as comments and `requires` in `task.toml` explain. "Reference
run" is the duration of the registered run of the reference solution. A paired grading run takes longer, because the submission
and the reference both run.

| Task | Depth | Agent time | Agent tokens | Host CPUs | Host memory | Host disk | Reference run |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| F1-D2 | 2 | 2 h | 20 M | 12 | – | – | 44 min |
| F1-D3 | 3 | 4 h | 40 M | 12 | – | – | 78 min |
| F1-D4 | 4 | 8 h | 80 M | 18 | – | – | 52 min |
| F1-D5 | 5 | 16 h | 160 M | – | – | 10 GB | 42 min |
| F2-D2 | 2 | 2 h | 20 M | 12 | – | – | 47 min |
| F2-D3 | 3 | 4 h | 40 M | 8 | – | – | 50 min |
| F2-D4 | 4 | 8 h | 80 M | 14 | 16 GB | 5 GB | 79 min |
| F3-D2 | 2 | 2 h | 20 M | 20 | – | 35 GB | 10 min |
| F3-D3 | 3 | 4 h | 40 M | 20 | – | 40 GB | 19 min |
| S1 | 5 | 16 h | 160 M | 9 | 30 GB | 4 GB | 22 min |
| S2 | 6 | 20 h | 200 M | 40 | 150 GB | 30 GB | 33 min |
| S3 | 5 | 12 h | 120 M | 15 | – | 3 GB | 30 min |
| S5 | 6 | 20 h | 200 M | – | – | 6 GB | 23 min |
| S8 | 6 | 20 h | 200 M | 23 | – | 48 GB | 41 min |
| S9 | 5 | 16 h | 160 M | – | 30 GB | 10 GB | 27 min |
| S11 | 6 | 20 h | 200 M | 20 | – | – | 43 min |
| S12 | 5 | 16 h | 160 M | 16 | – | – | 27 min |
| S13 | 5 | 16 h | 160 M | 8 | – | – | 32 min |
| S14 | 5 | 16 h | 160 M | 12 | 12 GB | 5 GB | 12 min |
| S18 | 6 | 20 h | 200 M | 14 | – | – | 40 min |
| S19 | 6 | 20 h | 200 M | 30 | – | – | 45 min |
| S20 | 5 | 16 h | 160 M | 10 | – | 30 GB | 42 min |
| X2 | – | 48 h | 480 M | 4 | – | 8 GB | 14 min |
| X3 | – | 48 h | 480 M | 16 | 36 GB | 40 GB | 38 min |
| X5 | – | 48 h | 480 M | 36 | – | 80 GB | 20 min |

Read the whole `[verifier.host]` table before you grade a task for the first time. `kernel` sets a minimum kernel version for some
tasks. `requires` lists other needs, such as FUSE, cgroup v2, free subnets, physical cores, a tmpfs, or free space that the columns
above do not show (12 GiB for S11 and 16 GiB for S12, for example).

## Anatomy of a task

The layout follows [Terminal-Bench 2.1](https://github.com/harbor-framework/terminal-bench-2-1):

```text
tasks/s14/
├── instruction.md      task statement, the only prompt the agent needs
├── task.toml           metadata, budgets, grading profile, grader image, host requirements
├── environment/        build context of the agent image
│   ├── Dockerfile
│   └── app/            starter code and task documents (task/ in some ladder tasks)
├── solution/
│   ├── solve.sh        puts the reference solution in place
│   └── app/            files the reference adds or changes
├── tests/
│   ├── test.sh         entry point for grading
│   ├── run             the task's adapter, called by the supervisor
│   ├── profile.json    checks, seeds, roles and coverage rules
│   ├── rubric.json     capability groups and their points
│   ├── performance.json  metrics of the same-host comparison (not in F3)
│   └── release.json    digests of the runtime images
└── README.md           maintainer notes: grading details, planted defects, reference solution
```

Only `instruction.md` and `environment/` are for the agent.

Inside the environment, the documents under `task/` usually include `spec.md` (the full specification), a list of requirements with
IDs, and `interfaces/` (the contracts for ports, files, APIs and deployment that the grader relies on). Every task also asks for a
`STATUS.yaml` with the agent's own assessment of each requirement. The claims never earn points, but in many tasks a missing or malformed file fails
a required check.

Task IDs are lower case in directory names (`tasks/f1-d2`) and upper case everywhere else (`F1-D2`).

These tasks are not packaged for the Harbor CLI. Their `test.sh` starts a grader on the host's Docker engine, because a run
needs several containers, networks and fault injection.
