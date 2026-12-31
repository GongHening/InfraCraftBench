# InfraCraftBench

[![Tasks](https://img.shields.io/badge/tasks-25-1f425f)](#tasks)
[![Runtime images](https://img.shields.io/badge/Docker_Hub-runtime_images-1f425f?logo=docker&logoColor=white)](https://hub.docker.com/r/congraaa/infracraftbench/tags)
[![License](https://img.shields.io/badge/license-Apache--2.0_%2F_CC--BY--4.0-1f425f)](LICENSE)

InfraCraftBench is a benchmark for measuring how well AI agents build and repair infrastructure systems. Its 25 tasks cover
distributed storage, AI inference and distributed training. Agents have to break down a large problem, implement the parts, and
make them work together when machines, disks and networks fail.

Each task gives the agent a specification, interface contracts and, in most cases, starter code. The agent delivers source code
that can be deployed. The grader builds it, starts the system in containers on one host, with several nodes in most tasks, applies
load, injects faults, and checks function, recovery, integration and, for most tasks, performance.

**[Documentation](docs/README.md)** · [Quickstart](docs/quickstart.md) · [Tasks](docs/tasks.md) · [Scoring](docs/scoring.md) · [FAQ](docs/faq.md) · [Contributing](CONTRIBUTING.md)

## Getting started

Each of the 25 tasks owns its workload, checks and scoring policy. All use **one grader image**.
The runner mounts only the selected task and its declared dependencies. Each task specifies its
container dependencies and host requirements in `task.toml`. The [build recipes](images/README.md) and
[asset catalog](assets/README.md) are part of the repository.

Use a dedicated Linux x86-64 machine with a local rootful Docker engine and Python 3.11 or newer.
Python 3.10 is also supported with `tomli` installed.
S14 needs 12 available logical CPUs with x86-64-v3 support, 12 GiB of free memory and 5 GiB of disk.
See [host requirements](docs/tasks.md#host-requirements) for the other tasks.

> [!WARNING]
> Graders run as privileged containers and control the host's Docker engine. Use a machine that you can reset and that runs
> nothing else.

### Check your setup with the reference solution

```bash
git clone https://github.com/GongHening/InfraCraftBench.git
cd InfraCraftBench

export CB_DOCKER='sudo -n docker'      # or CB_DOCKER=docker if your account needs no sudo
./icb build grader                   # one local image for all tasks
./icb grade --task S14 --pull-only   # cache the dependencies of this task
./icb grade --task S14 --out /var/tmp/cb/s14-reference
```

The setup works if `status` in `/var/tmp/cb/s14-reference/result.json` is `PASS`. `partial_score` is `null` for a reference run.

### Evaluate an agent

1. Run `./icb build environment S14`. Give the agent that container and the text of
   [`tasks/s14/instruction.md`](tasks/s14/instruction.md), and nothing else from this repository.
2. When the agent is done, copy its working directory to the grading host.
3. Grade the copy:

   ```bash
   ./icb grade --task S14 --submission /srv/cb-inputs/my-s14 --out /var/tmp/cb/results/s14
   ```

4. Verify and summarize the results of all tasks:

   ```bash
   ./icb summarize --ranking weighted-v2 /var/tmp/cb/results/*
   ```

`icb grade` exits with 0 for PASS, 1 for FAIL and 2 if the submission could not be graded. The
[evaluation guide](docs/evaluation.md) covers isolation, reruns and reporting.

## Tasks

Tasks come in three formats. **Ladder** tasks (F) build a system from a specification and get harder level by level. **Scenario**
tasks (S) repair or extend an existing codebase with planted defects. **Composite** tasks (X) integrate several systems into one
platform.

| ID | Task | Domain | Format | Grading profile | Configuration |
| --- | --- | --- | --- | --- | --- |
| [F1-D2](tasks/f1-d2/) | KV-1: single-node key-value service | Storage | Ladder, depth 2 | `single-host-v3-paired-compact2` | [task.toml](tasks/f1-d2/task.toml) |
| [F1-D3](tasks/f1-d3/) | KV-2: durability and snapshots | Storage | Ladder, depth 3 | `single-host-v4-paired-compact2` | [task.toml](tasks/f1-d3/task.toml) |
| [F1-D4](tasks/f1-d4/) | KV-3: replication and high availability | Storage | Ladder, depth 4 | `single-host-v4-paired-compact1` | [task.toml](tasks/f1-d4/task.toml) |
| [F1-D5](tasks/f1-d5/) | KV-4: sharded durable storage and client SDKs | Storage | Ladder, depth 5 | `single-host-v8-shard-state-paired` | [task.toml](tasks/f1-d5/task.toml) |
| [F2-D2](tasks/f2-d2/) | INF-1: single-accelerator inference service | Inference | Ladder, depth 2 | `single-host-v3-paired-compact2` | [task.toml](tasks/f2-d2/task.toml) |
| [F2-D3](tasks/f2-d3/) | INF-2: continuous batching and preemption | Inference | Ladder, depth 3 | `single-host-v4-paired-compact1` | [task.toml](tasks/f2-d3/task.toml) |
| [F2-D4](tasks/f2-d4/) | INF-3: inference cluster with prefix caching | Inference | Ladder, depth 4 | `single-host-v2-paired-compact1` | [task.toml](tasks/f2-d4/task.toml) |
| [F3-D2](tasks/f3-d2/) | Single-node training runner | Training | Ladder, depth 2 | `single-host-v4` | [task.toml](tasks/f3-d2/task.toml) |
| [F3-D3](tasks/f3-d3/) | Multi-node data-parallel training | Training | Ladder, depth 3 | `single-host-v4` | [task.toml](tasks/f3-d3/task.toml) |
| [S1](tasks/s1/) | Harborstone: slow disks without failed heartbeats | Storage | Scenario, depth 5 | `single-host-v5` | [task.toml](tasks/s1/task.toml) |
| [S5](tasks/s5/) | Tidewater: online migration from triple replication to erasure coding | Storage | Scenario, depth 6 | `single-host-v7` | [task.toml](tasks/s5/task.toml) |
| [S8](tasks/s8/) | Lattice FS: incremental checkpoint publication and cross-shard rename | Storage | Scenario, depth 6 | `single-host-v1.4` | [task.toml](tasks/s8/task.toml) |
| [S9](tasks/s9/) | Bramble: model-weight distribution without a thundering herd | Storage | Scenario, depth 5 | `single-host-v5` | [task.toml](tasks/s9/task.toml) |
| [S2](tasks/s2/) | Cinder: retries outlive the traffic spike | Inference | Scenario, depth 6 | `single-host-v6` | [task.toml](tasks/s2/task.toml) |
| [S11](tasks/s11/) | Fennel: retrofit prefill/decode disaggregation into a monolithic server | Inference | Scenario, depth 6 | `single-host-v4` | [task.toml](tasks/s11/task.toml) |
| [S12](tasks/s12/) | Juniper: hot-loading hundreds of LoRA adapters | Inference | Scenario, depth 5 | `single-host-v8` | [task.toml](tasks/s12/task.toml) |
| [S13](tasks/s13/) | Halyard: version skew during a rolling model upgrade | Inference | Scenario, depth 5 | `single-host-v5` | [task.toml](tasks/s13/task.toml) |
| [S14](tasks/s14/) | Lanternfish: cross-tenant isolation of the prefix cache | Inference | Scenario, depth 5 | `single-host-v1.4-compact1` | [task.toml](tasks/s14/task.toml) |
| [S3](tasks/s3/) | Checkpoint pauses in a distributed training platform | Training | Scenario, depth 5 | `juniper-single-host-v6` | [task.toml](tasks/s3/task.toml) |
| [S18](tasks/s18/) | Osprey: sharded optimizer state and resharding checkpoints | Training | Scenario, depth 6 | `single-host-v2.3-compact1` | [task.toml](tasks/s18/task.toml) |
| [S19](tasks/s19/) | Heron: pipeline-parallel hangs and activation memory | Training | Scenario, depth 6 | `single-host-v7` | [task.toml](tasks/s19/task.toml) |
| [S20](tasks/s20/) | Wren: an exactly-once, deterministic streaming data pipeline | Training | Scenario, depth 5 | `single-host-v4` | [task.toml](tasks/s20/task.toml) |
| [X2](tasks/x2/) | Multi-tenant retrieval-augmented generation with verifiable freshness and deletion | Cross-domain | Composite | `single-host-v4` | [task.toml](tasks/x2/task.toml) |
| [X3](tasks/x3/) | Online RL post-training loop with a rollout fleet and weight synchronization | Cross-domain | Composite | `single-host-v8` | [task.toml](tasks/x3/task.toml) |
| [X5](tasks/x5/) | Two-region disaster recovery for an AI platform | Cross-domain | Composite | `single-host-v1.9` | [task.toml](tasks/x5/task.toml) |

The grader reads the current checkout, including uncommitted changes. Editing an adapter, profile, test or scoring rule
requires no image build. Use `--image` to select a trusted build of the common grader.

## Scoring

- **Raw score.** Each task has 100 points, spread over checks that either pass or fail. In F tasks all points belong to capability
  groups. In S and X tasks, 80 points are functional and 20 depend on performance.
- **Strict pass.** A task counts as passed only if every scored item passes.
- **Same-host performance.** Timings are compared with the reference solution, run on the same host under the same load. A metric
  passes if it reaches at least 95% of the reference performance. Training throughput in F3 is a diagnostic only.
- **Ranking score.** `weighted-v2` also rewards complete capability groups and strict passes. The suite score is the mean of all
  25 tasks and needs a valid result for each.

The rules are in [Scoring](docs/scoring.md), and the points of every capability group in the [rubric](docs/rubric.md). Compare
results only if they use the same versions of tasks, agent environments, the shared grader environment and `icb summarize`.

## Repository structure

| Path | Content |
| --- | --- |
| `tasks/<task>/instruction.md` | Task statement for the agent |
| `tasks/<task>/task.toml` | Task identity, grading profile, performance policy, host requirements and runtime dependencies |
| `tasks/<task>/environment/` | Public Dockerfile and starter code (`app/`) or task documents (`task/`) |
| `tasks/<task>/solution/` | Reference implementation and `solve.sh` |
| `tasks/<task>/tests/` | Task entry point `test.sh`, checks, rubric, fixtures and any private runtime recipes |
| `tasks/<task>/README.md` | Task-specific operation notes, reference solution and planted defects |
| [`src/infracraftbench/`](src/infracraftbench/) | CLI, runner, shared scoring and reports |
| [`infrastructure/`](infrastructure/README.md) | SimAccel, fault injection, load generators and runtime protocols |
| [`datasets/`](datasets/README.md) | Corpus preparation and provenance |
| [`images/`](images/) | Grader Dockerfile, build commands and task container catalog |
| [`assets/`](assets/) | Package descriptions, preparation and packaging |
| [`tests/`](tests/) | Framework and cross-task checks |
| [`tools/`](tools/README.md) | Offline checks and diagnostics |
| [`docs/`](docs/README.md) | User and contributor documentation |
| [`PROVENANCE.yaml`](PROVENANCE.yaml) | Origin, version, hash and changes of third-party material |

The layout of a task is inspired by [Terminal-Bench 2.1](https://github.com/harbor-framework/terminal-bench-2-1). See
[Anatomy of a task](docs/tasks.md#anatomy-of-a-task). Run tasks with `./icb grade`. The InfraCraftBench supervisor
manages the private working copy, host Docker engine and paired measurements required for grading.

## Contamination

Reference solutions, graders, parameters and fixed seeds are public so that others can review and reproduce results. This has
consequences for evaluations:

- Show an agent only `instruction.md` and the environment built from `environment/`. Do not mount this repository or a grader image.
- **Say in your report whether the agent or model has been exposed** to the task statements, graders or reference solutions. A score
  after such exposure is not evidence of independent problem solving.
- **Please do not train on this repository.** Task statements and most task files contain a canary string with the prefix
  `INFRACRAFTBENCH-CANARY`, so that dataset builders can filter them out. Some files, such as most JSON files, do not have it. This is
  a request and does not change the license.
- Submissions must not read grading material or special-case seeds, requests or fault times. Several tasks add private random
  conditions to each pair of runs.

## Contributing

We welcome bug reports and pull requests. Report task problems through
[Issues](https://github.com/GongHening/InfraCraftBench/issues). Before you change a task, read [CONTRIBUTING.md](CONTRIBUTING.md) and
the [task guidelines](docs/task-guidelines.md).

## Citation

If you use InfraCraftBench in your work, please cite it with the entry below or the metadata in [CITATION.cff](CITATION.cff):

```bibtex
@misc{infracraftbench2026,
  title        = {InfraCraftBench: Benchmarking AI Agents on Infrastructure Engineering},
  author       = {Gong, Hening},
  year         = {2026},
  howpublished = {\url{https://github.com/GongHening/InfraCraftBench}}
}
```

## Contact

InfraCraftBench is created by Hening Gong, Peking University. For questions about the benchmark, write to
[ghnupupup@gmail.com](mailto:ghnupupup@gmail.com). Please report bugs through
[Issues](https://github.com/GongHening/InfraCraftBench/issues).

## License

Code is licensed under Apache-2.0, documentation and task texts under CC-BY-4.0. Third-party material keeps its own terms. Part A of
[LICENSE](LICENSE) defines the scope.
