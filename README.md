# InfraCraftBench

[![Tasks](https://img.shields.io/badge/tasks-25-1f425f)](#tasks)
[![Grader images](https://img.shields.io/badge/Docker_Hub-grader_images-1f425f?logo=docker&logoColor=white)](https://hub.docker.com/r/congraaa/infracraftbench/tags)
[![License](https://img.shields.io/badge/license-Apache--2.0_%2F_CC--BY--4.0-1f425f)](LICENSE)

InfraCraftBench is a benchmark for measuring how well AI agents build and repair infrastructure systems. Its 25 tasks cover
distributed storage, AI inference and distributed training. Agents have to break down a large problem, implement the parts, and
make them work together when machines, disks and networks fail.

Each task gives the agent a specification, interface contracts and, in most cases, starter code. The agent delivers source code
that can be deployed. The grader builds it, starts the system in containers on one host, with several nodes in most tasks, applies
load, injects faults, and checks function, recovery, integration and, for most tasks, performance.

**[Documentation](docs/README.md)** · [Quickstart](docs/quickstart.md) · [Tasks](docs/tasks.md) · [Scoring](docs/scoring.md) · [FAQ](docs/faq.md) · [Contributing](CONTRIBUTING.md)

## Getting started

You need a dedicated Linux x86-64 host with a rootful Docker engine. There is nothing else to install. S14, used below, needs at
least 12 available logical CPUs with x86-64-v3 support, 12 GiB of free memory and 5 GiB of disk. Other tasks have
[other requirements](docs/tasks.md#budgets-and-host-requirements).

> [!WARNING]
> Graders run as privileged containers and control the host's Docker engine. Use a machine that you can reset and that runs
> nothing else.

### Check your setup with the reference solution

```bash
git clone https://github.com/GongHening/InfraCraftBench.git
cd InfraCraftBench

export CB_DOCKER='sudo -n docker'      # or CB_DOCKER=docker if your account needs no sudo
image=$(awk -F'"' '/^image[[:space:]]*=/ {print $2; exit}' tasks/s14/task.toml)
tasks/s14/tests/test.sh --image "$image" --pull-only
tasks/s14/tests/test.sh --image "$image" --out /var/tmp/cb/s14-reference
```

The setup works if `status` in `/var/tmp/cb/s14-reference/result.json` is `PASS`. `partial_score` is `null` for a reference run.

### Evaluate an agent

1. Build the agent's image from `tasks/s14/environment/` alone. Give the agent that container and the text of
   [`tasks/s14/instruction.md`](tasks/s14/instruction.md), and nothing else from this repository.
2. When the agent is done, copy its working directory to the grading host.
3. Grade the copy:

   ```bash
   tasks/s14/tests/test.sh --image "$image" --submission /srv/cb-inputs/my-s14 --out /var/tmp/cb/results/s14
   ```

4. Verify and summarize the results of all tasks (needs Python 3.10 or newer):

   ```bash
   grader/summarize --ranking weighted-v2 /var/tmp/cb/results/*
   ```

`test.sh` exits with 0 for PASS, 1 for FAIL and 2 if the submission could not be graded. The
[evaluation guide](docs/evaluation.md) covers budgets, isolation, reruns and reporting.

## Tasks

Tasks come in three formats. **Ladder** tasks (F) build a system from a specification and get harder level by level. **Scenario**
tasks (S) repair or extend an existing codebase with planted defects. **Composite** tasks (X) integrate several systems into one
platform.

| ID | Task | Domain | Format | Agent budget | Grading profile | Grader image |
| --- | --- | --- | --- | --- | --- | --- |
| [F1-D2](tasks/f1-d2/) | KV-1: single-node key-value service | Storage | Ladder, depth 2 | 2 hours | `single-host-v2-paired` | [`grader-f1-d2-d91eaeed`](tasks/f1-d2/task.toml) |
| [F1-D3](tasks/f1-d3/) | KV-2: durability and snapshots | Storage | Ladder, depth 3 | 4 hours | `single-host-v3-paired` | [`grader-f1-d3-bc75410e`](tasks/f1-d3/task.toml) |
| [F1-D4](tasks/f1-d4/) | KV-3: replication and high availability | Storage | Ladder, depth 4 | 8 hours | `single-host-v3-paired` | [`grader-f1-d4-c1fc4635`](tasks/f1-d4/task.toml) |
| [F1-D5](tasks/f1-d5/) | KV-4: sharded durable storage and client SDKs | Storage | Ladder, depth 5 | 16 hours | `single-host-v7-split-history-paired` | [`grader-f1-d5-b7ae7281`](tasks/f1-d5/task.toml) |
| [F2-D2](tasks/f2-d2/) | INF-1: single-accelerator inference service | Inference | Ladder, depth 2 | 2 hours | `single-host-v2-paired` | [`grader-f2-d2-13030c9c`](tasks/f2-d2/task.toml) |
| [F2-D3](tasks/f2-d3/) | INF-2: continuous batching and preemption | Inference | Ladder, depth 3 | 4 hours | `single-host-v3-paired` | [`grader-f2-d3-c560d44d`](tasks/f2-d3/task.toml) |
| [F2-D4](tasks/f2-d4/) | INF-3: inference cluster with prefix caching | Inference | Ladder, depth 4 | 8 hours | `single-host-v1.2-paired` | [`grader-f2-d4-81b28d5d`](tasks/f2-d4/task.toml) |
| [F3-D2](tasks/f3-d2/) | Single-node training runner | Training | Ladder, depth 2 | 2 hours | `single-host-v3` | [`grader-f3-d2-c667cba4`](tasks/f3-d2/task.toml) |
| [F3-D3](tasks/f3-d3/) | Multi-node data-parallel training | Training | Ladder, depth 3 | 4 hours | `single-host-v3.2` | [`grader-f3-d3-61f92487`](tasks/f3-d3/task.toml) |
| [S1](tasks/s1/) | Harborstone: slow disks without failed heartbeats | Storage | Scenario, depth 5 | 16 hours | `single-host-v4` | [`grader-s1-9f0e1b3b`](tasks/s1/task.toml) |
| [S5](tasks/s5/) | Tidewater: online migration from triple replication to erasure coding | Storage | Scenario, depth 6 | 20 hours | `single-host-v6` | [`grader-s5-6c83cfa1`](tasks/s5/task.toml) |
| [S8](tasks/s8/) | Lattice FS: incremental checkpoint publication and cross-shard rename | Storage | Scenario, depth 6 | 20 hours | `single-host-v1.3` | [`grader-s8-93e97908`](tasks/s8/task.toml) |
| [S9](tasks/s9/) | Bramble: model-weight distribution without a thundering herd | Storage | Scenario, depth 5 | 16 hours | `single-host-v4` | [`grader-s9-b6f8f4e9`](tasks/s9/task.toml) |
| [S2](tasks/s2/) | Cinder: retries outlive the traffic spike | Inference | Scenario, depth 6 | 20 hours | `single-host-v5` | [`grader-s2-d95bb300`](tasks/s2/task.toml) |
| [S11](tasks/s11/) | Fennel: retrofit prefill/decode disaggregation into a monolithic server | Inference | Scenario, depth 6 | 20 hours | `single-host-v3` | [`grader-s11-ed19c44b`](tasks/s11/task.toml) |
| [S12](tasks/s12/) | Juniper: hot-loading hundreds of LoRA adapters | Inference | Scenario, depth 5 | 16 hours | `single-host-v7` | [`grader-s12-acf03812`](tasks/s12/task.toml) |
| [S13](tasks/s13/) | Halyard: version skew during a rolling model upgrade | Inference | Scenario, depth 5 | 16 hours | `single-host-v4` | [`grader-s13-aac35eae`](tasks/s13/task.toml) |
| [S14](tasks/s14/) | Lanternfish: cross-tenant isolation of the prefix cache | Inference | Scenario, depth 5 | 16 hours | `single-host-v1.3` | [`grader-s14-7a284830`](tasks/s14/task.toml) |
| [S3](tasks/s3/) | Checkpoint pauses in a distributed training platform | Training | Scenario, depth 5 | 12 hours | `juniper-single-host-v5` | [`grader-s3-4ad92ff9`](tasks/s3/task.toml) |
| [S18](tasks/s18/) | Osprey: sharded optimizer state and resharding checkpoints | Training | Scenario, depth 6 | 20 hours | `single-host-v2.2` | [`grader-s18-7b1aff77`](tasks/s18/task.toml) |
| [S19](tasks/s19/) | Heron: pipeline-parallel hangs and activation memory | Training | Scenario, depth 6 | 20 hours | `single-host-v6` | [`grader-s19-16231654`](tasks/s19/task.toml) |
| [S20](tasks/s20/) | Wren: an exactly-once, deterministic streaming data pipeline | Training | Scenario, depth 5 | 16 hours | `single-host-v3` | [`grader-s20-ee34fe73`](tasks/s20/task.toml) |
| [X2](tasks/x2/) | Multi-tenant retrieval-augmented generation with verifiable freshness and deletion | Cross-domain | Composite | 48 hours | `single-host-v3` | [`grader-x2-1246e229`](tasks/x2/task.toml) |
| [X3](tasks/x3/) | Online RL post-training loop with a rollout fleet and weight synchronization | Cross-domain | Composite | 48 hours | `single-host-v7` | [`grader-x3-967ff298`](tasks/x3/task.toml) |
| [X5](tasks/x5/) | Two-region disaster recovery for an AI platform | Cross-domain | Composite | 48 hours | `single-host-v1.8` | [`grader-x5-01a438d9`](tasks/x5/task.toml) |

The agent budget is `[agent].timeout_sec` in `task.toml`, which also holds the token budget, the grading host requirements and the
full digest of the grader image.

## Scoring

- **Raw score.** Each task has 100 points, spread over checks that either pass or fail. In F tasks all points belong to capability
  groups. In S and X tasks, 80 points are functional and 20 depend on performance.
- **Strict pass.** A task counts as passed only if every scored item passes.
- **Same-host performance.** Timings are compared with the reference solution, run on the same host under the same load. A metric
  passes if it reaches at least 95% of the reference performance. Training throughput in F3 is a diagnostic only.
- **Ranking score.** `weighted-v2` also rewards complete capability groups and strict passes. The suite score is the mean of all
  25 tasks and needs a valid result for each.

The rules are in [Scoring](docs/scoring.md), and the points of every capability group in the [rubric](docs/rubric.md). Compare
results only if they use the same versions of tasks, agent environments, grader images and `summarize`.

## Repository structure

| Path | Content |
| --- | --- |
| `tasks/<task>/instruction.md` | Task statement for the agent |
| `tasks/<task>/task.toml` | Budgets, grading profile, grader image, host requirements |
| `tasks/<task>/environment/` | Agent environment: `Dockerfile` with starter code (`app/`) or task documents (`task/`) |
| `tasks/<task>/solution/` | Reference solution: `solve.sh` applies the files in `app/` |
| `tasks/<task>/tests/` | Grader: `test.sh` is the entry point |
| `tasks/<task>/README.md` | Maintainer notes: grading details, planted defects, reference solution |
| [`docs/`](docs/README.md) | User and contributor documentation |
| [`grader/`](grader/README.md) | Shared by all tasks: grading command, scoring rules and result summaries |
| [`tools/`](tools/README.md) | Image builds, shared sources, offline checks |
| [`PROVENANCE.yaml`](PROVENANCE.yaml) | Origin, version, hash and changes of third-party material |

The layout of a task follows [Terminal-Bench 2.1](https://github.com/harbor-framework/terminal-bench-2-1). See
[Anatomy of a task](docs/tasks.md#anatomy-of-a-task).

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
