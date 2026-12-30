# Installation

Run `./icb` from a checkout. To put `icb` on your path, use `python3 -m pip install -e .` in a virtual environment.
Keep the checkout available for its tasks, sources, recipes and catalogs.

## Prerequisites

| Component | Use |
| --- | --- |
| Linux x86-64, Bash, awk and coreutils | The host launcher uses Linux namespaces, mount propagation and a Unix socket |
| Local rootful Docker Engine | Launch the grader and its sibling containers through `/var/run/docker.sock` |
| Python 3.11+ | Run the CLI and read TOML. Python 3.10 also works with `tomli` installed |
| Registry and build access | Docker Hub for runtime images, Ubuntu mirrors for the grader and a Go image for the F1 load generator. S9 fetches Go modules during grading |
| PyYAML, jsonschema 4 and a C compiler | [Contributor checks](../tools/README.md#unit-tests) |

CPU, memory, disk and kernel needs differ a lot between tasks. S14 runs on 12 logical CPUs, while X5 asks for 36 CPUs and
80 GB of disk. Look at the [host table](tasks.md#host-requirements) before you choose a machine.

> [!WARNING]
> The grader container is privileged and shares the host's PID, network and IPC namespaces. Use a dedicated machine that you
> can reset, run only grader images you trust, and keep other workloads off it while a run is in progress.

## Get the repository

```bash
git clone https://github.com/GongHening/InfraCraftBench.git
cd InfraCraftBench
```

A shallow clone is enough. All shared build inputs are part of the tree.

## Give the grader access to Docker

Grading scripts call the command in `CB_DOCKER` and fall back to `docker`. The examples in this documentation use the variable too, so
set it in either case:

```bash
export CB_DOCKER='sudo -n docker'      # or CB_DOCKER=docker if your account needs no sudo
```

`sudo -n` never prompts, so the account needs passwordless `sudo` for Docker. Check it with:

```bash
$CB_DOCKER version
```

## Build the shared grader

```bash
./icb build grader
./icb list
```

All tasks use `infracraftbench-grader:local`. The grade command builds it if missing. To use a trusted build
from another machine, supply `--image REFERENCE` or export `CB_GRADER_IMAGE`. Only a custom reference is pulled
from a registry. There is no task-specific grader tag to set.

The image supplies system packages and the Docker client. Rebuild it after changing those components.
F1-D2 through F1-D4 also use a [local load generator package](../assets/README.md). Its first use builds it
automatically if the package is absent. Use `./icb build loadgen` to refresh it separately.
Edits to adapters, Python scoring rules, profiles, task materials or reference solutions take effect on the next run.

## Download the images of a task

```bash
./icb grade --task S14 --pull-only
```

This caches missing Docker images without grading. Asset packages are extracted during the run.
To prepare reusable local files, see [assets](../assets/README.md). Agent images have separate public
contexts and are built with `./icb build environment S14`. See [image maintenance](../images/README.md).

## Troubleshooting

- **`the Docker engine does not answer`**: `CB_DOCKER` does not work for this account. Run `$CB_DOCKER version` yourself.
- **Missing runtime.** Check [the catalog](../images/catalog.toml) and set `CB_IMAGE_REPOSITORY` for a mirror.
- **Unknown task.** Use `./icb list` to see the IDs supported by this checkout.

More answers are in the [FAQ](faq.md).
