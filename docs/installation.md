# Installation

There is no package to install. The graders ship as container images, so grading needs a clone of this repository, a Docker
engine and Bash.

## Prerequisites

| What | Needed for | Notes |
| --- | --- | --- |
| Linux on x86-64 | Grading | The published images are `linux/amd64`. Many tasks also need x86-64-v3 (AVX2) CPUs |
| Docker Engine, rootful | Grading, agent images | It must run on this host, be reachable through `/var/run/docker.sock` and use the containerd image store. Published runs used Docker Engine 29 |
| Bash, awk, coreutils | Grading | The host needs no Python: the grader's dependencies are inside its image |
| Access to `docker.io` | Pulling images | `docker.io/congraaa/infracraftbench` allows anonymous pulls. S9 also needs `proxy.golang.org` during every grading run |
| Python 3.10 or newer | Summarizing results | Used by `grader/summarize` |
| Python 3.11 or newer, PyYAML, jsonschema 4, Git, GNU patch, a C compiler | Offline checks | Only for contributors. See [unit tests](../tools/README.md#unit-tests) |

CPU, memory, disk and kernel needs differ a lot between tasks. S14 runs on 12 logical CPUs, while X5 asks for 36 CPUs and
80 GB of disk. Look at the [host table](tasks.md#budgets-and-host-requirements) before you choose a machine.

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

## Download the images of a task

`--pull-only` downloads the images of a task and verifies their IDs without grading anything:

```bash
image=$(awk -F'"' '/^image[[:space:]]*=/ {print $2; exit}' tasks/s14/task.toml)
tasks/s14/tests/test.sh --image "$image" --pull-only
```

It exits with 0 when everything is in place and with 2 otherwise.

## Build a grader image locally

You only need this to test a change to a task or to the grader:

```bash
tools/image/build --worktree S14      # creates infracraftbench-grader:s14
tasks/s14/tests/test.sh --out /var/tmp/cb/s14-local
```

`--worktree` needs Python 3 and Git on the host. Without `--image`, the test script uses the local tag. F1-D2, F1-D3 and F1-D4 also need Go 1.27.3 or a matching prebuilt
binary, as described under [F1 load generator](../grader/README.md#f1-load-generator).

## Troubleshooting

- **`the Docker engine does not answer`**: `CB_DOCKER` does not work for this account. Run `$CB_DOCKER version` yourself.
- **`... is missing locally`**: you ran `test.sh` without `--image` and have not built the image. Pass the published digest or
  build it.
- **`... does not match ... profile`**: the image was built for another version of the task. Use the digest in the `task.toml` of
  this checkout.
- **`Image ID differs from the release for ...`**: the launcher compares image IDs with manifest digests. This works only with the
  [containerd image store](https://docs.docker.com/engine/storage/containerd/), so enable it.

More answers are in the [FAQ](faq.md).
