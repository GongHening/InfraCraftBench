# Images

| Purpose | Source | Contents |
| --- | --- | --- |
| One shared grader | [grader/Dockerfile](grader/Dockerfile) | System packages, Docker client and Python dependencies |
| Agent environment | `tasks/<id>/environment/Dockerfile` | Public tools, task documents or starter code |
| Workload containers | [catalog.toml](catalog.toml), [toolchain/](toolchain/), [training/](training/), `tasks/<id>/tests/runtime/` | Builders, services, simulated devices and task-specific evaluator processes |
| Data and tool transport | [assets/](../assets/README.md) | Files extracted into a private working directory or an image archive for X2 |

## Build from the repository root

```bash
./icb build grader
./icb build environment S14
./icb grade --task S14 --pull-only
```

The first command builds `infracraftbench-grader:local` for all 25 tasks. The default grading command builds
it automatically when absent. To give a build another name use `./icb build grader my-grader:dev`, then
`./icb grade --image my-grader:dev --task S14 --out DIR`. An explicit image is pulled if missing.
Build commands leave their results on the local engine. Set `CB_DOCKER='sudo -n docker'` if required.

The [host launcher](../src/infracraftbench/runner/grade.sh) mounts sources read-only and selects one task.
The common image uses only [grader/](grader/) as its build context. Changes to task files, the supervisor or
Python scoring rules take effect on the next run. Rebuild the common image for system dependency changes.

F1-D2, F1-D3 and F1-D4 also request a [tool package](../infrastructure/loadgen/Dockerfile). The asset
loader builds `infracraftbench-idload:local-v2` if needed. Run `./icb build loadgen` to refresh it after
changing the workload generator, history checker or fault volume. Refresh any unpacked copies too.
See [runtime dependencies](../docs/grading.md#runtime-dependencies) for the tools used by each task.

The second command builds `infracraftbench-agent:s14` with only the public `environment/` directory as
context. [environment.py](environment.py) resolves each `ICB_*` Docker build argument from the two catalogs.
A standalone `docker build tasks/s14/environment` also works with the defaults written in its Dockerfile.
If you change a published default, update that argument for standalone consumers. Grading is independent of
the public agent image build.

## Runtime selection

The [catalog](catalog.toml) names 20 workload images. A `[runtime]` table in the task manifest selects
only those a run needs. For example, [S14](../tasks/s14/task.toml) uses a local alias for the service
runtime and supplies a toolchain reference through an environment variable.

```toml
[runtime]
images = ["s14-runtime"]

[runtime.bindings]
CB_S14_TOOLCHAIN = "toolchain"
```

- `images` entries use local aliases first. When grading, a missing alias is created from the catalog tag.
- `[runtime.bindings]` maps environment variables to image names. An explicitly supplied reference wins.
- `[runtime.env]` sets task defaults. A caller-supplied `CB_GRADE_TIMEOUT_S` takes precedence.
- `CB_IMAGE_REPOSITORY` selects a mirror for workload and asset tags. It does not select the grader.
- `--pull-only` fills the image cache. Actual runs establish missing aliases, extract assets and load archives.
  Refresh an existing local alias explicitly when changing its source.

## Rebuilding workload components

| Command | Local output |
| --- | --- |
| `./icb build toolchain` | `infracraftbench-build:dev` for the older build environment used by the storage and inference tasks |
| `./icb build native-node` | `infracraftbench-node:dev` |
| `./icb build sdk` | `infracraftbench-sdk:local` |
| `./icb build f3-runtime` | `infracraftbench-f3-runtime:dev` |
| `./icb build f3-d2-evaluator` | `infracraftbench-f3-d2-evaluator:dev` built on the F3 runtime |

The catalog keys `build` and `toolchain` represent different published toolchains. The recipes above expose
the available source builds. The [F3 evaluator](../tasks/f3-d2/tests/runtime/evaluator.Dockerfile) carries a
matching training runtime and `idfs` for an isolated workload role. Use `CB_F3D2_RUNTIME_IMAGE` and
`CB_F3D2_GRADER_IMAGE` to select local builds for that role. The common grader still starts the supervisor.

See each task README for specialized contexts and inputs. S1 assembles its two private build contexts during a run.
S13 and S14 assemble their simulator sources. S19, S20 and X3 require external interpreters, wheels or datasets.
The prebuilt tags remain available as defaults for components without a complete source recipe in this tree.

## Workload image inventory

These are the logical keys used in task manifests. A recipe can rebuild a compatible image even when
the original release also contained unused files. See the task notes for its external inputs.

| Catalog key | Recipe or acquisition path |
| --- | --- |
| `build` | [Shared build recipe](toolchain/build.Dockerfile), `icb build toolchain` |
| `toolchain` | Separate published toolchain. Use its catalog tag or supply a compatible local build |
| `native-node` | [Node stage](toolchain/f2-runtime.Dockerfile), `icb build native-node` |
| `f1-d4` | [Build and node recipe](../tasks/f1-d4/tests/runtime/Dockerfile) and [storage tool preparation](../tasks/f1-d4/tests/runtime/prepare) |
| `f1-d5-node` | Published node environment for [F1-D5](../tasks/f1-d5/). Its storage tools have a separate [recipe](../tasks/f1-d5/tests/prepare-tools) |
| `f3-runtime` | [Training runtime](training/Dockerfile), `icb build f3-runtime` |
| `f3-d2-evaluator` | [Training evaluator](../tasks/f3-d2/tests/runtime/evaluator.Dockerfile), `icb build f3-d2-evaluator` |
| `s1-toolchain` | Published toolchain. [S1 recipes](../tasks/s1/tests/runtime/) build the candidate and evaluator from it |
| `s2-node`, `s2-sdk` | [Two target stages](../tasks/s2/tests/runtime/node-sdk/Dockerfile) with a Python donor and separate base images |
| `s11-node` | [Node recipe](../tasks/s11/tests/runtime/node.Dockerfile) with `BUILD_IMAGE` and `BASE_IMAGE` |
| `s13-runtime` | [Runtime recipe](../tasks/s13/tests/runtime/Dockerfile) with [SimAccel](../infrastructure/simaccel/) and a base supplied by the driver |
| `s14-runtime` | [Runtime recipe](../tasks/s14/tests/runtime/Dockerfile) with the task's simulator overrides |
| `s18-runtime` | [Training recipe](../tasks/s18/tests/runtime/Dockerfile) and matching [corpus preparation](../tasks/s18/tests/runtime/corpus.py) |
| `s19-runtime` | [Recipe](../tasks/s19/tests/runtime/Runtime.Dockerfile) and [interpreter and environment requirements](../tasks/s19/tests/runtime/runtime-assets.json) |
| `s20-runtime` | [Staging script](../tasks/s20/tests/runtime/build-runtime.sh) needs the interpreter, virtual environment and wheels |
| `x3-runtime` | [Runtime recipe](../tasks/x3/tests/runtime/runtime.Dockerfile) needs a Python image and Node binary |
| `x3-builder` | [Builder recipe](../tasks/x3/tests/runtime/builder.Dockerfile) uses the runtime, Go tree and kubectl |
| `x3-kind-node` | Published kind node for the [X3 cluster](../tasks/x3/) |
| `x3-observer` | [BPF observer recipe](../tasks/x3/tests/runtime/Observer.Dockerfile) |
