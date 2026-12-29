# Building the shared images

During grading, the launcher pulls images by the digests in each task's `tests/release.json`. Maintainers can rebuild the toolchain and node images by running the following commands in the repository root.

```bash
docker build -t infracraftbench-build:dev -f shared/images/build.Dockerfile shared/images
docker build --build-arg BUILD_IMAGE=infracraftbench-build:dev --target node -t infracraftbench-node:dev -f shared/images/f2-runtime.Dockerfile shared/images
```

| Recipe | Local tag | Purpose |
| --- | --- | --- |
| `build.Dockerfile` | `infracraftbench-build:dev` | Compiles submissions and the F1 and F2 grading kits; provides Go, Rust, Node.js, a JDK, Maven, Gradle and uv. |
| The `node` stage of `f2-runtime.Dockerfile` | `infracraftbench-node:dev` | Runs the node, deployer and evaluator containers. Copies Node.js and the Java runtime from the build image. |
| The `sdk` stage of `f2-runtime.Dockerfile` | `infracraftbench-sdk:local` | Sets `HOME=/tmp` and a default command on top of the node image. S2's `tests/image/node-sdk/Dockerfile` uses it as the default SDK base image. |

`PYTHONPATH=shared python3 -m cbtools runtime --build --images` builds the two stages `node` and `sdk` after assembling the F2 runtime. If the internal network `idd-br` does not exist on this machine, the command also creates it.

Some dependencies are not pinned to a version, so a rebuild may differ from the published images. When adopting new images, update `tests/release.json` of the affected tasks, rebuild the grader images and verify the reference solutions.
