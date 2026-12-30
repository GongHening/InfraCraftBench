# Shared build and node images

Run these commands from the repository root.

```bash
./icb build toolchain
./icb build native-node
./icb build sdk
```

The first command produces `infracraftbench-build:dev` from [build.Dockerfile](build.Dockerfile).
The next two use the `node` and `sdk` stages of [f2-runtime.Dockerfile](f2-runtime.Dockerfile).
Use `CB_BUILD_IMAGE` to select a different parent. The `sdk` stage provides the default base for the
[S2 SDK recipe](../../tasks/s2/tests/runtime/node-sdk/Dockerfile).

The build image includes Go, Rust, Node.js, a JDK, Maven, Gradle and uv. The smaller node image
provides the Node.js binary and a Java runtime for participant and evaluator roles.

The optional `PYTHONPATH=infrastructure python3 -m cbtools runtime --build --images` command assembles the F2 runtime,
builds both stages and creates the `idd-br` network if needed. See [the image catalog](../catalog.toml)
for the local aliases used during grading.
