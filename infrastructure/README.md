# Runtime infrastructure

A task requests only the source paths it uses in `tests/profile.json`. The [runner](../src/infracraftbench/runner/)
stages them next to that task. Task-specific checks, workloads, thresholds and evaluator code live in the task's
own `tests/` directory. The runner never assembles a test suite from multiple tasks.

| Source | Purpose |
| --- | --- |
| [simaccel/](simaccel/README.md) | Device simulator, daemon, tokenizer, clients, oracle and protocol definitions |
| [fault-injection/](fault-injection/) | Node agent `idnode` and fault-injecting volume `idfs` |
| [loadgen/](loadgen/) | Workload generator `idload` and history checker `idcheck` |
| [internal/](internal/) | Go dependencies for the clock, KVP protocol and workload generation |
| [cbtools/](cbtools/) | Runtime assembly, container and namespace control, telemetry, storage, device control and protocol codecs |

From the repository root, `make -C infrastructure build-tools` produces the four Go binaries in
`infrastructure/build/bin/`. The `build-idnode` target builds only the node agent for inference workloads.
Use `make -C infrastructure build-simaccel` for the simulator components.
Task-specific builds prepare their own working directories. The [load generator package](loadgen/Dockerfile)
has its own recipe, `./icb build loadgen`. See [images](../images/README.md) and [assets](../assets/README.md).

Adapters that need `cbtools` add `infrastructure/` to the Python import path. Keep `simaccel/` free of
`__init__.py` so the device client's Python module keeps its import name. The F2 runtime package has an
internal `runtime/shared/` directory for client libraries and stubs. This path belongs to the package format.

When changing a device or tool interface, inspect the consuming profiles and task-local build recipes.
The private source inventory records the files used by a run. Prepared tools and datasets have separate
lifetimes from the common grader image.
