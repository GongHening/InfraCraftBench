# SimAccel runtime dependency

This directory contains the CPU device simulator, the frozen vocabulary and the interface cards used by F2 and other tasks.

| Location | Purpose |
| --- | --- |
| [Device interface](docs/simaccel.md), [tokenizer interface](docs/tokenizer.md) | The usage contract visible to the tasks |
| [Result recovery](docs/simaccel-replay.md) | Optional retention of native Step results across client exits |
| `interfaces/` | Protobuf and C ABI declarations |
| `core/` | The device core library, with a runtime self-test |
| `daemon/` | The Go device service, the model store generator and simfabric |
| `client/` | The C ABI client and the Python bindings |
| `simtok/` | The tokenizer and the frozen vocabulary. The test vectors are under `environment/task/interfaces/vectors/` of each F2 task |
| `oracle/` | The library that computes reference results, and its command entry point |
| `data/` | The source list and the frozen model constants |

Run `make -C infrastructure build-simaccel` in the repository root with Linux x86-64, Go, a C compiler and make. core/daemon use the x86-64-v3 instruction set by default, and oracle also builds a v2 version. The C ABI client uses generic x86-64. Go dependencies are pinned by `daemon/go.mod` and `daemon/go.sum`. The generated Go protocol files are committed, so the build needs neither protoc nor the Python gRPC tools.

For a task that provides result recovery, run `python3 client/python/simaccel_replay.py DEVICE_SOCKET` from this directory
after the daemon is ready. Keep the relay and daemon together for the lifetime of the device. The relay uses the
existing 0.3 Python binding and libsimaccel.so. Tasks using only the ordinary device socket need no extra process.

Main outputs: `daemon/bin/{simaccel-daemon,simfabric,simaccel-mkstore,simaccel-control}`, `client/build/libsimaccel.so`, `simtok/build/libsimtok.so`. The oracle loads the core library from its own `build/`; its entry point is `oracle/bin/simaccel-oracle`. `simaccel-control` is the grader side's entry point for management RPCs and is not given to the service under test. The three `*_test.h` files are internal headers that existing C sources include directly, and must be kept for the code to compile.

The agent under test may receive only the interface files visible to the task. F2-D2, F2-D3 and F2-D4 keep copies of these files under their own `environment/task/interfaces/`. Never give the whole component directory to the agent under test.
[Device management](../cbtools/runtime/simaccel.py) controls simulator processes. Each F2 task owns its cluster adapter and checks under `tests/native_grader/`. To assemble a runtime from the build outputs, use `PYTHONPATH=infrastructure python3 -m cbtools runtime` from the repository root. See each task's README for its dependencies and device configuration.

The license and third-party notices are all in [LICENSE](../../LICENSE), and the provenance record is in [PROVENANCE.yaml](../../PROVENANCE.yaml).
