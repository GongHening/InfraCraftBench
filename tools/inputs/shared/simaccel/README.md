# SimAccel runtime dependency

The CPU device simulator used by the F2 tasks. This directory keeps the runtime code, the frozen vocabulary and the interface cards; development tests, performance experiments, fitting programs and development logs have been removed.

| Location | Purpose |
| --- | --- |
| [Device interface](docs/simaccel.md), [tokenizer interface](docs/tokenizer.md) | The usage contract visible to the tasks |
| `interfaces/` | Protobuf and C ABI declarations |
| `core/` | The device core library, with a runtime self-test |
| `daemon/` | The Go device service, the model store generator and simfabric |
| `client/` | The C ABI client and the Python bindings |
| `simtok/` | The tokenizer and the frozen vocabulary. The test vectors are under `environment/task/interfaces/vectors/` of each F2 task |
| `oracle/` | The library that computes reference results, and its command entry point |
| `data/` | The source list and the frozen model constants |

Run `make -C shared build-simaccel` in the repository root; it needs Linux x86-64, Go, a C compiler and make. core/daemon use the x86-64-v3 instruction set by default, and oracle also builds a v2 version. The C ABI client uses generic x86-64. Go dependencies are pinned by `daemon/go.mod` and `go.sum`. The generated Go protocol files are committed, so the build needs neither protoc nor the Python gRPC tools.

Main outputs: `daemon/bin/{simaccel-daemon,simfabric,simaccel-mkstore,simaccel-control}`, `client/build/libsimaccel.so`, `simtok/build/libsimtok.so`. The oracle loads the core library from its own `build/`; its entry point is `oracle/bin/simaccel-oracle`. `simaccel-control` is the grader side's entry point for management RPCs and is not given to the service under test. The three `*_test.h` files are internal headers that existing C sources include directly, and must be kept for the code to compile.

The agent under test may receive only the interface files visible to the task. F2-D2, F2-D3 and F2-D4 keep copies of these files under their own `environment/task/interfaces/`. Never give the whole component directory to the agent under test.
The code that manages the simulator during grading is in `shared/cbtools/runtime/` (`simaccel.py`, `inference.py`), and the F2 checkers are in `shared/cbtools/grader/f2/`. `PYTHONPATH=shared python3 -m cbtools runtime` (`shared/cbtools/runtime/prepare.py`) assembles the build outputs into the runtime directory used for grading. How each task builds and uses the simulator is described in that task's `README.md`.

The license and third-party notices are all in [LICENSE](../../../../LICENSE), and the provenance record is in [PROVENANCE.yaml](../../../../PROVENANCE.yaml).
