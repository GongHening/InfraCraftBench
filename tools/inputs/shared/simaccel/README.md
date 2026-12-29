# SimAccel 运行依赖

F2 任务使用的 CPU 设备模拟器。这里保留运行代码、冻结词表和接口卡片；开发测试、性能实验、拟合程序与开发日志已删除。

| 位置 | 用途 |
| --- | --- |
| [设备接口](docs/simaccel.md)、[tokenizer 接口](docs/tokenizer.md) | 任务可见的使用合同 |
| `interfaces/` | Protobuf 与 C ABI 声明 |
| `core/` | 设备核心库，含运行时自检 |
| `daemon/` | Go 设备服务、模型存储生成器与 simfabric |
| `client/` | C ABI 客户端与 Python 绑定 |
| `simtok/` | 分词器和冻结词表。测试向量在各道 F2 题的 `environment/task/interfaces/vectors/` 下 |
| `oracle/` | 参考结果计算库与命令入口 |
| `data/` | 来源清单与冻结模型常数 |

在仓库根目录执行 `make -C shared build-simaccel`；需要 Linux x86-64、Go、C 编译器和 make。core/daemon 默认使用 x86-64-v3 指令集，oracle 同时构建 v2 版本。C ABI client 使用通用 x86-64。Go 依赖由 `daemon/go.mod` 和 `go.sum` 固定；已提交生成后的 Go 协议文件，构建不需要 protoc 或 Python gRPC 工具。

主要产物：`daemon/bin/{simaccel-daemon,simfabric,simaccel-mkstore,simaccel-control}`、`client/build/libsimaccel.so`、`simtok/build/libsimtok.so`。Oracle 从自己的 `build/` 加载核心库，入口为 `oracle/bin/simaccel-oracle`。`simaccel-control` 是评分侧的管理 RPC 入口，不交给被测服务。三个 `*_test.h` 是现有 C 源码直接包含的内部头文件，仍需保留以正常编译。

被测 agent 只能拿到任务可见的接口文件，F2-D2、F2-D3、F2-D4 三题把这些文件的副本放在各自的 `environment/task/interfaces/` 下；不能把整个组件目录交给被测 agent。
评分时管理模拟器的代码在 `shared/cbtools/runtime/`（`simaccel.py`、`inference.py`），F2 的检查器在 `shared/cbtools/grader/f2/`。`PYTHONPATH=shared python3 -m cbtools runtime`（`shared/cbtools/runtime/prepare.py`）把构建产物装配成评分用的运行时目录；各题怎样构建和使用模拟器，见该题的 `README.md`。

许可及第三方声明统一见 [LICENSE](../../LICENSE)，来源记录见 [PROVENANCE.yaml](../../PROVENANCE.yaml)。
