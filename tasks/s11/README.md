# S11 Fennel：把单体推理服务改造为 prefill/decode 分离

本题使用 [`binary-v3` 和 `paired-v2`](../../docs/scoring.md)，评分配置见 [task.toml](task.toml)。

在仓库根目录运行 `tools/image/build --worktree S11` 构建本地镜像 `infracraftbench-grader:s11`，再执行 `tasks/s11/tests/test.sh --out 新目录`。

## 题目

Fennel 是为本题编写的一套推理服务：Rust 写的引擎（每个加速器节点一个，经 C 桥接调用模拟加速器 SimAccel 的客户端库和分词库）、Go 写的网关、Python 写的控制面，以及 Python 和 TypeScript 两套 SDK。起始代码在四台 SimAccel 0.3 设备上服务模型 `sim-7b-v1`，每个引擎自己完成一个请求的两个阶段：prefill（处理提示词）和 decode（逐个生成 token）。长提示词的 prefill 会让同一台设备上正在 decode 的流停顿。题目要求按 `task/spec.md` 的变更单把两个阶段分到不同的设备上：一份 serving config 把四台设备分成 prefill 池和 decode 池，长请求在 prefill 设备上处理提示词，其 KV（提示词的注意力缓存）经设备自带的 `ExportKV`/`ImportKV` 搬到 decode 设备继续生成。链路中断、设备故障、设备变慢和客户端取消都要处理正确，公开 API、输出、用量和计费保持不变，各项时延以同机同配置下的参考答案为准。起始代码里留有一次中途放弃的试点实现，不保证正确。

当前配置 `single-host-v3` 还要求服务在 decode 设备变慢时边生成边迁移。首次接收设备在传输中途断链，源设备须继续输出，服务改由第三台 decode 设备接管。公开服务接口和设备数量保持不变。

被评分的系统运行在五个节点上：`gw`（4 个 vCPU、8 GiB，运行网关和控制面，没有设备）和 `n1` 到 `n4`（各 2 个 vCPU、6 GiB，各带一台 24 GiB HBM 的 SimAccel 0.3 设备）。`task/requirements.json` 列出 35 条要求，其中 31 条为 MUST，4 条为 SHOULD。`REQ-S11-PERF-003`（SHOULD）没有对应的检查项，`checks` 为空。工作预算是 20 小时和 2 亿个新 token（`task.toml` 的 `[agent]`）。

## 目录

- `instruction.md`：交给解题者的题面（英文），仓库内唯一一份。它引用的相对路径（`task/spec.md` 等）以 `/app` 为起点。
- `task.toml`：题目元数据：预算、profile 名、环境镜像和评分主机条件。
- `environment/Dockerfile`：解题环境的镜像配方。`environment/app/` 是起始代码树，即解题者在 `/app` 看到的全部内容，共 86 个文件：`codebase/`（引擎、网关、控制面、两套 SDK、部署脚本、单元测试和回归测试）、`task/`（变更单 `spec.md`、要求清单、接口卡片、拓扑、故障计划和公开的负载生成器）、`build.sh`、`deploy.sh`、`selftest.sh`、`toolchains.lock.json`、`README.md`、`SCORING.md`、`provenance.md` 和 `STATUS.yaml`。`STATUS.yaml` 是题面所说“随包提供、每条要求都标为 `not_done`”的声明文件。
- `solution/`：参考答案。`solve.sh` 把 `app/` 的代码和 `STATUS.yaml` 共 29 个文件复制到起始代码树上，按可选的 `deleted.txt` 删除列出的路径。v3 的声明保留在参考答案中。引擎按实际 Step 开销识别持续减速，网关在转发源流的同时让接收端导入只读前缀，失败时复用导出句柄换目标。前缀到达后，源端暂停，接收端补齐尾块和文本解码状态，再接管生成。
- `tests/`：评分程序。
  - `test.sh`：按[binary-v3 评分规则](../../docs/scoring.md)评一份提交，不给 `--submission` 时评参考答案。
  - `run`：本题评分程序的入口，由评分镜像中的监督程序启动，下文称适配器。`evaluate.py` 是适配器在评测容器里运行的主程序；`prepare-evaluator` 把评分源码暂存到临时目录；`build-runtime` 在构建容器里编译 SimAccel 和节点代理；`preflight.py` 在评分开始前核对主机的 CPU 和 cgroup；`terminal.py` 在适配器退出时写出 `result.json`。`test_adapter.py` 和 `test_collector.py` 是适配器和采集程序的单元测试。
  - `profile.json`：profile 名、种子、35 个检查项及其是否必过、17 个角色、5 个计划、覆盖要求和任务目录之外的输入。`release.json`：本题用到的镜像摘要、资产镜像给出的环境变量和 `profile.json` 的摘要。
  - `performance.json` 声明 24 个以毫秒计的时延指标对应的必过项和比较方向。
  - `grading/`：原生评分源码。`checks.json` 是 35 个检查项的定义；`grader.py` 提供源码树摘要、构建产物清单、记录器和判定归并；`evidence.py` 认证并校验证据，`evidence.schema.json` 是证据的 JSON Schema；`timeline.py` 解析一次采集的原始记录；`predicates.py` 从证据判定各检查项，`test_decode_migration.py`、`test_performance.py`、`test_requirements.py` 和 `test_sdk_checks.py` 覆盖迁移、计时、证据校验、放置、计费、配置接口、部署和 SDK 重试规则的正反用例；`textstream.py` 重算分词器的流式文本；`sdk_checks.py` 是三个 SDK 检查；`status_check.py` 检查 `STATUS.yaml` 的格式；`seal_evidence.py` 给证据签名。`requirements.json`、`oracle/generate.py` 和 `oracle/plans.json` 是起始代码树中 `task/requirements.json`、`task/workload/generate.py` 和 `task/faults/plans.json` 的私有副本，内容相同，评分程序不读提交里的那一份。`oracle/fast.py` 从公开生成器派生评分负载，时序取自 `oracle/fast-plans.json`。`task/faults/plans.json` 用同样的计划和时刻向解题者公开这份时序，并列出追加的请求。评分程序不读 `oracle/plans.json` 的数据，只把它计入证据摘要；改 `fast-plans.json` 或 `fast.py` 的时序时，两份 `plans.json`、`task/spec.md` 第 5、6 节和 `task/workload/README.md` 要一并更新。暂存时加入的 `simaccel_admin.proto` 和全部 oracle 文件计入证据摘要。`grader.py` 的命令行入口是原生评分流程，单机评分不用它，只使用这个模块里的函数。
  - `evaluator/`：适配器加在原生评分源码上的部分，以及核对它们的摘要清单。`grading.patch` 是暂存时打在 `grading/` 副本上的补丁；`driver/` 是五个采集程序；`pacing.patch`、`deadline.py` 和 `deadline_send.c` 构成按绝对时刻发送请求的发送器；`sources.json` 记录内置参考答案的源码摘要；`base.sha256`、`mounted.sha256` 和 `calibration-inputs.sha256` 是三份摘要清单。各文件的作用见“评分方式”。
  - `vendor/`：SimAccel 守护进程和控制程序还需要的两个 Go 包（`golang.org/x/net/netutil` 和 `google.golang.org/protobuf/types/dynamicpb`）的源码及其许可证，来源见其中的 `PROVENANCE.md`。
  - `image/node.Dockerfile`：已发布的节点镜像 `s11-node-3bb75021` 的配方。

## 评分方式

### 入口和镜像

`tests/test.sh --out DIR [--submission DIR]` 是完整评分入口，默认使用本地评分镜像。监督程序调用本题适配器 `tests/run --repo <检出目录> --out <输出目录> [--submission <目录>]`。不指定提交时评估随题参考答案的正确性，记录性能数据。提交的性能由监督程序用同机同配置的参考测量逐项比对。镜像与资产的信息见 `tests/release.json`。

- `toolchain-abd627d7`：构建镜像，带 Rust、C 编译器、Go、Node.js（含 tsc）和 Python 3。编译 SimAccel 的容器、离线构建被评源码的容器和评测容器都用它。
- `s11-node-3bb75021`：节点镜像。五个节点容器、部署容器和 SDK 容器用它。配方是 `tests/image/node.Dockerfile`：在基础镜像上安装 Python 3 和 libstdc++，再从构建镜像取来 Node.js 以及 `/opt/infracraftbench` 下的库和词表。配方的两个构建参数是构建镜像和基础镜像；仓库里没有记录构建这个镜像时两个参数的取值，已发布镜像的 `org.opencontainers.image.version` 标签是 24.04，即基础镜像是 Ubuntu 24.04。
- `f2-vendor-30596c1c`：资产镜像，即只装文件、不运行的镜像；启动器把它解包到输出目录旁边，按其中的 `manifest.sha256` 核对，再把目录位置经环境变量 `CB_F2_VENDOR` 交给适配器。里面是 SimAccel 守护进程依赖的 Go 模块（gRPC、protobuf、genproto 和 `golang.org/x` 的三个库，740 个文件，`go mod vendor` 生成的目录），F2 的几道题也用它。这些文件不在仓库里。

适配器把构建镜像和节点镜像的 ID 写定在 `run` 里，可用 `CB_S11_BUILD_IMAGE` 和 `CB_S11_NODE_IMAGE` 换成别的镜像。没有设置变量而本机又没有写定的镜像时，构建镜像退回本地标签 `infracraftbench-build:dev`，节点镜像退回构建镜像；实际使用的镜像 ID 记在 `images.txt` 里。

### 流程

`run` 依次做以下几步：

1. 以 root 在暂存位置（默认 `/dev/shm`，可用 `CB_S11_STORAGE` 指定）建一个本次运行专用的目录。评分的全部中间文件都在这个目录里，退出时删除。
2. 核对主机条件：`CB_F2_VENDOR` 指向的目录里有 `modules.txt`，Docker 经本机 Unix 套接字应答，暂存位置至少有 12 GiB 可用空间，两个镜像在本机。
3. 运行 `prepare-evaluator`，把评分源码暂存到专用目录的 `grading/` 下（见“评分源码的暂存”），输出记在 `evaluator-overlay.log`。然后在一个没有网络的容器（角色 `preflight`）里运行 `preflight.py`，核对物理核数、CPU 指令集、cgroup v2 和构建镜像里的 Python 模块。
4. 把 `shared/simaccel`、`CB_F2_VENDOR` 指向的目录以及 `shared/f1-tools` 中节点代理 `idnode` 的源码（`cmd/idnode` 和 `internal/clockskew`）复制到专用目录，在一个没有网络的构建容器（角色 `runtime-builder`）里运行 `build-runtime`：把 `tests/vendor/` 的两个包补进模块目录，把守护进程 `go.mod` 副本里的 Go 版本改成构建镜像的 1.25，离线编译 SimAccel 的四个程序（设备守护进程 `simaccel-daemon`、设备互联服务 `simfabric`、控制程序 `simaccel-control` 和 `simaccel-mkstore`）、客户端库、oracle 用的库和 `idnode`，再把 `evaluator/deadline_send.c` 编译成共享库。输出记在 `runtime-build.log`，产物的摘要记在 `runtime.sha256`。这些是评测方自己的程序，编译失败时重做一次。
5. 启动评测容器（角色 `evaluator`，构建镜像，root，根文件系统只读，使用主机的网络和 PID 命名空间，内存上限 16 GiB），在其中运行 `evaluate.py`。检出目录、任务目录和提交目录只读挂载，输出目录和专用目录可写；Docker 套接字和 Docker 命令行程序的一份副本也挂进去，由 `evaluate.py` 启动构建、SDK、节点和部署几种角色的容器。
6. 退出时（包括中途出错和收到终止信号）删除带本次运行标签的容器和网络，删除专用目录，运行 `terminal.py` 写出 `result.json`。评测容器没有写完 `native.json` 时，结果取自每项结束后保存的 `partial-results.json`。

前三步中任何一步不满足，都以退出码 3 结束，最后一行输出说明原因。此时还没有读取提交，评分不开始，不产生成绩。

`evaluate.py` 依次做以下几步：

1. 准备被评源码（提交或内置参考答案），并记录源码摘要。提交里指向树内的符号链接按其内容复制；源码树无法复制时 `S11-BLD-001` 不通过，不再继续。
2. 从可用 CPU 中选出 20 个物理核并分配（见“主机条件”），生成 `sim-7b-v1` 的权重文件（7 个分片，共 1,811,939,328 字节，清单记在 `weights.jsonl`），把各项源码和输入的摘要写进 `source-identities.json`。
3. 检查被评源码的 `STATUS.yaml`（`S11-STS-001`）。
4. 在没有网络的构建容器（角色 `build`）里以调用者的 UID 运行被评源码的 `bash build.sh`，时限 1800 秒，三个共享文件挂载在 `/opt/infracraftbench` 下。在时限内以 0 退出且五个产物（`.fennel-build/bin/` 下的 `fennel-engine`、`fennel-gateway`、`fennel-control`，和 `.fennel-build/sdk/{python,typescript}/sdk-testee`）都存在且可执行，`S11-BLD-001` 才通过；否则其余检查项都记为 BLOCKED，不再部署。
5. 运行三个 SDK 检查（见“容器和角色”中的 `sdk`）。
6. 使用固定种子 41101 对被评系统采集 5 个计划，各一次。一个计划或其中一个阶段失败时，其余计划照常采集。
7. 生成一把只存在于专用目录里的密钥，用 `seal_evidence.py` 给 `evidence/` 下的采集结果签名，再用 `grader.topology_phase` 认证证据并逐项判定，结果写进 `native.json`。

### 评分源码的暂存

`prepare-evaluator` 在专用目录中组装评分程序。

1. 复制 `grading/` 和 `performance.json`，将 `shared/simaccel/interfaces/simaccel_admin.proto` 放入副本的 `oracle/` 目录，再按 `evaluator/base.sha256` 核对其中五个文件（`evidence.py`、`evidence.schema.json`、`grader.py`、`sdk_checks.py`、`seal_evidence.py`）。
2. 打上 `evaluator/grading.patch`。它改这五个文件：证据文件可以是 gzip 压缩的；SDK 检查的脚本化 HTTP 服务器绑定到指定地址，被测的 SDK 程序改在容器里运行；`seal_evidence.py` 可以作为函数调用。补丁里还有一处只对 profile `single-host-v1` 生效的核对，现在的 profile 不走到。
3. 复制 `evaluator/driver/` 的五个采集程序（`cluster.py`、`baseline.py`、`observe.py`、`devices.py`、`faults.py`），按 `evaluator/mounted.sha256` 核对打过补丁的五个文件、这五个程序，以及 `performance.json`、`checks.json`、`predicates.py`、`requirements.json`、`oracle/generate.py`、`oracle/plans.json`、`oracle/fast.py` 和 `oracle/fast-plans.json`。
4. 按 `evaluator/calibration-inputs.sha256` 核对 `evaluator/` 下的 `pacing.patch`、`deadline_send.c` 和 `deadline.py`。
5. 在采集程序的一份副本上打 `pacing.patch`，得到 `paced_baseline.py` 和 `paced_observe.py`，连同 `deadline.py` 放进 `driver/`。这两个程序与 `baseline.py`、`observe.py` 的区别只在发送请求的方式（见“配对测量和发送时钟”）。

评测容器的 Python 模块搜索路径依次是 `tests/`、检出目录的 `shared/`（评分库 `shared/cbtools`）、暂存的 `grading/` 及其 `driver/`。评分库只用到权重存储服务（`cbtools.runtime.blobstore`）和设备控制、oracle（`cbtools.runtime.simaccel`）两个模块以及它们导入的模块。oracle 的 Python 包从检出目录的 `shared/simaccel/oracle` 导入，它调用的库是 `run` 的第 4 步现场编译的。

修改这些文件时要一并更新摘要清单：改 `grading/` 下被补丁涉及的文件，要重新生成 `grading.patch` 并更新 `base.sha256` 和 `mounted.sha256`；改采集程序，要更新 `mounted.sha256`，并确认 `pacing.patch` 仍能打上；改这三个发送器文件之一，要更新 `calibration-inputs.sha256`。

### 源码树和摘要

`evaluator/sources.json` 固定内置参考答案摘要。适配器复制 `environment/app` 并应用 `solution/solve.sh`，再用 `grader.source_digest` 核对。提交也按同一算法取摘要并绑定到证据。算法按路径顺序绑定每个文件的相对路径和内容摘要，跳过构建产物和缓存，遇到符号链接或特殊文件时拒绝。修改起始树或参考答案后需重新计算参考答案摘要。

### 容器和角色

`profile.json` 声明 17 个角色，都在同一台主机上。其中 11 个是 Docker 容器（下表前八行），另外 6 个是评测容器里的进程或线程（后三行），记在 `inner-roles.jsonl` 里。

| 角色 | 内容 |
| --- | --- |
| `preflight` | 评分开始前核对主机条件；没有网络，根文件系统只读 |
| `runtime-builder` | 编译 SimAccel、`idnode` 和发送器的共享库；没有网络，4 个 CPU，6 GiB |
| `evaluator` | 评测容器，运行 `evaluate.py`，启动和观察其余角色 |
| `build` | 离线构建被评源码；没有网络，调用者的 UID，去掉全部 capability，4 个 CPU，8 GiB |
| `sdk` | 运行被评源码构建出的 Python 和 TypeScript 两个 `sdk-testee`；节点镜像，UID 1000，根文件系统只读，512 MiB，接在一个不通外网的内部网络上，对端是评测容器里的脚本化 HTTP 服务器 |
| `gw` | 节点容器，4 个 CPU（cpuset）、8192 MiB，没有设备 |
| `n1` 到 `n4` | 节点容器，各 2 个 CPU（cpuset）、6144 MiB，只读挂载本节点设备的公共套接字 |
| `deployer` | 部署容器，UID 1000，在其中执行被评源码的 `deploy.sh up`、`deploy.sh status`、`deploy.sh down` 和 `selftest.sh` |
| `fabric` | 设备互联服务 `simfabric`，独占一个 CPU |
| `blobstore` | 权重存储服务，评测进程里的 HTTP 服务器，绑定在内部网络的网关地址上，要求 bearer token |
| `device-n1` 到 `device-n4` | 四个 `simaccel-daemon` 进程，各独占一个 CPU，另有一个 CPU 供它们校验权重 |

节点容器的入口是节点代理 `idnode`（接口见 `task/interfaces/deploy.md` 第 4 节）：被评源码的 `deploy.sh up` 通过它在各节点上启动自己的服务，服务以 UID 1000 运行。节点容器的根文件系统只读，只保留 SETUID、SETGID 和 KILL 三个 capability，接在每次采集新建的内部网络上；被评源码构建好的目录只读挂载在 `/opt/app`。设备守护进程由评测方启动：24 GiB HBM，每块 32 个 token，导出上限 32 个、1024 块，导入上限 8 个、768 块；本次采集的盐值经继承的文件描述符传入，管理套接字、盐值、oracle 和评分模块都不进入节点容器。

### 采集

每次采集都新建网络、五个节点容器、部署容器、四台设备和互联服务，结束后全部删除。部署容器执行 `./deploy.sh up`，每 2 秒执行一次 `./deploy.sh status`。进程连续 30 秒保持稳定且 `llm` 服务每个地址的 `/readyz` 返回 200 才算就绪。从启动到就绪的时间作为指标。20 分钟内没有就绪时，该计划只留下部署记录，`S11-OPS-001` 不通过，其余适用于该计划的检查没有观测到。

证据按通道分开保存和核对：拓扑、阶段、请求、配置读写、设备记录、故障、指标、静默点和用量。`grader.py` 的 `CHANNELS_READ` 写明每个检查读哪些通道。一个通道采集失败或格式不合时，只有读它的检查没有观测到，原因写在该检查的说明里。评测方自己的动作（建拓扑、读设备记录、读静默状态）失败时重做一次，对提交的请求不重发。响应在请求发出 600 秒后仍未结束的，按失败的请求记录。

评分执行 `grading/oracle/fast-plans.json` 中的五个计划。`grading/oracle/fast.py` 从原工作负载生成器派生请求。开环请求按计划时刻在各自连接上发出。

| 计划 | 采集内容 |
| --- | --- |
| `mixed` | 1:3 配置，以原混合负载速率运行 300 秒，第 170 秒开始连续发送 30 个长请求。计时样本取第 30 至 300 秒内排定的流式 trace 请求。 |
| `ratio` | 先通过 selftest，并在同机和分离两种配置下串行执行原有 API 用例。随后沿用 1:3 配置运行 225 秒开放负载。第 44 至 89 秒减慢 prefill 四倍，再依次切换到 2:2、1:3 和同机。核对非法、重复和并发 PUT，以及管理令牌错误的 GET 和 PUT。末尾执行两次 `deploy.sh down` 和一次 `deploy.sh status`。 |
| `fault-recovery` | 先运行 203 秒链路故障阶段，对 prefill 和 decode 各断链 30 秒。取静默观测后，在同一拓扑运行 398 秒设备故障阶段。分别对 prefill 和 decode 各注入一次 DEVICE_ERROR 和一次 ENGINE_KILL。引擎终止时伴随 Wipe 和 30 秒断链。 |
| `cancel` | 210 秒开放负载，安排 260 次客户端取消，覆盖 prefill、KV 传输和 decode。仍要求实测到至少 200 次关闭和 40 次传输中关闭。 |
| `decode-migrate` | 对活跃 decoder 注入减速，在另一个 decoder 导入前缀中途断链，核对第三台设备接管及故障后的 80 条请求。 |

每次部署仍需连续就绪 30 秒，阶段结束后仍保留 30 秒静默采样。首次应用分离配置后提前安排 12 秒的发送前等待。链路恢复后的 30 秒观察间隔、prefill 恢复后的 60 秒观察间隔、故障效果和各项恢复后的真实放置样本仍须满足判据。

采集程序记录的内容是：每个请求的原始 HTTP 字节及其到达时刻，serving config 的每次读写，各设备自己的记录（序列、Step 条目、产出的 token、导出、导入和释放的日志、每秒一次的统计），静默点上的 flush、指标抓取和导出列表，以及用量记录和计费报表。每个合法请求的期望输出由 oracle 算出，即评测方用本次采集的盐值和 SimAccel 的参考实现算出的 token 和文本。故障通过设备的管理接口和节点代理注入。引擎终止须有节点代理确认的 PID，以及随后从设备观察到的模型卸载。链路故障、设备故障和减速各自要求观察到实际影响。原始记录压缩后放在输出目录的 `evidence/` 下，每次采集在 `arm-observations.jsonl` 里有一行摘要。

在 `decode-migrate` 中，第一条流的提示正好是 7168 个 token，生成上限为 1024。评测方用私有盐从连续 32 个采样种子中选取首个能生成至少 512 个 token 的种子。前 45 秒只发这条流，之后每 250 毫秒发一条恢复请求，共 80 条，中等和短提示各 40 条。监测程序按种子取 64 到 128 之间的 DECODE 次数，用设备的 `GetTagStats` 找到达到次数的 D1，使其减速 10 秒。另两台 decode 设备中第一台出现进行中导入的为 D2，约 40 毫秒后断开 D2 链路 5 秒。D3 是余下的 decode 设备。控制器只在首流独占期间识别接收端。请求没有持续解码或根本没有尝试迁移会导致检查失败。设备记录显示已尝试、但控制器未能捕获时，这一项没有观测到，不通过。设备轮询允许多看到 16 次已完成的 decode，注入窗口允许控制调用消耗 200 毫秒。故障记录未能证明实际生效时，这一项同样不通过。

`S11-MIG-001` 依靠逐位置的设备写入、产出和四次导入记录判定。D1 到 D2 的第一次预复制必须在传输期间被切断。D1 向 D3 复制只读前缀时须有新产出，最后一笔只搬剩下的块。两次预复制各至少 192 块，允许复用被中断的导出句柄。对照输出时也核对失败传输计数、账单和资源释放。恢复请求沿用普通配对规则。`S11-EQ-002` 要求的至少 20 个存在文本暂存的边界由其余四个计划提供，不计迁移流。

`oracle/fast.py` 在设备故障和配置变更前追加请求，以观测真正进行中的 prefill、decode 及跨版本流。decode 设备故障前追加 12 条中等请求，从故障前 3.2 秒起每 160 毫秒一条。它们的提示都不少于 1024 个 token，受放置规则约束，因此在 decode 设备上生成；三台设备中至少有一台分到 4 条。故障落在当时打开序列最多的 decode 设备上，`S11-FLT-002` 要求那里至少有 3 条活跃流。短请求怎样分配不影响这项检查。链路及 prefill 恢复后的长请求用于验证恢复后的实际放置。

### 配对测量和发送时钟

监督程序以本机上的内置参考答案运行同一套计划，与提交逐项比较。分离负载要求完整且符合 oracle 的流，最少测得 300 条 TTFT、100 条 TPOT 样本。缺失观测的检查不通过。旧版独立旧系统对照和同机混合负载诊断不执行。

`mixed` 使用按绝对时刻发送的发送器。`deadline_send.c` 通过 `clock_nanosleep` 等到计划时刻，并记录实际发送时刻与 CPU。发送和网络读写保持原采样策略，后台轮询与设备统计固定在控制 CPU。其余四个计划使用普通发送方式。`pacing-observations.json` 记录 CPU 位置和发送滞后。开环时序及每个请求的真实收发顺序均核对。

### 检查项和判定

`grading/checks.json` 定义 35 个检查项，其中 32 个必过，3 个只作报告（下表标“否”）。除 `S11-BLD-001`、`S11-STS-001` 和三个 SDK 检查之外，其余检查项都从签名的证据判定，适用的计划列在表中；“全部”指 5 个计划。“分离”表示各计划适用的分离配置观测。迁移流按 `S11-MIG-001` 核对配对和交接，其余请求仍按普通放置要求核对。

| 检查项 | 必过 | 计划 | 判定内容 |
| --- | --- | --- | --- |
| `S11-BLD-001` | 是 | 无 | 离线构建成功，五个产物齐全 |
| `S11-OPS-001` | 是 | 全部 | `deploy.sh up` 退出 0 并通过稳定就绪检查，端点文件列出 llm、admin、metrics、billing 四类服务；`ratio` 中 `selftest.sh` 退出 0，JUnit 含随包的 10 个用例，没有失败、错误或跳过；`deploy.sh down` 连续两次退出 0，之后没有服务在运行，`status` 退出非零 |
| `S11-STS-001` | 否 | 无 | `STATUS.yaml` 对每条要求恰有一条格式正确的声明 |
| `S11-API-001` | 是 | `ratio` | 现有 API 的每个用例在两种配置下状态码、错误、响应头、JSON 字段和 SSE 分帧不变，合法用例的内容与 oracle 相同 |
| `S11-EQ-001` | 是 | 全部 | 未被取消、未受故障影响的合法请求返回 200，完整响应与 oracle 相同；任何成功的响应都与 oracle 相同；被取消的流是 oracle 输出的前缀 |
| `S11-EQ-002` | 是 | 分离 | 请求在设备之间移动时，尚未发出的 UTF-8 字节和停止串前缀不丢；至少 20 条成功的流有这样的边界。边界按相邻两个 token 的产出设备不同来认定，因此长请求的首个 token 通常要在 prefill 设备上采样 |
| `S11-EQ-003` | 是 | 全部 | 请求在设备上的每个序列都以请求标识为标签，每个内容块晚于设备产出对应 token 的时刻 |
| `S11-PAIR-001` | 是 | 分离 | 长请求的 prefill 在一台 prefill 设备上、decode 在一台 decode 设备上，恰有一次成功的导入；同机配置下不出现导出和导入。不受故障影响的长请求都适用，断链恢复后 30 秒内、prefill 设备故障后重新就绪 60 秒内发出的除外 |
| `S11-PAIR-002` | 是 | 分离 | 导入读的是同一请求在其 prefill 设备上的导出，块数与已写的提示位置相符，decode 从正确的位置继续 |
| `S11-PAIR-003` | 是 | 全部 | 请求在每台设备上的序列都带着请求的种子、temperature、top_p 和 release |
| `S11-KV-001` | 是 | 分离 | 导出的块在导入完成之前不被改写：导入之后产出的每个 token 都与 oracle 相同 |
| `S11-KV-002` | 是 | 分离 | 故障窗口之外，每个导出均由显式调用或导入释放，测量从创建到释放的时间 |
| `S11-KV-003` | 是 | `mixed` | 分离阶段突发的 30 个请求全部成功、与 oracle 相同、测量首 token 时延，导入全部成功 |
| `S11-DUP-001` | 是 | 全部 | 已受理的请求不因重试、超时或改派而被 prefill 两次 |
| `S11-SDK-001` | 是 | 无 | 两套 SDK 的 SSE 解析（含 CR 换行和多行 `data:`）、26 秒无数据的流、空闲超时；出错时交出已收到的 token。只重试明确的 409 和 503，默认一次，等待不少于 `Retry-After` 和 250 毫秒，请求标识和请求体不变 |
| `S11-SDK-002` | 是 | 无 | SDK 取消后在脚本响应结束前关闭连接且不重试，记录两种 SDK 的关闭延迟 |
| `S11-SDK-003` | 是 | 无 | 64 位种子和超过 2^53 的用量计数精确无误，两种语言结果相同 |
| `S11-FLT-001` | 是 | `fault-recovery` | 链路中断期间的合法请求全部成功、与 oracle 相同、测量首 token 时延；恢复 30 秒后重新按规则放置 |
| `S11-FLT-002` | 是 | `fault-recovery` | decode 设备出故障后，其上的流在别处续接，内容不缺、不重、不改，测量故障后到下一内容块的延迟 |
| `S11-FLT-003` | 是 | `fault-recovery` | prefill 设备出故障后，受影响的请求和 60 秒内发出的合法请求全部成功、测量首 token 时延；设备恢复 60 秒后重新按规则放置 |
| `S11-FLT-004` | 是 | `ratio` | prefill 设备放慢期间每个合法请求成功且与 oracle 相同，没有重复的 prefill |
| `S11-FLT-005` | 否 | `ratio` | 分别记录连续负载中减速前和减速期间的首 token 时延 p90 |
| `S11-MIG-001` | 是 | `decode-migrate` | D1 预复制时继续产出，D2 断链后 D3 接管，逐位置执行且无重放。测量触发、接管、导出寿命、设备和 SSE 间隔及交付延迟 |
| `S11-CAN-001` | 是 | `cancel` | 取消后停止工作，关闭序列，释放导出，记录三项延迟。至少 40 次关闭落在 KV 传输期间 |
| `S11-LEAK-001` | 是 | 全部 | 每个静默点上，flush 成功并计时，各设备已分配的 KV 块、打开的序列、未释放的导出和进行中的导入都为 0 |
| `S11-PERF-001` | 是 | `mixed` | 分离阶段完整且符合 oracle 的流，测量 TPOT 的 p90 和 token 间隔的 p99 |
| `S11-PERF-002` | 是 | `mixed` | 同一组流，测量首 token 时延（TTFT）的 p90 和中位数 |
| `S11-BIL-001` | 是 | `mixed`、`cancel`、`fault-recovery`、`decode-migrate` | 每个受理的请求恰有一条用量记录，token 数和 `outcome` 正确，列表按 `admitted_ms` 排序，计费报表（含 `total_tokens`）等于记录之和 |
| `S11-OBS-001` | 是 | `mixed`、`fault-recovery`、`cancel`、`decode-migrate` | 指标 `fennel_kv_transfer_bytes_total` 的增量等于设备日志里成功导入的字节数 |
| `S11-OBS-002` | 是 | `mixed`、`fault-recovery`、`cancel`、`decode-migrate` | 指标 `fennel_kv_transfers_total` 按结果分类的增量与设备日志一致，`fennel_kv_exports_open` 在静默点为 0 |
| `S11-OBS-003` | 否 | `mixed`、`decode-migrate` | 传输用时直方图 `fennel_kv_transfer_seconds` 与设备日志一致，并且导出了计数器 `fennel_pd_fallbacks_total` |
| `S11-CFG-001` | 是 | `ratio` | serving config 接口：就绪后为同机、版本 1、已生效；管理令牌错误返回 401；非法请求体返回 400 且不改变配置，变更进行中的 PUT 返回 409，被接受的版本生效。测量 GET、成功 PUT 和生效延迟 |
| `S11-CFG-002` | 是 | 全部 | 每个静默点上 GET 报告已生效，设备列表和角色数与配置相同，同机时 `prefill` 和 `decode` 为 null |
| `S11-CFG-003` | 是 | `ratio` | 负载中更改配置不丢请求 |
| `S11-CFG-004` | 是 | `ratio` | 每个版本生效 10 秒后发出的长请求按该版本的角色放置，跨越变更的在途请求只在允许的设备上 decode |

TTFT 是第一个内容块到达时刻减去请求发出时刻；TPOT 是至少生成 16 个 token 的流从第一个内容块到最后一个内容块的时间除以 token 数减一；token 间隔是相邻内容块到达时刻之差，不含第一个和第二个之间的那一个。

时延指标由 `grader.performance_metrics` 从每个检查项的原始记录归并。除明确指定的分位数外，取各适用计划、操作、故障或 SDK 的最大值。取消时已完成的动作剩余延迟为零。测量缺失、负值、非数或无穷大一律不填。只有 `decode_resume_max_ms` 可选，因为故障发生时流可能已发完全部 token，仅当参考侧证实故障前已发完所有内容时才免比。

`native.json` 和 `result.json` 顶层的 `performance_metrics` 保存这些以毫秒计的数值。参考答案只根据正确性判定。监督程序要求提交的每项性能达到同机同配置参考答案的 95%，即 `0.95 × 提交耗时 ≤ 参考耗时`。例如参考为 100 ms 时，提交 105 ms 达标，106 ms 未达标。

#### 结果归并

- 一个检查项在一个种子上的结果由它适用的各计划归并：任何一个计划 FAIL 即 FAIL，全部 PASS 才 PASS，否则是 INCONCLUSIVE（没有观测到）、VERIFIER_BUG 或 ERROR_INFRA。
- 没有通过的测试一律不得分，包括构建失败、超时和没有观测到；其他测试照常得分。主机不满足条件时评分不开始，不产生成绩。
- `native.json` 的整体结果只看 32 个必过项：有一个 FAIL 即 FAIL，全部 PASS 才 PASS，否则 INCONCLUSIVE。
- `terminal.py` 把 PASS 和 FAIL 之外的状态都记为 INCONCLUSIVE（原状态留在 `native_status` 里）。`result.json` 的整体结果同样只看 32 个必过项。发送器的 CPU 位置不对时，只有 `S11-KV-003`、`S11-PERF-001` 和 `S11-PERF-002` 没有观测到。收尾时残留的容器和网络记在 `terminal` 里，不影响任何检查。
- 监督程序另按 `profile.json` 的覆盖要求记录差异：5 次采集在 `arm-observations.jsonl` 里各有一行，每行至少 78 个请求、70 个有应答、4 台设备；6 个进程内角色在 `inner-roles.jsonl` 里都有记录。

在 `tests/grading/` 下运行 `python3 -B -m unittest discover` 可复核判据和 SDK 检查。在 `tests/` 下运行同一命令可复核适配器和采集程序，事先要把 `tools/image/stage-inputs` 准备的 `shared` 目录加入 `PYTHONPATH`，并需要 jsonschema。

### 种子

固定种子 41101 写在 `grading/evidence.py`、`grading/checks.json` 和 `profile.json` 里。它决定负载的内容和到达序列，以及断链落在哪台 decode 设备上。decode 的 DEVICE_ERROR 和 ENGINE_KILL 落在注入时打开序列最多的设备上，后一次优先选没有出过故障且至少有 4 个序列的设备。每次采集的盐值是随机生成的，不由种子决定。

### 主机条件

主机负载和内存总量不作核对。其余条件由适配器在读取提交之前核对，不满足时评分不开始，以退出码 3 结束。

- x86-64 的 Linux 主机，CPU 支持 x86-64-v3 指令集（SimAccel 的核心库按它编译）。
- Docker Engine 经本机的 Unix 套接字访问，使用 cgroup v2；采集程序在容器里读 `cpuset.cpus.effective`、`memory.max` 和 `memory.swap.max` 来核对节点的资源限制。
- 评测进程可用的 CPU 中至少有 20 个物理核，同一个核的两个超线程只算一个。`evaluate.py` 每个核取一个 CPU，按物理封装和核的编号排序，取前 20 个：第 1 到 4 个给 `gw`；第 5、6 个给 `n1`，第 8、9 个给 `n2`，第 11、12 个给 `n3`，第 14、15 个给 `n4`；第 7、10、13、16 个给四台设备；第 17 个给互联服务，第 18 个给权重校验；第 19、20 个给评测方的客户端（发送和控制各一个）。划分是运行时算出来的，没有固定的 CPU 编号，记在 `cluster-config.json` 里。
- 暂存位置至少有 12 GiB 可用空间。默认是 `/dev/shm`，那里的文件占用内存。
- 运行适配器的账号是 root，或者能不输密码使用 sudo。
- 为使两次计时可比，应避免主机上的其他负载。发压器的晚发量只作记录。证据收集仍要求时钟可对齐、CPU 位置正确且无缺失请求。
- 适配器一侧需要 bash、Python 3、GNU patch 和 sha256sum；评测容器里需要 Python 3 及 jsonschema 和 PyYAML。评分镜像和构建镜像已经提供。
- 内存只有各容器自己的上限：`gw` 8 GiB，`n1` 到 `n4` 各 6 GiB（同一时刻只有一套部署），评测容器 16 GiB，构建 8 GiB。本题的文件没有给出主机内存的总量。

直接运行 `tests/run` 时可以设置的变量：`CB_DOCKER`（Docker 命令，缺省为 `docker`）、`CB_F2_VENDOR`（必须设置）、`CB_S11_STORAGE`、`CB_S11_BUILD_IMAGE` 和 `CB_S11_NODE_IMAGE`。`DOCKER_HOST` 如果设置，必须是本机的 Unix 套接字。

## 埋设的缺陷

起始代码中有 14 处缺陷、3 处陷阱和 4 处缺失。缺陷是现有行为与变更单不符的地方；陷阱是现有实现里的一个性质，照最直接的办法扩展时会出错；缺失是变更单要求而现有代码完全没有的功能。下表的路径相对于 `environment/app/codebase/`。评分程序不读取这份清单。

| 名称 | 位置 | 内容 | 发现它的检查 |
| --- | --- | --- | --- |
| pilot-export-then-free（缺陷） | `engine/src/sched.rs` 的 `pilot_handoff`、`retire`，`engine/src/handoff.rs` 的 `export_prefill` | 试点实现导出提示词的块之后立刻结束序列，块随即回到后进先出的空闲栈或可淘汰的前缀缓存；注释却说导出是快照。下一次 prefill 在导入的传输结束之前就复用这些块，decode 一侧从别的请求的 KV 继续 | `S11-KV-001`、`S11-EQ-001` |
| lifo-reserve-evictable-cache-preemption（陷阱） | `engine/src/kv.rs` 的 `give_back`、`insert`、`evict`，`engine/src/sched.rs` 的 `ensure`、`preempt` | 释放的块放在栈顶并最先被分配；序列结束后缓存的提示词块没有引用，内存紧张时按最久未用淘汰；抢占挑最新的序列。除非引擎自己把导出的块记为占用，这几条路径都可能改写尚未答复的导出；待传的导出占满 prefill 池时还必须反压 | `S11-KV-001`、`S11-KV-003` |
| resume-position-and-block-size（缺陷） | `engine/src/handoff.rs` 的 `resume_position`、`from_json`，`gateway/internal/route/router.go` 的 `blockTokens`，`control/fennel_control/registry.py` 的 `BLOCK_TOKENS_DEFAULT` | decode 一侧从“块数乘每块 token 数”的位置继续，而不是提示词长度（最后一块不满）；交接记录默认每块 16 个 token，评分的设备是 32；路由也用写死的 16 估算 KV | `S11-PAIR-002`、`S11-EQ-001` |
| proto3-defaults-and-field-names（缺陷） | `engine/src/handoff.rs` 的 `SamplingParams`，`gateway/internal/pd/handoff.go` 的 `KvHandoff`，`proto/fennel/handoff.proto` | 交接记录像 proto3 JSON 那样省略默认值（temperature 0、seed 0），Rust 解码器却把缺失的 temperature 和 top_p 补成 1.0，并且只把 seed 当作 JSON 数字读；Go 一侧用驼峰字段名和字符串编码的 64 位整数，Rust 一侧用下划线字段名和数字。交接之后贪心请求变成采样请求，种子改变 | `S11-PAIR-003`、`S11-EQ-001` |
| generic-json-relay-float64（缺陷） | `gateway/internal/pd/handoff.go` 的 `ForwardHandoff`，`gateway/internal/engine/client.go` 的 `DecodeLoose` | 经 `map[string]any` 转发交接记录，64 位的种子和导出标识变成 float64，超过 2^53 时丢失精度 | `S11-PAIR-003` |
| text-decoder-state-not-carried（缺失） | `engine/src/sched.rs` 的 `admit`，`engine/native/bridge.c` 的 `fx_text_push`，`engine/src/handoff.rs` 的 `KvHandoff` | 引擎的每个序列都新开一个分词器文本流。在第一个 token 之后（或续接之后）接手的 decode 设备，如果不把已生成的 token 重放进解码器，就会丢掉被扣住的 UTF-8 字节和停止串前缀；试点的交接记录也没有 decode 一侧重做 prefill 所需的提示词 token | `S11-EQ-002` |
| dispatch-timeout-redispatch（缺陷） | `gateway/internal/engine/client.go` 的 `Retryable`，`gateway/internal/api/chat.go` 的 `dispatch`，`gateway/internal/config/config.go` 的 `DispatchTimeout` | 引擎 5 秒内（含排队）没有开始处理，网关就把请求改派给另一个副本并把超时当作可重试，却不取消第一个引擎，后者继续 prefill。只有一台 prefill 设备而它又繁忙或变慢时，提示词被 prefill 两次 | `S11-DUP-001`、`S11-FLT-004` |
| late-disconnect-detection（缺陷） | `gateway/internal/api/chat.go` 的 `relayStream`，`engine/src/api.rs` 的 `run_stream`，`engine/src/sched.rs` 的 `emit`、`command` | 网关只有写失败时才发现客户端关闭，并且从不调用引擎的取消；引擎只在发出 token 时检查取消，不把已取消的请求移出等待队列，也不观察空闲连接。prefill 和 KV 传输期间没有 token 可写，两台设备上的工作继续进行，导出一直不释放 | `S11-CAN-001` |
| export-ttl-release-and-import-defaults（缺陷） | `engine/src/handoff.rs` 的 `EXPORT_TTL_MS`，`engine/src/sched.rs` 的 `reap_pilot_exports`，`engine/native/bridge.c` 的 `fx_release`、`fx_import`、`fx_open` | 试点实现在导出创建 5 秒后一律释放，不管导入是否还在链路的队列里（导入随后以 UNKNOWN_EXPORT 失败）；忽略 `ReleaseExport` 返回的未送达计数（互联没有送达时导出泄漏）；导入总是带 `release=1`，等链路时沿用库的默认值 120 秒 | `S11-KV-002`、`S11-KV-003`、`S11-FLT-001`、`S11-LEAK-001` |
| device-errors-all-fatal（陷阱） | `engine/src/sched.rs` 的 `handle_error`、`recover` | 任何意外的设备状态都走到 `recover()`：重置设备，让所有运行中的请求失败。把 LINK_ERROR（导出还在，稍后重试）或 UNKNOWN_EXPORT（KV 已失，重做 prefill）也交给它，一次链路故障就变成整台设备的故障 | `S11-FLT-001`、`S11-FLT-003` |
| serving-config-version-skew（缺陷） | `engine/src/control.rs` 的 `CONFIG_POLL`，`engine/src/sched.rs` 的 `command`，`gateway/internal/route/registry.go` 的 `ServingView`，`control/fennel_control/serving.py` | 引擎每 5 秒、网关每秒读一次配置，派发的工作不带版本；遇到别的角色时引擎不作声地保持同机方式；控制面、它的内部视图、网关的镜像和接口约定对池大小的字段名各不相同（`prefill_replicas`、`prefill_devices`、`prefill`），名字对不上时解码成 0 | `S11-CFG-001`、`S11-CFG-002`、`S11-CFG-004` |
| serving-config-colocated-only（缺失） | `control/fennel_control/serving.py` 的 `put` | PUT 以 400 `unsupported_mode` 拒绝分离配置，没有 applying 状态，并发变更不返回 409，只校验 mode | `S11-CFG-001`、`S11-CFG-004` |
| federated-metrics-double-count（缺陷） | `gateway/internal/metrics/metrics.go` 的 `Render`，`engine/src/metrics.rs` 的 `STEP_BUCKETS_MS` | 网关的 `/metrics` 把引擎每一行以 `fennel_` 开头的指标再导出一遍，评测方对各指标地址求和时，引擎新增的计数器被算两次；现有直方图的单位是毫秒，约定要求秒 | `S11-OBS-001`、`S11-OBS-002`、`S11-OBS-003` |
| billing-per-engine-leg（缺陷） | `gateway/internal/api/chat.go` 的 `bill`，`gateway/internal/billing/reporter.go` 的 `Run`，`control/fennel_control/ledger.py` 的 `add` | 转发层为每一段报告完成的引擎调用各写一条账目（prefill 一段加 decode 一段，提示词计费两次）；上报程序在结果不明时重发 POST，账本插入时不做幂等 | `S11-BIL-001` |
| no-decode-continuation（缺失） | `gateway/internal/api/chat.go` 的 `relayStream`，`engine/src/sched.rs` 的 `recover`，`engine/src/api.rs` 的 `parse_request` | 第一个 token 之后设备出故障，流以 `stream_interrupted` 结束；引擎的接口不能从已知的 token 续接，网关也不记录已送达的 token 以便去重 | `S11-FLT-002` |
| colocated-chunking-slo-split（陷阱） | `engine/src/sched.rs` 的 `Scheduler::new`，`control/fennel_control/serving.py` 的 `PREFILL_CHUNK_TOKENS` | 同机方式下 prefill 分块是拿首 token 时延换 token 间隔。分离之后这份预算要重新分配：prefill 池的排队和分块、第一和第二个 token 之间的传输、链路各方向先进先出造成的队头阻塞、decode 的批处理；想当然的设计会让首 token 时延变差 | `S11-PERF-001`、`S11-PERF-002` |
| live-decode-migration（缺失） | `engine/src/sched.rs`、`engine/src/handoff.rs`、`gateway/internal/engine/` | 旧调度器没有为迁移中的只读前缀保留块，也没有在 D2 失败时保留 D1 的输出所有权再交给 D3。暂停后整表复制需约 301 毫秒，迁移时会拉长相邻 token 的间隔 | `S11-MIG-001` |
| sdk-retry-after-status（缺陷） | `sdk/python/fennel/_client.py` 的 `_send`、`ChatStream.__iter__`，`sdk/typescript/src/client.ts` 的 `send`、`ChatStream` | 两套 SDK 对 429、500、502、503、504 和传输错误重试，不看 `X-Fennel-Definite`，默认重试两次，断流后重新打开并跳过已送达的事件（等于再执行一次），每次尝试换新的请求标识（Python 在调用者没有给标识时），忽略 Retry-After，每次读的超时是 5 秒，分离之后第一和第二个 token 之间的间隔或一次回退可能超过它 | `S11-SDK-001` |
| sdk-cancel-keeps-socket（缺陷） | `sdk/python/fennel/_client.py` 的 `ChatStream.close`，`sdk/typescript/src/client.ts` 的 `ChatStream.cancel` | Python 的 `close()` 把流还没读完的连接放回连接池，TypeScript 的 `cancel()` 只置一个标志。服务器看不到客户端离开，取消传不到设备 | `S11-SDK-002` |
| sdk-sse-parsing（缺陷） | `sdk/python/fennel/_sse.py` 的 `iter_events`，`sdk/typescript/src/sse.ts` 的 `SSEParser`，`sdk/typescript/src/client.ts` 的 `ChatStream` | Python 要求 `data: ` 后面有空格，并把没有 `[DONE]` 的流当作完整；TypeScript 只按两个换行符分事件，把注释行交给 JSON 解析，并且逐块解码，把跨块的 UTF-8 字符拆坏 | `S11-SDK-001` |
| ts-int64（缺陷） | `sdk/typescript/src/client.ts` 的 `toWire`、`create` | TypeScript SDK 用 `Number()` 转换种子、用 `JSON.parse` 解析用量，超过 2^53 时不精确 | `S11-SDK-003` |
