# 25 道题的环境隔离检查

本文记录解题镜像配方、被测代码的执行路径和评分证据的去向。

## 检查范围

| 环境 | 应当提供的内容 | 检查方式与边界 |
| --- | --- | --- |
| 解题 | 题面、起始材料、公开依赖和工具链 | 逐题检查 `instruction.md` 和 `environment/`，以及构建配方引用的镜像。仓库没有强制执行解题端的网络、挂载或凭据策略，需由运行 Agent 的平台落实。 |
| 被测运行 | 构建、部署、服务、自测、SDK 和运维工具所需的最小权限 | 沿 `tests/test.sh`、`tests/run` 和实际启用的适配器检查启动命令、用户、命名空间、设备和挂载。凡执行提交提供的程序都计入这一侧，包括评分器调用的子进程。 |
| 评分 | 负载、期望结果计算程序（oracle）、设备管理、故障注入、观测、判分和收据 | 检查哪些角色持有管理接口、密钥和证据写权限。只读挂载能限制写入，仍可能让进程读到内容。镜像里存在控制工具也不能证明进程能连接管理接口。 |

25 份配方中 `FROM` 和 `COPY --from` 共引用 16 个不同的 Linux/amd64 镜像。逐题检查覆盖清单、配置和去重后 76 个压缩层的 SHA-256（共 5,379,015,936 字节），以及层内文件路径、S2 的嵌套归档、最终阶段复制范围和 X2 从 npm 下载的 TypeScript 压缩包摘要。文件层检查不覆盖全部评分依赖镜像，也不能检测所有改名、内嵌或构建时生成的材料。下表的镜像列显示摘要前 8 位，点击题号可查完整摘要；箭头左侧为额外文件来源，右侧为最终基础镜像。

解题配方把 S12、S13、S14 的运行时导入范围限制为两个客户端库和词表。检查了这三组动态库的直接依赖，均只声明 `libc.so.6`。S18 复用运行镜像最底下的 10 个工具链层，只导入虚拟环境、语料和运行时锁。

## 隔离方式

- **S18 的检查点卷。** [文件系统](../tasks/s18/tests/checkpoint_fs.c)由[评分端](../tasks/s18/tests/device.py)运行，七个节点只能挂载导出的 FUSE 卷。故障表、底层目录和日志都留在评分端。
- **X2、S9、S8、S5、S13、X5 的提交进程。** [共用启动器](../tools/inputs/shared/grader/cb_sandbox.py)把提交进程放入独立的 Docker 容器。评分端通过专用 Unix 套接字启动程序、传递标准流并请求进程状态和信号。提交容器内的启动器保留降权和进程控制权限，提交程序以非特权身份运行。两侧使用独立的挂载和 PID 命名空间，部分检查共享回环网络和任务所需的工作文件。启动器不向提交进程提供 Docker 接口。
- **S12 和 S14 的公开运行时。** 需要 SimAccel 的提交角色只获得公开客户端库、分词库、词表和适用的公共套接字。S14 的 SDK 通过判分容器的回环网络访问脚本服务器。
- **跨进程证据。** S3、S18、S19、S20、X5 等题的工作负载会和提交代码交互或在同一进程运行，判定以外部记录、独立重放或结果比对为准，不采信自报信息。

### 所有题共用的权限

[`grade`](../grader/grade) 转发多数 `CB_*` 变量，并将指向目录的值加入共享挂载。已被可写共享目录覆盖的路径会跳过单独的只读挂载。评分时使用独占、可重置的主机，提交放到共享目录之外。

[外层评分容器](../grader/grade#L221) 使用特权模式和主机的 PID、网络、IPC、UTS、cgroup 命名空间。它能操作本机 Docker 引擎。[镜像构建](../tools/image/build#L32)打包整份检出，[入口](../tools/image/entrypoint#L158)再复制到输出目录旁边。因此只能运行可信来源的评分镜像。按题裁剪能减少跨题材料，但不会改变进程权限。被测容器由同一引擎单独启动，其挂载和权限取决于各适配器。

提交放在共享目录之外时，`tests/test.sh` 为它生成显式 `:ro` 挂载；放在 `/tmp` 下时，提交只通过可写的 `/tmp` 共享挂载提供。

[监督程序](../tools/inputs/shared/grader/supervisor/single_host.py)核对源码摘要、容器事件、镜像、覆盖与适配器结论，并计算成绩和收据。[收据](../tools/inputs/shared/grader/supervisor/single_host.py)分别记下声明角色和实际出现的角色。原始证据由适配器独立采集。

## 逐题检查

### 阶梯题

| 题目与解题镜像 | 提交在哪里执行 | 判分和观测在哪里执行 |
| --- | --- | --- |
| [F1-D2](../tasks/f1-d2/environment/Dockerfile) `1f02c236`，公开任务包 | 离线构建、部署器、单个节点，节点管理器降权启动服务 | [评测容器](../tasks/f1-d2/tests/run#L128)持有 Docker 套接字 |
| [F1-D3](../tasks/f1-d3/environment/Dockerfile) `1f02c236`，公开任务包 | [复用 D2](../tasks/f1-d3/tests/run) 的构建和节点，另有故障卷 | [FUSE 辅助容器](../tasks/f1-d2/tests/cluster.py#L58)使用主机 PID 和额外能力 |
| [F1-D4](../tasks/f1-d4/environment/Dockerfile) `0fe2f683`，公开任务包 | 单独的构建、部署和集群节点容器 | [原生评测程序](../tasks/f1-d4/tests/run#L165)以高权限管理节点和虚拟卷 |
| [F1-D5](../tasks/f1-d5/environment/Dockerfile) `1f02c236`，起始代码 | 服务、部署和 [SDK 执行容器](../tasks/f1-d5/tests/run#L358)分开 | 观测端经 [SDK 代理](../tasks/f1-d5/tests/sdk_isolation.py)及存储日志取证 |
| [F2-D2](../tasks/f2-d2/environment/Dockerfile) `30596c1c → 1f02c236`，Go 依赖 | 离线构建，部署器、服务节点和设备分容器 | [评测端](../tasks/f2-d2/tests/run#L151)有引擎接口，[设备](../tasks/f2-d2/tests/evaluate.py#L75)区分公共与管理套接字 |
| [F2-D3](../tasks/f2-d3/environment/Dockerfile) `30596c1c → 1f02c236`，Go 依赖 | 构建、部署、节点与模拟设备分离 | [评测端](../tasks/f2-d3/tests/run#L163)持有 Docker 接口，[设备日志](../tasks/f2-d3/tests/evaluate.py#L90)单独存放 |
| [F2-D4](../tasks/f2-d4/environment/Dockerfile) `30596c1c → 1f02c236`，Go 依赖 | [多个服务节点和部署器](../tasks/f2-d4/tests/cluster.py#L114)使用受限身份，设备独立运行 | [原生评测端](../tasks/f2-d4/tests/run#L136)负责构建、设备调度和取证 |
| [F3-D2](../tasks/f3-d2/environment/Dockerfile) `1c125780`，训练环境和语料 | 构建和平台角色运行提交 | [离线判分和外部观测](../tasks/f3-d2/tests/run#L174)分开，观测器可操作引擎 |
| [F3-D3](../tasks/f3-d3/environment/Dockerfile) `c9c20a34 → abd627d7`，训练环境和语料 | [控制和工作节点](../tasks/f3-d3/tests/python/multinode/multinode_sandbox.py#L234)降权运行，共享检查点 | [外部驱动](../tasks/f3-d3/tests/python/multinode/multinode_driver.py)观测并独立重放 |

### 场景题

| 题目与解题镜像 | 提交在哪里执行 | 判分和观测在哪里执行 |
| --- | --- | --- |
| [S1](../tasks/s1/environment/Dockerfile) `ff59d88f`，含 RocksDB | 独立的提交镜像，服务、自测与 SDK 角色分开 | [评测端](../tasks/s1/tests/run#L268)从外部调度，SDK 通过内部网络收发请求 |
| [S2](../tasks/s2/environment/Dockerfile) `655f641f → abd627d7`，只导出公共运行库 | [独立启动器](../tasks/s2/tests/sidecar_launcher.py)将提交进程放入单独容器 | [评测容器](../tasks/s2/tests/execute#L53)持有引擎接口、冻结资产和控制材料 |
| [S3](../tasks/s3/environment/Dockerfile) `abd627d7`，工具链 | [工作节点](../tasks/s3/tests/cluster.py#L239)降权执行，提交与固定训练负载在进程内交互 | [外部评测端](../tasks/s3/tests/evaluate.py)校验审计连接并重放 |
| [S5](../tasks/s5/environment/Dockerfile) `abd627d7`，工具链 | [本地容器](../tasks/s5/tests/driver.py)运行构建、部署、自测、命令行和 SDK | [评分端](../tasks/s5/tests/fixture/native_suite.py)控制回环服务与进程组，拓扑分开 |
| [S8](../tasks/s8/environment/Dockerfile) `abd627d7`，工具链 | [本地容器](../tasks/s8/tests/driver/native.py)执行构建和场景进程，拓扑另跑 | [判分容器](../tasks/s8/tests/run)独占评分源码、签名包、验签密钥和结论 |
| [S9](../tasks/s9/environment/Dockerfile) `1f02c236`，工具链 | [本地容器](../tasks/s9/tests/local_run.py)接收构建产物、加载协议桥和工作区 | [本地计划](../tasks/s9/tests/local_eval.py)、语料密钥、观测和归约留在评分端 |
| [S11](../tasks/s11/environment/Dockerfile) `3bb75021 → abd627d7`，公共库和词表 | 构建、服务、部署器和 [SDK](../tasks/s11/tests/evaluator/grading.patch#L90)各用容器 | [评测端](../tasks/s11/tests/run#L198)使用主机网络、PID、引擎套接字及只读仓库 |
| [S12](../tasks/s12/environment/Dockerfile) `afac6c1d → abd627d7`，两个客户端库和词表 | [构建](../tasks/s12/tests/run)与[服务](../tasks/s12/tests/deployment.py)只读挂载三个公开文件 | [设备角色](../tasks/s12/tests/fleet.py)使用完整运行时，SDK 另行启动 |
| [S13](../tasks/s13/environment/Dockerfile) `5f08305d → abd627d7`，两个客户端库和词表 | [节点、SDK、计费与账本导出](../tasks/s13/tests/run)各自与管理或判分进程分开，提交侧遮蔽设备实现及 oracle 目录 | [本地评分](../tasks/s13/tests/local_score.py)和[试验采集](../tasks/s13/tests/trial.py)通过进程通道调用提交 |
| [S14](../tasks/s14/environment/Dockerfile) `78f13b6f → abd627d7`，两个客户端库和词表 | [提交角色](../tasks/s14/tests/driver.py)使用工具链镜像与只读客户端目录 | [受信镜像](../tasks/s14/tests/image/Dockerfile)用于文件导出、设备和判分 |
| [S18](../tasks/s18/environment/Dockerfile) `cea5e1ac → 1f02c236`，Python 环境、语料和锁 | [节点](../tasks/s18/tests/cluster.py)只挂载 FUSE 共享卷，镜像里的拦截工具被只读挂载遮蔽 | [外部驱动](../tasks/s18/tests/driver.py)按请求注入故障并核对记录 |
| [S19](../tasks/s19/environment/Dockerfile) `31bacd4a`，冻结训练环境 | [独立节点](../tasks/s19/tests/cluster.py#L187)只读挂载程序与负载，使用共享数据卷 | [外部观察器](../tasks/s19/tests/observe.py)采样进程并接收训练事件 |
| [S20](../tasks/s20/environment/Dockerfile) `99394c83`，训练和构建工具 | [专用部署器](../tasks/s20/tests/topology.py#L153)持本轮 SSH 凭据，向节点启动服务 | 节点内有 SSH 服务，外部评测程序调度故障和重放 |

### 综合题

| 题目与解题镜像 | 提交在哪里执行 | 判分和观测在哪里执行 |
| --- | --- | --- |
| [X2](../tasks/x2/environment/Dockerfile) `abd627d7`，另校验 TypeScript 压缩包 | [SDK 容器](../tasks/x2/tests/run)只读挂载 SDK 构建产物 | [SDK 判分](../tasks/x2/tests/sdk_grade.py)独占评分材料与结果目录，采集端另有引擎接口 |
| [X3](../tasks/x3/environment/Dockerfile) `cdfcba6f`，构建工具和 kubectl | [构建](../tasks/x3/tests/driver/offline_build.py#L123)使用跟踪能力，服务运行于 kind，SDK 独立 | [内核观察器](../tasks/x3/tests/driver/protected_access.py#L44)使用特权和主机 PID |
| [X5](../tasks/x5/environment/Dockerfile) `abd627d7`，工具链 | [本地容器](../tasks/x5/tests/regional.py)运行客户端构建、SDK 和 drctl，双区服务分容器 | [本地判分](../tasks/x5/tests/local_sandbox.py)独占评分源码与结果，[放置检查](../tasks/x5/tests/docker_placement.py)核对部署 |

## 复核方法

1. **离线检查。** 在仓库根目录运行 `bash tools/check-offline`。[解题材料测试](../tools/tests/test_isolation.py)检查上下文、隐藏标记、符号链接、镜像摘要格式、公开复制范围和 X2 的包校验。改动镜像摘要后需重新审查文件层。公共工具链 `abd627d7` 带有模拟器客户端、分词器源码和管理协议定义；协议定义本身不授予管理权限。
2. **解题镜像。** 以每道题的 `environment/` 单独作为构建上下文。只把最终镜像和题面交给 Agent。不要挂载检出、构建缓存、Docker 接口或模型服务密钥。规范评测需限制外网和宿主访问，避免直接读取公开的评分代码与答案。逐题运行公开自测并验证工具链和客户端库的路径。
3. **实际角色。** 在独占主机上用无害的测试提交覆盖构建、部署、SDK、自测、服务及运维工具。逐个登记镜像 ID、有效 UID、能力、挂载模式、命名空间、网络和对端身份。由可信端放置无敏感内容的标记文件，按被测进程的实际身份验证不能读取私有材料、连接控制接口、改写证据或触及其他运行。检查时保留必要的公共设备和业务接口。
4. **结果和清理。** 分别运行参考答案、以提交方式运行的参考实现及有明确缺陷的对照。核对事件、覆盖、`result.json` 和 `.bench/receipt.json`，确保缺证据的运行不会得到有效通过。S/X 题走完同机配对流程。成功、超时和中断三种情况下都检查容器、网络、挂载、临时凭据和工作目录已清理。验收材料保存在仓库之外。
