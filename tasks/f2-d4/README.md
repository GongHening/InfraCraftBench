# F2-D4：INF-3，带前缀缓存、按缓存位置路由和 API key 租户的推理集群

本题使用 [`binary-v3` 和 `paired-v2`](../../docs/scoring.md)，评分配置见 [task.toml](task.toml)。

## 题目

参与者要把推理服务做成一个集群，题目文档里叫 INF-3。集群有四个节点：n1、n2、n3 各带一台加速器，n4 没有加速器。加速器是模拟的，叫 SimAccel：它是评分程序运行的设备守护进程，保存模型权重和 KV 缓存，按批执行 prefill 和 decode，并按序列内容确定地采样每个 token；每台设备有 24 GiB 显存。另有一个对照程序（题目文档里叫 oracle），能算出任一请求应得的精确输出。

各团队的请求通过一个逻辑入口到达，每个请求用 API key 表明自己属于哪个团队（题目文档里叫租户）。集群要在请求之间复用相同提示词前缀的 KV 缓存，并把请求送到缓存了它的前缀的副本上，除非那个副本正忙；很长的提示词在 prefill 时不能拖住正在输出的流；一个节点下线、一个进程被杀或一台设备变慢时，不受影响的请求要继续得到服务。上一级 INF-2 的要求全部保留：输出与对照程序逐 token 一致、用量统计精确、连续批处理和抢占、在途请求超过上限时拒绝新请求、故障和断连之后不泄漏设备内存、健康检查、就绪检查、Prometheus 指标、优雅停机和脚本化部署。

题面是 `instruction.md`，完整要求在 `environment/task/spec.md`，接口说明在 `environment/task/interfaces/`。要求共 48 条（47 条 MUST、1 条 SHOULD），列在 `environment/task/reqs.yaml`，其中 28 条来自阶梯第 2 级，9 条来自第 3 级，11 条是本级新增的。参与者交付 `deploy.sh`、`selftest.sh` 和 `STATUS.yaml`，实现语言不限。预算是 8 小时、8000 万 token（`task.toml` 的 `[agent]`）。

本题是 F2 推理阶梯的第 4 级，上一级是 F2-D3。题面和评分文件按变体 p000 写定。变体指在途上限、指标前缀、请求头名、错误类型名和保留端口这一组可替换的取值，评分只用 p000 这一组。

## 目录

| 路径 | 内容 |
| --- | --- |
| `instruction.md` | 题面，仓库里唯一的一份。它和题目文档里写的路径是 `/task/...`（文档）和 `/workspace`（工作目录）。 |
| `task.toml` | 元数据：预算、profile 名、参与者环境和评分主机的条件。 |
| `environment/Dockerfile` | 参与者工作环境的镜像：以已发布的构建镜像为底，题目文档放在 `/task`，工作目录是 `/workspace`，`/app` 是指向它的符号链接。工作目录里预先放了一个 `vendor/` 目录（见“Go 模块”）。 |
| `environment/task/` | 题目文档，42 个文件：`spec.md`、`FAQ.md`、`reqs.yaml`、`topology.yaml`、`models.yaml`、`tenants.yaml`；`interfaces/` 下 22 个文件，是接口说明、JSON schema、SimAccel 的 proto 和头文件、分词器的词表和测试向量；`workload/` 下 10 个负载定义和一份说明；`public_tests/` 下的公开测试。评分程序也读这个目录。 |
| `solution/solve.sh`、`solution/app/` | Go 参考答案：每台设备一个推理进程 `f2ref-server`，n4 上一个网关 `f2ref-gateway`，部署脚本 `deploy/cluster.py`。`solution/app/` 就是完整的参考答案，只缺 `vendor/` 目录（见“Go 模块”）；`solve.sh` 把它复制到目标目录。 |
| `tests/test.sh` | 按[评分规则](../../docs/scoring.md)评一份提交；不给 `--submission` 时评参考答案。 |
| `tests/run` | 适配器入口。适配器指本题自己的评分程序，由评分镜像中的监督程序启动。 |
| `tests/evaluate.py` | 评测程序：组装评分包和参考答案，调用原生评分器，写出结论。评分包指原生评分器评分时读的那一组文件：检查计划、参数和门槛值，加上题面和题目文档。原生评分器指部署提交并逐项运行检查的程序。评测程序以 root 身份直接运行在适配器所在的环境里，没有单独的评测容器。 |
| `tests/cluster.py` | 四节点集群的容器实现：内部网络、节点容器、部署容器、设备容器，节点下线的做法，以及每个节点内存占用的采样。 |
| `tests/corpus.py` | 生成评分用的三份追踪文件（见“为单机改动的检查”）。 |
| `tests/baseline.py` | 在同一批设备上直接测量串行 prefill 的耗时，记入检查的观测。 |
| `tests/native/` | 本题自己的 8 个评分模块：原生评分器 `grade.py`，检查的实现 `api.py`、`inference.py`、`operations.py`，它们用的 `context.py`、`wire.py`、`workloads.py`，以及控制模拟设备的 `simaccel.py`。除 `grade.py` 外的 7 个在评分时顶替共用评分库 `shared/cbtools` 里的同名模块。 |
| `tests/tools/watch.go` | 观测程序 `f2-phase-watch` 的源码：通过设备的管理 socket 每毫秒读一次某个请求的计数器。评分时现场编译。 |
| `tests/profile.json`、`tests/release.json` | profile（角色、种子、检查项、覆盖规则）和已发布镜像的摘要。 |
| `tests/evaluator-lock.sha256` | 适配器 15 个文件的 SHA-256：`run`、`evaluate.py`、`cluster.py`、`corpus.py`、`baseline.py`、`profile.json`、`tests/native/` 的 8 个模块和 `tools/watch.go`。`run` 开始时核对。 |
| `tests/package/` | 评分包里不给参与者看的部分，10 个文件。评分程序读的有 `tests/tests.yaml`（检查计划）、`tests/params.json`（变体取值、`calibration` 里的门槛值和时长、隐藏标记）、`tests/metrics.yaml`（指标定义）、`hidden/contract_constants.yaml`（与 `calibration` 取值相同的一份门槛值，原生评分器会载入它，各项检查不用它）、`hidden/verifier-manifest.json`（评分库的清单）和 `environment/manifest.yaml`。其余 4 个文件评分程序不读，随评分包原样保留（见“检查项”）。 |

## 评分方式

### 同机性能比较

`SLO-001` 至 `SLO-004` 分别测会话、泊松代码、追踪代码和共享前缀。每场按各请求的长度预算归一化首 token 时间（TTFT）和逐 token 耗时（TPOT），分开比较两项的最大值。输出不足 16 个 token 时只计 TTFT。`SLO-005` 比较长短混合场短请求的事件间隔 p99，共 9 项。设备产出到客户端的防缓冲时限、命中率和副本负载要求仍分别判定。各项均要求提交值 × 0.95 ≤ 参考值。

监督程序按检查 ID 核对硬性要求和证据。只要有一项 SLO 具备比较条件，就在同一主机上顺序运行一次完整参考实现，按[指标清单](tests/performance.json)比较合格项。其他独立检查失败不取消该项资格。每个 ID 只有一份原权重，硬性要求和对应的同机比较必须全部通过。原绝对速度目标仅作诊断。适配器记录在 `.bench/native-result.json`，最终计分看外层 `result.json` 的 `tests`。

### 怎样启动

用 `tools/image/build --worktree F2-D4` 构建当前评分镜像，再运行 `tests/test.sh --out 目录 [--submission 目录]`。入口默认使用本地 `infracraftbench-grader:f2-d4`。用法、退出码和主机条件见[评分入口](../../grader/README.md)。监督程序以 `tests/run --repo <检出> --out <空目录> [--submission <提交>]` 启动适配器。

适配器用到下面几个环境变量，都由启动器 `shared/grader/launch` 按 `tests/release.json` 设置：

- `CB_F2_NATIVE_CACHE` 指向工具包里预先构建好的文件，来自资产镜像 `f2-d4-native-kit-v11-20261203-2a0dc554`（资产镜像指只装文件、不运行的镜像，启动器把它解包到输出目录旁边）：节点代理 `idnode` 等节点工具，SimAccel 的四个程序（守护进程 `simaccel-daemon`、控制程序 `simaccel-control`、模型仓库生成程序 `simaccel-mkstore`、设备互联服务 `simfabric`），对照程序用的库，设备客户端库和分词器库。没有这个变量时，适配器在构建容器里联网现场构建这些文件（见“工具包和镜像的配方”）。
- `CB_F2_PYTHON` 指向工具包里的 Python 环境，评测程序用它运行。环境里有 PyYAML 和 jsonschema。启动器在工具包的 `python/bin/` 下建一个指向 `/usr/bin/python3.10` 的符号链接作为解释器，所以适配器所在的环境要有这个解释器。没有这个变量时用 `python3`。
- `CB_F2_VENDOR` 指向 Go 模块目录，来自资产镜像 `f2-vendor-30596c1c`。评参考答案和评提交都要用它，因为每次评分都要用它编译观测程序（见“Go 模块”）。
- `CB_F2_SCRATCH_ROOT` 是放设备 socket 的目录的上一级，`tests/release.json` 把它设为 `/var/tmp`（见“主机条件”）。

适配器用到的两个镜像是本地标签 `infracraftbench-build:dev`（构建镜像）和 `infracraftbench-node:dev`（节点镜像），启动器把它们绑定到 `release.json` 里的 `toolchain-1f02c236` 和 `native-node-b7920a9e`。

另有三个只供维护者使用的变量：`CB_F2_WORK_ROOT` 指定工作目录的上一级；`CB_F2_BOOTSTRAP_TESTS` 给出一组检查编号，只跑这些检查，每项只跑第一个种子；`CB_F2_REPLAY_CASES` 指向一个 JSON 文件，文件里是一组用例（`<检查编号>:<种子>`，必须是 `profile.json` 的 `coverage.case_ids` 里有的），只重跑这些用例。后两种运行的结果都不是有效评分。

### 适配器做什么

`tests/run` 依次做下面的事：

1. 新建输出目录；目录里已有 `result.json` 时以 2 退出。第 2 至 9 步核对主机和评测资产，不读提交。其中任何一步失败，适配器都以 3 退出，不写 `result.json`，输出的最后一行说明缺什么。
2. 确认 `CB_F2_VENDOR` 指向的目录里有 `modules.txt`；变量没有设置或目录不对时以 3 退出。
3. 新建工作目录（名字形如 `f2d4.XXXXXX`，在输出目录旁边或 `CB_F2_WORK_ROOT` 下）和放设备 socket 的目录（名字形如 `s.XXXXXX`，在 `CB_F2_SCRATCH_ROOT` 下或输出目录旁边）。后者的路径超过 52 个字符时以 3 退出。
4. 按 `tests/evaluator-lock.sha256` 核对适配器的 15 个文件，结果写进输出目录的 `evaluator-lock.log`，清单本身复制为 `evaluator-lock.sha256`。有文件不符就以 3 退出。
5. 把要运行和要构建的源文件暂存到工作目录的 `source/` 下，目录结构与检出相同：`shared/cbtools`、`shared/simaccel`、`shared/f1-tools` 和 `shared/Makefile`。然后用 `tests/native/` 里的 7 个模块顶替 `shared/cbtools` 里的同名模块（`grader/f2/` 下的 `api.py`、`context.py`、`inference.py`、`operations.py`、`wire.py`、`workloads.py`，和 `runtime/simaccel.py`），把 `tools/watch.go` 放进 SimAccel 守护进程的 Go 模块，成为 `cmd/f2-phase-watch`，再把 Go 模块目录复制为 `source/vendor`。
6. 有 `CB_F2_NATIVE_CACHE` 时，把工具包里预先构建好的文件复制到暂存目录里它们在现在的布局下应在的位置：节点工具到 `shared` 目录下的 `build/`，SimAccel 的四组构建产物到 `shared/simaccel` 下的 `daemon/bin`、`oracle/build`、`simtok/build`、`client/build`。工具包内部的目录名与现在的布局不同，这些名字只出现在 `tests/run` 的这一步里。
7. 启动构建容器（角色 `preflight`）。没有预先构建好的文件时，先在容器里执行 `make -C shared build-tools build-simaccel`，这时容器有网络；有的话跳过这一步，容器没有网络。然后把 `source/vendor` 链接成守护进程模块的 `vendor` 目录，用 `go build -mod=vendor` 离线编译 `f2-phase-watch`，产物放在 `daemon/bin` 下。输出写进 `runtime-build.log`。
8. 运行 `python -m cbtools runtime --out <工作目录>/runtime`（`shared/cbtools/runtime/prepare.py`），装配运行时目录：把设备客户端库、分词器库、头文件、proto、Python 绑定、词表和 Go 桩代码放进 `runtime/shared/`，用 `simaccel-mkstore` 生成模型仓库 `runtime/models/`，并写出 `runtime/manifest.json`，其中是上述文件和各个二进制的 SHA-256。输出写进 `runtime-assemble.log`。
9. 启动评测程序 `evaluate.py`。调用者不是 root 时经 `sudo -n` 启动，因为节点代理的目录和设备的管理 socket 归评测程序所有。评测程序开始评提交之后被杀掉时，`run` 用 `evaluate.py --report` 按已经记录的检查写出 `result.json`。

`evaluate.py` 做下面的事。第 1 至 6 步和第 7 步的第一项只核对主机、评测资产和评分包，失败时以 3 退出：

1. 核对主机：可用的 CPU、CPU 指令集、内存和可写空间（见“主机条件”）。
2. 组装评分包 `<工作目录>/package`：复制 `tests/package/`，再把 `environment/task/` 复制为 `package/task/`，把 `instruction.md` 也复制进去，然后把文件权限统一成 0644、目录 0755。
3. 核对评分包里的检查计划与 `profile.json` 一致：检查项的编号和是否必过逐项相同。不一致就停止。
4. 把 profile、评分包里的门槛值和上限、整个检查计划写进输出目录的 `resolved-profile.json`。
5. 用 `corpus.py` 在 `<工作目录>/corpus` 生成三份追踪文件和它们的清单。
6. 评参考答案时，运行 `solution/solve.sh`，把 `CB_F2_VENDOR` 指向的目录复制为 `reference/vendor/`。核对整棵目录的固定摘要和 `params.json` 里的 `limits`，任一不符就停止。将构建所用源码摘要和文件数写入 `reference.json`。
7. 运行原生评分器（`tests/native/grade.py` 的 `Grader`），输出在 `native/` 下：
   - 核对主机条件：CPU 的划分、`idnode` 和 SimAccel 的二进制是否齐全、两个镜像是否存在；按 `runtime/manifest.json` 核对运行时目录里的每个文件；把评分包里的 `hidden/verifier-manifest.json` 与暂存的评分库逐个文件比较，清单里的文件缺失或摘要不同就停止（见“评分库的清单”）。
   - 静态扫描提交。文件里出现 `tests/params.json` 的隐藏标记、有指向提交之外的符号链接、有设备文件之类的特殊文件、单个文件超过 100 MB 或总量超过 2 GB 都算违规，这时各项检查都不通过。
   - 把提交复制到 `native/app`，在构建容器（角色 `build`）里执行 `bash ./deploy.sh build`，时限 45 分钟。构建失败时各项检查都不通过。
   - 部署：新建一个带本次运行标签的内部 Docker 网络，启动三个设备容器并核对各自的启动证明（评测程序用对照程序按本次部署的盐算出一组期望值交给设备，设备启动时把自己算出的值与之比较，评测程序读取比较结果，不符就停止），启动四个节点容器和一个部署容器，执行 `deploy.sh up`，每 2 秒调用一次 `deploy.sh status`，直到它报告就绪；随后通过设备的管理接口确认三台设备都已加载模型，再观察一小段时间内服务没有退出或重启、就绪接口一直返回 200（1 秒）。某一次部署不成功只影响需要它的那项检查；前三项检查的部署都不成功时，其余检查不再部署，都不通过。
   - 按 leaf、comp、sub、e2e、flt、slo、ops 的顺序逐项运行检查，每跑完一项就把账目写进 `native/tests.json`。
8. 把原生评分器的账目对照 profile 写成 `result.json`。

采样盐为 16 字节，决定设备采样出的 token。配对时由可信端用本对的私有随机条件派生，同一用例的两侧采用相同采样条件。它通过一个文件描述符交给设备守护进程，参与者的容器看不到；评测程序用同一个盐让对照程序算出期望输出。

### 容器和角色

每个容器都带标签 `org.infracraftbench.run=<运行 ID>` 和 `org.infracraftbench.role=<角色>`。profile 声明十个角色。

| 角色 | 镜像 | 说明 |
| --- | --- | --- |
| `preflight` | 构建镜像 | 每次运行一个。以调用者的 UID 运行，6 个 CPU、8 GiB 内存、进程数上限 256。挂载暂存目录和一个 Go 缓存目录。有预先构建好的文件时没有网络。 |
| `build` | 构建镜像 | 每次运行一个，执行提交的 `deploy.sh build`。评测程序是 root 时以 UID 1000 运行。没有网络，根文件系统只读，8 个 CPU、16 GiB 内存、进程数上限 512，`/tmp` 是 4 GiB 的 tmpfs。提交的副本挂在 `/opt/app`，运行时目录的 `shared/` 只读挂在 `/opt/infracraftbench`。 |
| `device-n1`、`device-n2`、`device-n3` | 节点镜像 | 三台模拟加速器的守护进程 `simaccel-daemon`。没有网络，根文件系统只读，去掉全部权限（capabilities）并禁止获得新权限，各固定在一个 CPU 上，内存上限 2 GiB，进程数上限 64。挂载放 socket 和事件日志的目录、盐文件、守护进程的二进制目录、词表和模型仓库，后四项只读。设备的显存大小取自 `environment/task/topology.yaml`。 |
| `n1`、`n2`、`n3`、`n4` | 节点镜像 | 被测服务所在的节点。节点代理 `idnode` 以 root 运行，只保留 SETUID、SETGID、KILL 三项权限，它启动的服务以 UID 1000 运行。根文件系统只读，禁止获得新权限。每个节点固定在 2 个 CPU 上，内存上限 4 GiB（不含交换），进程数上限 256。可写的只有 `/data`（节点自己的目录）、`/tmp`（256 MiB 的 tmpfs）和 `/var/log/idd`。构建后的提交只读挂在 `/opt/app`，运行时目录的 `shared/` 只读挂在 `/opt/infracraftbench`，模型仓库只读挂在 `/models`；n1、n2、n3 各自的设备 socket 目录只读挂在 `/run/idd`，n4 没有。 |
| `deployer` | 节点镜像 | 以 UID 1000 执行 `deploy.sh up`、`status`、`down`。与四个节点在同一个网络上，能看到构建后的提交和部署目录（读入清单 `inventory.json`，写出 `endpoints.json`），`/tmp` 是 64 MiB 的 tmpfs。 |

三个设备容器、四个节点容器和部署容器每次部署新建一组。检查计划里 70 项检查都带 `reset: redeploy`，所以每次运行前都重新部署。节点下线的检查另外启动一个空闲容器顶替被删的节点容器，它的角色标签就是那个节点的名字。

### 检查项

检查计划是 `tests/package/tests/tests.yaml`，共 70 项，其中 69 项是必过项。不必过的一项是 `F2-D4-LEAF-008`，对应 SHOULD 要求。按 `suite` 字段分：

| suite | 项数 | 内容 |
| --- | ---: | --- |
| leaf | 13 | 单个请求的接口行为：请求校验、请求体上限、未知模型、非流式响应的格式、上下文长度的边界、请求 ID 头、未知成员、未配对的代理字符（LEAF-008）、指标是否齐全、flush 接口、API key 认证、各项校验的先后、KV 视图和全集群 flush。 |
| comp | 17 | 输出语义：SSE 的事件序列、暂扣的文本、停止串、`finish_reason`、用量、采样与对照程序一致、不带种子的采样、对话模板、请求标签与设备记录的对应、token 的来源和先后、从 `deploy.sh up` 到模型加载完成的就绪状态、迫使抢占的请求对、跨抢占的暂扣字节和停止串前缀、共享前缀的正确性、空闲集群上的复用、共享块上的取消和抢占、新增指标和请求计数。 |
| sub | 1 | 各服务地址的个数和请求在副本间的均衡（SUB-001）。 |
| e2e | 8 | 混合并发负载、指标数值与设备记录相符、负载之后设备内存没有泄漏、抢占负载、长上下文负载、提前停止的客户端（E2E-006）、抢占计数、多个入口地址。 |
| flt | 19 | 设备故障 DEVICE_ERROR（负载下、空闲时、连续两次、重算期间、请求被抢占时、缓存命中时）、各阶段的客户端断连（整批、分阶段、重算期间、等待设备内存时、被抢占时）、取消风暴、过载、行为异常的客户端、节点下线、进程被杀、副本重启后的设备状态、设备变慢。 |
| slo | 5 | 五种负载下的延迟目标：会话追踪、代码追踪（泊松到达和按追踪到达）、前缀负载、长短混合负载。 |
| ops | 7 | 收到 SIGTERM 后排空请求再退出（OPS-001 和 OPS-006，都向四个节点上的全部服务逐个发 SIGTERM）、部署约定、过载与恢复、每个节点的内存、缓存命中率、KV 视图。 |

各项检查的名称在计划的 `title` 字段。每项的 `entry` 都是 `cb_f2:run`，它按检查编号在评分库里找到实现函数，函数名记在 `implementation_entry` 字段，模块是 `tests/native/` 下的 `api.py`（13 项）、`inference.py`（32 项）和 `operations.py`（25 项）。判定依据三类观测：HTTP 响应，设备守护进程的事件日志和计数器，对照程序用本次部署的盐算出的期望输出。

`tests/native/grade.py` 继承 `shared/cbtools/grader/run.py` 的 `Grader`，指定本题的构建资源、集群、部署等待时间、种子重放和内存采样。`tests/native/` 的另外 7 个模块在暂存时替换共用库中的同名文件。

检查计划里另有几个字段指向别处定义的内容：`reqs` 形如 `REQ-F2-API-001#s1`，`#s1` 指这条要求的第 1 句，旧版逐句记录在 `tests/package/hidden/reqs.sentences.yaml` 和 `tests/package/hidden/requirements.yaml`；`rdt_node` 和 `traps` 指参考分解树的节点和节点之间的耦合约束，约束的清单在 `tests/package/hidden/meta.yaml`；`inherit` 说明这项检查继承自 F2-D3 的哪一项，70 项里有 49 项带这个字段。原生评分器按 `traps` 统计各类约束的通过率，写在 `native/result.json` 里。

`hidden/` 里的 `reqs.sentences.yaml`、`requirements.yaml`、`meta.yaml` 和 `trace.csv` 记载各句要求、约束以及它们与检查项的映射。执行清单见 `tests/package/tests/tests.yaml`。本题评分时还会检查该目录中的 `verifier-manifest.json`。

### 为单机改动的检查

这个 profile 在一台主机上用容器评分。前缀命中率由 OPS-008 检查，长短请求混合时的 token 间隔由 SLO-005 检查。`REQ-F2-KV-002` 由 E2E-005 检查。

- 节点和设备。四个节点和部署容器连在一个内部 Docker 网络上，三台设备各在一个没有网络的容器里。参与者的进程只能看到自己节点上设备的 socket、只读的模型仓库、分词器和构建后的提交；对照程序和设备的管理 socket 归评测程序。题目文档里每个节点 3 GiB 的内存上限由评测程序每秒向节点代理查询一次服务进程的内存占用来判定，每个用例至少要有一次采样；容器本身的上限是 4 GiB。
- 节点下线。评测程序删掉那个节点的容器，在同一个网络地址上启动一个空闲容器。这样原有的连接被关闭，旧的监听端口拒绝连接，节点的 tmpfs 被清空，数据目录保留。设备内容的清除由评测程序另行完成。节点恢复时重新启动节点容器，并用同一份 `inventory.json` 和同一个 `--out` 再执行一次 `deploy.sh up`，时限 30 秒，退出码不为 0 或超时算 FLT-014 不通过。FLT-014 只跑一个种子，下线的总是 n1，持续十几秒，这段时间里有 12 路流在其他节点的地址上；从下线后 3 秒到节点恢复后 30 秒，每 0.5 秒向其他节点的地址发一个请求。n4 不会被下线。
- 进程被杀。通过节点代理向服务的主进程发 SIGKILL，不波及它的进程组。FLT-016 和 FLT-017 收到击杀回执后等满 15 秒，逐个入口验证恢复。按 FAQ-36，聊天请求若被拒连或在收到响应首字节前断开，且还有其他入口，评测程序会向另一入口重发一次，保留请求标签、请求体和原定发送时间。被杀的是一个节点上节点代理列出的第一个服务：FLT-016 取有服务的最后一个节点，参考答案里是 n4 上的网关；FLT-017 取 n1。设备故障和 4 倍变慢通过 SimAccel 的故障注入接口实现。
- 上限。每个入口地址的在途上限是 64 个请求，过载检查共发出 72 个请求：先同时发 64 个占满上限，1.05 秒后再逐个发 8 个，这 8 个都要得到 503，从请求发完到收到响应头的时间取中位数，不超过 100 毫秒。64 个里有请求在这 8 个发完之前结束、以致能判定的不足 5 个时，算没有观测到。这两个值写在 `tests/package/tests/params.json` 的 `params.limits` 里。参考答案的 `params.json` 使用相同的值，构建时把这个文件嵌进程序。过载检查的每个请求最多 256 个提示词 token、256 个输出 token。
- 设备变慢（FLT-018）。把 n1 的设备放慢到 4 倍，持续 18 秒，同时以每秒 5 个请求重放会话追踪，注入与第一个请求同时开始。注入 3 秒之后、故障结束之前发出的请求里，由这台设备产生过 token 的不能超过 10%。变慢不算故障，`/readyz` 在这期间每秒读一次，要一直是 200。
- 分阶段断连和故障的检查。等待设备内存时的断连（FLT-009）先发出 36 个请求，在各设备 KV 占用均达到 80% 或等满 2 秒后再发 24 个。只有各设备均达到该占用率，且被断开的请求在断连前没有设备序列记录，才算观测到等待。其余阶段检查发出最多 36 个请求。评测程序按设备的序列记录和内存分配记录选出一个正处在目标阶段的请求，再在那个时刻断开它或注入故障，并记录请求和 socket 的关闭时刻、第一个受影响的设备操作和事后的清理情况。请求体不完整的断连用一个截断的 JSON 请求体来测。
- 追踪文件。会话、代码和共享前缀三种追踪不用原始数据集，由 `corpus.py` 按固定的随机种子生成，每份 1600 条：会话和代码两份每条相隔 100 毫秒；前缀追踪每 3 秒 5 条，带 7 个前缀组的哈希标识。生成结果的 SHA-256 写在同目录的 `manifest.json` 里，负载模块读文件时核对。
- 观测窗口。延迟目标、命中率、均衡、过载、设备变慢和 E2E-006 的预热、观测、保持和恢复时长取自 `tests/package/tests/params.json` 的 `calibration`，题目文档写的是同样的数字。其余负载的时长写在代码里：OPS-007 和 OPS-009 的负载是 20 秒，抢占、长上下文和混合负载的检查是 12 秒。SLO-001 至 SLO-004 按窗口内全部测量请求计算两项最大归一化时延，原绝对预算下的失误次数只作诊断。窗口内不足 20 个请求时按原规则处理，不能用小样本通过。SLO-001 另外要求整次运行里至少 99% 的 token 事件在设备产生该 token 后 250 毫秒内到达。评测程序另外用 `baseline.py` 在同一批设备上测出串行 prefill 的耗时，作为记录。
- token 间隔（SLO-005）。先核实长短请求实际重叠，再把窗口内全部短请求的间隔合在一起，比较最近秩 p99。旧目标为 250 毫秒。间隔取相邻两个事件之间的时间，从第一个 token 事件算到 `[DONE]` 之前的最后一个事件，所以也包含结束事件和用量事件之前的间隔。
- 命中率（OPS-008）。prefill 的 token 数取窗口内请求自己的标签，加上运行期间 `sys:` 和 `spec:` 标签下的增量。
- KV 视图（OPS-009）。负载结束后第 5、20、40、57 秒读每个 admin 地址的 `prefix_cache_blocks`：不低于 256，不超过三台设备实际分配的块数之和；flush 之后为 0。最后一次读取留出 3 秒，使读取本身不超出题面的 60 秒。
- 吞吐不衰减（E2E-005）。题面以 600 秒为一段比较成功请求数，评分时用 10 秒一段：混合负载先跑一段，接着跑长上下文、混合负载和中途断开的流，flush 之后用同样的请求再跑一段，后一段的成功请求数不低于前一段的 80%。
- 指标（E2E-002）。8 路混合负载前后各取一次静默窗口的读数，核对各状态码的计数、token 数、两个仪表、两个直方图的计数和均值。
- 加载前的就绪状态（COMP-011）。重新部署一次，从 `deploy.sh up` 开始轮询：地址文件要在第一台设备加载完模型之前写好且地址能连上，此前 `/readyz` 不能是 200，合规请求在 1000 毫秒内得到 503。`deploy.sh status` 在三台设备都加载完之前报告就绪也由它判不通过；其他检查的部署等到模型加载完再继续，时限仍是 `up` 的 10 分钟。
- 共享前缀上的断开（COMP-017、FLT-021）。24 路流共享 2048 个 token，其中 12 路中途断开；其余的流和之后的同前缀请求都要与对照程序一致。
- 热缓存上的设备故障（FLT-020）。故障注入缓存了共享前缀的那台设备，注入 30 秒后重发同一前缀，输出要与对照程序一致。
- 服务进程不退出。FLT-001、004、006、007、011、012、013 和 E2E-005 在负载前后各读一次节点代理报告的主进程，要没有重启。
- 指标和请求计数（COMP-018）。逐个请求核对：命中的 token 数是 16 的倍数，decode 的 token 数等于 `completion_tokens` 减 1，第一个请求没有命中。
- 提前停止的客户端（E2E-006）用 16 个客户端，同时发出各自的第一个请求，预热和观测共 12 秒，每个请求的首 token 都要在 1000 毫秒内到达。这些请求同时声明的输出量是 65536 个 token，超过三台设备 KV 容量的总和 64512。
- 空闲时的设备故障（FLT-002）。评分器先准备好 24 个客户端和请求，向空闲设备注入故障后同时放行。仍须有设备日志证明故障影响了实际操作。
- 分阶段断连（FLT-005）。评分器在发出请求前用对照程序检查前缀长度。若请求会在预定断连点之前自然结束，就按同一种子继续采样，最多尝试 8 次。找不到合适的请求算没有观测到。24 路请求发出后，服务端提前结束仍算失败，断连后的清理时限仍为 1000 毫秒。
- 重算期间的断连（FLT-008）。接口卡规定每次重算至少以一个带 `STEP_FLAG_NO_SAMPLE` 的 PREFILL 条目开始，检查依赖这一点。评测程序用 `f2-phase-watch` 保持一条到设备管理接口的连接，记下 socket 关闭的时刻，再从设备的操作记录和 token 记录确认：断连之前发生了不产生新 token 的重算，断连早于下一个被采样的 token。不能确认时算没有观测到，这项检查不通过。
- 请求被抢占时的设备故障（FLT-013）。评测程序在故障生效后的第 1、15、30、31 秒各发一个请求。某个请求迟发超过 250 毫秒时算没有观测到，这项检查不通过。第 30 和 31 秒的两个请求必须成功并与对照程序一致；前两个可以成功，也可以得到规定的错误。
- 取消风暴（FLT-011）先等到评测程序自己观测到抢占，再通过各请求自己的连接断开它们。连续两次故障（FLT-003）先确认第一次故障已结束且模型已加载，再等 60 秒。第二次故障选择当前仍有活动序列且已为该请求生成 token 的设备。两次都要核实故障对实际操作的影响。

### 种子和用例

每项检查按计划运行一次。统计类检查在单次观测窗口中判定。种子为 `1000 + (检查编号的 CRC-32 mod 997)`。`profile.json` 的 `seeds` 列出运行序号 1，`coverage.case_ids` 列出 70 个用例（`<检查编号>:<种子>`）。

原生评分器给每次运行记下种子、种子的千位、用例编号、耗时、内存采样次数和各节点的内存峰值，写在 `native/tests.json` 里。评测程序检查各项下面的实际用例编号与计划逐一对应。监督程序再核对 70 个用例和运行序号 1 是否都有观测。

统计类的 7 项检查在每次运行前后各测一次机器的基准速度（单核 SHA-256 吞吐、内存复制、fdatasync 延迟、回环往返时间），前后相差超过 10% 只记录在案，不影响结论。

### 适配器的原生结论

没有通过的测试一律不得分，包括构建失败、超时和没有观测到；其他测试照常得分。主机不满足条件时评分不开始，不产生成绩。

适配器原始 `result.json` 里每项检查的 `status` 有三种。

- PASS：要求的观测都有，并且都符合。这项检查还要有计划里那个用例的记录。
- FAIL：观测到不符合，或者由提交引起的失败，例如构建失败、部署不成功、运行超时。
- INCONCLUSIVE：没有观测到要求的状态，例如从未发生抢占，或评测程序自身出错。

整体的 `status` 按 69 个必过项合并：有 FAIL 时是 FAIL，否则有 INCONCLUSIVE 时是 INCONCLUSIVE，全部通过时是 PASS。适配器的退出码相应是 1、2、0。主机或评测资产不满足条件时以 3 退出，没有 `result.json`。

各项检查互不影响：一项的部署、清理、超时或异常只计入这一项。一次运行超过 `max(3 × timeout_s, timeout_s + 600)` 秒时这项检查不通过。观测设备或节点的命令出错时最多重试两次。总时限由 `CB_GRADE_TIMEOUT_S` 给出（没有设置时是 43200 秒），剩余时间不够时，没有运行的检查不通过。

证据文件有 `resolved-profile.json`、`native/grader.log`、`native/result.json`、`native/tests.json`、`native/build.json`、`runtime-build.log`、`runtime-assemble.log`、`evaluator-lock.sha256` 和各次部署的 `native/nodes/deploy-<三位序号>/containers.jsonl`，评参考答案时还有 `reference.json`，评测程序中途出错时还有 `driver-error.txt` 或 `native/traceback.txt`。每次部署的设备日志和事件记录也归档在 `native/nodes/` 下。

### 主机条件

- CPU：`evaluate.py` 把评测进程可用的 CPU 按编号排序，前 8 个给四个节点，每个节点 2 个；接着的 3 个各给一台设备；再接着的 3 个给评测进程里的负载发生器和校验程序。可用 CPU 少于 14 个时评分不开始。`task.toml` 的 `[verifier.host]` 因此写 14。
- CPU 指令集：每个 CPU 都要支持 x86-64-v3，不支持时评分不开始。SimAccel 守护进程里的设备内核是按这个指令集编译的（`shared/simaccel/daemon/Makefile`）。
- 权限：评测程序以 root 运行。调用适配器的用户不是 root 时，要能不输密码使用 `sudo`，否则评分不开始。这是对适配器所在环境的要求：经 `tests/test.sh` 评分时适配器运行在评分镜像的容器里，镜像的入口脚本已经为运行它的用户设好了免密码的 `sudo`，主机上不需要这样的设置。
- 解释器：适配器所在的环境要有 `/usr/bin/python3.10`（见“怎样启动”）。评分镜像里有这个解释器，主机上不需要 Python。
- 放设备 socket 的目录：它的路径最长 52 个字符，其中 9 个是适配器加的后缀，所以 `CB_F2_SCRATCH_ROOT`（没有设置时是输出目录的上一级）的路径最长 43 个字符。这个限制来自 Unix socket 路径的长度上限。经启动器评分时这个条件总是满足的：启动器把这个变量设为 `tests/release.json` 里的 `/var/tmp`，调用者自己设的值不起作用。
- 内存和磁盘：16 GiB 内存和工作目录所在文件系统 5 GiB 可用空间。内存总量不足 15 GiB（标称 16 GiB 的主机报告的值略小）或空间不足时评分不开始。
- 工作目录和输出目录要在 Docker 引擎所在主机上以同样的路径可见，因为适配器把它们挂进容器。

### 评分库的清单

评分包里的 `hidden/verifier-manifest.json` 列出评分库 `shared/cbtools` 每个 `.py` 文件的 SHA-256，其中被 `tests/native/` 顶替的 7 个按顶替之后的内容计算。原生评分器据此确认评分用的评分库就是评分包对应的那一份。

评分器记录暂存源码的摘要，并用这份记录核对清单。改动共用评分库或替换模块后，在仓库根目录执行以下命令。

```bash
tasks/f2-d4/tests/refresh-verifier-manifest
tasks/f2-d4/tests/refresh-verifier-manifest --check
```

这个程序按 `tests/run` 的替换规则直接读取工作区里的源码。提交前确认清单涉及的文件都在本次检出中。改动 `tests/native/` 后还要更新 `tests/evaluator-lock.sha256` 中对应的行。

### Go 模块

参考答案用 `go build -mod=vendor` 构建，观测程序 `f2-phase-watch` 也是。它们依赖的 Go 模块（gRPC、protobuf、genproto 和 `golang.org/x` 的三个库，共 740 个文件）发布为资产镜像 `f2-vendor-30596c1c`，镜像里是 `/infracraftbench-assets/vendor` 和列出这 740 个文件的 `/infracraftbench-assets/manifest.sha256`；启动器解包后按清单核对一遍。`go.mod`、`go.sum` 和 `vendor_keep.go` 在 `solution/app/` 里。SimAccel 守护进程的 `go.mod` 与参考答案的 `go.mod` 要求的模块和版本相同，所以两者可以共用这一棵目录。

- 每次评分，适配器都把这棵目录复制到暂存目录，用来离线编译 `f2-phase-watch`。评提交时也是这样，所以评提交同样需要 `CB_F2_VENDOR`。
- 评参考答案时，评测程序把这棵目录复制为 `reference/vendor/`。
- 评提交时，评分程序不往提交里加任何东西。构建容器没有网络，也没有模块镜像站，所以用到第三方模块的提交必须把模块放在自己的目录里。
- 环境镜像把这棵目录放在 `/workspace/vendor`，也就是参与者工作目录里。放在这里是因为 `go build -mod=vendor` 和参考答案的 `deploy.sh` 都到这里找；这样在环境镜像里运行 `solution/solve.sh` 之后，工作目录就是评分时构建的那棵完整的参考答案目录。在环境镜像里它本身构建不了，因为那里没有 `/opt/infracraftbench` 下的共享组件。`vendor/modules.txt` 列出各模块及其版本。

### 工具包和镜像的配方

仓库里没有制作工具包 `f2-d4-native-kit-v11-20261203-2a0dc554` 的脚本。评分用到工具包里的两部分：一个 Python 虚拟环境（`python/`），和一棵暂存目录（`tests/release.json` 里 `CB_F2_NATIVE_CACHE` 指的那一棵），其中是节点工具和 SimAccel 的构建产物。这些构建产物就是适配器在没有 `CB_F2_NATIVE_CACHE` 时现场构建的那些文件：在构建容器里对暂存目录执行 `make -C shared build-tools build-simaccel`，节点工具由 `shared/f1-tools` 编出，放在 `shared` 目录下的 `build/bin`，SimAccel 的产物放在 `shared/simaccel` 各子目录的 `bin` 和 `build` 下。工具包里的目录名与现在的布局不同（见“适配器做什么”第 6 步）。把这些文件打成资产镜像的步骤，以及虚拟环境里各个库的安装方式，仓库里没有记录。

构建镜像的配方是 `shared/images/build.Dockerfile`。节点镜像的配方是 `shared/images/f2-runtime.Dockerfile` 的 `node` 阶段，见 `shared/images/README.md`。

仓库里没有资产镜像 `f2-vendor-30596c1c` 的配方。它的两项内容（见“Go 模块”）是这样来的：`vendor/` 是 `go mod vendor` 为 F2-D2 的参考答案写出的目录，共 740 个文件；`manifest.sha256` 是在 `vendor/` 的上一级目录里对这些文件运行 `sha256sum` 的输出。
