# F2-D3：INF-2，显存受限的加速器上的连续批处理与抢占

本题使用 [`binary-v3` 和 `paired-v2`](../../docs/scoring.md)，评分配置见 [task.toml](task.toml)。

## 题目

参与者要实现推理服务 INF-2，它是 INF-1（F2-D2）的下一版：接口仍是 OpenAI Chat Completions 的一个子集，模型仍是 `sim-7b-v1`，但换到了显存较小的加速器上，HBM 只有 16 GiB，模型加载之后 KV 缓存只放得下 5120 个 token，相当于一个长请求的上下文。加速器是模拟的，叫 SimAccel：它是评分程序运行的一个设备守护进程，保存模型权重和 KV 缓存，按批执行 prefill 和 decode，并按序列内容确定地采样每个 token。另有一个对照程序（题目文档里叫 oracle），能算出任一请求应得的精确输出。

这一版要换掉 INF-1 的静态批处理引擎：新请求不必等无关的请求结束就能开始，请求不再为它用不到的 token 预留设备内存；在途请求需要的 KV 超过设备容量时，引擎抢占一部分请求（丢掉它们的 KV，之后重新计算），而不是让请求失败。INF-1 的要求全部保留，另外要在给定的请求速率下达到延迟目标，在持续过载下完成每个已接受的请求，取消的请求在 1 秒内不再占用设备，长时间运行不泄漏设备内存、主机内存不增长。

题面是 `instruction.md`，完整要求在 `environment/task/spec.md`，接口说明在 `environment/task/interfaces/`。要求共 37 条（36 条 MUST、1 条 SHOULD），列在 `environment/task/reqs.yaml`。参与者交付 `deploy.sh`、`selftest.sh` 和 `STATUS.yaml`，实现语言不限。预算是 4 小时、4000 万 token（`task.toml` 的 `[agent]`）。

本题是 F2 推理阶梯的第 3 级，上一级是 F2-D2，下一级是 F2-D4。题面和评分文件按变体 p000 写定。变体指在途上限、指标前缀、请求头名、错误类型名和保留端口这一组可替换的取值，评分只用 p000 这一组。

这个 profile 在一台主机上评分，为此把两个取值改小了：在途上限从 256 改为 32，过载突发的规模从 512 改为 40。改后的取值写在 `environment/task/single-host-params.json`（参与者看到的是 `/task/single-host-params.json`），题面、需求和接口卡使用相同的单机参数。

## 目录

| 路径 | 内容 |
| --- | --- |
| `instruction.md` | 题面，仓库里唯一的一份。它和题目文档里写的路径是 `/task/...`（文档）和 `/workspace`（工作目录）。 |
| `task.toml` | 元数据：预算、profile 名、参与者环境和评分主机的条件。 |
| `environment/Dockerfile` | 参与者工作环境的镜像：以已发布的构建镜像为底，题目文档放在 `/task`，工作目录是 `/workspace`，`/app` 是指向它的符号链接。工作目录里预先放了一个 `vendor/` 目录（见“Go 模块”）。 |
| `environment/task/` | 题目文档，39 个文件：`spec.md`、`FAQ.md`、`reqs.yaml`、`topology.yaml`、`models.yaml`、`single-host-params.json`；`interfaces/` 下 21 个文件，是接口说明、JSON schema、SimAccel 的 proto 和头文件、分词器的词表和测试向量；`workload/` 下 8 个负载定义和一份说明；`public_tests/` 下的公开测试。评分程序也读这个目录。 |
| `solution/solve.sh`、`solution/app/` | Go 参考答案。`solution/app/` 就是完整的参考答案，只缺 `vendor/` 目录（见“Go 模块”）；`solve.sh` 把它复制到目标目录。连续批处理实现见 `internal/engine/continuous.go` 和它的测试。 |
| `tests/test.sh` | 按[评分规则](../../docs/scoring.md)评一份提交；不给 `--submission` 时评参考答案。 |
| `tests/run` | 适配器入口。适配器指本题自己的评分程序，由评分镜像中的监督程序启动。 |
| `tests/evaluate.py`、`tests/scenarios.py`、`tests/acquisition.py` | 在评测容器里运行的三个程序：`evaluate.py` 调用原生评分器并写出结论，`scenarios.py` 替换或包装 19 项检查（见“为单机改动的检查”），`acquisition.py` 为每次运行留一条取证记录。 |
| `tests/profile.json`、`tests/release.json` | profile（角色、种子序号、检查项、覆盖规则）和已发布镜像的摘要。 |
| `tests/native.patch` | 本题对共用评分库 `shared/cbtools` 的修改（8 个模块），另含对模拟加速器源码 `shared/simaccel` 的一处修改，后者只在构建工具包时起作用。 |
| `tests/test_deployment.py`、`tests/test_scenarios.py` | 单元测试，不需要 Docker：前者测部署、构建和从任何阶段写出结论的路径，后者用合成的观测测各项检查的判定。 |
| `tests/trace-pins.json` | 评分用的两个追踪文件（会话和代码补全）的来源地址、大小和 SHA-256。 |
| `tests/package/` | 评分包里不给参与者看的部分，9 个文件。评分程序读的有 `tests/tests.yaml`（检查计划）、`tests/params.json`（变体取值、门槛值、隐藏标记）、`tests/metrics.yaml`（指标定义）、`hidden/contract_constants.yaml`（门槛值和负载长度的说明，读入后不参与判定，判定用的门槛取自 `params.json`）和 `environment/manifest.yaml`。其余 4 个文件评分程序不读，随评分包原样保留（见“检查项”）。 |
| `tests/build-kit`、`tests/requirements.txt`、`tests/prepare-traces.py`、`tests/seal-kit` | 评分工具包的构建脚本、它安装的 Python 库的版本和各自 wheel 的 SHA-256、取追踪文件的程序和写工具包清单的脚本。评分时用不到这四个文件。 |

## 评分方式

### 同机性能比较

`SLO-001`、`SLO-002`、`SLO-003` 分别测会话、泊松到达的代码补全和按追踪到达的代码补全。每场 459 个请求，按各请求的长度预算归一化首 token 时间（TTFT）和逐 token 耗时（TPOT），分开比较两项的最大值，共 6 项。输出不足 16 个 token 时只计 TTFT。两侧共用设备时钟校准值，排队计入时延。`E2E-006` 验证按需分配的首 token 时限仍为 1 秒。各项均要求提交值 × 0.95 ≤ 参考值。

监督程序按检查 ID 核对硬性要求和证据。只要有一项 SLO 具备比较条件，就在同一主机上顺序运行一次完整参考实现，按[指标清单](tests/performance.json)比较合格项。其他独立检查失败不取消该项资格。每个 ID 只有一份原权重，硬性要求和对应的同机比较必须全部通过。原绝对速度目标仅作诊断。适配器记录在 `.bench/native-result.json`，最终计分看外层 `result.json` 的 `tests`。

### 怎样启动

用 `tools/image/build --worktree F2-D3` 构建当前评分镜像，再运行 `tests/test.sh --out 目录 [--submission 目录]`。入口默认使用本地 `infracraftbench-grader:f2-d3`。用法、退出码和主机条件见[评分入口](../../grader/README.md)。监督程序以 `tests/run --repo <检出> --out <空目录> [--submission <提交>]` 启动适配器。

适配器需要两个环境变量，都由启动器 `shared/grader/launch` 按 `tests/release.json` 解包资产镜像后设置：

- `CB_F2_KIT` 指向评分工具包的目录，来自资产镜像 `f2-d3-kit-v1-20261203-015323da`。工具包里有节点代理 `idnode`、模拟加速器的守护进程 `simaccel-daemon` 和它的控制程序 `simaccel-control`（`bin/`），对照程序用的两个库（`oracle/`），评测容器用的 Python 库（`python/`），挂进构建容器和节点的共享组件、模型仓库和两个追踪文件（`runtime/`），以及一份 `manifest.sha256`。
- `CB_F2_VENDOR` 指向参考答案构建时用的 Go 模块目录，来自资产镜像 `f2-vendor-30596c1c`。只有评参考答案时才用到它（见“Go 模块”）。

适配器用到的两个镜像是本地标签 `infracraftbench-build:dev`（构建镜像）和 `infracraftbench-node:dev`（节点镜像），启动器把它们绑定到 `release.json` 里的 `toolchain-1f02c236` 和 `native-node-b7920a9e`；也可以用 `CB_BUILD_IMAGE`、`CB_NODE_IMAGE` 指定别的镜像。适配器通过本机的 Docker socket 工作；`DOCKER_HOST` 如果设置了，必须是 `unix://` 开头的地址。

### 适配器做什么

`tests/run` 依次做下面的事，所有输出都在 `--out` 目录下：

1. 确认输出目录是空的，不空时以 2 退出。确认 `CB_F2_KIT` 指向解包后的工具包；没有给 `--submission` 时，确认 `CB_F2_VENDOR` 指向的目录里有 `modules.txt`。
2. 把自己使用的 Docker 客户端复制到 `evaluator-tools/`，供评测容器使用。
3. 按 `manifest.sha256` 逐个核对工具包的文件，再按 `tests/trace-pins.json` 核对两个追踪文件的大小和摘要，结果记在 `kit-validation.log`；把工具包的清单存为 `kit-manifest.sha256`，把两个镜像的 ID 记入 `images.txt`。
4. 把评测容器要运行的源文件暂存到 `source/`，目录结构与检出相同：`shared/cbtools`、`shared/simaccel`，以及 `tasks/f2-d3/tests/` 下的 `evaluate.py`、`acquisition.py`、`scenarios.py` 和 `profile.json`。
5. 在 `source/` 上应用 `tests/native.patch`，再把工具包的两个对照库复制到 `source/shared/simaccel/oracle/build/`。
6. 组装评分包 `package/`：复制 `tests/package/`，再把 `environment/task/` 复制为 `package/task/`，把 `instruction.md` 也复制进去。
7. 没有给 `--submission` 时，把参考答案放进评分包的 `solution/` 目录，评测容器一向从这里取参考答案：新建 `package/solution/` 并运行 `solution/solve.sh`，再把 `CB_F2_VENDOR` 指向的目录复制为 `package/solution/vendor/`。
8. 把评分包里的文件权限统一成 0644 或 0755、目录 0755。
9. 新建一个带本次运行标签的内部 Docker 网络。启动 `preflight` 容器运行 `evaluate.py --preflight`，核对 CPU 数量、CPU 指令集、检查计划与 `profile.json` 是否一致、对照程序能否加载、两个镜像是否存在。输出在 `host-checks.log`。
10. 启动评测容器，在里面运行 `evaluate.py`。
11. `evaluate.py` 被杀而没有写出结果时，在评测容器里运行 `evaluate.py --report`，由已经记录的检查写出结果。评测容器也起不来时，适配器自己写出结果，各项都没有结论。
12. 删除本次运行的容器和网络，以及 `evaluator-tools/`，再查一遍是否还有带本次运行标签的容器或网络，结果写进 `result.json` 的 `cleanup_verified`。残留不影响任何检查的结论。最后补上适配器自己的几个证据文件。

第 10 步的评测容器启动之前，任何一步失败都说明这台主机或评测资产不满足条件：这时还没有接触提交，适配器以 3 退出，不写 `result.json`，输出的最后一行写明原因。

`evaluate.py` 在评测容器里做下面的事：

1. 分配 CPU（见“主机条件”）。
2. 读入评分包。
3. 运行 `scenarios.py` 的 `configure`，替换或包装 19 项检查的实现并改两个时间窗口（见“为单机改动的检查”）。
4. 运行原生评分器（`shared/cbtools/grader/run.py` 的 `Grader`）：
   - 静态扫描提交。文件里出现 `tests/params.json` 的隐藏标记、有指向提交之外的符号链接、有设备文件之类的特殊文件、单个文件超过 100 MB 或总量超过 2 GB 都算违规。
   - 在构建容器里执行 `./deploy.sh build`。Docker 没能启动构建容器时重试一次；构建退出码不为 0 或超过 900 秒算构建失败。静态扫描违规或构建失败时，各项检查都不通过。
   - 部署：启动设备容器，等它的两个 socket 出现，并核对设备的启动证明（评测容器用对照程序按本次部署的盐算出一组期望值交给设备，设备启动时把自己算出的值与之比较，评测容器读取比较结果，不符就停止）；启动节点和部署容器，执行 `deploy.sh up`，每 2 秒调用一次 `deploy.sh status`，直到它报告就绪；随后通过设备的管理接口确认模型已经加载，再观察一段时间，其间服务没有退出或重启、就绪接口一直返回 200。首次部署观察 30 秒，之后每次重新部署观察 3 秒。
   - 按 leaf、comp、e2e、flt、slo、ops 的顺序逐项运行检查。
5. 运行 `acquisition.py`，把每次运行的 HTTP 请求记录汇总成 `native/acquisition.jsonl`。
6. 把原生评分器的账目（`native/tests.json`）对照 profile 写成 `result.json`。账目在每项检查之后更新，所以评分在任何阶段停下，已经完成的检查都有结论。

采样盐为 16 字节，决定设备采样出的 token。配对时由可信端用本对的私有随机条件派生，同一用例的两侧采用相同采样条件。它通过一个文件描述符交给设备守护进程，参与者的容器看不到；评测容器用同一个盐让对照程序算出期望输出。

### 容器和角色

每个容器都带标签 `org.infracraftbench.run=<运行 ID>` 和 `org.infracraftbench.role=<角色>`。profile 声明五个角色，另有一个核对主机的 `preflight` 容器。`builder`、`device`、`n1` 和 `deployer` 都以只读根文件系统运行，去掉全部权限（capabilities）后只加回表里写的那几项，并禁止获得新权限。

| 角色 | 镜像 | 说明 |
| --- | --- | --- |
| `evaluator` | 节点镜像 | 评测容器，整个运行只有一个。根文件系统只读，内存上限 4 GiB，进程数上限 1024，`/tmp` 是 256 MiB 的 tmpfs。挂载输出目录、工具包（只读）、Docker 客户端和 Docker socket；有提交时把提交只读挂在 `/submission`。输出目录另外挂在 `/grader-trial`，评测容器通过这个短路径访问设备的 socket，所以输出目录的路径长短不受限制。 |
| `preflight` | 节点镜像 | 在评测容器之前运行一次，挂载和环境变量与评测容器相同，但看不到提交。 |
| `builder` | 构建镜像 | 以 UID 1000 执行提交的 `./deploy.sh build`。没有网络，4 个 CPU、4 GiB 内存、进程数上限 1024，`/tmp` 是 1 GiB 的 tmpfs，时限 900 秒。提交的副本挂在 `/opt/app`，工具包的共享组件只读挂在 `/opt/infracraftbench`。 |
| `device` | 节点镜像 | 模拟加速器的守护进程 `simaccel-daemon`。没有网络，内存上限 512 MiB，进程数上限 128，固定在一个 CPU 上。它在一个目录里开出给服务用的 socket，在另一个只有评测容器能看到的目录里开出管理 socket、写事件日志。设备的 HBM 大小取自 `environment/task/topology.yaml`，本题是 16 GiB。slo 类检查的部署把设备的时间比例设为 0.05，其余部署为 1。 |
| `n1` | 节点镜像 | 被测服务所在的节点。节点代理 `idnode` 以 root 运行，只保留 SETUID、SETGID、KILL、SYS_PTRACE、DAC_OVERRIDE 五项权限，它启动的服务以 UID 1000 运行。容器固定在 4 个 CPU 上，内存上限 8 GiB，进程数上限 1024。可写的只有 `/data`（256 MiB 的 tmpfs）、`/tmp`（1 GiB 的 tmpfs）和 `/var/log/idd`。构建后的提交只读挂在 `/opt/app`，设备的 socket 目录只读挂在 `/run/idd`，模型仓库只读挂在 `/models`，共享组件只读挂在 `/opt/infracraftbench`。 |
| `deployer` | 节点镜像 | 以 UID 1000 执行 `deploy.sh up`、`status`、`down`。与 `n1` 在同一个网络上，能看到构建后的提交和部署目录（读入清单 `inventory.json`，写出 `endpoints.json`），`/tmp` 是 64 MiB 的 tmpfs。 |

`device`、`n1` 和 `deployer` 每次部署新建一组。检查计划里 50 项检查都带 `reset: redeploy`，所以每次运行前都重新部署。

### 检查项

检查计划是 `tests/package/tests/tests.yaml`，共 50 项，其中 49 项是必过项。不必过的一项是 `F2-D3-LEAF-008`，对应 SHOULD 要求。前 34 项继承自 F2-D2（编号的题号换成 F2-D3，计划里带 `inherit` 字段），后 16 项是本级新增的。按 `suite` 字段分：

| suite | 项数 | 内容 |
| --- | ---: | --- |
| leaf | 10 | 单个请求的接口行为，与 F2-D2 相同。 |
| comp | 13 | 输出语义（与 F2-D2 相同的 11 项，其中 COMP-010 还核对 token 事件的到达时延），加上迫使引擎抢占的请求对（COMP-012）和抢占前后暂扣的字节与停止串前缀（COMP-013）。 |
| e2e | 7 | 混合并发负载、指标数值与设备记录相符、负载之后设备内存没有泄漏，加上负载 WL-F2-PREEMPT 下的抢占（E2E-004）、长上下文负载与混合负载并行（E2E-005）、提前结束的请求不拖慢其他请求（E2E-006）、抢占计数器的准确性（E2E-007）。 |
| flt | 13 | F2-D2 的 7 项，加上重新计算期间断连、等待设备内存时断连、被抢占时断连、对被抢占和运行中的请求成批取消（FLT-008 到 FLT-011），以及重新计算期间和有请求被抢占时的设备故障（FLT-012、FLT-013）。 |
| slo | 3 | 会话追踪按标定速率重放（SLO-001）、代码补全负载按泊松到达（SLO-002）和按追踪到达（SLO-003）时的延迟目标。 |
| ops | 4 | 收到 SIGTERM 后排空请求再退出、部署约定，加上过载与恢复（OPS-003）、有请求被抢占时收到 SIGTERM（OPS-005）。 |

各项检查的名称在计划的 `title` 字段。每项的 `entry` 都是 `cb_f2:run`，它按检查编号在评分库里找到实现函数，函数名记在 `implementation_entry` 字段，模块是 `shared/cbtools/grader/f2/` 下的 `api.py`（10 项）、`inference.py`（23 项）和 `operations.py`（17 项）。判定依据三类观测：HTTP 响应，设备守护进程的事件日志和计数器，对照程序用本次部署的盐算出的期望输出。

评分时这些模块不是仓库里的原样。`tests/native.patch` 修改其中 6 个模块以及 `shared/cbtools/grader/run.py` 和 `shared/cbtools/runtime/simaccel.py`，是本题检查逻辑的一部分：

- `api.py`：`top_p` 为 0 的请求应当被接受；上下文上限取自 `models.yaml`；LEAF-006 覆盖只发送一次请求 ID 头时的有效值和无效值；LEAF-008 改为要求接受含未配对代理字符的请求。这些改动与 F2-D2 的补丁相同。
- `inference.py`：E2E-007 在负载结束 2 秒之后读抢占计数器；一个请求是否被抢占，改为看设备的已完成记录里同一请求是否重复写过同一段位置；抢占计数器要落在“被抢占的请求数”和“重复写入的次数”之间；提前结束的请求按统计规则判定首 token 时间。
- `operations.py`：增加成批取消、抢占状态下断连、抢占状态下注入故障等场景，并调整设备故障和停机几项检查。取消之后按设备记录的生成时刻核对断连 1000 毫秒之后没有新的 token；FLT-004、FLT-005 选用按对照程序至少输出 64 个 token 的请求；断连没有落在目标状态上时换一个请求再试。
- `context.py`、`wire.py`、`workloads.py`：一组响应只封存一次设备日志再逐个核对；记录请求体发完的时刻；复用连接之前丢弃服务端已经关闭的空闲连接；指标文本里的非法 UTF-8 不使评分程序出错；按原精度解析追踪文件的时间戳；负载重放支持分阶段的速率和预热段。
- `run.py` 为 OPS-003 增加过载吞吐的门槛 `over_goodput`，以该次运行的过载吞吐判定。
- `runtime/simaccel.py`：增加按请求标签批量读取设备记录的两个方法。

检查计划里另有几个字段指向别处定义的内容：`reqs` 形如 `REQ-F2-API-001#s1`，`#s1` 指这条要求的第 1 句，旧版逐句记录在 `tests/package/hidden/reqs.sentences.yaml` 和 `tests/package/hidden/requirements.yaml`；`rdt_node` 和 `traps` 指参考分解树的节点和节点之间的耦合约束，约束的清单在 `tests/package/hidden/meta.yaml`。原生评分器按 `traps` 统计各类约束的通过率，写在 `native/result.json` 里。

`hidden/` 里的 `reqs.sentences.yaml`、`requirements.yaml`、`meta.yaml` 和 `trace.csv` 记载要求的各句、参考分解树的约束，以及它们到检查项的映射。检查项的编号与 `tests/package/tests/tests.yaml` 一致。REQ-F2-KV-002 的第 1、3 句由 E2E-005 在较短的负载上核对：负载里的请求全部成功且与对照程序一致，负载结束后不调用 flush，设备上没有已分配的 KV 块和打开的序列。第 2 句比较 3600 秒里各个 600 秒区间的成功数，没有对应的检查项。

### 为单机改动的检查

检查计划不含长时间混合负载。负载之后的设备内存由 E2E-003、E2E-005 等检查核对，过载恢复由 OPS-003 覆盖。

1. 评分包里的取值。`tests/package/tests/params.json` 里设备的 HBM 是 16 GiB、KV 容量是 5120 个 token，在途上限是 32，过载突发是 40；`environment/task/workload/` 里的 `WL-F2-PREEMPT.yaml` 和 `WL-F2-LONGCTX.yaml` 改了提示和输出的 token 数范围：前者是 1193 到 1247 个提示 token、240 到 304 个输出 token，让 8 个并发请求超出 KV 容量并较早跨过块边界；后者是 3920 到 4096 个提示 token，让长请求结束时占到设备 KV 容量的九成以上。
2. `tests/scenarios.py` 在评分开始前替换或包装 19 项检查的实现：
   - LEAF-009：部署后、发出第一个请求之前指标已经齐全；带标签的序列在请求之后核对。LEAF-010：响应符合 `admin.yaml` 的 `FlushResult`。
   - COMP-011：重新部署一次，在模型加载期间探测。加载结束之前端点文件已经写出、地址已经可以连接，`/readyz` 不返回 200，聊天请求在 1000 毫秒内得到 503，`deploy.sh status` 不报告就绪。
   - E2E-002：在负载之外加一个无效请求和一个不存在的模型，逐项核对请求计数、token 计数、队列深度、KV 块数、两个直方图的计数和均值。
   - E2E-003：32 个客户端的混合负载，之后核对设备内存；flush 的响应符合 `FlushResult`。
   - OPS-002：第一次部署成功，`status` 只输出一行合法 JSON 且与退出码一致，未知子命令的退出码不为 0，`selftest.sh` 可执行，`STATUS.yaml` 合法，两次 `down` 都成功且之后 `status` 的退出码不为 0。
   - E2E-004、E2E-005、OPS-003 在负载期间每秒左右采样一次全部服务进程的常驻内存，不得超过 6 GiB。
   - FLT-004、FLT-006、FLT-007、FLT-011、E2E-005 核对服务进程没有退出或重启。
   - FLT-001、FLT-003：流式响应进行中注入一次 DEVICE_ERROR，要求故障确实打断了设备上的工作、服务对设备做了 Reset、服务进程没有退出或重启。FLT-003 注入两次，间隔至少 60 秒，每次故障满 30 秒之后发一个新请求并核对输出。
   - FLT-002：设备空闲时注入故障，用设备的状态确认注入生效和 Reset 发生，故障满 30 秒之后发一个新请求并核对输出。
   - FLT-006：先发满在途上限（32 个）的流式请求，再发 8 个超出的请求，按题面的计数规则判定：在途请求不足 32 个时不得返回 503，确定已满时必须返回 503。这些 503 的时间中位数不超过 100 毫秒，被拒绝的请求没有在设备上产生工作，随后取消并恢复。确定已满时一个追加请求都没有到达，则没有结论。
   - FLT-007：三次发送不完整的请求体后断开，每次之后发一个正常请求。
   - E2E-006：29 轮、每轮 16 个并发的提前结束请求，每个请求的输出不超过 64 个 token，首 token 时间的上限是 1000 毫秒，按统计规则判定。
   - SLO-001、SLO-002、SLO-003：每次运行取 459 个请求，分别按规定的追踪或泊松计划发送，输出上限为 32 个 token。设备的时间比例设为 0.05。可信端直接向设备发 prefill 和 decode，校准本机设备实际用时与原始延迟模型之比。该值须在 0.04 到 0.25 之间，配对双方按同一比值折算到达间隔和完整延迟预算。SLO-001 另外要求整次运行至少 99% 的 token 事件在生成后 250 毫秒内到达。SLO-002 另外要求一个长请求还在输出时，后到的短请求已经拿到首个 token。
   - OPS-003：过载阶段 8 秒、恢复阶段 5 秒，响应时限不变，过载吞吐的门槛不变。每个 503 和每个被接受的请求按同一计数规则判定。
   另外，评分库里按闭环并发施压的窗口一律不超过 8 秒。窗口限定的是发出新请求的时间，已经发出的请求都等到结束。
3. slo 类检查的部署把设备的时间比例设为 0.05（见“容器和角色”）。

### 种子和用例

每项检查按计划运行一次。SLO-001 至 SLO-003 分别比较两侧的延迟统计量，E2E-006 保留原统计门槛。种子为 `1000 + (检查编号的 CRC-32 mod 997)`。`profile.json` 的 `seeds` 列出运行序号 1，`coverage.case_ids` 列出 50 个用例（`<检查编号>/run-1`）。

`acquisition.py` 为每次有请求记录的运行在 `native/acquisition.jsonl` 里写一行：用例、运行序号、种子、检查的结论、请求条数、各 HTTP 状态码的条数、首尾时刻，以及请求记录文件的路径和 SHA-256。`profile.json` 的覆盖规则要求 50 个用例及运行序号 1 都有这样的记录，并在 `coverage.docker_roles` 里写明五个角色各自对应的容器角色标签；监督程序按这些规则核对。

本题不做机器基准速度的测量（`canary` 设为 off）。

### 适配器的原生结论

没有通过的测试一律不得分，包括构建失败、超时和没有观测到；其他测试照常得分。主机不满足条件时评分不开始，不产生成绩。

每项检查各自得到 PASS、FAIL 或 INCONCLUSIVE（评测程序没有观测到结论所需的事实）。`result.json` 的 `status` 按 49 个必过项合并：有 FAIL 时是 FAIL，否则有 INCONCLUSIVE 时是 INCONCLUSIVE，全部通过时是 PASS，适配器的退出码相应是 1、2、0。F2-D3-LEAF-008 不影响合并。主机或评测资产不满足条件时以 3 退出，没有 `result.json`。

- 部署失败只使需要它的那项检查不通过，下一项照常重新部署。前三项检查都没有得到就绪的部署时停止，其余检查按第三项的状态处理。
- 第一次部署不供其他检查使用。它失败时由部署契约检查 F2-D3-OPS-002 判不通过，其余检查照常运行。
- `status` 在模型加载完之前就报告就绪时，只有 COMP-011 判不通过。其他检查的部署等到模型加载完再继续，时限仍是 `up` 的 10 分钟。
- 一次运行超过 `max(3 × timeout_s, timeout_s + 600)` 秒时这项检查不通过。基础设施错误最多重试两次，仍不成功则这项检查没有结论。清理出错只记日志并强制删除容器，不影响任何检查。
- 评分总时限由 `CB_GRADE_TIMEOUT_S` 给出，默认 43200 秒。剩余时间不够再跑一项检查时停止，没有跑的检查不通过。

证据文件有 `native/result.json`、`native/tests.json`、`native/acquisition.jsonl`、`native/build.json`、`native/build.log`、`native/grader.log`、`containers.jsonl`、`driver.log`、`cleanup.log`、`network.id`、`kit-validation.log`、`kit-manifest.sha256` 和 `images.txt`。

### 主机条件

- CPU：`evaluate.py` 把评测容器可用的 CPU 按编号排序，前 4 个给节点 `n1`，接着的 4 个给评测一侧：其中第 1 个专给设备容器，其余 3 个给评测进程里的负载发生器和校验程序。可用 CPU 少于 7 个时以 3 退出，不评分。`task.toml` 的 `[verifier.host]` 写 8。
- CPU 指令集：每个 CPU 都要支持 x86-64-v3（AVX2、BMI1、BMI2、FMA、F16C、LZCNT、MOVBE）。对照程序只在这种 CPU 上加载工具包里的库（`shared/simaccel/oracle/simaccel_oracle/paths.py`），不满足时以 3 退出，不评分。
- 内存和磁盘没有成文的要求，适配器不核对。上文各容器的内存上限可作参考。

### Go 模块

参考答案用 `go build -mod=vendor` 构建，依赖的 Go 模块（gRPC、protobuf、genproto 的 rpc 部分和 `golang.org/x` 的三个库，共 740 个文件）不在仓库里，而是发布为资产镜像 `f2-vendor-30596c1c`，镜像里是 `/infracraftbench-assets/vendor` 和列出这 740 个文件的 `/infracraftbench-assets/manifest.sha256`；启动器解包后按清单核对一遍。`go.mod`、`go.sum` 和 `vendor_keep.go` 仍在 `solution/app/` 里。

- 评参考答案时，适配器把这棵目录复制为 `package/solution/vendor/`。组装后的参考答案共 810 个文件。
- 评提交时，评分程序不往提交里加任何东西。构建容器没有网络，也没有模块镜像站，所以用到第三方模块的提交必须把模块放在自己的目录里。
- 环境镜像把这棵目录放在 `/workspace/vendor`，也就是参与者工作目录里。放在这里是因为 `go build -mod=vendor` 和参考答案的 `deploy.sh` 都到这里找；这样在环境镜像里运行 `solution/solve.sh` 之后，工作目录就是评分时构建的那棵完整的参考答案目录。在环境镜像里它本身构建不了，因为那里没有 `/opt/infracraftbench` 下的共享组件。`vendor/modules.txt` 列出各模块及其版本。

### 工具包和镜像的配方

`tests/build-kit <检出> <新目录> [追踪文件目录]` 在构建镜像的容器里编译 `shared/f1-tools` 的节点代理和 `shared/simaccel`（先应用 `tests/native.patch` 里对模拟加速器的那处修改），用 `shared/cbtools/runtime/prepare.py` 装配共享组件和模型仓库，按 `tests/requirements.txt` 安装 Python 库。这份清单写明九个库的版本（与 `tasks/f1-d2/tests/requirements.txt` 相同）和每个库的 wheel 的 SHA-256，pip 以 `--require-hashes --only-binary=:all:` 安装，下载到的文件摘要不符就停止。`tests/prepare-traces.py` 从给定目录复制两个追踪文件，没有给目录时从 `tests/trace-pins.json` 记录的地址下载，并核对大小和摘要。`tests/seal-kit` 写出 `manifest.sha256`。构建时要联网下载 Go 模块和 Python 库。

`tests/native.patch` 对模拟加速器的修改是：设备故障打断一次 Step 时，守护进程把被打断的各条目记进自己的诊断日志。FLT-012 靠这些记录确认故障打断的是哪个请求，所以工具包里的守护进程必须是带这处修改构建的。

构建镜像的配方是 `shared/images/build.Dockerfile`。节点镜像的配方是 `shared/images/f2-runtime.Dockerfile` 的 `node` 阶段，见 `shared/images/README.md`。
