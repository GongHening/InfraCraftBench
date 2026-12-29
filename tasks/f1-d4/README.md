# F1-D4：KV-3，三副本高可用键值服务

本题使用 [`binary-v3` 和 `paired-v2`](../../docs/scoring.md)，评分配置见 [task.toml](task.toml)。

在仓库根目录运行 `tools/image/build --worktree F1-D4` 构建本地镜像 `infracraftbench-grader:f1-d4`，再执行 `tasks/f1-d4/tests/test.sh --out 新目录`。

构建评分镜像需要 Go 1.27.3，也可将 `ICB_IDLOAD_BINARY` 设为本版 `idload` 的绝对路径。[构建脚本](../../tools/image/build-idload)对两种来源都核对固定 SHA-256。运行时适配器自动用新版负载发生器替换工具包副本里的旧版，原资产保持不变。详见[评分入口](../../grader/README.md#f1-负载发生器)。

## 题目

参与者要实现一个多副本的键值服务 KV-3：数据同时保存在三个成员上，任何一个成员崩溃、掉电、被网络隔开或变慢时，服务仍然可用，已确认的写入不丢失，整体行为保持线性一致。客户端可以连接任何一个成员，由服务把请求引到能处理它的成员。写入可以带客户端会话，客户端不知道结果时重发同一个写入，不会生效两次。运维人员可以在线增加、移除、替换成员和转移主节点。客户端使用的二进制协议 KVP 和上一级题目 KV-2（单节点、持久化）的全部要求保持不变。

题面是 `instruction.md`，完整要求在 `environment/task/spec.md`，接口说明在 `environment/task/interfaces/`。要求共 70 条（68 条 MUST、2 条 SHOULD），列在 `environment/task/reqs.yaml`。参与者从空的工作目录开始，交付 `deploy.sh`、`selftest.sh` 和 `STATUS.yaml`，实现语言不限。预算是 8 小时、8000 万 token（`task.toml` 的 `[agent]`）。

本题是 F1 存储阶梯的第 4 级，上一级是 F1-D3。题面和评分文件按变体 p000 写定。变体指协议里的魔数、操作码、状态码、指标前缀和保留端口这一组可替换的取值，仓库里只有 p000 这一组。

## 目录

| 路径 | 内容 |
| --- | --- |
| `instruction.md` | 题面，仓库里唯一的一份。它和题目文档里写的路径是 `/task/...`（文档）和 `/workspace`（工作目录）。 |
| `task.toml` | 元数据：预算、profile 名、参与者环境和评分主机的条件。 |
| `environment/Dockerfile` | 参与者工作环境的镜像：以已发布的构建与节点镜像为底，题目文档放在 `/task`，空的工作目录是 `/workspace`，`/app` 是指向它的符号链接。 |
| `environment/task/` | 题目文档，26 个文件：`spec.md`、`FAQ.md`、`reqs.yaml`、`topology.yaml`、`single-host.md`，`interfaces/` 下的接口说明与 JSON schema，`workload/` 下的四个负载定义，`public_tests/` 下的公开测试。`single-host.md` 说明评分时节点的数据卷和各种故障是怎样实现的。评分程序也读这个目录。 |
| `solution/solve.sh`、`solution/app/` | 参考答案，58 个文件，Go 实现。起始工作目录是空的，所以 `solution/app/` 就是完整的参考答案，`solve.sh` 把它复制到目标目录。 |
| `tests/test.sh` | 按[评分规则](../../docs/scoring.md)评一份提交；不给 `--submission` 时评参考答案。 |
| `tests/run` | 适配器入口。适配器指本题自己的评分程序，即 `tests/` 下的这组文件，由评分镜像中的监督程序启动。 |
| `tests/materialize.py` | 把评分包复制到本次运行的内存文件系统里，并把占位符换成隐藏标记（见“适配器做什么”）。 |
| `tests/native.py` | 运行原生评分器（`shared/cbtools/grader/run.py` 的 `Grader`），并调整节点的数据卷、节点地址、容器标签、运行记录和种子调度（见“原生评分器在本题的改动”）。 |
| `tests/normalize.py` | 把原生评分器的账目对照 profile 写成监督程序读的 `result.json`，每项检查一行。 |
| `tests/bin/docker` | `docker` 命令的包装，只在原生评分器运行期间排在 `PATH` 最前：给构建容器补上本次运行的标签，其余调用原样转给真正的 Docker 客户端。 |
| `tests/profile.json`、`tests/release.json` | profile（角色、种子、检查项、覆盖规则）和已发布镜像的摘要。`release.json` 还给启动器规定了评分时限。 |
| `tests/test_grading.py` | 适配器和本题检查模块的离线单元测试，不启动容器。 |
| `tests/package/` | 本题专用的评分材料，含 16 个检查模块。 |
| `tests/image/` | 镜像和评分工具的配方：`Dockerfile`、`prepare`、`idfs.patch`，见“镜像和工具的配方”。 |

### 评分包

`shared/f1-suites/assemble` 组装出的评分包共 77 个文件。本题提供 `tests/package/` 下的 25 个文件、`environment/task/` 下的 26 个文件和 `instruction.md`。另有 25 个检查模块由 `shared/f1-suites/` 提供。

组装后，评分包中供评分方使用的文件如下。

| 路径 | 内容 | 评分时是否读取 |
| --- | --- | --- |
| `tests/tests.yaml` | 检查计划，121 项。 | 读 |
| `tests/params.json` | 变体取值、门槛值和隐藏标记的占位符。 | 读 |
| `tests/kvp.json` | 协议定义，与 `environment/task/interfaces/kvp.json` 内容相同。 | 读 |
| `tests/suites/` | 41 个检查模块。 | 读 |
| `hidden/contract_constants.yaml` | 检查用到的常量。 | 读 |
| `environment/manifest.yaml` | 评分环境的自述，内容原样记入原生结果。 | 读 |
| `hidden/meta.yaml` | 出题记录：参考分解树的规模、节点之间的耦合约束、留给参与者的设计自由、门槛值和变更日志。 | 只被 `materialize.py` 打开，用来替换占位符 |
| `hidden/rdt.yaml`、`hidden/reqs.sentences.yaml`、`hidden/trace.csv` | 参考分解树、各条要求逐句的原文、要求与检查的对照表（行尾是 CRLF）。 | 不读 |

“读”与“不读”是读代码得出的：原生评分器、检查模块和适配器只按固定的文件名打开评分包里的文件，不遍历目录。`environment/task/` 里评分时读到的是 `reqs.yaml`、`topology.yaml`、`interfaces/` 下的四个 schema、`workload/` 下的负载定义和 `public_tests/`。

隐藏标记是 `shared/canary.hidden.yaml` 里 `hidden` 的值。提交里出现这个值，说明评分材料流到了参与者手里，静态扫描会拒绝这份提交。本题的评分包不直接写这个值：`tests/package/` 的三个文件（`tests/params.json`、`hidden/contract_constants.yaml`、`hidden/meta.yaml`）里写的是占位符 `@F1_D4_PRIVATE_MARKER@`，评分时才由 `tests/materialize.py` 换成真值。

## 评分方式

### 同机性能比较

`B-SLO-001` 和 `B-SLO-003` 用 WL-F1-A 分别测基准和慢连接场景，`SLO-005` 测三个成员时发往主节点的 WL-F1-B。三场每秒计划到达 4,000 次，GET 和 PUT 分别比较。`B-SLO-004` 在 `sync=always` 的闭环 WL-F1-W 上同窗比较成功 PUT/s 和写尾延迟。`B-SLO-006` 比较快照期间的写尾延迟，快照必须成功并与测量重叠。共 9 项。A、慢连接、B 和快照的旧目标分别为 25、50、15 和 75 毫秒，W 的旧目标为每秒 4,000 次成功写和 250 毫秒。

尾延迟取满足原 99% 置信二项检验的最小时间界限。开环从计划发送时刻计，预装且未删除或过期的键必须命中。闭环写从实际发送时刻计。时延要求提交值 × 0.95 ≤ 参考值。成功吞吐要求提交值 ≥ 参考值 × 0.95。

监督程序按检查 ID 核对硬性要求和证据。只要有一项 SLO 具备比较条件，就在同一主机上顺序运行一次完整参考实现，按[指标清单](tests/performance.json)比较合格项。其他独立检查失败不取消该项资格。每个 ID 只有一份原权重，硬性要求和对应的同机比较必须全部通过。原绝对速度目标仅作诊断。适配器记录在 `.bench/native-result.json`，最终计分看外层 `result.json` 的 `tests`。

### 怎样启动

`tests/test.sh --out 目录 [--submission 目录]` 默认使用本地评分镜像，用法、退出码和主机的一般条件见 `grader/README.md`。评分镜像里先运行启动器 `shared/grader/launch`，它按 `tests/release.json` 做下面三件事，然后让监督程序运行 `tests/run --repo <检出> --out <空目录> [--submission <提交>]`。

- 拉取构建与节点镜像 `f1-d4-image-0fe2f683`，把环境变量 `CB_F1_D4_IMAGE` 设为它。提交的构建、五个节点和部署容器都用这个镜像。
- 拉取工具镜像 `f1-d4-tools-v2-20261204-905a79e5` 并解包，把 `CB_F1_D4_TOOLS` 设为解包后的目录。里面是四个评分工具：`idnode`（节点代理）、`idload`（负载发生器）、`idcheck`（线性一致性检查）、`idfs`（故障卷）。
- 把 `CB_GRADE_TIMEOUT_S` 设为 72000，见“评分时限”。

适配器还读下面几个环境变量，都有默认值：

| 变量 | 默认值 | 用途 |
| --- | --- | --- |
| `CB_F1_D4_PYTHON` | `/usr/bin/python3` | 运行适配器各个 Python 程序的解释器，需要装有 PyYAML 和 jsonschema。 |
| `CB_F1_D4_RUNTIME_ROOT` | 输出目录的上级目录 | 在其下新建本次运行的内存文件系统。路径要短，见“主机条件”。 |
| `CB_F1_D4_CIDR` | `10.77.48.0/20` | 本次运行的内部网络的网段。 |
| `CB_F1_D4_BOOTSTRAP_PROBE` | 空 | 只运行列出的检查，供维护者排查环境用。没有列出的检查记为没有观测到。 |

不设 `CB_F1_D4_TOOLS` 时适配器现场编译工具，不设 `CB_F1_D4_IMAGE` 时使用本地标签 `infracraftbench-f1-d4:single-host-v1`，见“镜像和工具的配方”。

### 适配器做什么

`tests/run` 依次做下面的事。除第 5 步的内存文件系统外，它写的文件都在 `--out` 目录（下文记作 `<out>`）里。

1. 核对 Docker、权限、所需命令、Python 模块、CPU、内存、网段、FUSE、路径长度和内核的网络故障功能，见“主机条件”。
2. 调用 `shared/f1-suites/assemble`，把本题材料和共用检查模块组装到 `<out>/package`。没有给 `--submission` 时，新建 `<out>/reference` 并运行 `solution/solve.sh`，把参考答案放进去。
3. 把评分包每个文件的 SHA-256，以及 `image/idfs.patch`、`image/Dockerfile`、`materialize.py`、`native.py`、`normalize.py`、`performance.json`、`profile.json`、`run` 的 SHA-256 写入 `evaluator.sha256`。
4. `CB_F1_D4_TOOLS` 指的目录里没有可执行的 `idfs` 时，运行 `tests/image/prepare`，把四个工具编译到 `<out>/tooling`。随后在 `<out>/paired-tools` 中装入新版 `idload` 和另外三个工具，把实际使用的四个工具的 SHA-256 写入 `tools.sha256`。
5. 新建一个目录并在上面挂载上限 48 GiB 的 tmpfs，下文称运行目录。节点的数据卷、临时目录和日志都在里面。
6. 以 root 运行 `tests/materialize.py`：把 `<out>/package` 复制到运行目录下，把三个文件里的占位符换成隐藏标记，并把换好之后每个文件的 SHA-256 写入 `materialized-package.sha256`。带真值的评分包只存在于运行目录里，运行结束时随卸载一起消失。
7. 新建一个带本次运行标签的内部 Docker 网络，把它的配置存为 `topology.json`，再用节点的规格试跑一个容器，确认镜像可用、能看到运行目录。
8. 以 root 运行 `tests/native.py`，结果写在 `<out>/native/`。提交从这一步起才被构建和运行。
9. 结束时，无论正常结束、中途出错还是被中断，都做清理：删除带本次运行标签的容器，删除网络，卸载并删除运行目录。前 7 步没有走完时以退出码 3 结束；否则把清理结果写入 `cleanup.json`，运行 `tests/normalize.py` 写出 `result.json`，以它给的状态退出。

### 原生评分器的阶段

原生评分器先静态扫描提交。文件里出现隐藏标记、有指向提交之外的符号链接、有设备文件之类的特殊文件、单个文件超过 100 MB 或总量超过 2 GB 都算违规。扫描通过后，它把提交复制到 `<out>/native/app`，在构建容器里执行 `deploy.sh build`，时限 45 分钟。然后启动五个节点和部署容器，执行 `deploy.sh up`，等待 `deploy.sh status` 报告就绪，并观察 30 秒内服务没有退出或重启、就绪接口一直返回 200。最后按 leaf、comp、sub、e2e、flt、slo、ops、pub 的顺序逐项运行检查。

检查计划里 `reset: redeploy` 的 83 项检查重新部署后运行。评分器拆掉上一组容器，并行启动五个独立节点，再启动部署容器并验证 2 秒就绪稳定性。其余 38 项可以共用部署，使用独立的键前缀或只检查指标及连接；共用部署上有检查没通过时，下一项检查换用新部署。

首次部署没过就绪门槛时，由 `F1-D4-B-OPS-001` 判 FAIL，其余检查各自部署后照常运行。检查自己的部署失败，只有这项检查 FAIL。连续 5 次部署失败后不再部署，剩下的检查记 FAIL，因为一次失败的部署最长要等 10 分钟以上。提交被静态扫描拒绝或构建失败时没有可测的服务，全部检查记 FAIL。

### 原生评分器在本题的改动

本题通过 `tests/native.py` 调整单机评分行为，种子调度见下文。

- 数据卷。节点的数据卷是 `idfs` 挂出的一层 FUSE 文件系统，配额是 `topology.yaml` 里写的 8 GiB。`idfs` 记着哪些数据还没有落盘，所以能模拟掉电、写入撕裂、`fsync` 失败和位翻转。原生评分器把 `idfs` 的后端放在一块专用磁盘切出的块设备上，块设备带延迟层和故障层。单台主机上没有那块磁盘，这里把后端改为运行目录里的普通目录；磁盘变慢原来靠块设备的延迟层，这里改为让 `idfs` 给读、写、同步、改名、建文件和删文件各加一段延迟。
- 地址。每次部署的五个节点在本次运行的网段里取一组新地址：第 1 次部署用网段里偏移 11 到 15 的地址（默认网段下是 10.77.48.11 到 10.77.48.15），第 n 次部署从偏移 `11 + 5 × (n − 1)` 起连取五个，网段用完后从头再取。同一组地址反复使用时，上一次部署留下的处于 TIME_WAIT 状态的连接会占住评分客户端能用的端口组合，使连接失败，所以相邻的部署不用同一组地址。
- 标签和记录。节点和部署容器改接到本次运行的网络，并带上标签 `org.infracraftbench.run=<运行 ID>` 和 `org.infracraftbench.role=<角色>`；容器的启动和停止逐条记入 `containers.jsonl`。每执行一次检查，在 `native/cases.jsonl` 里写一行：用例、种子、所在的部署、耗时和结束方式。

`tests/image/idfs.patch` 给 `idfs` 加了一个控制接口 `POST /space-error`：在限定的次数和时间内，让文件增长和预分配空间的请求返回 ENOSPC，不真的占用空间。三项“所有成员的卷都写满”的检查（`F1-D4-FLT-008`、`F1-D4-B-FLT-011`、`F1-D4-RULE-DUR-003-S3`）通过 `tests/package/tests/suites/_space_error.py` 使用它，每个成员最多 1024 次、最长 60 秒。补丁同时去掉了原来的 `POST /fill` 接口，并让读操作也受延迟设置的影响。

模拟掉电时，服务可能在枚举后、发出 KILL 前自行退出。若节点代理报告目标进程已不存在，评分器会复查该节点上对应服务的状态。只有确认原进程已经退出，才继续检查卷和恢复结果。判断 `fsync` 故障后的退出码时，评分器还会检查该节点在掉电期间记录的正常退出码，排除评分器发送 KILL 导致的退出。

其余故障沿用原生评分器的做法。网络分区用节点网络命名空间里的 nftables 规则实现；节点之间的丢包、延迟和乱序用 `tc` 的 netem，链路故障检查 `F1-D4-FLT-028` 同时施加 20% 丢包、100 毫秒延迟和 25% 乱序；节点下线是冻结容器、杀掉服务进程并切断它的网络；时钟偏移由节点代理改写服务进程读到的时间。

### 容器和角色

profile 声明六个角色：`n1` 到 `n5` 和 `deployer`。

| 角色 | 说明 |
| --- | --- |
| `n1`–`n5` | 被测服务所在的节点。`n1`、`n2`、`n3` 是初始成员，`n4`、`n5` 是备用节点。节点代理 `idnode` 以 root 运行，只保留 SETUID、SETGID、KILL、SYS_PTRACE、DAC_OVERRIDE 五项权限，它启动的服务以 UID 1000 运行。每个容器固定在 2 个 CPU 上，内存上限 4096 MB，进程数上限 16384，根文件系统只读，可写的只有数据卷 `/data`、1 GiB 的 tmpfs `/tmp` 和日志目录 `/var/log/idd`，构建后的提交只读挂在 `/opt/app`。 |
| `deployer` | 以 UID 1000 执行 `deploy.sh up`、`status`、`down`。根文件系统只读，没有任何权限，只能看到构建后的提交和部署目录（读入清单 `inventory.json`，写出 `endpoints.json`）。 |

每次部署新建五个节点容器和一个部署容器。此外还有一个构建容器，整个运行只有一个：没有网络，以 UID 1000 运行，根文件系统只读，8 个 CPU、16 GiB 内存、进程数上限 8192，`/tmp` 是 16 GiB 的 tmpfs。它只带本次运行的标签，没有角色标签。所有容器都用构建与节点镜像。适配器在核对主机时启动的容器（试跑一个节点规格的容器、编译工具）带 `preflight` 角色，不接触提交。

### 检查项

检查计划是 `tests/package/tests/tests.yaml`，共 121 项，其中 118 项是必过项。诊断项为 `F1-D4-PUB-001`、`F1-D4-FLT-010`、`F1-D4-B-FLT-010`。按 `suite` 字段分为 leaf 23 项、comp 32 项、sub 11 项、e2e 5 项、flt 33 项、slo 5 项、ops 11 项、pub 1 项。

负载的时长由 `tests/package/tests/params.json` 里 `fast_` 开头的几个值决定：

| 检查的内容 | 预热 | 测量 |
| --- | --- | --- |
| 基准时延、空闲连接、主节点时延、同步写入 | 20 秒 | 30 秒 |
| 扫描时延（WL-F1-E） | 10 秒 | 30 秒 |
| 快照期间的写时延（测量期间至少要有一次快照请求得到 200） | 20 秒 | 45 秒 |
| 负载下的内存 | 无 | 20 秒 |
| 反复崩溃的历史 | 无 | 60 秒 |
| 争用历史 | 无 | 12 秒 |

磁盘上限检查 `F1-D4-OPS-010` 先对一个键累积大量已确认的覆写，再跑 WL-F1-A 的装载和 30 秒负载。恢复时间检查 `F1-D4-B-OPS-004` 使用 1 GiB 数据。成员变更和追赶场景预载 10 万个键，预热 5 秒；追赶场景里节点离线 45 秒，每 5 秒采样一次磁盘占用。`d4_faults.py` 的故障历史持续 43 或 60 秒，恢复后再录 5 秒，检查实际请求、成功写和线性一致性。`REQ-F1-SLO-002` 是 SHOULD：`F1-D4-B-SLO-001` 测完 WL-F1-A 后在同一批键上跑 WL-F1-E，结论单独记在这项检查的 `requirement_results` 里，不改变它的 PASS 或 FAIL。

每项检查的 `entry` 字段是“模块:函数”，组装后的模块在 `<out>/package/tests/suites/`。121 项的来源：

- 89 项继承自 F1-D3，带 `inherit` 字段，编号由 `F1-D3-` 改为 `F1-D4-`。这些检查是为单节点写的，带 `rebind: leader`：检查里说的“服务器”指当前的主节点，主节点变了就重新确定；`volumes: members` 的两项把卷故障施加到每个成员而不只是主节点。其中三项的入口在本题的 `contract.py`，它先执行继承来的检查，再补本题的内容：`F1-D4-B-SLO-001` 补 REQ-F1-SLO-002；`F1-D4-B-FLT-004` 在主节点上补 REQ-F1-RES-003 的停止读取：一条连接请求 64 MiB 数据而不读，再发 48 个写同一个键的 1 MiB PUT，服务已读入而尚未处理的字节不得超过 16 MiB 加一帧（2 MiB）；读入量由客户端已发出的字节减去客户端未确认和节点内核未被读取的字节得出，已生效的 PUT 从该键的版本号得出；随后客户端恢复读取，GET 都要得到正确回答，PUT 除 OK 外只可以是 TIMEOUT、UNAVAILABLE 或 NOT_LEADER；`F1-D4-B-OPS-001` 核对每个节点上保留端口 7071 和 9464 无人监听、服务的每个进程里 7 个保留环境变量与节点代理给的一致、依赖清单（`go.mod`、`Cargo.lock`、`pom.xml`、`build.gradle`、`requirements.txt`）里没有题面禁用的组件、`selftest.sh` 存在且非空、`STATUS.yaml` 符合 schema。
- 23 项是为本题写的，模块是 `d4_sub.py`、`d4_e2e.py`、`d4_faults.py`、`d4_ops.py`、`d4_slo.py` 和 `_d4_sessions.py`。
- 5 项在 `d4_transitions.py`（`F1-D4-FLT-033` 到 `035`、`F1-D4-SUB-008`、`F1-D4-OPS-010`）。
- 4 项的编号形如 `F1-D4-RULE-<要求>-S<句号>`，各对应某条要求里的一句话：一项用 `crash.py` 的 `disk_full`，三项在 `cb_f1_additions.py`。

计划里带 `author_family` 和 `origin` 字段的 79 项（继承来的 56 项 `F1-D4-B-*` 和为本题写的 23 项）由另一个模型家族编写。

计划里另有几个字段指向别处定义的内容：`reqs` 形如 `REQ-F1-API-006#s2`，`#s2` 指这条要求的第 2 句，各句的原文在 `tests/package/hidden/reqs.sentences.yaml`；`rdt_node` 和 `traps` 指参考分解树的节点和节点之间的耦合约束，定义在 `tests/package/hidden/rdt.yaml`。评分程序不读这两个文件，只按 `traps` 的值统计各类约束的通过率，写在 `native/result.json` 里。

### 种子和重复次数

每项检查按其 `seeds: 1` 运行一次，种子算法与 F1-D2 相同。`profile.json` 锁定 118 个不同的种子和 121 个用例（`<检查编号>#1`）。适配器用 `native/cases.jsonl` 核对用例与实际观测的种子。监督程序还会核对用例和种子的覆盖范围。

`statistical` 检查在每次运行前后各测一次机器的基准速度（单核 SHA-256 吞吐、内存复制、fdatasync 延迟、回环往返时间），前后相差超过 10% 只记录在案，不影响结论。

一次运行超过 `max(3 × timeout_s, timeout_s + 600)` 秒（最长 7200 秒）时这项检查 FAIL；计划里的 `timeout_s` 在 30 到 2400 秒之间。

评分器自己的动作出错时（节点代理或故障卷不应答、Docker 命令失败、评分器的暂停超过题面允许的时长），这项检查换新部署重来，最多重试两次。必过项因为评分器没能制造或观测到所需场景而没有结论时，再执行一次。提交行为不合格不会重试。

### 适配器的原生结论

没有通过的测试一律不得分，包括构建失败、超时和没有观测到；其他测试照常得分。主机不满足条件时评分不开始，不产生成绩。

`normalize.py` 给 profile 的 121 项各写一行：

| 原生账目 | `result.json` 里的状态 |
| --- | --- |
| PASS，且 `cases.jsonl` 里有这个用例和它的种子 | PASS |
| PASS，但缺用例记录 | INCONCLUSIVE |
| FAIL；BLOCKED（提交被静态扫描拒绝或构建失败） | FAIL |
| INCONCLUSIVE、基础设施错误、评分程序自身的错误、没有账目 | INCONCLUSIVE |

一项检查的状态只取决于它自己的账目。118 个必过项全部 PASS 时，整体 `status` 为 PASS，退出码 0；有必过项 FAIL 时为 FAIL，退出码 1；没有 FAIL 但有必过项没有结论时为 INCONCLUSIVE，退出码 2。三项诊断和清理结果不影响整体状态，清理结果只记在 `cleanup.json` 里。

证据文件有 `bootstrap.log`（适配器自己的输出）、`topology.json`、`containers.jsonl`、`cleanup.json`、`evaluator.sha256`、`materialized-package.sha256`、`tools.sha256`，以及 `native/` 下的 `result.json`、`tests.json`、`grader.log`、`build.json`、`build.log`、`cases.jsonl`。每次运行的原始记录在 `native/tests/<检查编号>/run-<n>/`，每次部署的清单、日志在 `native/nodes/deploy-<序号>/`。

### 主机条件

适配器在接触提交之前核对下面的条件和评分工具、镜像。有一条不满足就停止：退出码 3，不写 `result.json`，输出的最后一行写明缺什么。

- CPU：至少 18 个可用的逻辑 CPU。适配器按编号排序，前 10 个给五个节点，每个节点 2 个；接下来的 8 个给负载发生器、校验工具和评分程序自身。
- 权限：适配器要以 root 做挂载、运行 `materialize.py` 和 `native.py`。不是 root 时它用 `sudo -n`，评分镜像里已经配好。Docker 引擎须是 rootful 的：评分程序按主机上的进程号进入节点容器的网络命名空间、向容器里的进程发信号。
- FUSE：主机要有 `/dev/fuse`。
- 内核：要有 nftables，以及 `tc` 的 prio、netem 队列规则和 u32 过滤器。适配器在一个临时的网络命名空间里试用一遍。
- 内存：可用内存加空闲交换空间至少 20 GiB，即五个节点各 4096 MB。运行目录的 tmpfs 上限 48 GiB，构建容器上限 16 GiB，二者按实际用量占用内存。评分程序自身的常驻内存上限是主机内存的一半和 24 GiB 两者中较小的一个，超过时当前检查 FAIL。
- 路径长度：运行目录建在输出目录的上级目录（或 `CB_F1_D4_RUNTIME_ROOT`）之下，每个节点卷的控制套接字的路径比那个目录的路径长 43 个字符。Unix 套接字路径最长 107 个字符，所以那个目录的路径不能超过 64 个字符。
- 网段：默认的 `10.77.48.0/20` 不能与主机上别的网络重叠，否则用 `CB_F1_D4_CIDR` 换一个，不能小于 /22。每次部署用掉 5 个地址。按检查计划的顺序，全部通过的一次运行部署约 102 次，用到偏移 520 为止的地址；/22 能容纳 202 次不重复的部署。
- 主机上不应有别的负载，延迟类检查的结论会受影响。适配器不核对这一条。

### 评分时限

监督程序默认给适配器 43200 秒。本题 `tests/release.json` 通过 `CB_GRADE_TIMEOUT_S` 将时限设为 72000 秒。调用者已设置该变量时，以调用者的值为准。剩余时间不够执行一项检查时，适配器不再启动它，记为没有观测到，并正常写出 `result.json`。

### 镜像和工具的配方

`tests/image/` 里的三个文件在用已发布镜像评分时不运行，适配器只把其中两个的 SHA-256 记入 `evaluator.sha256`。

- `prepare <检出> <新目录>` 编译四个评分工具：复制 `shared/f1-tools`，对副本打上 `idfs.patch`，在构建与节点镜像的容器里用 `go build -trimpath`（`CGO_ENABLED=0`）编译，Go 模块从 proxy.golang.org 下载。已发布的工具镜像 `f1-d4-tools-v2-20261204-905a79e5` 里的四个工具在 `f1-d4-image-0fe2f683` 里编译。把编译结果做成工具镜像的步骤仓库里没有。启动器从那个镜像的 `/infracraftbench-assets` 目录取出四个工具；目录里有 `manifest.sha256` 时，它按这份清单核对取出的文件。没有设 `CB_F1_D4_TOOLS` 时，适配器也用 `prepare` 现场编译。
- `idfs.patch` 是 `prepare` 打的补丁，内容见“原生评分器在本题的改动”。它针对的是 `shared/f1-tools/cmd/idfs/main.go`；那个文件改动后要确认补丁还能打上。
- `Dockerfile` 是没有已发布镜像时的替代品：`prepare` 在本地找不到 `CB_F1_D4_IMAGE` 指的镜像（默认 `infracraftbench-f1-d4:single-host-v1`）时用它构建一个，内容是 Debian 上的 Go 1.27.2 加 Python 3 和几个常用工具。

已发布的构建与节点镜像 `f1-d4-image-0fe2f683` 不是用这个 `Dockerfile` 构建的。它是已发布的工具链镜像 `toolchain-abd627d7`（`docker.io/congraaa/infracraftbench@sha256:abd627d722bb634367fedd8967dc5621675d9ffa9fec4b1edfd05fc126f97340`，Ubuntu 24.04、Python 3.12）换上 Go 1.27.2 得到的：`/usr/local/go` 的内容来自 go.dev 的官方归档 `go1.27.2.linux-amd64.tar.gz`（SHA-256 `ecbadb99091a3f46e31f5f934b068b1864eafa7995211b39eaddf76996045fe5`）。仓库里没有这一步的配方文件。
