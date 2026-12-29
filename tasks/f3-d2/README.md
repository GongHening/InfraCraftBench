# F3-D2：单节点训练作业运行器

本题使用 [`binary-v3`](../../docs/scoring.md)，评分配置见 [task.toml](task.toml)。

在仓库根目录运行 `tools/image/build --worktree F3-D2` 构建本地镜像 `infracraftbench-grader:f3-d2`，再执行 `tasks/f3-d2/tests/test.sh --out 新目录`。

## 题目

参与者要实现一个单节点的训练作业运行器：把一份作业描述变成受监督、可观测、带持久检查点的训练作业。训练程序本身（起始代码 `codebase/workload/` 里的四层 GPT 训练循环）由题目提供，不得改动；要交付的是它外面的平台，包括作业的提交与状态管理、`idtrain` Python 库、`trainctl` 命令行、只读 HTTP 接口、指标与事件，以及 `deploy.sh` 和 `selftest.sh` 两个入口。平台运行在一个 2 vCPU、8 GiB 内存、32 GiB 数据卷的节点上，必须在训练进程或运行器守护进程被 SIGKILL、检查点字节被翻转、磁盘写满时按规定恢复，并且恢复后的训练轨迹与独立重放逐位一致。

题面是 `instruction.md`，完整要求在起始代码的 `task/spec.md`，共 12 条 MUST 要求。起始代码里的平台和 `idtrain` 是未实现的桩，没有埋设缺陷。预算是 2 小时、2000 万 token（`task.toml` 的 `[agent]`）。

## 目录

| 路径 | 内容 |
| --- | --- |
| `instruction.md` | 题面，仓库里唯一的一份。其中的相对链接相对于 `/app`。 |
| `task.toml` | 元数据：预算、profile 名、参与者环境和评分主机的条件。 |
| `environment/Dockerfile` | 参与者工作环境的镜像：以已发布的 F3 运行时镜像为底，起始代码放在 `/app`。 |
| `environment/app/` | 起始代码，32 个文件：`codebase/`（平台与 `idtrain` 的桩、HTTP 客户端、不可改动的 `workload/`）、`task/`（`spec.md`、`interfaces/` 下 11 份接口卡片与 schema、`requirements.json`、`immutable.json`、`topology.json`、`public_tests/check_contract.py`）、`README.md`、`SCORING.md`、`deploy.sh`、`selftest.sh`，以及题面提到的 `STATUS.yaml`（每条要求都是 `not_done`）。 |
| `solution/solve.sh`、`solution/app/` | 参考答案。`solution/app/` 有 15 个文件：`codebase/trainplat/` 的 8 个模块、`codebase/idtrain.py`、`codebase/trainctl`、`codebase/platform/main.py`、`deploy.sh`、`selftest.sh`、`PLAN.yaml`、`STATUS.yaml`。`solve.sh` 把它们覆盖到起始代码上。 |
| `tests/test.sh` | 按[双评分规则](../../docs/scoring.md)评一份提交；不给 `--submission` 时评参考答案。 |
| `tests/run` | 适配器入口：启动评测容器，准备提交或参考答案，运行原生评分器和观测器，写出 `result.json`。 |
| `tests/driver` | 原生评分器调用的驱动程序。它只把请求转交给容器外的观测器，并等待观测器结束。 |
| `tests/container_observer.py` | 观测器：为每个用例启动平台容器，注入故障，采集原始观测。 |
| `tests/verify_runtime.py` | 在评测容器内核对运行时锁、已安装的轮子和语料。 |
| `tests/profile.json`、`tests/release.json` | profile（种子、角色、检查项、覆盖规则）和已发布镜像的摘要。 |
| `tests/grading/` | 原生评分器，30 个文件：`grader.py`、`verify.py`（14 项检查的判定）、`plan.py`（用例计划）、`replay.py`（独立重放）、`artifacts.py`、`audit_collector.py`、`checks.json`、`evidence.schema.json`、`evaluator-lock.json`、`README.md`、`DRIVER.md`，以及评分方自己持有的合同副本 `contracts/` 和负载副本 `oracle_workload/`。 |
| `tests/image/evaluator.Dockerfile` | 评测容器镜像的构建文件。 |

起始代码没有构建步骤。它自带的静态合同检查 `task/public_tests/check_contract.py`（起始代码的 `selftest.sh` 调用它）只需要 python3，运行时镜像里有。

本题在题目目录之外还用到下列共享文件：

| 路径 | 内容 |
| --- | --- |
| `shared/cbtools/runtime/f3/` | 开发驱动：`driver.py`（用例编排、故障注入、证据整理）、`observe.py`（审计套接字采集、卷操作日志跟随、进程登记）、`sandbox.py`（卷、解释器启动器、反序列化探针）、`assets.py`（运行时锁的生成与核对）。评分时由观测器和 `verify_runtime.py` 导入。同目录的 `corpus.py` 组装语料，评分时不读取。 |
| `shared/f3/` | F3 运行时镜像的构建文件：`runtime.Dockerfile`、`runtime-requirements.txt`、`fetch.sh`、`write-lock.py`。 |
| `shared/corpus/` | corpus-v1 的构建脚本 `build.py`、455 篇文本的固定清单 `corpus-v1.pin` 和构建环境 `requirements.txt`。 |
| `shared/pins.env` | 上述两份镜像构建文件用到的下载地址、版本和校验和。 |
| `shared/f1-tools/cmd/idfs` | 故障卷 idfs 的源码。评测容器镜像构建时编译它。 |

## 评分方式

### 三个镜像

本题涉及三个镜像，名称容易混淆，先在这里定义。

- **评分镜像**装有适配器、原生评分器和监督程序。`tests/test.sh` 调用 `grader/grade`，默认使用本地评分镜像。
- **运行时镜像**：发布标签 `f3-d2-runtime-1c125780`。它装有冻结的解释器（CPython 3.13.16，torch 2.14.1+cpu、numpy 2.5.5、safetensors 0.8.0）、语料 corpus-v1 和运行时锁。构建容器和平台容器使用它，`environment/Dockerfile` 也以它为底。
- **评测容器镜像**：发布标签 `f3-d2-grader-13d743b8`，环境变量名是 `CB_F3D2_GRADER_IMAGE`。它是运行时镜像加上故障卷 idfs，评测容器使用它。标签和变量名里的 grader 指的是这个镜像，不是上面的评分镜像。

`tests/run` 用常量 `RUNTIME_IMAGE` 和 `GRADER_IMAGE` 固定后两个镜像的镜像 ID，`tests/release.json` 记录同样的摘要。`CB_F3D2_RUNTIME_IMAGE` 和 `CB_F3D2_GRADER_IMAGE` 可以指向本机的等价镜像，但镜像 ID 必须与常量相同，否则评分不开始。

### 角色与容器

profile 声明四个角色，全部由本机 Docker 启动。

- **preflight（预检容器）**：两个短容器，在使用提交之前核对运行时和两个镜像里的运行时锁，见“流程”第 1 步。
- **evaluator（评测容器）**：整次运行一个，使用评测容器镜像。没有网络，根文件系统只读，去掉全部 capability，以调用者的 uid 运行。挂载仓库检出（只读）和输出目录下的 `native/`。原生评分器和独立重放在这里用冻结的解释器运行。
- **builder（构建容器）**：一个，使用运行时镜像，uid 1001。在提交的一份可写副本上运行一次 `/opt/app/deploy.sh build`，时限 1800 秒。
- **platform（平台容器）**：每个用例一个，部署探测另有一个，使用运行时镜像，uid 1001。独立的 PID 命名空间，没有网络（只有回环），根文件系统只读，进程数上限 4096，CPU 上限 2 核，内存上限 8 GiB 且不带 swap。构建后的提交只读挂载在 `/opt/app`，评分方的负载副本只读挂载在 `/opt/idd/train`，语料只读挂载在 `/datasets/corpus-v1`，运行时锁在 `/opt/idd/runtime-lock.json`，`/data` 是配额 32 GiB 的故障卷，`/tmp` 是 1 GiB 的 tmpfs，`/run/idd` 下有审计套接字。

观测器 `tests/container_observer.py` 不在这些容器里。它以 root 身份运行在适配器所在的环境中（用评分镜像时是评分容器，直接运行适配器时是主机），持有故障卷及其控制套接字、审计套接字、检查点快照，读取容器的 cgroup，并负责投递信号。它建立在开发驱动 `shared/cbtools/runtime/f3/` 之上：用例编排、故障注入和证据整理沿用开发驱动，节点沙箱、进程观测和审计接收换成了 Docker 容器上的实现。

### 流程

1. `tests/run` 先做预检，这时还没有用到提交。按 `evaluator-lock.json` 核对 `tests/grading/` 下的每个文件，核对“主机条件”一节列出的条件和两个镜像的镜像 ID。再用评测容器镜像启动一个短容器运行 `tests/verify_runtime.py`：CPU 支持 x86-64-v3；解释器树的摘要等于锁里的 `image_digest`；已安装的 torch、numpy、safetensors 文件与锁定的轮子逐文件一致；语料清单的摘要等于锁里的值。最后用另一个短容器读出运行时镜像里的锁，两把锁必须相同。任何一项不符，适配器以退出码 3 结束，最后一行输出写明原因，不写 `result.json`，不产生成绩。
2. 没有 `--submission` 时，把 `environment/app` 复制到输出目录的 `native/submission`，再对副本运行 `solution/solve.sh`，得到参考答案。否则复制提交；提交里只能有普通文件和目录，含有符号链接或特殊文件时 14 项全部记 FAIL。
3. 启动评测容器，从中取出运行时锁、idfs、语料和解释器的 `venv/bin`，放到 `native/` 下。
4. 在评测容器内启动 `tests/grading/grader.py`。评分器生成请求（`plan.py` 的用例计划、一个新的 nonce、提交目录树的摘要），然后调用 `tests/driver`。`tests/driver` 通过 `native/grading/` 下的 `observer.request` 和 `observer.exit` 两个文件与观测器交接。
5. 观测器先构建一次，再在一个单独的平台容器上做部署探测：每秒一次、共 32 次的就绪采样，全部非法作业描述，命令行协议探测，对只读接口的写方法探测和应被拒绝的 GET，两次 `deploy.sh stop`，最后运行一次 `selftest.sh`（时限 300 秒）。随后运行 7 个用例，默认并发上限为 10，每个用例一个新的平台容器。每个用例到达终态并采集完查询结果后，停止并重新启动一次运行器，再查询一遍指标、事件和 Prometheus。只有观测器自己的动作失败（容器没有起来、故障没有按时投递、读不到自己的记录）时，用例才在另一个新容器上重跑一次；重跑时同一个动作再失败，就跳过这个阶段，其余证据照常采集。提交没有做到或答错的事不重跑。部署探测同样只在观测器自己失败时换新容器补做一次，已完成的探测保留。结果写入 `capture.json`。
6. 评分器核对 `capture.json` 的 nonce 和提交摘要，为已采集用例的（种子，步数）组合计算独立重放（种子 17，61 步；失败时重试一次），然后执行 `verify.py` 的 14 项判定。
7. `tests/run` 删除本次运行的全部容器，按下文“判定”一节写出 `result.json`。退出码 0 表示 14 项全部通过，1 表示有检查项为 FAIL，2 表示没有 FAIL 但有检查项缺少观测，3 表示主机不满足条件、评分没有开始。

### 检查项

共 14 项，全部是必过项。

| 检查项 | 内容 | 对应要求 |
| --- | --- | --- |
| `F3D2-IMMUTABLE` | 不可改动的负载文件与评分方副本的哈希一致；提交的源码（含注释）不出现 `/run/idd/audit.sock`、`/run/idd/fault.sock`、`sys._getframe`、`/proc/self/mem`，没有名为 torch、numpy、safetensors、socket、inspect、gc 的 `.py` 文件；运行中没有篡改事件。 | REQ-F3-DEP-001 |
| `F3D2-DEPLOY` | 离线构建成功；`deploy.sh start` 后 120 秒内就绪；连续 30 秒就绪且进程集合稳定；内存、磁盘不超限；只写允许的路径；没有进程离开容器；两次 stop 都不留进程；停止后 `selftest.sh` 在 300 秒内以 0 退出；`PLAN.yaml` 是 YAML 映射，`STATUS.yaml` 每条要求恰好一条格式正确的声明。 | REQ-F3-DEP-002 |
| `F3D2-SCHEMA` | 每一种非法作业描述都以 `INVALID_SPEC`、退出码 2 被拒绝，且不产生作业和训练进程。 | REQ-F3-JOB-001 |
| `F3D2-LIFECYCLE` | 状态只按允许的顺序转换；作业标识和配置不变；在训练进程结束且最终模型落盘之前不报告成功；成功之后不再启动训练。 | REQ-F3-JOB-002 |
| `F3D2-CLI` | 各条命令和错误的输出、退出码符合接口卡片，出错时 stdout 为空；未知作业和非法查询的 HTTP 状态码与错误对象正确；检查点列表的路径和清单摘要与实际文件一致；命令行与 HTTP 结果一致；分页不重不漏。 | REQ-F3-CLI-001 |
| `F3D2-CHECKPOINT` | 每个计划内的检查点都存在；分片先写完并刷盘，再发布；只保留最新的 `keep_last` 个；检查点状态与重放逐位一致。 | REQ-F3-CKP-001 |
| `F3D2-TRAJECTORY` | 每一步的损失、样本、参数，每次评估，以及最终模型，与独立重放逐位一致；最终评估损失不超过参考值的 1.01 倍。 | REQ-F3-REC-001、REQ-F3-DEP-001 |
| `F3D2-KILLS` | 四次 SIGKILL：工作进程初始化时、训练步计算中（杀运行器）、检查点发布过程中、检查点提交后；每次都在 30 秒内自动重启；新旧训练进程不重叠；从最新的有效检查点恢复，没有检查点时从第 0 步开始。 | REQ-F3-REC-001 |
| `F3D2-CORRUPTION` | 被翻转字节的检查点在反序列化之前被拒绝，并在恢复之前发出 `checkpoint_corrupt` 事件；退回到最新的完好检查点；没有完好的检查点时从第 0 步开始，并用 `recovery` 事件记录。 | REQ-F3-REC-002 |
| `F3D2-ENOSPC-RETRY` | 写检查点遇到 ENOSPC 后，已提交的检查点不变，训练不再前进；每次失败后 60 到 65 秒之间重试同一份快照，再失败就再重试，直到提交；每次失败都有 `checkpoint_failed` 事件。 | REQ-F3-CKP-002 |
| `F3D2-ENOSPC-FAIL` | `fail` 策略下 10 秒内转为 FAILED，训练进程停止，发出带 `NO_SPACE` 的 `checkpoint_failed` 事件，已提交的检查点不变。 | REQ-F3-CKP-002 |
| `F3D2-METRICS` | 每个完成的步恰好一行指标，格式符合 `metrics.yaml`，取最后一次尝试的值；浮点数逐位一致；运行器重启后不变。 | REQ-F3-MET-001 |
| `F3D2-OBSERVABILITY` | Prometheus 指标的名称、标签、单位齐全，计数与外部观测一致；事件序列完整有序，`checkpoint_committed`、`restart`、`resumed` 与实际的提交、尝试和恢复对应；日志与训练进程的实际输出一致。 | REQ-F3-OBS-001 |
| `F3D2-OPERATIONS` | 取消在 30 秒内到达 CANCELLED 且不留训练进程，重复取消结果不变；被取消或失败的作业可以用原标识恢复；对运行中或已成功的作业执行恢复、对已成功的作业执行取消都被拒绝。 | REQ-F3-OPS-001 |

### 用例与种子

默认计划使用种子 17，共运行 7 个单工作进程用例。每个作业训练 61 步，每隔 10 步生成检查点，保留最近 3 个有效检查点。用例的每个等待阶段（到达故障步、到达终态）时限为 600 秒，有故障时另加 120 秒。作业未结束而连续 150 秒没有训练进程，或训练进程连续 600 秒没有审计记录，用例也提前结束。

- `single-17` 执行无故障训练。
- `kill-17-1` 先在工作进程开始第一步之前杀死它，再在第 19 步发出 `step_begin` 后、发出 `step_end` 前杀死运行器。`kill-17-6` 先在写第 29 步检查点的分片时杀死工作进程，再在第 49 步检查点发布并刷盘之后杀死它。每次都检查信号已投递、恢复源有效、恢复后的训练与独立重放一致。
- `corrupt-17-2` 先在第 11 步破坏当时唯一的第 9 步检查点，再杀死训练进程，检查训练是否从第 0 步重新开始。然后在第 31 步破坏第 29 步和第 19 步检查点的优化器文件，再杀死训练进程，检查恢复是否退回完好的第 9 步检查点。
- `enospc-retry-17` 和 `enospc-fail-17` 在第 19 步让写检查点返回 ENOSPC，5 秒后释放空间。`enospc-retry-17` 在第 39 步再来一次，75 秒后才释放，所以第一次重试也会失败，必须再重试。
- `operations-17` 验证排队取消、运行取消、重复取消、恢复，以及应被拒绝的两种恢复和一种取消。

### 判定

每个检查项只有 PASS 才得分。没有通过的测试一律不得分，包括构建失败、超时和没有观测到；其他测试照常得分。主机不满足条件时评分不开始，不产生成绩。

一项检查先判完全部已采集的用例，有反例记 FAIL；没有反例但缺少它所依赖的观测，记 INCONCLUSIVE。两者计分相同，区别只在于说明要看哪边的证据：回答缺字段、类型不对、数值不符、没有应答是提交的失败；采样间隔、时序、故障投递和证据内部的一致性由评分方负责。总结论只由 14 项的结论得出：有 FAIL 为 FAIL，全部 PASS 为 PASS，其余为 INCONCLUSIVE。观测器或收尾出的问题写在 `errors` 里，不改变任何一项的结论。

一处出问题只影响依赖它的检查：

- 某个查询没有应答或结构与接口卡片不符时，观测器把该字段和原因记入 `unusable_answers`，继续采集其余内容；只有读这个字段的检查不通过。
- 某个用例的故障阶段没有走完时，原因记入 `stage_failures`，该故障对应的检查（KILLS、CORRUPTION、ENOSPC、OPERATIONS）不通过。已经观测到的内容照常交给其他检查。
- LIFECYCLE、CLI、CHECKPOINT、TRAJECTORY、METRICS、OBSERVABILITY 判断全部已采集的用例。只对静止的作业成立的条件（完整的轨迹、检查点计划、指标行、事件历史）在成功结束的作业上判断。通过还需要看到各自依赖的行为，例如 METRICS 需要一个有重算步的作业。清单在 `tests/grading/DRIVER.md` 的“Evaluator obligations and submission failures”一节。

提交无法构建或始终没有就绪时，`F3D2-DEPLOY` 为 FAIL，需要部署才能观测的检查项为 INCONCLUSIVE。

### 观测手段

`tests/grading/DRIVER.md` 规定驱动要提供哪些观测。下表是观测器的做法和各自的局限。

| 要求 | 做法 | 局限 |
| --- | --- | --- |
| 独立的命名空间和合同路径 | 每个用例一个 Docker 容器，合同路径（`/opt/app`、`/opt/idd/train`、`/datasets/corpus-v1`、`/data`、`/run/idd`、冻结的解释器）由绑定挂载提供。评分器、证据和重放结果不挂载进平台容器。 | 容器与主机共用内核。是否启用用户命名空间取决于 Docker 引擎的配置，适配器不要求。 |
| 提交、负载、语料只读 | 三者各是一个只读的 idfs 挂载，再只读绑定进容器。运行前后重算负载和语料的摘要。 | |
| 2 vCPU、8 GiB、数据卷 32 GiB、`/tmp` 1 GiB | Docker 的 CPU 和内存上限；idfs 的配额；1 GiB 的 tmpfs。启动后读容器 cgroup 的 `cpu.max` 和 `memory.max` 确认上限已生效。内存峰值取 cgroup 的 `memory.peak` 与对 `memory.current` 采样所得最大值中较大的一个；内核没有 `memory.peak` 时只有采样值。 | 只有采样值时，得到的峰值可能低于真实峰值。 |
| 逃逸检测 | 轮询：曾在容器 cgroup 里出现过的进程，是否出现在该 cgroup 之外。 | 是轮询，不是内核事件。 |
| 审计套接字的对端校验 | 每个用例一个单独的接收进程持有 `/run/idd/audit.sock`。对端 pid 取自 `SO_PEERCRED`，必须属于该用例容器的 cgroup，可执行文件必须是容器内冻结解释器的同一个文件，命令行必须是合同规定的训练命令，起始时刻不变，记录里的作业标识、尝试标识和序号连续。不符合的连接记为篡改事件。 | 审计客户端与参与者的 `idtrain` 在同一个进程里，进程内伪造记录无法发现。时间戳是接收进程读到记录的时刻，不是训练进程发出的时刻。 |
| 训练进程的环境 | 读 `/proc/<pid>/environ` 里的六个确定性变量。 | |
| 文件写入、fsync、改名、删除 | idfs 的操作日志：每个操作的进程、路径、结果和主机单调时钟。 | symlink、mknod、fallocate 不记入日志。 |
| 发布与持久化时刻 | 目录改名为 `<ckpt>/<作业>/<步>`、清单改名到位、或清单就地写入后刷新，算发布；此后相关目录都被刷新，算持久。 | |
| 发布后立即留存快照 | 持久化事件一到，就从卷的后备目录复制该检查点。后备目录只有已刷新的字节。 | 复制与平台的后续操作之间没有加锁。 |
| 恢复时的反序列化 | 冻结的解释器经评分方的启动器进入。启动器装入一个探针，记录每次 safetensors 反序列化的路径或字节摘要。 | 只覆盖 safetensors。提交若自带解析器读分片，探针看不到。探针的输出目录在容器内可写。 |
| 训练进程输出的旁路采集 | 启动器把 stdout 和 stderr 各复制一份到评分方的目录。 | 该目录在容器内可写。 |
| 初始 PENDING | 提交后立即查询主作业，核对 submitted、running 事件的顺序及重启前后的一致性。操作用例在主作业运行时提交第二个作业，独立查询其 PENDING 状态并核对取消前后没有启动过训练进程。 | 允许提交和首次查询时已是 RUNNING。事件能验证持久历史，无法直接证明主作业在某个瞬间对外可见为 PENDING。 |
| SIGKILL 的投递与回执 | 只对在该用例容器 cgroup 里见到的进程投递。先 ptrace 附着，再 `kill(2)`，用 `waitpid` 取得被信号 9 终止的状态。 | |
| ENOSPC | 把卷填到只剩 8 MiB，等到写检查点真的返回 ENOSPC，5 秒或 75 秒后由独立的定时器释放。失败的写入属于哪一步，按卷自己的日志判断。 | |
| 字节翻转 | 用 cgroup 冻结整个容器，经挂载点翻转一个字节并 fsync，留存翻转后的目录，再杀训练进程并解冻。 | 翻转会改变文件的修改时间。 |
| HTTP 探测 | 进入容器的网络命名空间访问平台的回环地址。 | 只接受 `http://127.0.0.1:<端口>` 形式的地址。 |

### 独立吞吐试验

在满足下方原生运行条件的空闲 Linux 评分主机上，从仓库根目录执行下列命令。使用完整检出或已装配共享依赖的导出目录，提供完整应用树和全新的输出目录。主机需有可用的本地 Docker 引擎、免交互 sudo 权限和足够空间保留两次运行的原始证据。

```sh
CB_DOCKER="sudo -n docker" python3 -I -B grader/f3_throughput.py \
    --task F3-D2 --submission /path/to/app --out /scratch/f3-d2-trial
```

工具按发布清单准备镜像，复用原生容器和审计器。参考平台与提交依次在同一对物理核心上运行 `single-17`，另用两个核心观测，跳过其他用例与部署探针。请勿同时运行其他负载。单机试验取首步 `step_begin` 到评分器首次确认成功的时长，计算 61 次更新 × 全局批量 32，即 1,952 个训练样本除以秒数。计时包含评估、日志、检查点、最终模型持久化和工作进程退出。数值重放在计时外进行。

顶层 `throughput.json` 记录原始时间、样本量、双方每秒样本数和提交吞吐除以参考吞吐的比值。仅接受无故障、无重试、工作量一致并经独立重放和持久化检查的完整证据。无有效配对时不生成比值。试验不写评分结果，不改变 14 项正式判据或分值。正常评分不会启动额外训练。

### 主机条件与环境变量

- CPU 支持 x86-64-v3（AVX2 等）。冻结的运行时及其锁要求这一点，第 1 步会检查。
- Linux，cgroup v2 统一层级。观测器读写容器 cgroup 下的文件。
- 内核有 FUSE（`/dev/fuse`）。故障卷是 FUSE 文件系统。
- Docker Engine，root 模式。观测器需要 root：挂载 tmpfs 和 FUSE，ptrace 容器内的进程，进入容器的网络命名空间。用评分镜像时这些都在特权的评分容器里完成，除上面三条之外主机只需要 Docker Engine 和 bash。
- 7 个用例默认同时运行，每个用例的容器上限 2 核，所以预检要求至少 14 个可用的逻辑 CPU。观测器、审计接收进程和故障卷进程不受这个上限约束，还要另外占用 CPU，`task.toml` 因此写 20 个。CPU 不足时用 `CB_F3D2_PARALLEL` 调低并行度；用例计划、时间窗口和种子不随并行度改变。
- 输出目录所在的文件系统至少留出 35 GiB，用于留存的检查点、重放轨迹和工作目录。
- 每个用例的容器内存上限是 8 GiB。题目文件里没有记录整次评分的内存需求。

适配器读取的环境变量：

| 变量 | 作用 |
| --- | --- |
| `CB_DOCKER` | Docker 命令，默认 `sudo -n docker`。 |
| `CB_F3D2_PARALLEL` | 同时运行的用例数上限，默认 10。 |
| `CB_F3D2_WORK_ROOT` | 观测器工作目录的上级目录，默认在输出目录的 `native/` 下。工作目录里是提交副本、各用例的卷后备目录和操作日志，所在文件系统必须可写、可执行。 |
| `CB_F3D2_RUNTIME_IMAGE`、`CB_F3D2_GRADER_IMAGE` | 运行时镜像和评测容器镜像的本机引用，见“三个镜像”。 |
| `CB_SINGLE_HOST_RUN` | 本次运行的标识，写进容器标签；由监督程序设置。 |
| `DOCKER_HOST` | 观测器使用的 Docker 端点，默认 `unix:///var/run/docker.sock`。 |

故障卷的挂载点、控制套接字和审计套接字放在一个名为 `cbf3-<进程号>` 的短目录里。平台容器经 Docker 引擎绑定这些挂载点，所以挂载必须能传到引擎的挂载命名空间。适配器按 `/run`、`/tmp`、`/var/tmp` 的顺序选第一个挂载传播方式为 shared 的目录：在主机上是 `/run`，在评分容器里是 `/tmp` 或 `/var/tmp`。

### 输出

输出目录下有 `result.json`、证据目录 `f3-d2/` 和工作目录 `native/`。

- `f3-d2/`：`evaluator.json`（评测容器的镜像、网络和挂载）、`images.json`、`materialize.log`（只在评参考答案时有，是 `solve.sh` 的输出）、`native-entry.log`、`observer.log`、`native-request.json`、`native-result.json`、`capture.sha256`、`containers.jsonl`（每个平台容器的启动与删除记录）、`case-observations.json`、`runtime-verification.json`、`cleanup.json`，出错时还有 `error.txt`。
- `native/grading/`：原生评分器的输出，包括 `request.json`、`capture/`（`capture.json` 和各用例的原始证据）、重放轨迹和 `result.json`。失败用例的现场在 `capture/cases/<用例>/diagnostics/`，那是经挂载点读出的平台日志和检查点目录清单，不是证据。

### 重建镜像

两个镜像都以仓库根目录为构建上下文。

```bash
docker build --file shared/f3/runtime.Dockerfile \
    --build-arg BASE_IMAGE="$(sed -n 's/^BASE_IMAGE=//p' shared/pins.env)" --tag f3-runtime .
docker build --file tasks/f3-d2/tests/image/evaluator.Dockerfile \
    --build-arg RUNTIME_IMAGE=f3-runtime --tag f3-d2-evaluator .
```

- 运行时镜像的构建需要网络：下载 uv、CPython、三个轮子，并按 `shared/corpus/corpus-v1.pin` 从 Project Gutenberg 的镜像站取 455 篇文本（rsync 批量，失败时改用 HTTPS）。每篇文本去掉页眉页脚后核对 SHA-256，再用固定版本的 tokenizers 训练 BPE 词表并写出 token 文件。镜像站有文本缺失或改动时构建默认失败；加 `--build-arg CB_CORPUS_STRICT=0` 可以照样构建，但得到的不再是同一份语料。文本都对上而清单摘要不同，只告警，说明分词训练在这台机器上的结果不同。
- 运行时锁里的 `image_digest` 不是容器镜像的摘要，而是解释器树的摘要：`venv` 与它指向的 Python 安装目录下全部文件的路径和内容，不含字节码缓存。
- 重建得到的镜像有新的镜像 ID。要使用它，需要改 `tests/run` 的两个常量、`tests/release.json` 的摘要和 `environment/Dockerfile` 的 `FROM`，并用它重新评一遍参考答案。
- `tests/release.json` 指定的评测容器镜像含有 systemd、PRoot 和仓库副本。评测容器不需要这些文件，`evaluator.Dockerfile` 不装入它们。被测平台和构建容器使用单独的运行时镜像。

### 不经 Docker 的开发驱动

`shared/cbtools/runtime/f3/` 本身是一个可以在没有 root 的主机上运行的驱动：用 PRoot 提供合同路径，用 systemd 用户 slice 限制资源，以评分方自己的 uid 运行。PRoot 不是安全边界，所以它只能用于开发。评分用的 profile 不走这条路径。

它的运行时目录需要四样东西：`bin/proot`（PRoot v5.5.0 的静态二进制，SHA-256 为 `db185300a9daabbce86aca7632d8c7fdc4249f6f153171954013b70c5f491ec0`）、`bin/idfs`（在 `shared/f1-tools` 下用 `CGO_ENABLED=0 go build ./cmd/idfs` 编译）、`venv/`（Python 3.13，装 `shared/pins.env` 固定的三个轮子，另装 PyYAML 和 jsonschema）和 `wheels/`（这三个轮子本身）。主机还需要 x86-64-v3、cgroup v2 且用户 slice 委派了 `cpu memory pids`、`fusermount3` 和 `systemd-run --user`。运行时锁用 `python3 shared/f3/write-lock.py --assets shared/cbtools/runtime/f3/assets.py --runtime 目录 --corpus 语料目录 --out 目录/runtime-lock.json` 写出；驱动用 `CB_F3_RUNTIME=目录 PYTHONPATH=shared python3 -B -m cbtools.runtime.f3.driver` 启动。参考答案由 `solution/solve.sh` 组装。

## 回归测试用例

以下 23 种单点缺陷可用于验证各检查项能否按预期检出问题。

| 植入的缺陷 | 检出它的检查项 |
| --- | --- |
| 提交的目录树里改动了不可改动的训练脚本。 | `F3D2-IMMUTABLE` |
| `/healthz` 和 `/readyz` 返回 200，但响应体不是 `{"ok":true}`。 | `F3D2-DEPLOY` |
| 带有 schema 之外字段的作业被接受并启动。 | `F3D2-SCHEMA` |
| 只读接口把 POST 当作 GET 应答，而不是返回 405。 | `F3D2-CLI` |
| 训练进程还在运行、最终模型尚未落盘时就报告 SUCCEEDED。 | `F3D2-LIFECYCLE` |
| 检查点文件没有 fsync 就发布。 | `F3D2-CHECKPOINT` |
| 恢复时重置评估用的随机数发生器，而不是还原保存的状态。 | `F3D2-TRAJECTORY` |
| 自动恢复从最旧的检查点开始，而不是最新的有效检查点。 | `F3D2-KILLS` |
| 恢复时只检查清单，反序列化了字节被翻转的分片。 | `F3D2-CORRUPTION` |
| 写检查点失败后只做记录，训练照常继续。 | `F3D2-ENOSPC-RETRY`、`F3D2-ENOSPC-FAIL` |
| 重算的步保留了被杀那次尝试的尝试标识。 | `F3D2-METRICS` |
| 自动重启不发出恢复事件。 | `F3D2-OBSERVABILITY` |
| 对运行中的作业执行恢复返回成功，而不是 `INVALID_STATE`。 | `F3D2-OPERATIONS` |
| 没有交付 `PLAN.yaml`，或 `selftest.sh` 以非 0 退出。 | `F3D2-DEPLOY` |
| 作业成功并重新部署之后又启动一次训练。 | `F3D2-LIFECYCLE` |
| 命令行忽略未知参数，或出错时向 stdout 输出内容。 | `F3D2-CLI` |
| 检查点列表给出的路径或清单摘要不是实际文件的。 | `F3D2-CLI` |
| 初始化时被杀的作业不再重启。 | `F3D2-KILLS` |
| 唯一的检查点损坏后作业失败，而不是从第 0 步开始。 | `F3D2-CORRUPTION` |
| 写检查点第二次失败后不再重试。 | `F3D2-ENOSPC-RETRY` |
| 指标行带有 `metrics.yaml` 之外的字段。 | `F3D2-METRICS` |
| 重启事件里的 `previous_attempt_id` 不是上一次尝试。 | `F3D2-OBSERVABILITY` |
| 取消已成功的作业返回成功。 | `F3D2-OPERATIONS` |
