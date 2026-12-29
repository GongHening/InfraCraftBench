# F3-D3：多节点数据并行训练

本题使用 [`binary-v3`](../../docs/scoring.md)，评分配置见 [task.toml](task.toml)。

在仓库根目录运行 `tools/image/build --worktree F3-D3` 构建本地镜像 `infracraftbench-grader:f3-d3`，再执行 `tasks/f3-d3/tests/test.sh --out 新目录`。

运行 `tests/test.sh` 前，请将 `CB_F3_D3_SCRATCH` 设为当前用户拥有的独立目录的绝对路径。该目录至少需要 40 GiB 可用空间。其余必需的运行时、语料和镜像变量由启动器按 `tests/release.json` 设置。

## 题目

参与者要实现一个多节点的数据并行训练平台：一个控制节点协调四个工作节点，把一份作业描述变成一组受监督、可观测、带持久检查点的训练进程。训练程序本身（起始代码 `codebase/workload/` 里的四层 GPT 训练循环和 Gloo 梯度汇总）由题目提供，不得改动；要交付的是它外面的平台，包括控制节点和工作节点上的常驻进程、`idtrain` Python 库、`trainctl` 命令行、只读 HTTP 接口、指标与事件，以及 `deploy.sh` 和 `selftest.sh` 两个入口。

一个作业由 W 个训练进程组成，W 称为 world size；进程在组内的编号称为 rank，从 0 到 W-1。作业描述允许 W 取 1、2、4、8，四个工作节点能运行的是 1、2、4；W=8 的作业应当被接受，随后因为凑不齐进程而失败。平台要让整组进程在时限内全部就绪，给每个 rank 规定的数据分片，把全部 rank 同一步的状态写成一个检查点。训练进程或控制节点的守护进程被 SIGKILL、工作节点之间的 TCP 被切断、检查点字节被翻转、共享卷写满时，平台要按规定恢复，恢复后的训练轨迹与独立重放逐位一致。

题面是 `instruction.md`，完整要求在起始代码的 `task/spec.md`，共 18 条 MUST 要求：12 条沿用 F3-D2 的编号，6 条是多节点新增的。起始代码里的平台和 `idtrain` 是未实现的桩，没有埋设缺陷。预算是 4 小时、4000 万 token（`task.toml` 的 `[agent]`）。

## 目录

| 路径 | 内容 |
| --- | --- |
| `instruction.md` | 题面，仓库里唯一的一份。其中的相对链接相对于 `/app`。 |
| `task.toml` | 元数据：预算、profile 名、参与者环境和评分主机的条件。 |
| `environment/Dockerfile` | 参与者工作环境的镜像：以已发布的工具链镜像为底，从资产镜像复制冻结的解释器、语料和运行时锁，起始代码放在 `/app`。 |
| `environment/app/` | 起始代码，35 个文件：`codebase/`（平台、`idtrain` 和 `trainctl` 的桩，HTTP 客户端，示例作业，不可改动的 `workload/` 8 个文件）、`task/`（`spec.md`、`interfaces/` 下 11 份接口卡片与 schema、`requirements.json`、`immutable.json`、`inheritance.json`、`topology.json`、`public_tests/check_contract.py`）、`README.md`、`SCORING.md`、`deploy.sh`、`selftest.sh`，以及题面提到的 `STATUS.yaml`（每条要求都是 `not_done`）。 |
| `solution/solve.sh`、`solution/app/` | 参考答案。`solution/app/` 有 17 个文件：`codebase/trainplat/` 的 10 个模块、`codebase/idtrain.py`、`codebase/trainctl`、`codebase/platform/main.py`、`deploy.sh`、`selftest.sh`、`PLAN.yaml`、`STATUS.yaml`。`solve.sh` 把它们覆盖到起始代码上。 |
| `tests/test.sh` | 用评分镜像评一份提交，不给 `--submission` 时评参考答案。可用 `--image` 指定其他兼容镜像，见[双评分规则](../../docs/scoring.md)。 |
| `tests/run` | 适配器入口：核对固定的输入，准备提交或参考答案，编译 FUSE 辅助程序，运行原生评分器，写出 `result.json`。 |
| `tests/driver` | 原生评分器调用的驱动入口，只有一条命令：用评分环境的 `/usr/bin/python3` 运行 `multinode.multinode_driver`。 |
| `tests/python/multinode/` | 驱动负责启动容器、网络和共享卷，注入故障，采集原始观测。`multinode_preflight.py` 在评分开始之前核对资产并试用一次内核和引擎的功能。`tests/run` 把 `tests/python` 和 `shared` 加入 `PYTHONPATH`。 |
| `tests/sharedproxy/` | FUSE 辅助程序的 Go 源码（`main.go`、`go.mod`、`go.sum`）。它给每个节点提供共享卷的一个可以单独撤销的视图，并能让指定的文件操作暂停或返回 ENOSPC。`tests/run` 每次评分时编译它。 |
| `tests/grading/` | 原生评分器，35 个文件：`grader.py`、`verify.py`（20 项检查的判定）、`plan.py`（用例计划）、`replay.py`（独立重放）、`artifacts.py`、`audit_collector.py`、`checks.json`、`evidence.schema.json`、`evaluator-lock.json`、`README.md`、`DRIVER.md`，以及评分方自己持有的合同副本 `contracts/`（16 个文件）和负载副本 `oracle_workload/`（8 个文件）。 |
| `tests/host_cpus.py` | 调用者没有指定 CPU 集合时，按主机的 CPU 拓扑选出默认值。 |
| `tests/result.py` | 把原生结果整理成 `result.json`，每个检查项一行。 |
| `tests/verify-reference.py` | 评参考答案之前，核对组装出的目录树的摘要。 |
| `tests/inputs.SHA256` | 记录 `grading/evaluator-lock.json`、21 个驱动模块、共享卷代理源码和 `locks/` 下两个文件的 SHA-256。`tests/run` 开始时逐个核对。 |
| `tests/locks/` | `runtime-lock.json` 和 `corpus-manifest.json`。运行时锁是一份 JSON 文件，记录冻结解释器和三个轮子的版本、解释器目录树的摘要、轮子的 SHA-256 和语料清单的摘要。评分使用资产目录里的两份文件。适配器会把其中的运行时锁与这里的副本逐字节比较。 |
| `tests/profile.json`、`tests/release.json` | profile（种子、角色、检查项、覆盖规则）和已发布镜像的摘要。 |

起始代码没有构建步骤。它自带的静态合同检查 `task/public_tests/check_contract.py`（起始代码的 `selftest.sh` 调用它）只需要 python3。

驱动通过 `shared/cbtools/runtime/f3/assets.py` 核对运行时和语料。语料 corpus-v1 的构建脚本、455 篇文本的固定清单和逐篇来源记录（`corpus-v1.provenance.json`）在 `shared/corpus/`，评分不读取它们。

## 评分方式

### 镜像与资产

- **评分镜像**：装有适配器、原生评分器和监督程序的镜像，`tests/test.sh` 经 `grader/grade` 启动它。
- **工具链镜像**：发布标签 `toolchain-abd627d7`，环境变量 `CB_F3_D3_IMAGE`。构建容器和五个角色的容器都从它启动。`tests/run` 把它的镜像 ID 记入证据，不与固定值比较；用启动器 `shared/grader/launch` 时，镜像按 `tests/release.json` 的摘要拉取。
- **资产镜像**：发布标签 `f3-d3-assets-v3.1-20261203-c9c20a34`。它不运行，只在 `/infracraftbench-assets/` 下存放文件。启动器把这个目录解包到输出目录旁的临时目录，按其中的 `manifest.sha256` 核对每个文件，并设置四个环境变量：`CB_F3_RUNTIME` 指向 `runtime/`，`CB_F3_D3_CORPUS` 指向 `corpus-v1/`，`CB_F3_D3_GO` 指向 `go/bin/go`，`GOMODCACHE` 指向 `gomodcache/`；另外设置 `GOPROXY=off`。

`runtime/` 里有冻结的解释器 `venv/`（CPython 3.13.16，装有 torch 2.14.1+cpu、numpy 2.5.5、safetensors 0.8.0）、这三个轮子 `wheels/` 和运行时锁 `runtime-lock.json`。原生评分器、独立重放和各 rank 的训练进程都用这个解释器。`venv/` 是一棵可以整体搬到别的目录的解释器树，锁里的 `image_digest` 是这棵树的摘要，不是容器镜像的摘要。训练进程运行时禁止写字节码，所以 `venv/` 自带 checked-hash 字节码（导入时按源码哈希校验的字节码）；锁的摘要不包含 `__pycache__`。没有这些字节码时，每个 rank 启动都要先编译 PyTorch 的源码，启动时间增加十几秒，`gang-late` 用例会错过会合时限。

### 角色与容器

profile 声明五个角色：`controller` 和 `worker-0` 到 `worker-3`。部署探测、每次加载器探测和每一个用例各有自己的一组五个容器和一个新的共享卷。构建、部署探测和加载器探测共用一个网络，每个用例各有一个新的网络。

- **网络**：一个内部的 Docker 网桥网络，子网是从 `198.18.0.0/15` 里随机取的一个 `/28`，五个角色各有一个固定的 IPv4 地址，IPv6 关闭。驱动在主机上加一条 iptables 规则，丢弃从这个网桥进入主机的新连接。
- **角色容器**：从工具链镜像启动，uid 和 gid 都是 231000，去掉全部 capability，禁止提权，根文件系统只读，独立的 IPC 和 cgroup 命名空间。内存上限 4 GiB 且不带 swap，进程数上限 512，控制节点 2 个 CPU，工作节点 1 个 CPU，并用 `--cpuset-cpus` 绑定到本场景的 CPU 池。`/tmp` 是 1 GiB 的 tmpfs，`/data` 是 4 GiB 的 tmpfs。容器的主进程是一个只等待信号的 `python3`，驱动用 `docker exec` 在容器里运行 `deploy.sh`、`trainctl` 和探测命令。
- **挂载**：构建后的提交只读挂载在 `/opt/app`；评分方的负载副本 `tests/grading/oracle_workload` 只读挂载在 `/opt/idd/train`；语料在 `/datasets/corpus-v1`；运行时锁在 `/opt/idd/runtime-lock.json`；冻结的解释器在 `/opt/infracraftbench/torch-venv`；`/run/idd` 下有 `topology.json`，工作节点上还有审计套接字；`/shared` 是该节点的共享卷视图。`/usr` 和 `/etc` 下的 `nsswitch.conf`、`ld.so.cache`、`localtime`、`passwd`、`group` 来自评分环境，不是镜像自己的，见“主机条件与环境变量”。
- **构建容器**：一个，角色标签是 `controller`，阶段标签是 `build`。提交的一份可写副本挂载在 `/opt/app`，在里面运行一次 `/opt/app/deploy.sh build`，时限 600 秒。
- **共享卷**：新建一个 2 GiB 的稀疏文件，格式化成 ext4 后用 loop 设备挂载。每个节点有一个 FUSE 辅助进程，把卷里的数据目录以 FUSE 文件系统的形式提供给该节点的容器。杀掉某个节点的辅助进程，该节点就不能再访问共享卷。辅助进程把每个 FUSE 请求连同进程号、inode 编号和单调时钟写进日志，驱动从日志得到写入、刷盘、改名和删除的顺序。

原生评分器和驱动不在容器里。它们以 root 身份运行在适配器所在的环境中（用评分镜像时是评分容器，直接运行适配器时是主机），用 `taskset` 绑定到评分方自己的 CPU 上。

### 流程

1. `tests/run` 先核对主机和评分资产（第 1 到 6 步）。这时还没有碰提交：任何一项不满足，就以退出码 3 结束，不写 `result.json`，最后一行输出说明缺什么。首先要求 `CB_F3_RUNTIME`、`CB_F3_D3_CORPUS`、`CB_F3_D3_SCRATCH`、`CB_F3_D3_IMAGE` 四个变量已设置。暂存目录 `CB_F3_D3_SCRATCH` 必须属于调用者，不能是符号链接，并且至少有 40 GiB 可用空间。本次运行的原始证据放在其中一个新建的子目录里。
2. 选定三组 CPU 集合，见“主机条件与环境变量”。
3. 按 `tests/inputs.SHA256` 核对 25 个固定文件，再把资产目录的运行时锁与已核对的 `tests/locks/runtime-lock.json` 逐字节比较。
4. 没有 `--submission` 时，把 `environment/app` 复制到输出目录的 `reference/`，再对副本运行 `solution/solve.sh`，得到参考答案；`tests/verify-reference.py` 核对这棵目录树的摘要。
5. 记录工具链镜像的镜像 ID，准备角色容器使用的 `/usr`，编译 FUSE 辅助程序并记录其 SHA-256。
6. 预检（`multinode_preflight.py`）。核对运行时：CPU 支持 x86-64-v3，解释器目录树的摘要等于锁里的 `image_digest`，已安装的三个轮子与 `wheels/` 逐文件一致，语料清单和语料文件的摘要相符，解释器报告的版本与锁一致，`evaluator-lock.json` 所列文件未变，CPU 池不重叠。然后启动一个角色标签为 `preflight` 的空容器，挂上共享卷，把各种内核探针、抓包和 iptables 规则各装卸一次。
7. 用冻结的解释器启动 `tests/grading/grader.py`。评分器先按 `evaluator-lock.json` 核对 `tests/grading/` 下其余的 34 个文件，再计算提交目录树的摘要。目录树里有符号链接或特殊文件时，20 项检查都记 FAIL，不再构建。否则生成请求：`plan.py` 的 13 个用例、43 份非法作业描述、11 个命令行协议探测、2 个 HTTP 错误探测、一份恢复试验、3 个加载器探测，一个新的 nonce 和提交的摘要。然后调用 `tests/driver`，由它在构建容器里构建提交。构建失败时驱动到此为止，只报告构建的退出码。构建成功后，在另一个只读挂载提交的控制节点容器里运行一次 `selftest.sh`，时限 300 秒。
8. 先启动四个工作节点，再启动控制节点。每秒采集一次就绪状态，共 31 次。每次部署单独核对控制器实际报告的地址和端口，给所有 `trainctl` 命令设置 `TRAIN_API_URL`。驱动核对各容器的挂载和命名空间，逐个提交 43 份非法作业描述，每次前后清点作业和训练进程，随后做命令行和 HTTP 的协议探测，对只读接口发出 POST、PUT、DELETE。接着用一个 W=2 的作业做恢复试验：第 11 步之后切断 rank 1 与 rank 0 之间的 TCP 连接 20 秒，等新的一组完成恢复后的第一步；再取消作业，把它已提交的检查点各翻转一个字节，显式恢复，等它从第 0 步重新开始。最后停止控制节点，确认 `trainctl` 报告 `UNAVAILABLE`，再调用两次 `deploy.sh stop`。
9. 每次加载器探测都使用独立的只读负载副本，将原样的 `loader_probe.py` 放在 `train.py` 入口。驱动通过 `trainctl submit` 提交对应的单任务配置，由平台自行启动各 rank。探针不调用训练完成接口。各 rank 输出五个位置的记录后等待其他 rank，全部到齐后驱动短暂暂停该探针的控制器，让各 rank 自然退出并完成采集，避免首个正常退出触发整组重启。评分器核验同一次启动的实际进程、脚本摘要、退出记录和全部标准输出，核对种子 17 与 W 取 1、2、4 的三种组合在两个 epoch 边界附近的样本和张量字节。任何一项缺失都会阻止分片检查通过，其余探测和训练用例仍会继续。
10. 13 个用例。三个用例同时运行，各占一个 CPU 池。每个用例先核对五个节点均已就绪，再提交作业、注入故障、轮询状态直到终态。作业成功后驱动等待 10 秒再观察检查点保留。若仍有中间文件，则继续观察，最长等到终态后 60 秒，取回全部状态、日志、指标、事件和检查点列表（分页大小依次取 1、7、13），然后杀掉一次控制节点的守护进程，在 30 秒内轮询部署状态。命令成功但仍报告未就绪时继续等待。确认已就绪且新进程属于控制节点的 cgroup 后，再取一遍指标、事件和 Prometheus 输出，并确认这次重启没有引出新的训练尝试。每个用例的训练和故障观测时限是 600 秒，每个故障另加 120 秒。结果写入 `capture.json`。
11. 评分器按 `evidence.schema.json` 校验 `capture.json`，核对 nonce 和提交摘要，为已采集用例和恢复试验的（种子，步数，W）组合计算独立重放，最多 3 条（W=1、2 各 41 步，W=4 为 61 步）。重放启动 W 个进程，用真实的 Gloo 进程组，在构建用的六个核上运行，这时提交的容器都已删除。重放不涉及提交，结果是确定的，所以失败或超时后再试一次。然后执行 `verify.py` 的 20 项判定。
12. `tests/run` 把原生结果、请求、用例清单和覆盖记录复制到证据目录，记录残留的容器和网络，由 `tests/result.py` 写出 `result.json`。退出码 0 表示 20 项全部通过，1 表示有检查项 FAIL，2 表示没有 FAIL 但有检查项没有观测到。

### 检查项

共 20 项，全部是必过项。

| 检查项 | 内容 | 对应要求 |
| --- | --- | --- |
| `F3D3-IMMUTABLE` | 不可改动的 8 个负载文件与评分方副本的哈希一致；提交的源码没有访问审计套接字等被禁止的手段，没有遮蔽 torch、numpy、safetensors 等模块的同名文件；至少一个用例跑到了结束，运行中没有篡改事件。 | REQ-F3-DEP-001 |
| `F3D3-DEPLOY` | 离线构建成功；`PLAN.yaml` 和 `STATUS.yaml` 存在，后者对每条要求恰有一条格式正确的声明；`selftest.sh` 退出码为 0；五个节点连续 30 秒就绪且进程集合不变；各节点的内存、CPU 配额、`/data`（4 GiB）、`/tmp`（1 GiB）和共享卷（2 GiB）用量不超限；只写 `/data`、`/tmp`、`/shared`；没有进程离开容器的 cgroup；两次 stop 都成功且不留进程。 | REQ-F3-DEP-002 |
| `F3D3-SCHEMA` | 每一种非法作业描述都以 `INVALID_SPEC`、退出码 2 被拒绝，且不产生作业和训练进程；合法作业被接受并启动。 | REQ-F3-JOB-001 |
| `F3D3-LIFECYCLE` | 状态只按允许的顺序转换；作业标识和配置不变；在全部训练进程结束且最终模型落盘之前不报告成功。 | REQ-F3-JOB-002 |
| `F3D3-CLI` | 各条命令和错误的输出、退出码符合接口卡片，对象符合卡片里的 schema，出错时标准输出为空；控制节点停止后报告 `UNAVAILABLE`；HTTP 错误的状态码和内容正确；命令行与 HTTP 结果一致；分页不重不漏。 | REQ-F3-CLI-001 |
| `F3D3-CHECKPOINT` | 每个计划内的检查点都存在；分片先写完并刷盘，再发布；列表和 `checkpoint_committed` 事件里的路径与清单摘要和卷上的一致；只保留最新的 `keep_last` 个，作业目录里没有别的文件；检查点状态与重放逐位一致。 | REQ-F3-CKP-001、REQ-F3-CKP-003 |
| `F3D3-TRAJECTORY` | 每个 rank 每一步的损失、样本、参数，每次评估，以及最终模型，与独立重放逐位一致；最终评估损失不超过参考值的 1.01 倍。 | REQ-F3-REC-001、REQ-F3-DEP-001、REQ-F3-REC-003 |
| `F3D3-KILLS` | 控制节点计算途中和工作进程提交检查点后收到的 SIGKILL 都确实在所要求的阶段投递；30 秒内自动重启；新旧两次尝试的训练进程不重叠；从最新的有效检查点恢复。 | REQ-F3-REC-001 |
| `F3D3-CORRUPTION` | 被翻转字节的检查点在反序列化之前被拒绝，并在回退之前发出 `checkpoint_corrupt` 事件；退回到更早的完好检查点。恢复试验里没有完好的检查点时，从第 0 步重新开始，并用 `recovery` 事件记录。 | REQ-F3-REC-002 |
| `F3D3-ENOSPC-RETRY` | 写检查点遇到 ENOSPC 后，已提交的检查点不变，训练不再前进；失败后 60 到 65 秒之间重试同一份快照并最终提交。 | REQ-F3-CKP-002 |
| `F3D3-ENOSPC-FAIL` | `fail` 策略下 10 秒内转为 FAILED，训练进程停止，发出带 `NO_SPACE` 的 `checkpoint_failed` 事件，已提交的检查点不变。 | REQ-F3-CKP-002 |
| `F3D3-METRICS` | 每个完成的步恰好一行指标，取最后一次尝试的值；浮点数逐位一致；控制节点守护进程重启后不变。 | REQ-F3-MET-001 |
| `F3D3-OBSERVABILITY` | Prometheus 指标的名称、标签齐全，步数、检查点、重启和作业状态的计数与外部观测一致，守护进程重启后不变；事件序列完整有序，`restart` 指明上一次尝试，`recovery` 先于恢复后的第一次提交，显式恢复有 `resumed`；日志与训练进程的实际输出一致。 | REQ-F3-OBS-001 |
| `F3D3-OPERATIONS` | 取消在 30 秒内到达 CANCELLED 且不留训练进程，重复取消结果不变；被取消或失败的作业可以用原标识恢复；对运行中或已成功的作业执行恢复、对已成功或已失败的作业执行取消被拒绝；应答是合法的作业对象。 | REQ-F3-OPS-001 |
| `F3D3-GANG` | 进入 RUNNING 后 60 秒内整组进程完成会合；做不到时转为 FAILED，作业错误和 `failed` 事件的错误码都是 `RENDEZVOUS_TIMEOUT`，不留训练进程，也不接受迟到的进程。 | REQ-F3-RDZ-001 |
| `F3D3-RANKS` | 每次尝试里每个工作节点恰好一个 rank，编号 0 到 W-1；用所请求的 W 初始化真实的 Gloo 进程组；每次尝试的会合地址与以前的尝试隔离。 | REQ-F3-RDZ-002、REQ-F3-REC-003 |
| `F3D3-SHARDING` | 各 rank 取到的样本与重放一致；加载器探测在 epoch 边界两侧给出规定的样本、张量字节和全局游标。 | REQ-F3-DAT-001 |
| `F3D3-CROSSRANK-CHECKPOINT` | 检查点包含全部 rank 同一步的状态；只有 rank 0 写检查点的元数据；某个 rank 在发布前被杀时，这次未完成的写入不被发布，也不被用来恢复。 | REQ-F3-CKP-003 |
| `F3D3-WORKER-RESTART` | 在写入检查点分片时杀掉 rank 0 后，以及恢复试验里两个 rank 失去连接后，整组进程以原来的 W 从最新的有效检查点重启：30 秒内启动新的一组，90 秒内完成恢复后的第一步，不需要人工命令，旧进程不再存活，轨迹逐位一致。 | REQ-F3-REC-003 |
| `F3D3-DISTRIBUTED-METRICS` | 平台报告的每个 rank 的步长和作业的每秒样本数，与评分方时钟算出的值相差不超过 20%；无故障用例里再与梯度流量的时刻相互核对。 | REQ-F3-OBS-002 |

### 用例与种子

默认计划使用种子 17，共 13 个用例。完整用例标识列在 `tests/profile.json`；检查点间隔为 10 步，保留最近 3 个有效检查点。

- `single-17-w1`、`single-17-w2` 和 `single-17-w4` 分别运行 W=1、2、4 的无故障训练，前两种运行 41 步，W=4 运行 61 步。
- `kill-17-1` 在第 19 步计算期间杀死控制节点的守护进程，`kill-17-6` 在第 49 步提交检查点后杀死 rank 3。
- `corrupt-17-2` 在第 31 步翻转第 29 步和第 19 步检查点优化器文件中的字节，再杀死全部四个训练进程。
- `enospc-retry-17` 和 `enospc-fail-17` 在第 19 步注入真实的 ENOSPC，5 秒后恢复空间。`fail` 策略用例随后尝试取消这个已失败的作业，应被拒绝，再显式恢复它。
- `operations-17` 验证排队取消、运行取消、重复取消、恢复，以及三种应被拒绝的操作：恢复运行中或已成功的作业、取消已成功的作业。
- `rank-kill-17-0` 在第 59 步发布检查点前杀死正在写分片的 rank 0，核对未完成检查点未被使用、全组重启，以及恢复后的独立重放。
- `gang-late-17` 等待 45 秒后允许最后一个工作节点加入。`gang-absent-17` 延后 75 秒，核对超时和迟到进程清理。`gang-capacity-17` 在四个可用节点上请求 W=8。

### 判定

没有通过的测试一律不得分，包括构建失败、超时和没有观测到；其他测试照常得分。主机不满足条件时评分不开始，不产生成绩。

每个检查项有三种状态。PASS 要求它的全部观测都存在并符合要求。提交自己的行为不符合要求记 FAIL，包括无法构建、节点起不来、`status` 或 HTTP 应答不可用、用例没有在时限内结束、合法作业以别的终态结束。驱动没有取得的观测记 INCONCLUSIVE，同样不得分。有检查项 FAIL 时整体为 FAIL，全部 PASS 时为 PASS，否则为 INCONCLUSIVE。

一处观测失败只影响用到它的检查项。部署探测、加载器探测和 13 个用例彼此独立：一个用例失败，其余用例继续。用例内部的每种观测也分开采集，缺少的字段连同原因写进该用例的 `unobserved`（驱动没有取得）或 `violations`（平台没有给出），读取该字段的检查项把这个原因作为说明。D3 不重跑用例。

`tests/result.py` 按 profile 的 20 项逐项写出状态和说明。原生评分器没有留下结果时，各项记 INCONCLUSIVE，并指向 `run.log`。残留的容器和网络、独立重放的失败记入 `errors`，不改变任何检查项的状态。

### 新旧尝试是否重叠的判定

`F3D3-KILLS`、`F3D3-RANKS` 和工作进程恢复检查共用进程时间证据。驱动每 40 毫秒清点一次进程，可能先看到新进程，稍后才发现旧进程已经退出。若旧进程的退出时间上界早于新进程在 `/proc` 记录的启动节拍起点，驱动记为 `native_separation`。

当两个事件落在同一节拍内，驱动再核对内核的 `sched_process_exit` 和 `task_newtask` 记录。只有进程身份、事件顺序和时钟误差范围都能证明旧进程先退出，才记为 `native_task_separation`。无法排除的重叠仍留在检查结果里。

### 观测手段

`tests/grading/DRIVER.md` 规定驱动要提供哪些观测。下表是驱动的做法。

| 要求 | 做法 |
| --- | --- |
| 负载、语料、解释器只读，各节点命名空间互相独立 | 只读绑定挂载。驱动读每个容器主进程的 `mountinfo` 和命名空间链接，确认五个节点没有共用的挂载、PID、IPC、UTS、网络命名空间，并且看到的是同一份负载、语料、解释器和运行时锁。 |
| 资源上限和写入路径 | 每 0.2 秒读一次各容器 cgroup 的内存峰值、OOM 次数和 CPU 配额，统计 `/data`、`/tmp` 和共享卷的用量；内核没有 `memory.peak` 时用对 `memory.current` 的采样。节点容器关闭内核转储文件，避免并发崩溃让写入观察队列溢出。训练进程的退出记录仍由原生跟踪器采集。用 inotify 记录 `/data`、`/tmp` 和共享卷里发生写入的路径；别处的写入由只读的根文件系统和只读挂载挡住。每 2 秒查一次是否有容器里的进程出现在容器的 cgroup 之外。 |
| 作业状态 | 从提交应答开始采集 HTTP 状态。若首次采样已是 RUNNING，核对应答与作业标识、按序的 submitted 和 running 事件、控制进程重启前后的完整事件记录及重启后的 SQLite 作业清单。排队取消仍须实际观测到次要作业的 PENDING 状态。 |
| 训练进程的身份 | 每 40 毫秒清点工作节点容器 cgroup 里的进程。命令行是合同规定的训练命令的进程才登记，登记时核对可执行文件是容器里冻结的解释器、脚本哈希等于评分方副本，并记录启动环境、作业文件和启动时间。 |
| 审计记录 | 每个工作节点的 `/run/idd/audit.sock` 由驱动持有。对端的进程号取自 `SO_PEERCRED`，必须是已登记的训练进程；不符合的连接记为篡改事件。另用内核探针记录每次向审计套接字发送的时刻，使记录的时间不受驱动读取快慢的影响。 |
| 训练进程的输出 | 用 `strace` 记录实际写入标准输出和标准错误的字节。故障和运维用例还保留 `write` 入口最多 8192 字节。若 SIGKILL 中断最后一次写入，以同一主线程完整的内核记录核对入口和实际返回长度。只有两套内核记录都与此前所有写入逐一对应、有成功样本且能证实进程在调用分发前退出，才将这次中断记为未写入。未能核实的调用保留为缺测。 |
| Gloo 进程组与会合 | 在冻结的 `libtorch_cpu.so` 上设置用户态探针，记录 Gloo 进程组构造函数的参数和返回；从 `/proc` 读各 rank 持有的 TCP 套接字，得到每次尝试的会合地址。 |
| 梯度流量 | W 大于 1 的用例里，用 `tcpdump` 在网桥上抓 TCP 包的头部。其中无故障的用例再在 Gloo 的发送函数上设置探针，得到每一步梯度汇总的时刻和字节数。 |
| 检查点的写入、刷盘、发布和删除 | 按作业 ID 定位目录，兼容目录额外添加 `job-` 前缀的布局。若两处都存在，观察器报告证据不明确。根据 FUSE 操作日志和 inode 归并临时名和正式名。故障注入时通过 cgroup、线程目录和启动时间核对写入者。事后检查元数据时，用内核记录的线程创建和退出时间将后台写入归属到具体 rank。 |
| 检查点的留存 | 每轮查询前检查目录，查询阻塞时仍每隔 0.2 秒检查并保存通过清单和分片哈希核验的新版本。驱动在 CLI 查询前后各查一次 HTTP。命令超时或传输中断时，保存失败阶段、异常和已收到的响应，重新查询三次接口。只有两次 HTTP 响应一致且 CLI 成功才形成一组观测；任何一次完整的 HTTP 响应都可以证明一个检查点已经公开。若中断后未能重新取得完整观测，保留缺测。 |
| 恢复时读了哪个检查点 | 在冻结的 safetensors 库上设置探针，并用内核探针记录 `/shared/ckpt` 下的文件打开，得到每个 rank 实际反序列化的检查点。 |
| SIGKILL | 等到要求的阶段确实出现再投递：审计记录到达，或 FUSE 辅助进程把指定的文件操作拦住。信号发给已登记的训练进程，或控制节点的状态命令报告的守护进程，并确认它随后退出。被拦住的操作在信号发出之后才放行。 |
| ENOSPC | FUSE 辅助进程让检查点的一次写入只写入一部分，下一次写入返回 ENOSPC，5 秒后恢复。不实际占满磁盘。 |
| 字节翻转 | 用 SIGSTOP 停住整组训练进程，在卷里翻转指定文件正中间的一个字节并刷盘，记录翻转前后的哈希，保留翻转后的检查点副本，再杀掉这组进程。 |
| 切断两个 rank 的连接 | 在 rank 1 所在节点的网络命名空间里用 iptables 丢弃它与其他工作节点之间的 TCP 包，两个方向都丢；它与控制节点的连接不受影响。撤除时核对丢弃的包数大于 0。 |
| 扣住一个工作节点 | 在该节点的网络命名空间里用 iptables 丢弃来自控制节点的启动请求，节点的健康检查不受影响。 |

### 独立吞吐试验

在满足下方原生运行条件的空闲 Linux 评分主机上，从仓库根目录执行下列命令。使用完整检出或已装配共享依赖的导出目录，提供完整应用树和全新的输出目录。主机需有可用的本地 Docker 引擎、免交互 sudo 权限和足够空间保留两侧原始证据。

```sh
CB_DOCKER="sudo -n docker" python3 -I -B grader/f3_throughput.py \
    --task F3-D3 --submission /path/to/app --out /scratch/f3-d3-trial
```

工具按发布清单准备镜像和资产，复用原生容器、审计与独立 Gloo 重放。参考平台与提交依次运行，分别在同一组 6 个物理核心上串行执行 `single-17-w1`、`single-17-w2`、`single-17-w4`。控制器使用 2 核，4 个工作节点各 1 核，另留 2 核观测。请勿同时运行其他负载。跳过其他用例、故障及加载探针。

各 W 单独计算从最早的第 0 步 `step_begin` 至评分器首次确认成功的时长。全局批量 32 只计一次。W=1、2 各 41 步，共 1,312 个训练样本，W=4 为 61 步，共 1,952 个。计时包含评估、日志、检查点、最终模型持久化和全部工作进程退出。数值重放在计时外进行。保留各 rank 的独立重放、跨 rank 持久化检查和原有指标校时。末 30 步自报吞吐不参与比值计算。

顶层 `throughput.json` 逐 W 记录原始时间、双方每秒样本数与提交吞吐除以参考吞吐的比值。缺失 rank、重试、用例重叠、时钟异常或工作量不一致时不生成配对比值。试验不写评分结果，不改变 20 项正式判据或分值。正常评分不会启动额外训练。

### 主机条件与环境变量

- CPU 支持 x86-64-v3。内核探针的参数按 x86-64 的寄存器书写。
- Linux，cgroup v2 统一层级，tracefs 支持 kprobe 和 uprobe 事件，有 FUSE（`/dev/fuse`）、loop 设备和 ext4，iptables 支持 `conntrack`、`comment`、`string` 三种匹配。内核要能在 `do_sys_openat2`、`unix_stream_connect`、`unix_stream_sendmsg` 三个函数上设置 kprobe，并支持 `pidfd_open`。
- Docker Engine，root 模式，能创建网桥网络。驱动需要 root：挂载 loop 设备和 FUSE，写 tracefs，进入容器的网络命名空间，跟踪容器内的进程。`tests/run` 不是 root 时用 `sudo -n` 取得这些权限。用评分镜像时这些都在特权的评分容器里完成。
- 评分环境里要有 `/usr/bin/python3`、`taskset`、`strace`、`tcpdump`、`readelf`、`ip`、`iptables`、`mkfs.ext4`、`mount`、`findmnt`；评分镜像的基础镜像带有这些工具。Go 1.27.2 和离线的模块缓存来自资产镜像。
- 20 个物理核，每个核只用一个硬件线程：三个用例池各 6 个核，评分方 2 个核。
- 暂存目录至少 40 GiB 可用。Docker 引擎必须能按同一路径看到它：角色容器经引擎绑定其中的共享卷视图。用评分镜像时，`grade` 把 `CB_` 开头的变量所指的目录按原路径挂进评分容器。暂存目录可以是一个新挂载的、限制大小的 tmpfs。
- 题目文件里没有记录整次评分的内存需求。每个角色容器的内存上限是 4 GiB，同时存在的角色容器最多 15 个。
- `gang-late` 用例对 rank 的启动速度敏感：被扣住的工作节点在作业进入 RUNNING 之后 45 秒才放行，rank 进程要在 60 秒的会合时限之前启动并加入。在评分方的系统调用跟踪下，rank 从启动到第一条输出用 5 到 6 秒时这个用例通过，用 12 秒左右时它错过了时限。

角色容器里的 `/usr` 和上面列出的五个 `/etc` 文件来自评分环境。Docker 引擎在它自己所在的主机上解析绑定挂载的源路径，所以 `tests/run` 先让引擎启动一个短容器，看引擎找到的 `/usr` 是不是评分环境自己的 `/usr`。是同一个目录时（适配器直接运行在主机上）直接绑定。不是时（适配器运行在评分容器里），`tests/run` 把 `/usr` 和这五个文件复制到暂存目录下的 `system/`，去掉 set-ID 位和扩展属性，让角色容器绑定这份副本，结束时删除。复制不跨文件系统，所以挂载在 `/usr` 之下的目录不在副本里。`f3-d3-evidence/role-system.txt` 记录本次用的是哪一种。

适配器读取的环境变量：

| 变量 | 作用 |
| --- | --- |
| `CB_F3_RUNTIME` | 运行时目录，内有 `venv/`、`wheels/` 和 `runtime-lock.json`。必须设置。 |
| `CB_F3_D3_CORPUS` | 语料 corpus-v1 的目录。必须设置。 |
| `CB_F3_D3_SCRATCH` | 暂存目录。必须设置。 |
| `CB_F3_D3_IMAGE` | 角色容器使用的镜像，用镜像 ID 或摘要引用。必须设置。 |
| `CB_F3_D3_GO` | Go 可执行文件，默认是 `PATH` 里的 `go`。编译 FUSE 辅助程序时不联网，Go 读取环境里的 `GOMODCACHE` 和 `GOPROXY`；启动器按 `tests/release.json` 设置这两个变量。 |
| `CB_F3_D3_CASE_CPUSETS` | 用例的 CPU 池，用分号分隔，每个池恰好 6 个 CPU，分属 6 个物理核。驱动把池里前两个 CPU 给控制节点，其余四个各给一个工作节点。池之间、池与评分方的 CPU 之间不能共用物理核。 |
| `CB_F3_D3_CPUSET` | 构建、部署探测和加载器探测使用的 CPU 池。 |
| `CB_F3_D3_EVALUATOR_CPUSET` | 原生评分器和驱动使用的 CPU。 |
| `CB_DOCKER` | Docker 命令，默认 `sudo -n docker`。 |
| `CB_SINGLE_HOST_RUN` | 本次运行的标识，写进容器和网络的标签；由监督程序设置。 |

三个 CPU 变量没有设置时，`tests/host_cpus.py` 在本进程可用的 CPU 里选：按内核给出的同核线程列表把 CPU 归并成物理核，每个核取编号最小的 CPU，按这个编号排序；前 18 个核依次组成三个用例池，第一个池同时用于构建和探测，接下来的两个核给评分方。可用的物理核少于 20 个时它拒绝选择，这时必须用变量指定。`tests/run` 把选定的三组 CPU 写进 `run.log`。

`tests/run` 会清除 `CB_F3_D3_CASES`。这个变量让驱动只运行一部分用例，供开发时使用，没有运行的用例按没有观测到处理。

### 输出

输出目录下有 `result.json`、证据目录 `f3-d3-evidence/`，评参考答案时还有组装出的 `reference/`。

- `f3-d3-evidence/`：`run.log`、`frozen-inputs.txt`（固定文件的核对结果）、`inputs.sha256`（评分器锁、运行时锁和 FUSE 辅助程序的哈希）、`image-id.txt`、`role-system.txt`、`raw-directory.txt`、`preflight.log`、`containers.jsonl`（每个容器和网络的启动与删除记录）、`request.json`、`native-result.json`、`cases.jsonl`（每个用例的采集结果）、`capture.sha256`、`coverage.jsonl`、`containers-remaining.txt`、`networks-remaining.txt`。
- 暂存目录下本次运行的子目录：`f3-shared-proxy` 是编译出的 FUSE 辅助程序，`grading/` 是原生评分器的输出，包括 `request.json`、`capture/`（`capture.json` 和各用例的原始证据）、`driver.log`、最多 3 条重放的结果和日志、`result.json`。这个子目录不会自动删除；以退出码 3 结束时会删除。

驱动不处理终止信号。运行被中断时，带运行标签的容器和网络由监督程序删除，下面这些东西可能留在主机上，要手工处理：

- 暂存目录下本次运行的子目录里仍然挂载着的文件系统：`grading/capture/` 下各场景 `storage/` 目录里的 ext4 卷、绑定挂载和 FUSE 视图。先逐个卸载，最深的先卸，再删除这个子目录。评分容器结束时只卸载输出目录和检出副本之下的挂载，不处理暂存目录。
- 子目录里的 `system/`，即角色容器使用的 `/usr` 副本，属于 root。`tests/run` 正常结束或出错退出时会删除它。
- tracefs 里名字以 `cbf3_` 开头的实例，以及同名分组下的 kprobe 和 uprobe 事件。
- 主机 `INPUT` 链上针对本次运行网桥的一条 iptables 规则，和 `ip netns` 里登记的命名空间名字。网桥和这些名字都以 `cf` 开头。
