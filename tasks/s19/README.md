# S19：Heron 流水线并行训练的挂起与激活内存

本题使用 [`binary-v3` 和 `paired-v2`](../../docs/scoring.md)，评分配置见 [task.toml](task.toml)。

在仓库根目录运行 `tools/image/build --worktree S19` 构建本地镜像 `infracraftbench-grader:s19`，再执行 `tasks/s19/tests/test.sh --out 新目录`。

## 题目

Heron 是一个在纯 CPU 集群上训练小型因果 GPT 的系统：模型切成四个流水线阶段，每个工作节点运行一个阶段进程，
阶段之间用 PyTorch 的 Gloo 后端做点对点传输。代码由三部分组成：Python 写的阶段运行时、Go 写的控制器与节点
代理、C++ 写的看门狗。参赛模型要在这棵起始树上实现变更请求 HCR-19（`environment/app/task/spec.md`）：
对任意微批数量都不会死锁的规范 1F1B 调度（每个阶段前向一个微批、反向一个微批交替进行）、在内存预算内的激活
重算、与单进程参考轨迹逐位一致的数值、跨阶段原子提交的检查点、早于 Gloo 超时的挂起检测和整条流水线的协同
恢复、单阶段进程退出时的局部替换与更新回滚、有上限且幂等的重启、v2 作业接口及对 v1 的兼容，以及审计、事件和指标三类合同。
`environment/app/task/requirements.json` 列出 38 条要求，其中 35 条必须满足（MUST），3 条为建议（SHOULD）。
预算是 20 小时和 2 亿个新 token。

## 目录

| 路径 | 内容 |
| --- | --- |
| `instruction.md` | 交给模型的题面，仓库中只有这一份。 |
| `task.toml` | 题目元数据：预算、评分 profile、评分主机条件。 |
| `environment/Dockerfile` | 模型工作环境的镜像配方：已发布的运行镜像，加上放在 `/app` 的起始树。 |
| `environment/app/` | 起始树，共 88 个文件。`codebase/trainer/heron/` 是阶段运行时（11 个文件），`codebase/controller/` 是 Go 模块（`heron-controller`、`heron-agent`、命令行 `heronctl`，20 个文件），`codebase/watchdog/` 是 C++17 的看门狗（11 个文件），`codebase/workload/heron_workload/` 是不可修改的负载库（8 个文件）。`task/` 是不可修改的规格、要求、接口卡片、负载说明和故障计划（22 个文件）。`tests/` 是公开的单元测试、自测运行器和端到端冒烟测试。顶层还有 `build.sh`、`deploy.sh`、`selftest.sh`、`README.md`、`SCORING.md`、`provenance.md`、`toolchains.lock.json`、`deploy/topology.example.json` 和 `STATUS.yaml`。`STATUS.yaml` 是把每条要求都列为 `not_done` 的自评骨架，题面要求模型改写它。 |
| `solution/` | 参考答案。`solve.sh` 把 `solution/app/` 覆盖到起始树上，包含控制器、代理、阶段运行时、看门狗和测试。`local_stage` 的恢复状态位于各自工作节点，控制器协调新进程和新会合地址。 |
| `tests/test.sh` | 按[二元评分规则](../../docs/scoring.md)给一份提交评分；不带 `--submission` 时给内置参考答案评分。 |
| `tests/run`、`tests/single_host.py` | 评分程序的入口。`run` 挑选解释器并启动 `single_host.py`，后者完成准备、驱动全部用例、封存采集结果并汇总结论。 |
| `tests/cluster.py`、`capture_case.py`、`observe.py`、`faults.py`、`partition.py`、`readiness.py` | 单个用例的执行：建立网络和节点容器、提交作业并轮询公开接口、从容器外观测进程与检查点、注入故障、采样就绪状态。 |
| `tests/single_plan.py`、`tests/scoring.py` | 单机 profile 用例规模、计时窗口、损坏分片校验与汇总逻辑。 |
| `tests/management_proxy.py`、`tests/instrumentation/sitecustomize.py` | 评测方的 HTTP 代理（管理通路上的延迟）和装进阶段进程的观测钩子。 |
| `tests/evaluator/` | 评测方的判据与数据，共 56 个文件：`checks.json` 把 38 项检查各对应到一个判据函数，判据在 `checks_core.py`、`checks_pipeline.py`、`checks_ckpt.py`、`checks_ft.py`、`checks_local.py`、`checks_obs.py` 中，其中 S19-CKP-002、S19-PRF-001 和 S19-PRF-002 由 `tests/scoring.py` 的同名函数包装后执行；`plan.py` 生成用例与探针；`replay.py` 是独立的单进程数值参考；`baseline_engine.py` 是成对计时用的对照训练引擎；`evidence.py`、`evidence.schema.json` 定义采集结果的结构；`contracts/task/`（22 个文件）和 `oracle_workload/`（8 个文件）是起始树中 `task/` 与负载库的评测方副本。`evaluator-lock.json` 记录其中 54 个文件的 SHA-256，评分开始时逐一核对。 |
| `tests/image/` | 运行镜像的配方 `Runtime.Dockerfile`、镜像内容的记录 `runtime-assets.json`，以及资产目录中那份运行锁的副本 `runtime-lock.json`。评分时不读取这三个文件。 |
| `tests/profile.json`、`tests/release.json` | profile 声明种子、容器角色、检查项和采集结果应覆盖的用例；`release.json` 记录本题用到的已发布镜像、资产和 `profile.json` 的摘要。 |

起始树自带两个可以直接运行的入口：`./build.sh` 离线构建三个 Go 程序、看门狗和看门狗的测试程序，并检查阶段
运行时的 Python 源码能否解析，需要 `go`、`g++` 和 `python3`；`./selftest.sh --out <文件>` 在构建之后运行公开
测试并写出 JUnit 报告。评分程序在运行镜像中执行的就是这两个脚本。

`tests/evaluator/` 中的 `README.md` 和 `DRIVER.md` 说明的是面向多节点外部驱动器的评分协议，单机评分不走这条路径。
这两个文件在 `evaluator-lock.json` 的核对范围内，改动它们必须同时更新锁中的摘要。它们提到的 `grading/` 就是
`tests/evaluator/`，其中的步数是 `plan.py` 的原始规模。

## 评分方式

### 入口

`tests/test.sh --out DIR [--submission DIR]` 调用 `grader/grade --task S19`，后者默认启动本地评分镜像。
评分镜像里的启动器按 `tests/release.json` 的摘要拉取运行镜像和资产镜像，核对
镜像 ID，把资产镜像解包到输出目录旁边，并把环境变量 `S19_RUNTIME_DIR` 设为解包后的顶层目录。随后监督程序运行
`tests/run --repo <检出目录> --out <输出目录> [--submission <提交目录>]`。

评分程序要用 Draft 2020-12 的 JSON Schema 校验采集结果，需要 jsonschema 4 或更新的版本。`run` 按下面的顺序
选择解释器：环境变量 `S19_EVAL_PYTHON` 或 `CB_PYTHON` 指定的解释器；能导入该校验器的 `python3`；都没有时，
创建一个运行镜像的容器但不启动它，把镜像里的 CPython 3.13 和 jsonschema 4.26.0 复制到输出目录旁边的临时目录，
评分结束后删除。

这个临时目录名为 `.s19-evaluator-python.XXXXXXXX`，末尾八个字符是随机的。`run` 退出时删除它，因 SIGTERM 或
SIGINT 而退出时也是如此；`run` 被 SIGKILL 杀掉时它会留下。强制中止后，先核对临时目录属于本次运行，再清理它。导出解释器时创建的容器带有本次运行的标签，随本次运行的
其他容器一起清理。

### 准备

`single_host.py` 先核对主机和评测方自己的文件（第 1 至 5 步），这时还没有读取提交。有一项不满足，评分就不开始：
退出码是 3，输出的最后一行说明缺什么，不写 `result.json`。

1. 按 `tests/evaluator/evaluator-lock.json` 核对评测方文件的摘要。
2. 核对资产目录：`runtime-lock.json` 的 SHA-256 必须是 `64b0db73…`（固定在 `tests/cluster.py` 中），
   `corpus-v1/manifest.json` 的 SHA-256 必须等于锁中的 `dataset_manifest_sha256`（`d63b07ca…`）。
3. 组装内置参考答案：把 `environment/app` 复制到 `<输出目录>/raw/reference-materialized`，对它执行
   `solution/solve.sh`，然后要求整棵树的摘要等于 `single_host.py` 中固定的 `reference_source`。
   给提交评分时也要完成这一步，因为成对计时的对照平台由参考答案构建。这棵树放在输出目录下，
   因为任务目录在一次评分期间不能有任何改动。
4. 核对 `tests/evaluator/plan.py` 的种子、`checks.json` 的检查项与 `tests/profile.json` 一致。
5. 核对主机：可用的逻辑 CPU 不少于 6 个，处理器具备 x86-64-v3 指令集，使用 cgroup v2，内核不低于 5.19，Docker
   可用且本机有 ID 为 `sha256:31bacd4a…` 的运行镜像，能以 root 身份（或经 `sudo -n`）运行 `nsenter` 和 `nft`。
6. 构建：把待评分的源码树复制到 `raw/app`，在一个没有网络的运行镜像容器里执行 `build.sh`，限时 600 秒。源码树含有
   符号链接或特殊文件，或者构建失败时，S19-DEP-001 记 `FAIL`，其余检查没有可观测的对象，也都不通过。
7. 单进程数值参考：为出现过的每一种（种子、微批数、序列长度、步数）组合运行一次，同时最多六个。
8. 自测：启动一套完整的节点，在一个与控制器共用网络命名空间的容器里执行
   `selftest.sh --out … --endpoints …`，限时 600 秒。
9. 对照平台：复制参考答案，把其中的 `codebase/trainer/heron/engine.py` 换成
   `tests/evaluator/baseline_engine.py`（评测方自己写的 1F1B 训练引擎），用同样的方式构建。控制器、代理、
   看门狗和检查点格式仍是参考答案的。

第 7 至 9 步和后面的每个用例各自独立。某一步出错时，错误写进 `raw/errors.log` 或该用例的 `error.log`，只有用到它的
检查缺少观测，其余检查照常得出结论。评测方自己的动作（建立网络和空节点、数值参考、对照平台的构建和运行）失败时
重做一次；提交的命令不重做。用例中某一类观测取不到或格式不对时，这一类记在该用例的 `gaps` 里，其他观测仍然有效。
监督程序到总时限时发送 SIGTERM，评分程序随即停止启动新用例，用已经完成的用例写出结论。

### 容器与角色

每个用例新建一个内部 Docker 网络和五个节点容器，全部来自运行镜像：`controller` 限 2 个 CPU 和 4 GiB 内存，
`worker-0` 至 `worker-3` 各限 1 个 CPU 和 2 GiB 内存。节点容器的根文件系统只读，去掉全部权能，最多 160 个
进程，`/tmp` 是 512 MiB 的 tmpfs，`/dev/shm` 为 256 MiB。挂载的内容是：构建好的源码树（`/opt/app`，只读）、
评测方的负载库副本（`/opt/heron/workload`，只读，其中加入了观测钩子 `sitecustomize.py`）、语料和运行锁
（只读）、本用例各节点共享的 `/shared`、节点自己的状态目录 `/data/heron`，以及拓扑文件。工作节点另有一个只读
挂载的 `/run/heron`，里面是评测方监听的审计套接字和观测套接字。评分程序先在四个工作节点上并行执行
`deploy.sh start`，再在控制器上执行；用例结束时在每个节点上执行两次 `deploy.sh stop`。

profile 声明九个角色：上面五个节点，加上 `build`（构建）、`selftest`（自测）、`replay`（独立的单进程数值
参考，没有网络，限 1 个 CPU 和 3 GiB）和 `fault-proxy`（`management_proxy.py`，只在 `launchdelay` 用例中启动）。
自测容器共用控制器的网络命名空间，使用拓扑声明的 `controller_api` 地址和独立的可写构建副本。

观测分下面四类。前三类在容器之外进行，时刻取自评分程序的单调时钟。第四类由装进阶段进程的钩子完成，钩子记录的
时刻（`clock_ns`）是阶段进程自己读取的单调时钟，与评分程序的时钟同为主机的 `CLOCK_MONOTONIC`。采集结果中链路
载荷的收发时刻、检查点目录下文件操作的时刻（清单改名的时刻由此而来）和进程组建立的时刻取的都是 `clock_ns`
（`tests/capture_case.py` 的 `records`）；评分程序收到每条钩子记录时另外记下自己的时刻（`hooks.jsonl` 的
`at_ns`），判断损坏的优化器文件是否被反序列化时用的是后者。

- 评分程序在每个工作节点的套接字上接收阶段进程发来的记录，用对端凭据取得发送方的进程号，要求它是该节点
  cgroup 内已登记的阶段进程，并且审计记录中的作业、尝试、阶段标识和序号与该进程的环境变量一致。不符合的连接
  记为篡改事件。
- 每 50 毫秒读一次各节点 cgroup 的进程列表，登记新进程的命令行、可执行文件和环境变量，并每 250 毫秒记录
  一次阶段进程的常驻内存峰值；用例结束时读取 cgroup 的 `memory.peak` 和 OOM 计数。
- 通过公开接口轮询作业状态、事件、检查点列表和指标，并把共享目录中新出现的检查点清单和分片复制出来。确认 SIGSTOP 生效后立即追加一次指标采样。
- 观测钩子在阶段进程内记录 Gloo 进程组的建立、每次发送与接收的字节数、检查点目录下的文件同步与改名、分片的
  写入与反序列化，以及进程实际加载的负载库模块的路径和摘要。

故障的注入方式：`SIGKILL` 和 `SIGSTOP` 直接发给观测到的阶段进程；控制器崩溃是杀掉 `heron-controller` 进程，
若干秒后重新执行 `deploy.sh start`。链路延迟由观测钩子在选定的两个阶段之间延迟发送。
链路分区由评分程序按阶段进程实际所在的节点定位。它用 `nsenter` 进入一端的网络命名空间，以 `nft` 原子安装
两条仅匹配对端 IPv4 地址的双向丢包规则，75 秒后记录内核计数并删除该表。需要两条规则完整且至少有一个
丢包的记录。工作节点不需要发起 HTTP 探测。管理通路的延迟由评测方的代理加在控制器发往代理
的请求上；检查点损坏是在已提交分片的 `optim.safetensors` 中翻转一个字节；持久化竞争是由观测钩子把选定分片
的一次同步推迟若干秒。

### 种子与用例

种子是 1907、3119、4423，写在 `tests/profile.json`、`tests/evaluator/plan.py` 和
`tests/evaluator/checks.json` 中。种子决定作业的随机种子、被注入故障的阶段、故障的触发步和慢链路的位置。
每个种子有 22 个用例：

| 用例 | 内容 |
| --- | --- |
| `pp-m1`、`pp-m3`、`pp-m5`、`pp-m6`、`pp-m8`、`pp-m12` | 健康的 1F1B 作业，微批数分别为 1、3、5、6、8、12。26 个接口探针（非法的作业规格、不存在的作业、非法的分页参数等）附在 `pp-m6` 上。`pp-m6` 还核对 `deploy.sh status`，在作业运行时提交并取消第二个作业，提交一个超过 1 MiB 的请求体，并在作业结束后调用 `heronctl`。 |
| `recompute`、`gpipe`、`v1` | 开启激活重算（微批数 7）、兼容调度 `gpipe`、旧版 `heron/v1` 作业规格。 |
| `long` | 序列长度 1024、开启重算，用来检查内存上限。 |
| `perf` | 吞吐用例。它与对照平台上同一作业的运行（`perf-<种子>-baseline`）配成一对。 |
| `slowlink` | 一条阶段链路全程单向延迟 150 毫秒。 |
| `local` | 在 1F1B 的第 40 步，四个阶段中仅两个更新了参数，杀掉已更新者之一。保留三个进程，替换一个进程，重建 Gloo 组并仅重做第 40 步。 |
| `kill`、`stop`、`partition` | 杀掉一个阶段进程；冻结一个阶段进程；阶段 1 与阶段 2 之间的链路中断 75 秒。 |
| `ckptrace`、`corrupt` | 检查点分片的同步被推迟时杀掉该阶段；翻转一个已提交检查点的一个字节后杀掉该阶段。 |
| `controller`、`launchdelay`、`crashloop`、`cancel` | 训练期间控制器崩溃并重启；杀掉一个阶段的同时延迟另一个节点的管理请求；阶段 2 在连续五次尝试中都被杀掉；取消作业两次。 |

执行顺序是：先逐个种子运行 `perf` 用例和它的对照运行，两者先后使用同一组六个逻辑 CPU（四个工作节点各绑定
一个，控制器绑定两个）；然后运行其余 63 个用例，同时最多五个。`profile.json` 的 `coverage` 列出 147 个标识，包括 66 个用例、
3 个对照运行和 78 个接口探针，监督程序据此核对采集结果是否齐全。

### 链路载荷如何归入训练步

单机评测的 S19-SCH-003 和 S19-SCH-004 以同一阶段进程的观测顺序划分训练步。评测钩子在每步首条
`fwd_begin`（微批 0）和 `step_end` 时，将边界标记发到记录 Gloo 调用的同一条连接。采集端核对进程
身份，按接收顺序给 `hooks.jsonl` 中的记录编号。评分端按节点、PID、尝试、阶段、序号、事件和步号逐条
匹配审计记录。缺少边界、重复边界或连接不一致时，不能用猜测的时间窗口补齐证据。

对相邻阶段 A、B，按 A 的边界确定本步从 A 发出的激活和 A 收到的梯度，两个方向均按各自的发送顺序
检查字节序列。首次收到梯度前的激活数同样按 A 的连接顺序统计。这样既不会把评估消息算进训练步，
也不依赖提交方提供的时间。性能观测使用评测端的单调时钟。

`tests/evaluator/test_payload_windows.py` 覆盖边界接收延迟、缺包、梯度尺寸乱序、张量类型和形状、在途上限和边界身份校验。

### 单阶段替换与整步回滚

v2 的 `recovery_mode` 省略或取 `pipeline` 时仍按原规则整组重启。选用 `local_stage` 时要求 1F1B。
接口探针覆盖未知模式、空值、与 gpipe 混用和 v1 混用。三个种子分别杀掉阶段 0、3、2，覆盖会合主机和评估
数据两端。步号从零开始。步号 39 触发评估，此前最近的定期检查点是 31。下一步在 AdamW 入口拦住四个进程，
放行两个，等二者完成更新且评测端收到两条 `step_end`，在它们返回前向其中一个进程的 pidfd 发送 SIGKILL。
另两个阶段此时尚未更新。随后放行全部幸存者，使其完成本地计算并发现全局更新没有提交。
控制器检查退出阶段的 `updated` 标记。该阶段若已从 `step_end` 返回并写入本步标记，即使 `accepted` 尚未更新，也按整组故障处理。

新增必过项 S19-REC-008 在 `tests/evaluator/checks_local.py` 中核对启动和退出时刻、节点、PID、观测连接、
组销毁与新会合地址、两轮 AdamW 计数与输入摘要、各方向完整载荷、恢复点和事件。前一轮的第 40 步也要逐位
匹配单进程参考，但不计入完成步数。所有阶段从 39 恢复，只重做第 40 步，最后在 41 再次评估并提交。原有
NUM 和 CKP 判据继续核对两次评估、所有已提交分片以及优化器和数据状态。共享盘在分阶段放行前和定期采样时清点额外文件，定期分片以外
的控制信息合计限 1 MiB。运行环境中的 safetensors 0.8 先在同一目录写临时文件，再原子改名。
采样时如遇计划内分片目录下正在写入的临时文件，观察器保留打开的文件描述符，在同一轮采样的 200 毫秒内
核对它是否成为该目录的 `model.safetensors` 或 `optim.safetensors`。只有设备号和 inode 一致、链接数为 1
且文件没有缩小时，才按计划内分片处理。其余文件仍按采样时的字节数计入。定期采样无法排除采样间短暂出现又消失的文件。
`tests/evaluator/test_local_recovery.py` 给出小规模合成的正反例，覆盖多启动、旧组复用、少发载荷、错误
恢复点、错误梯度或矩、缺少反向计算以及错误的注入时机。
参考答案在各节点的回滚镜像中保存上一次已确认的 `step_end` 时刻。重做第 40 步时，时长从第 39 步结束算起，
包含被丢弃的计算和恢复耗时。`solution/app/tests/unit/test_local_timing.py` 对幸存进程和替换进程分别检查这段时间只计入一次。

### 单机 profile 对用例的调整

`tests/evaluator/plan.py` 给出的是原始规模的用例。`tests/single_plan.py` 保留全部用例、微批配置、序列长度和
故障种类，只缩短轨迹。`environment/app/task/` 中的规格、故障计划和作业生成器写的是缩短后的规模，与实际提交的作业一致：

- `perf` 为 16 步，每 8 步一个检查点；`long` 为 3 步，每 3 步一个检查点；`pp-m6` 为 41 步，每 16 步一个检查点，以便越过步号 39 处的评估；其余健康
  用例为 6 步，其中 v2 作业每 3 步一个检查点。
- `local` 保留 42 步和 16 步的检查点间隔。其余故障类用例为 12 步，每 2 步一个检查点（`crashloop` 为每 8 步），保留 3 个。带触发步的故障，触发步号改为
  4、5 或 6（原触发步号除以 3 的余数加 4）；`corrupt` 的触发步号为 9，针对步号 7 的检查点；`ckptrace` 针对
  步号 5 的检查点。步号都是 `single_plan.py` 中的数值。
- 每个用例在到达终态前有 140 + 30 × 步数 + 120 × 故障数秒的防挂保底。超时的作业使用到它的检查不通过。
  到达终态后，故障类、`controller` 和 `cancel` 用例继续观测 65 秒，其余用例 3 秒。
- 提交作业前，各节点独立轮询就绪状态，目标间隔 0.45 秒，从首次就绪起观测至少 30.5 秒并采满 31 次。
- 单机 S19-PRF-001 和 S19-PRF-002 使用步号 4 至 15，原始规模使用 10 至 59。
  提交和评测方对照训练引擎都要在一次尝试中跑完整条轨迹，与单进程参考逐位一致。流水线空闲比例只作诊断。
- 单机 S19-CKP-002 还要求损坏的优化器文件在翻转之后没有被反序列化。
- S19-REC-006 检查重启前后的事件前缀、阶段进程存活和目录内容。在较快的主机上，作业可能在控制器重启完成之前跑完，
  已经发出最后一条 `process_end` 的阶段正常退出，不算被中断。已列出的有效检查点在保留期内不能消失，
  旧代清理后不能复现，最终列表必须等于最新的 `keep_last` 代，中断期间提交的检查点也必须产生事件。
- `long` 用例的内存比对只使用作业处于 RUNNING 且当前尝试已经运行 15 秒后的抓取。

### 性能与正确性

正式分数采用 [`binary-v3`](../../docs/scoring.md)。功能检查按能力组分配 80 分，组内均分。
全部功能检查通过后，性能检查才可得分。带计时指标的功能检查各对应一个性能项，均分其余 20 分。
每项结果为 PASS 或 FAIL。没有通过的测试一律不得分，包括构建失败、超时和没有观测到；其他测试照常得分。
主机不满足条件时评分不开始，不产生成绩。

本题在 `tests/performance.json` 声明各项耗时及对应的必过检查，采集结果写入 `result.json` 顶层
`performance_metrics`。每项按评测时钟实测秒数取中位数，训练步长先在每个种子的稳态窗口内取中位数。
同机、同配置下，监督程序要求提交的每项速度达到参考答案的 95%，即 `提交耗时 × 0.95 ≤ 参考耗时`。
例如参考用时 9.5 秒时，提交用时 10 秒达标，10.1 秒不达标。参考答案只判正确性。

计时包括节点就绪、取消并清空进程、健康作业、检查点发布与清理、故障检测、整组与局部恢复、重启预算耗尽、
目录更新、事件与指标传播、稳态步长。整组重启和首个恢复步从故障注入起算，分区恢复从链路放开起算。
中断期间未发生提交时可以缺少 `outage_event_s`，只有参考侧证实所有种子在中断期间均未发生提交时才免比。缺少观测不补零。
Gloo 配置、内存、重启间隔与预算、故障真实性、监控指标精度、审计顺序和轨迹等功能要求保持必过。
迟报但归因正确的崩溃会留下较长的实测耗时，归因错误则直接判功能失败。
可在 `tests/evaluator/` 和 `tests/` 分别运行 `python3 -B -m unittest discover` 复核合成正反例，不需要 Docker。

### 检查项与结论

共 38 项检查，其中 35 项是必过项。3 项只作诊断：S19-REC-007、S19-OBS-004、S19-PRF-002。

| 前缀 | 项数 | 内容 |
| --- | ---: | --- |
| SAF | 1 | 负载库和接口文件逐字节未变；阶段进程只从评测方的挂载导入负载库，单线程，使用真实的 Gloo 后端；没有被禁止的访问。 |
| DEP | 1 | 离线构建成功；`start` 和 `status` 输出规定的 JSON，`daemon_pid` 指向正在运行的守护进程；每个节点就绪并保持稳定 30 秒；两次停止都成功且不留进程，之后 `status` 报告未就绪；没有进程离开节点的 cgroup。写入范围由只读的根文件系统和挂载限制，越界写入在调用时失败，检查核对的是容器的实际挂载。 |
| REG | 1 | 提交自带的自测退出码为 0，报告至少有一个真正执行的用例且没有失败或错误（跳过的用例不算失败，也不算执行）；`STATUS.yaml` 对每条要求恰有一条声明；提交、查询和取消的既有行为不变，取消响应后 2 秒内没有存活的阶段进程（另留 2 秒观测余量）。 |
| API | 2 | 作业规格的校验、状态、事件分页和检查点列表，排队作业的等待与取消，超限的请求体，`heronctl` 的输出和退出码；`heron/v1` 规格的兼容。 |
| SCH | 5 | 每个阶段每一步的规范 1F1B 顺序；各种微批数下都能完成；在途激活的数量上界；每条链路上载荷的大小、类型、形状与顺序；`gpipe` 调度。 |
| NUM | 5 | 逐步轨迹与单进程参考逐位一致；微批的规范划分、权重和逐微批损失；全局梯度范数裁剪与升序累加；重算复现 dropout 和数值；最终的参数文件与评估损失。 |
| MEM | 1 | `long` 用例中每个工作节点的内存峰值不超过 1.5 GiB，没有 OOM。 |
| CKP | 4 | 跨阶段检查点要么完整发布要么不发布，持久化顺序正确；清单的格式、文件摘要和损坏时的回退；已提交分片的状态完整；保留策略与残留目录的清理。 |
| HNG | 4 | Gloo 进程组的超时为 600 秒；阶段崩溃的发现与归因，三个同伴各报一次 `peer_aborted`；进程冻结按原因和阶段归因，链路停滞按原因、链路和两端阶段归因；健康、重算、`gpipe`、`v1`、长序列、吞吐、慢链路和控制器重启作业中没有误报。 |
| REC | 8 | 局部模式下替换一个进程并回滚尚未提交的更新，原有故障下隔离全部阶段后整组重启，每次尝试使用自己的会合地址；恢复点的选择；恢复进度与耗时；重启间隔与预算耗尽；管理请求被延迟时启动的幂等性；训练期间控制器崩溃；重启的指数退避（诊断）。 |
| OBS | 4 | 完整有序的审计流；持久有序的事件；使用基本单位的 Prometheus 指标；检测事件中的等待关系快照（诊断）。 |
| PRF | 2 | 成对轨迹校验与稳态步长采集；流水线空闲比例（诊断）。 |

功能检查对三个种子各判一次：有一个种子失败即 `FAIL`，否则有一个种子缺少证据即 `INCONCLUSIVE`，全部通过才
`PASS`。采集结果逐个字段按模式校验，不符合的字段记入 `gaps`。有必过项为 `FAIL` 时顶层结论是 `FAIL`，否则有必过项为
`INCONCLUSIVE` 时是 `INCONCLUSIVE`，全部通过为 `PASS`，退出码依次为 1、2、0。这是适配器自己的结论；监督程序计分时，
`INCONCLUSIVE` 与 `FAIL` 一样不得分。

评分程序按命令行识别阶段进程（`<python> -m heron.stage_main`）和控制器（名为 `heron-controller` 的可执行文件），按
`attempt_id` 末尾的 `-a<N>` 选择 `crashloop` 每次要杀的尝试，并从阶段进程的钩子读取清单改名、文件同步和点对点传输。
这些约定写在 `environment/app/task/interfaces/` 的 `deploy.md`、`job-api.md`、`checkpoint.md`、`pipeline.md` 和 `recovery.md` 中。

输出目录中，`result.json` 是结论。`raw/capture.json` 是封存的采集结果的索引，`raw/cases/<用例>/` 是每个用例的
容器信息、接口观测、审计流、钩子记录和检查点副本，`raw/replays/` 是单进程数值参考，`raw/build.log`、
`raw/selftest/`、`raw/comparator-build/` 和 `raw/runtime.json` 来自准备步骤，`raw/errors.log` 记录出错的步骤，`raw/reference-materialized/`
是组装出的内置参考答案。

### 镜像与资产

- 默认使用本地评分镜像。可用 `--image` 指定其他兼容的 `binary-v3` 镜像。
- 运行镜像 `s19-runtime-31bacd4a`：`docker.io/congraaa/infracraftbench@sha256:31bacd4a0c6bf0fc242a73d11e705ac623097a89328d7adb9166a03154311280`，
  镜像 ID 与此摘要相同，同时固定在 `tests/release.json` 和 `tests/cluster.py` 的 `IMAGE` 中。构建、自测、五个
  节点、数值参考和代理都使用它，`environment/Dockerfile` 也以它为基础。它由一个带 Go 和 C++ 工具链的基础镜像
  （`docker.io/congraaa/infracraftbench@sha256:abd627d722bb634367fedd8967dc5621675d9ffa9fec4b1edfd05fc126f97340`）
  加上两部分组成：用 uv 0.13.0 安装的 CPython 3.13.16（`/opt/infracraftbench/cpython`），和一个虚拟环境
  （`/opt/infracraftbench/torch-venv`），其中有 Torch 2.14.1+cpu、NumPy 2.5.5、safetensors 0.8.0 和 jsonschema
  4.26.0 等。三个 wheel 的 SHA-256 和虚拟环境中各发行版的版本记在 `tests/image/runtime-assets.json` 中；
  解释器版本和三个 wheel 的摘要与共享库中 `shared/pins.env` 的 `F3_PYTHON_VERSION`、`TORCH_SHA256`、`NUMPY_SHA256`、
  `SAFETENSORS_SHA256` 一致。
- 资产镜像 `f3-corpus-v1-d63b07ca-6734fa63`（`sha256:6734fa63…`，见 `tests/release.json`）：提供训练语料 `corpus-v1/`
  和运行锁 `runtime-lock.json`。语料由 455 篇 Project Gutenberg 文本生成，不在仓库中，来源和许可说明见仓库
  根目录的 `PROVENANCE.yaml`。共享库不在工作树中，由 `tools/image/stage-inputs` 从它固定的提交取出。其中 `shared/corpus` 保存重建语料用的脚本 `build.py`、文本清单 `corpus-v1.pin` 和
  构建环境的依赖版本 `requirements.txt`；`build.py` 的 `--expect-manifest` 用来核对清单摘要 `d63b07ca…`
  （即 `shared/pins.env` 的 `CORPUS_MANIFEST_SHA256`）。评分不读取 `shared/corpus` 和 `shared/pins.env`。

### 主机条件

- 30 个可用的逻辑 CPU。每个用例的五个节点合计限 6 个 CPU，除成对计时的运行外，用例同时最多运行五个。可用的逻辑
  CPU 较少时，每 6 个运行一个用例，节点之间不争用 CPU，评分耗时相应变长。少于 6 个时评分不开始。
- Linux 5.19 或更新的内核（cgroup 的 `memory.peak`），只使用 cgroup v2，处理器支持 x86-64-v3。
- 评分程序要读取节点容器内进程的 `/proc` 条目和 cgroup 文件、向这些进程发信号，并按内部网络上的地址直接访问
  各节点，因此评分容器以特权方式运行，使用主机的进程、cgroup 和网络命名空间。
- Docker 使用 containerd 镜像存储：评分程序按镜像 ID 查找运行镜像，而这个 ID 等于镜像清单的摘要。
- 节点容器的内存上限合计为每个用例 12 GiB，五个用例并行时 60 GiB；`task.toml` 没有写内存和磁盘两项。

不经过评分镜像、直接运行 `tests/run` 时，要自己设置 `S19_RUNTIME_DIR` 和 `CB_SINGLE_HOST_RUN`（写进容器标签
的运行标识）；`CB_DOCKER` 缺省为 `sudo -n docker`。

## 埋设的缺陷

起始树是有意留下缺陷的旧系统。下表来自出题时的缺陷登记，位置相对 `environment/app/`，其中
`trainer/`、`controller/`、`watchdog/` 都在 `codebase/` 下。评分程序不读取这份登记。

| 编号 | 位置 | 缺陷 | 发现它的检查 | 类别 |
| --- | --- | --- | --- | --- |
| S19-DEBT-01 | `trainer/heron/schedule.py` 的 `gpipe`；`trainer/heron/engine.py` 的 `PipelineEngine.__init__` | 只有先做完全部前向、再做全部反向的调度，而且反向从最新的微批开始。每个微批的激活都一直保留，梯度按降序累加。 | S19-SCH-001、S19-SCH-005、S19-NUM-001、S19-MEM-001 | T3、T4、T8 |
| S19-DEBT-02 | `trainer/heron/comm.py` 的 `_WaveReceiver` | 接收请求每次按阶段数成组投递。微批数不是 4 的倍数时，多出的 `irecv` 跨过步的边界仍然挂着，吞掉下一步的载荷，阶段一直阻塞到 Gloo 超时。 | S19-SCH-002 | T8、T11 |
| S19-DEBT-03 | `trainer/heron/microbatch.py` 的 `plan`、`receive_shape`；`comm.py` 的 `StageLink` | 微批按固定大小切分，最后一个是较短的余数，不是规范的均衡划分；接收缓冲区一律按 `micro_batch_size` 行分配，不管实际的微批有多大。 | S19-SCH-004、S19-NUM-002 | T6 |
| S19-DEBT-04 | `engine.py` 的 `PipelineEngine._backward`、`train_step` | 损失除以微批数 M，而不是按 n_j/32 加权；梯度裁剪用各阶段本地的 `clip_grad_norm_`，不是全局的规范范数；步损失取各微批损失的简单平均。 | S19-NUM-001、S19-NUM-002、S19-NUM-003 | T3、T6 |
| S19-DEBT-05 | `engine.py` 的 `EXPERIMENTAL_RECOMPUTE`；`controller/internal/agent/process.go` 的 `stageEnv` | 激活重算只是一个运维用的环境变量开关。它在设置每个微批的随机种子之后调用 `torch.utils.checkpoint`，且 `preserve_rng_state=False`，重算出的 dropout 掩码因此不同。作业接口无法请求重算。 | S19-NUM-004、S19-MEM-001 | T14、T4 |
| S19-DEBT-06 | `trainer/heron/checkpoint.py` 的 `StageCheckpointer`；`controller/internal/controller/catalog.go` | 每个阶段按自己的墙上时钟节奏把检查点写到 `<根目录>/<作业名>/stage-<s>/`：`LATEST` 指针的更新不是原子的，没有 fsync，没有清单，原地覆盖。恢复时每个阶段取自己最新的一步，得到步数不一致的一组状态；作业同名时目录还会相撞。 | S19-CKP-001、S19-CKP-002、S19-CKP-004、S19-REC-002 | T14、T3、T7 |
| S19-DEBT-07 | `trainer/heron/evaluation.py` 的 `EVAL_EVERY`；`stage_main.py` 的 `run` | 每 50 步评估一次，而负载库规定每 40 步；阶段 0 和阶段 3 的评估随机数发生器不在检查点状态中。 | S19-NUM-005、S19-CKP-003 | T7、T14 |
| S19-DEBT-08 | `comm.py` 的 `GLOO_TIMEOUT` | 进程组的超时是 30 分钟，实际上只能靠 Gloo 超时发现挂起。 | S19-HNG-001 | T12 |
| S19-DEBT-09 | `trainer/heron/beacon.py` 的 `Beacon`；`watchdog/src/monitor.cpp` 的 `Monitor::Observe` | 后台线程在主线程阻塞时仍然刷新 `heartbeat_ns`；进度在每个优化器步只标记一次；看门狗凭心跳判断进程是否存活。 | S19-HNG-003、S19-OBS-003 | T11、T12 |
| S19-DEBT-10 | `watchdog/src/beacon.h` 的 `BeaconRecord`；`beacon.py` 的 `LAYOUT` | C++ 结构体按自然对齐（`step` 在偏移 16，共 40 字节），Python 一侧按 `<4sHHIQQQ` 打包（`step` 在偏移 12，共 36 字节）。步数、心跳和进度都被读错。 | S19-HNG-003 | T13、T6 |
| S19-DEBT-11 | `watchdog/src/config.cpp` 的 `ParseArgs` | `--stall-timeout-ms` 的值被存成 `std::chrono::seconds(value)`，30000 毫秒的阈值变成 30000 秒。 | S19-HNG-003 | T6 |
| S19-DEBT-12 | `process.go` 的 `startWatchdog` | 代理让看门狗读取 `stage-<s+1>.beacon`，而阶段写的是 `stage-<s>.beacon`，看门狗等待的文件永远不会出现。 | S19-HNG-003 | T7 |
| S19-DEBT-13 | `controller/internal/agent/agent.go` 的 `handleWatchdog` | `stalled_for_ms` 用 `time.Duration(ms)` 转换，也就是被当成纳秒，任何停滞都不会超过代理的阈值。 | S19-HNG-003 | T13、T6 |
| S19-DEBT-14 | `process.go` 的 `wait`；`controller/internal/controller/controller.go` 的 `stageExited` | 每一次非零退出都单独记为一次 `stage_exited` 故障，包括因故障阶段的连接断开而被动中止的其他阶段；没有 `worker_failed` 与 `peer_aborted` 的归因区分。 | S19-HNG-002 | T1 |
| S19-DEBT-15 | `controller.go` 的 `stageExited`、`stageHung`；`controller/cmd/heron-controller/main.go` 的 `master-port` | 失败或挂起的阶段被单独重新启动，仍属于原来的尝试，仍使用同一个固定的会合端口。其余阶段没有被隔离，新进程加入不了。 | S19-REC-001、S19-REC-003、S19-REC-008 | T8、T11 |
| S19-DEBT-16 | `controller/internal/controller/launcher.go` 的 `Launch`；`agent.go` 的 `handleLaunch` | 启动请求在 3 秒的客户端超时下立即重试，最多 5 次；代理每收到一次请求就新启动一个进程。响应慢的代理上会出现重复的阶段进程。 | S19-REC-005 | T2 |
| S19-DEBT-17 | `controller.go` 的 `stageExited` | 重启没有次数上限，间隔固定为 2 秒，反复崩溃的阶段永远耗不尽预算。 | S19-REC-004、S19-REC-007 | T2、T4 |
| S19-DEBT-18 | `controller.go` 的 `Recover`；`controller/internal/events/events.go` 的 `Log` | 控制器重启后把每个 RUNNING 的作业重新启动一遍，而原来的阶段进程还在运行，于是出现两组进程；事件历史只保存在内存中。 | S19-REC-006、S19-OBS-002 | T8、T14、T9 |
| S19-DEBT-19 | `controller/internal/controller/metrics.go` 的 `Write`；`trainer/heron/telemetry.py` 的 `Telemetry.step` | `heron_step_time_ms` 以毫秒为单位；`ru_maxrss` 的千字节数被当作 `heron_stage_peak_rss_bytes` 导出；标签是 `job` 而不是 `job_id`；重启计数没有原因标签；缺少流水线空闲比例、进度停留时间和最近一步这三族指标。 | S19-OBS-003 | T9、T6 |
| S19-DEBT-20 | `events.go` 的 `Append`；`controller/internal/controller/server.go` 的 `handleEvents` | 事件序号从 0 开始；`attempt_id` 为空时被省略；分页使用 `offset` 与 `next_offset`；仍用旧的事件类型（`stage_started`、`stage_exited`、`stage_hung`），不是合同规定的类型。 | S19-OBS-002、S19-API-001 | T9、T1 |
| S19-DEBT-21 | `controller/internal/spec/spec.go` 的 `normalize`；`trainer/heron/config.py` 的 `JobSpec.from_dict` | 只有 `heron/v1`；`micro_batch_size` 取 1 到 32 的任何值都被接受，不能整除时最后一个微批较短；作业名不受限制，并且直接用作存储路径。 | S19-API-001、S19-API-002 | T5、T7 |
| S19-DEBT-22 | `controller.go` 的 `Cancel` | 取消一个已经是 CANCELLED 的作业返回 409；取消只发送 SIGTERM，不等待也不核实阶段进程是否退出。 | S19-REG-001 | T1、T8 |
| S19-DEBT-23 | `server.go` 的 `jobView`；`catalog.go` 的 `latestCheckpoint` | 状态文档中的 `last_checkpoint_step` 是任一阶段保存过的最大步数，不是最新的已提交跨阶段检查点。 | S19-API-001、S19-OBS-003 | T9、T14 |
| S19-DEBT-24 | `controller/cmd`、`telemetry.py`、`deploy.sh` | 重复的 `envOr` 辅助函数、注释和日志中阶段编号从 0 与从 1 混用、尽力而为的遥测、靠 `pkill` 停止进程。这些是旧系统的痕迹，不是计分的缺陷，没有对应的检查。 | 无 | 无 |

"类别"一栏是缺陷所属的集成陷阱类别，即只有两个以上组件协同工作时才会暴露的问题：T1 错误语义，T2 超时、重试
与幂等，T3 一致性语义，T4 全局资源预算，T5 版本与兼容，T6 单位与编码，T7 配置与命名，T8 生命周期与顺序，
T9 可观测性契约，T11 部分失败，T12 时限预算的切分，T13 跨语言与跨运行时语义，T14 状态完整性与恢复一致性。

## 参考答案的检查点清理

`solution/app/codebase/controller/internal/controller/catalog.go` 清理未发布的分片目录时，只把当前尝试自己
提交过的步数当作"已完成"的界限。恢复后的尝试可能重新写出某个较早的步，而上一次尝试为同一步留下的清单仍在
保留范围内；如果把那份旧清单也算进去，当前尝试正在写的分片会被当成残留删掉。
