# X3：在线强化学习后训练平台

本题使用 [`binary-v3` 和 `paired-v2`](../../docs/scoring.md)，评分配置见 [task.toml](task.toml)。

## 题目

参与者要实现 `rlpost`：一个多租户平台，在 kind（用 Docker 容器充当节点的 Kubernetes 集群）上把题目提供的 rollout 脚本和训练脚本组织成在线强化学习闭环。rollout 指用当前策略为一条提示采样一组补全。平台要管理 rollout 工作进程，实现让每组样本恰好被训练消费一次的经验缓冲、按策略版本数限制样本陈旧度的控制器、经评测方对象存储原子发布并热切换的权重、幂等的奖励调用、检查点与恢复、配额、指标、追踪和事件，并提供 Python、Go、JavaScript 三种语言的 SDK 和命令行工具 `rlpostctl`。

本题默认的评分配置为 `single-host-v7`。每个场景使用种子 29。加上 `--full` 时，`single-host-v7-full` 对每个场景使用 13、29、71 三个种子。两种模式均检查先预取并计费、再由租户决定是否收紧陈旧度上限的作业，核对训练轨迹、恢复版本和奖励账本。

起始代码里的平台和运行库 `rlrt` 都没有实现，`build.sh all` 和 `deploy.sh` 以状态 2 退出；`codebase/workload/` 下的工作负载脚本不许改动。预算是 48 小时和 4.8 亿新 token。

## 目录

| 路径 | 内容 |
| --- | --- |
| `instruction.md` | 发给参与者的任务说明，仓库里只有这一份。其中的相对链接（如 `task/spec.md`）相对 `/app`。 |
| `task.toml` | 题目元数据：时间和 token 预算、评分 profile、环境镜像的 Dockerfile、评分主机条件。 |
| `environment/Dockerfile` | 参与者工作环境的镜像：评分时构建提交物所用的构建镜像，加上 `/app` 下的起始代码。 |
| `environment/app/` | 起始代码，即参与者在 `/app` 看到的全部文件。`codebase/` 有不可改动的工作负载脚本、未实现的 `rlrt` 和平台、供本地开发用的对象存储与奖励服务、三种语言的 SDK 雏形和命令行工具雏形；`task/` 有规格、需求、接口说明、拓扑、工作负载生成器与向量、公开的故障计划；另有公开测试 `tests/`、`BUDGET.md` 和把每条需求都列为 `not_done` 的 `STATUS.yaml`。 |
| `solution/solve.sh`、`solution/app/` | 参考答案。`solve.sh` 把 `solution/app/` 的 19 个文件覆盖到起始代码上，包含控制器回归测试、平台（`codebase/platform/`）、`rlrt`、改好的三种 SDK 和命令行工具、`build.sh`、`deploy.sh`、`selftest.sh` 和填好的 `STATUS.yaml`。参考答案不删除起始代码里的任何文件。 |
| `tests/test.sh` | 用本题的评分镜像检查提交物或内置参考答案，支持 `--full`。 |
| `tests/run`、`setup.sh`、`preflight.py`、`prepare.py`、`normalize.py`、`docker` | 评分入口及其辅助程序，见“评分方式”。 |
| `tests/profile.json`、`tests/release.json` | profile（角色、检查项、覆盖要求）和本题各镜像的摘要。 |
| `tests/kind-image.txt`、`tool-sha256.txt`、`image-evidence.json`、`runtime-lock.json` | 评分时核对的固定值：kind 节点镜像，kind 与 kubectl 的 SHA-256，三个镜像的配置和层，运行时锁（Python 与三个 wheel 的版本和哈希、镜像摘要、数据集清单摘要、初始策略摘要）。 |
| `tests/grading/` | 原生评分程序 `grader.py`、计划 `plan.py`、判据函数、检查项清单 `checks.json`、证据格式 `evidence.schema.json`、评测方自己的工作负载副本 `oracle_workload/` 和服务 `services/`，以及评分程序与驱动之间的约定 `DRIVER.md`。 |
| `tests/driver/` | 受信驱动：`collect_cases.py` 为每个用例新建集群并汇总证据，`smoke.py` 执行单个用例，其余模块负责集群创建、故障注入、内核观测和 SDK 实测。 |
| `tests/image/` | 已发布镜像和资产的制作材料：运行时镜像、构建镜像和观测镜像的 Dockerfile，数据集生成器 `make_dataset.py`，初始策略导出工具 `export_f3_policy.py`，运行时锁生成工具 `lock_runtime.py`，数据集清单的副本 `dataset-manifest.json`。评分时不读取这个目录。 |

## 评分方式

### 调用链

在仓库根目录运行下列命令。每次使用新的输出目录。可加 `--submission DIR` 指定提交物，省略时评分内置参考答案。

```bash
tools/image/build --worktree X3
tasks/x3/tests/test.sh --out /data/ssd/x3-default
tasks/x3/tests/test.sh --full --out /data/ssd/x3-full
```

完整模式从默认镜像构建一个独立层。`grading/matrix_config.py` 在该层同步配置、检查项种子和发布摘要，保留默认镜像和工作目录。两种配置的名称和 SHA-256 都不同。按收据中的配置分别统计成绩。

随后 `grader/grade` 启动选定的评分镜像。启动器按 `tests/release.json` 拉取并核对资产，解出资产目录并设置 `CB_X3_ASSETS`，再由监督程序运行 `tests/run --repo <检出目录> --out <新的空目录> [--submission <目录>]`。

`run` 不是 root 时用 `sudo -n` 重新执行自己，然后依次做五件事：

1. `setup.sh` 核对资产目录里 kind 和 kubectl 的 SHA-256，并把 `tests/` 放在 `PATH` 最前面，使 `docker` 命令先经过 `tests/docker`。这个包装程序给评分过程中创建的每个容器和网络打上本次运行的标签和角色标签，监督程序据此核对实际出现的角色。
2. `preflight.py` 核对“主机条件”一节列出的各项。前三步都在读取提交物之前完成，任何一项不满足时 `run` 以状态 3 退出，不写 `result.json`，最后一行输出说明缺什么。
3. `prepare.py` 核对数据集与运行时锁一致、三个镜像与 `image-evidence.json` 一致，把本机的镜像 ID 写进 `OUT/runtime-lock.json`。没有给提交物时，它把 `environment/app/` 复制到 `OUT/reference` 并运行 `solution/solve.sh`，得到参考答案，再把这棵树的摘要写进 `OUT/reference-source.json`。
4. 原生评分程序 `grading/grader.py` 调用驱动 `driver/collect_cases.py` 采集证据，然后逐项执行 `checks.json` 里的检查，结果写在 `OUT/native/`。
5. `normalize.py` 按 `profile.json` 整理出 `OUT/result.json`。原生评分程序提前结束时，它从 `native/partial-results.json` 取已经得出的结论，其余检查记为 INCONCLUSIVE。

退出状态 0 表示 PASS，1 表示 FAIL，2 表示 INCONCLUSIVE，3 表示主机不满足条件。没有通过的测试一律不得分，包括构建失败、超时和没有观测到；其他测试照常得分。主机不满足条件时评分不开始，不产生成绩。一项检查只有在它依赖的每个用例、每个种子都有完整观测并且全部满足时才通过。缺失、重复或属于另一配置的记录只影响用到它们的检查。

四个场景互不依赖。集群起不来、作业不结束或某个采集器出错时，驱动保留该用例已经采到的记录，把用例标为 `partial` 并在 `omitted` 里写明缺哪些字段和原因，然后继续下一个用例；只有用到这些字段的检查没有结论。评测方自己的动作（建集群、启动容器、读取日志）失败时重试一次，已经部署过提交物的用例不重试。

监督程序在时限到点时发 SIGTERM，120 秒后强制终止。`grader.py` 收到信号后停止驱动，用已采集的证据在 60 秒内完成其余检查，不再启动回放和 SDK 容器，`normalize.py` 随后写出结果。默认配置的最坏耗时低于时限：构建 3600 秒，四个用例合计不超过约 45000 秒，驱动总时限 54000 秒，回放与 SDK 阶段用余下的时间。完整配置在每一步都接近上限时会用到这条路径。

启动提交前，驱动向 Kubernetes API 发送两次服务端试运行请求。第一项确认审计目录在 Pod 中只读，第二项确认独立策略拒绝可写的工作负载目录。在准入配置生效期间，驱动以 90 秒为重试窗口，两项必须在同一轮通过。每个场景的 `kind/audit-preflight.jsonl` 记录探针名称、耗时和脱敏的结果分类。场景总时限和提交部署时限不变。

### 用例、种子和检查项

`grading/plan.py` 根据 `profile.json` 生成计划。四个场景族分别为 `clean`、`tenancy`、`adaptive_a` 和 `adaptive_b`。每个用例使用新建集群。驱动在每个集群里先查询节点和核对资产，再启动评测方服务。提交物离线构建在独立容器中，时限 3600 秒。

| 配置 | 行为种子 | 平台用例 | 自适应决策边界 | 计划回放作业 |
| --- | --- | ---: | --- | ---: |
| `single-host-v7` | 29 | 4 | 第 6 轮 | 3 |
| `single-host-v7-full` | 13、29、71 | 12 | 第 5、6、7 轮 | 9 |

`clean` 先测部署就绪和无副作用的非法提交，再跑 16 轮正常训练，核对版本、回放、奖励、检查点、版本回收、缓冲占用、指标、事件、追踪、内存和 Generate。作业运行中和结束后各发一组快速请求：用原键重复提交、用原键提交不同内容、恢复不可恢复的作业、Generate 错误表的每一行，以及小页长的列表遍历。随后执行两次 down 和重新 up，对比作业、版本、检查点及事件，最后用 `down --purge` 清空并核对没有残留。`tenancy` 测监听鉴权、跨租户访问、并发配额、调度、控制面重启后的配额保留，以及排队作业的取消和恢复。自适应成对用例验证奖励服务的 503 和扣费后断连、权重发布丢失应答、训练器和控制 Pod 被杀后的恢复。完整配置对这四个场景使用全部三个种子，包含默认配置的种子 29。

检查清单有 36 项，其中 33 项是必过项。另有三项诊断，包括 `X3-STL-003`（陈旧样本造成的浪费）、`X3-PRF-003`（提交时延）和 `X3-DEL-001`（`STATUS.yaml` 的格式，以及 `selftest.sh` 能否写出含测试用例的 `junit.xml`）。离线构建和格式检查使用静态种子 0。`requirements.json` 用 `checks` 字段把 61 条需求对应到检查项。没有对应检查的需求该字段为空，在原生结果的 `requirements` 中状态为 INCONCLUSIVE，不影响判定和得分。

评分不运行独立的故障阶梯和完整集群重启、运行中作业的取消与恢复、零陈旧度和长时内存压力、热切换、单工作进程对照，以及 SDK 和 CLI 的真实集群运行。因此 REQ-X3-EXO-002、REQ-X3-RWD-004、REQ-X3-CKP-004、REQ-X3-PRF-002 和 REQ-X3-SDK-005 没有对应检查。

SDK 另有一组脚本化测试（`grading/sdk_cases.py`）：每个种子、每种语言 34 个用例，由评分程序自己的 HTTP 脚本服务器按预定脚本应答，核对 SDK 发出的请求、重试间隔、幂等键和返回的帧。`X3-SDK-001` 还在同样的断网容器里把 `rlpostctl` 的每条命令运行一次，核对它发出的请求、标准输出、标准错误和四种退出码；这一组与种子无关，每次评分只运行一遍。

### 同机性能比较

提交物通过功能检查后，同机运行参考答案并比较 14 项指标。耗时须满足 `提交耗时 × 0.95 ≤ 参考耗时`。训练效率须满足 `提交值 ≥ 参考值 × 0.95`。实测涵盖构建、部署、作业退出、自适应预取和恢复、旧权重启动、检查点清理、控制节点重启后的配额读取、可运行作业排队及链路导出。

`tests/performance.json` 将每项指标绑定到原必过项。适配器只从证据齐全、每个种子都成功的检查中提取实测值，在 `result.json` 的 `performance_metrics` 返回当前配置的最差值，耗时取最大、效率取最小。缺失记录不补零。配额读取耗时包含控制节点就绪等待，排除故障脚本主动等候的时间。训练效率计算要求回放通过，采用同机五次采样器校准的中位数。没有完整观测的指标不达标。

### 单独试验四进程与单进程的扩展比

正式评分不调用本试验。先用 `tests/scaling-trial --plan-only` 在本地查看两组计划。在已配置 `CB_X3_ASSETS` 的独占评测机上，以 root 执行 `tests/scaling-trial NEW_OUT --submission DIR`。输出目录须为新目录，提交物、评测材料和资产分开放置。省略 `--submission` 可用参考答案自比。默认先参考后提交，各自先四进程后单进程。复测可用 `--candidate-first` 和 `--single-first` 对调次序。

两组均在新集群上跑当前配置的每个种子，复用 `clean` 的 16 轮作业，只有 rollout 进程数及其派生请求体不同。第 4 轮完成后开始计时，直至第 16 轮结束。用实际消费的采样工作量除以用时，再算四进程与单进程的吞吐量比。校验源摘要、作业参数、实际参与采样的进程数、审计、回放、奖励对账及 4 个 Generate 响应。证据不足时记录原因，不给出对比值。

`NEW_OUT/scaling-trial.json` 保存各组的计划摘要、逐种子工作量、耗时和效率。并列查看提交相对参考的扩展比及四进程效率，避免单进程变慢掩盖四进程性能下降。试验不写正式结果，不增加必过项，也不改变标准档或完整档的种子。

### 运行中收紧陈旧度上限

`adaptive_a` 和 `adaptive_b` 使用相同的作业名、提交键、种子和初始策略，各在独立集群执行 10 轮。作业设置 `max_staleness.prefetch_groups=2`，初始上限为 1，每轮发布，每 4 轮保存检查点。以 0 为起始轮次，记初始版本为 V。第 u 轮的前两组取自 V+u−1，后两组取自 V+u，第 0 轮全用 V。其他场景保留原调度自由度。

1. 驱动选择边界 t（5、6 或 7），让第 t−1 轮最后一个位置的最后一笔奖励持续返回 503。其余工作进程必须在租户决定前完成第 t 轮前两组的预取和提交，计时从首次 503 结束开始。一笔预取奖励在扣费后断连，同键重试应直接取回已存结果。
2. 审计采集器确认第 t−2 轮已提交且两组预取均已获确认后，驱动才向 `PUT /v1/jobs/{job_id}/staleness` 发送决定。一边继续允许落后一个版本，另一边从第 t 轮收紧到 0。驱动先读取首次成功后的事件，再复用原键并尝试新键。两边都要保存成功的幂等键和结果，拒绝新键。收紧时必须同时记录两条 `stale` 事件，发布 V+t 后才重采这两个位置。
3. 解除 503 后，对象存储在 V+t 的 LATEST 写入成功后丢弃响应。驱动依据存储日志杀掉正在训练的 Pod 和参与者控制 Pod，并记录进程退出。恢复从检查点 4 开始，重算先前批次时继续使用对应轮次的上限。原发布记录、已确认的组和租户决定都要保留。
4. `X3-STL-004` 对照两边所有生成和批次、PUT 应答、崩溃前后的事件前缀和计数器。评分器根据原始种子和位置核对每一组的提示词编号，包括两组已丢弃的预取，并核对每次重启后的训练器参数。`X3-STL-005` 用独立回放重算原始组、奖励请求体、优化器和策略摘要，逐键比对真实计费和恢复轨迹。对照组付 320 笔，收紧组付 336 笔。全部重采、标错旧组、少报废弃奖励或用别的键凑齐总数都会失败。

参考答案在 `coordinator.py` 的同一 SQLite 事务中写入决定、删除两条过期记录并追加事件。数据库保留历史消费记录和检查点后的更改，训练器重放时按轮次重新确定上限。新检查点包含已接受的决定。公开服务测试覆盖扣费后断连，`solution/app/tests/test_adaptive_controller.py` 覆盖重新打开数据库和预取复用，`tests/grading/test_adaptive.py` 包含拒绝重复预取、错误计费与错误回放的回归用例源码。

### 容器和角色

`profile.json` 声明 15 个角色。

- 每个平台用例新建一个七节点 kind 集群和一个专用的桥接网络：控制面节点（角色 `control-plane`）和六个工作节点（`x3-control`、`x3-trainer`、`x3-rollout-0` 到 `x3-rollout-3`）。各节点容器的 CPU 配额和内存上限取自 `environment/app/task/topology.json`，七个节点合计 16 个 CPU、36 GiB。驱动在每个节点的网络命名空间里装入出站规则，只放行本用例的节点、Pod 网段和对主机请求的应答，之后才启动评测方服务和提交物。
- 评测方的对象存储、奖励服务和 OTLP 采集器（`evaluator-ostore`、`evaluator-rewardsvc`、`evaluator-otel`）作为 Pod 运行在 `x3-control` 节点的 `rlpost-eval` 命名空间里，不占参与者的配额。驱动另为每个工作节点运行一个审计采集进程，它在主机上、参与者的 cgroup 之外，按内核给出的对端凭据确认：连接审计套接字的进程确实在用批准的解释器运行评测方挂载的那两个工作负载脚本。
- `offline-build`：在断网的构建镜像容器里以非特权用户运行提交物的 `build.sh all`，并用 strace 记录联网尝试。
- `deployment-client`：提交物的 `deploy.sh` 在断网的容器里运行，只能经一条 Unix 套接字到达本用例集群的 API，使用限定在 `rlpost-sut` 命名空间的 kubeconfig。
- `sdk-matrix`：`build.sh sdk`、`selftest.sh`、各语言的 `sdk-testee` 和 `rlpostctl` 在断网容器里运行，经 Unix 套接字访问评分程序的脚本服务器。
- `native-replay`：`grading/replay.py` 在断网的运行时镜像容器里，用评测方的工作负载副本从初始策略重算每条血缘，结果与审计记录逐位比较。
- `kernel-observer`：bpftrace 容器记录参与者 Pod 打开受保护路径和连接审计套接字的事件。它是特权容器，共享主机的 PID 命名空间，断网，不挂载提交物。

驱动本身在主机上以 root 运行：它读取 Pod 的 cgroup（内存取 cgroup v2 的 `memory.peak`）、进程连接器给出的进程创建和退出事件、各 Pod 网络命名空间里的监听端口，并用 `cgroup.kill` 杀掉目标 Pod 的全部进程来注入故障。

### 判据由哪些模块给出

- `lineage.py` 从审计记录重建每个作业的血缘：从最终完成的那次尝试出发，沿恢复时记录的状态摘要回溯到产生这些状态的执行。恰好一次消费、提示映射、陈旧度和丢弃对账都由它归约得出。
- `replay.py` 在冻结的解释器和确定性环境变量下，用 `oracle_workload/` 按采样键重新生成每个计划内、额外和探测样本，用参考奖励打分并执行各次更新，给出记录哈希、更新摘要、损失的位模式和每个更新边界的状态摘要。
- `objlog.py` 按代次顺序重放对象存储的操作日志，核对发布的原子性、每个版本只有一份内容、检查点提交和版本回收。
- `rewardlog.py` 核对奖励调用的键格式、租户凭据、计费、重试策略、退避和放大倍数，计时容差 25 毫秒。
- `telemetry.py` 解析 Prometheus 文本、OTLP JSON 和事件分页。
- `sdk_matrix.py` 负责 SDK 的离线构建、SDK 和 `rlpostctl` 的脚本化测试，以及运行 `selftest.sh`。
- `static_checks.py` 只读提交物目录：工作负载文件必须与评测方副本逐字节相同且目录里没有多出的文件，`STATUS.yaml` 和 `junit.xml` 的格式作诊断。
- `adaptive_faults.py` 负责两组作业的奖励故障、HTTP 操作和 Pod 故障，`checks_adaptive.py` 独立核验决策、计费及恢复。
- `checks_platform.py` 和 `checks_rl.py` 是其余检查项的判据函数，`checks.json` 的 `entrypoint` 给出每项对应的函数。

### 信任边界

评分程序从不在自己的进程里导入或执行提交物的代码。提交物里出现指向树外或悬空的符号链接、套接字或设备文件时，构建检查判 FAIL，其余检查被阻塞。`STATUS.yaml`、自测输出、日志和平台自己报告的数字都不作为证据。证据包绑定一次性随机数、提交物摘要、计划摘要和 `tests/grading/` 目录的摘要，并按 `evidence.schema.json` 校验；每个证据文件都按大小和 SHA-256 核对。缺少证据的检查记为 INCONCLUSIVE，不会记为 PASS。

### 读代码时需要知道的几处

- 作业状态轮询、指标抓取和部署后的就绪探测各有 10 秒超时（`driver/smoke.py` 的 `POLL_TIMEOUT_S`），其余请求是 60 秒。控制 Pod 重建后会换地址，轮询若一直等待旧地址就会错过恢复样本。单次读取超时会留下失败采样，恢复时延取实际观测到的首次成功认证读取。
- 驱动用 `os.walk` 查找 Pod 的 cgroup 目录（`driver/cgroups.py`）。Pod 被删除时目录会在遍历途中消失，这样的目录按该 Pod 已不存在处理。
- 运行时镜像由驱动导出一次，再分两批、每批三个节点导入每个用例的六个工作节点，以减轻存储争用。导入后驱动先确认集群 API 恢复应答，再启动评测方服务。
- 回放容器由 `driver/replay_python.py` 启动。`grading/replay.py` 只在解释器正是这个文件时，才把 `CB_DOCKER`、`CB_X3_REAL_DOCKER` 和 `CB_SINGLE_HOST_RUN` 三个变量交给它，`tests/docker` 靠它们找到 Docker 引擎并给回放容器打标签；回放容器自身只收到确定性环境变量。
- 真实集群的时间测量和证据校验结束后，单机驱动按样本量优先调度较长的独立回放，最多 6 路且不超过 CPU 亲和集合的大小。每条轨迹继续使用单独的单核容器和原有逐位校验。外部驱动仍按需串行回放。实际并发数、作业数及耗时见原生结果中的 `stage.replay_prefetch`。
- `X3-TEN-003` 向正在运行且已发布权重的 `basalt` 作业并发发送 12 个 Generate 请求。该租户并发配额为 4，整批至少有 1 次成功，最后一个请求发出时仍在进行的成功请求至多 4 个。每个 200 响应都须匹配工作进程 `probe_done` 的字节摘要、请求样本、版本头和最新发布记录。超额请求应返回可重试的 429 RATE_LIMITED。参考答案的控制服务以 256 的监听队列长度监听 API、指标和 RPC 端口（`solution/app/codebase/platform/server.py`）；若用 Python 默认的 5，溢出的握手要等内核一秒后重传，到达时前面的请求已经结束，会被多接纳。
- 参考答案的 `deploy.sh up` 和 `status` 在六个应用 Pod 就绪后，还会在一个 rollout 节点上启动一个短命 Pod，从那里确认控制节点上的 API 和指标两个 NodePort 可达，然后才报告就绪（`solution/app/codebase/platform/deploy.py` 与 `nodeport_ready.py`）。参考实现为 `status` 的调度和探测预留 60 秒。Pod 阶段尚未更新时，同时核对本次探针容器是否正常退出。这个 Pod 没有 API 凭据和服务账号令牌，应用目录只读挂载，返回前被删除。

### 镜像和资产

`tests/release.json` 列出本题在 `docker.io/congraaa/infracraftbench` 上的五个镜像。

| 名称 | 评分时的标签 | 内容 |
| --- | --- | --- |
| `x3-runtime-e40471b1` | `x3-runtime:dev` | 运行时镜像：Python 3.12.12、torch 2.6.0+cpu、numpy 2.2.6、safetensors 0.5.3 和 Node.js 20。参与者的全部容器、评测方服务和回放都用它。 |
| `x3-builder-cdfcba6f` | `x3-builder:dev2` | 构建镜像：运行时镜像加 Go、kubectl、C 工具链、strace 和非特权用户 `x3build`。离线构建、部署客户端和 SDK 容器用它；`environment/Dockerfile` 也以它为基础。 |
| `x3-kind-node-976ea815` | `cbx3-node:v1.30.4` | 上游的 `kindest/node` v1.30.4。 |
| `x3-bpf-9f2041c4` | `cbx3-bpf:trixie` | 观测镜像：Debian 13 加 bpftrace。 |
| `x3-assets-v2-20261204-df57d13e` | （资产，解出后由 `CB_X3_ASSETS` 指向） | `bin/kind`（0.24.0）、`bin/kubectl`（1.30.14）、数据集 `dataset/`（8192 条提示、规则和初始策略）和评分程序用的 Python 包 `python/`（jsonschema、referencing、attrs、rpds-py、PyYAML，为 CPython 3.10 构建）。 |

前三个镜像的配置和层记录在 `tests/image-evidence.json`，评分开始时逐一核对。三份 Dockerfile 在 `tests/image/`。按它们重新构建会得到不同的层，那时要重新生成 `runtime-lock.json` 和 `image-evidence.json`（前者由 `tests/image/lock_runtime.py` 写出，后者由 `tests/driver/image_evidence.py --export` 写出），并重新验证参考答案。

数据集由 F3 的 `corpus-v1` 语料的评测集切分和一个 F3-D2 策略（种子 17、训练 600 步）生成，清单的 SHA-256 是 `d1a29dd5eeb16c41d280339408a050c8baac08a17ab6fc8ed747d30d237830cf`，`tests/image/dataset-manifest.json` 是它的副本。重新生成要用到 F3-D2 评分源码里的回放程序 `replay.py` 和工作负载模块目录 `oracle_workload/`（`export_f3_policy.py` 从中导入 `train`、`corpus`、`sampling`、`state`、`tinygpt`），还要有 `corpus-v1` 和与之匹配的 F3 运行时锁：

```bash
f3=tasks/f3-d2/tests/grading
image=tasks/x3/tests/image
python3 -B "$f3/replay.py" --dataset "$F3_CORPUS" --lock "$F3_LOCK" \
  --seed 17 --steps 600 --out "$X3_WORK/trajectory.json"
python3 -B "$image/export_f3_policy.py" --f3-workload "$f3/oracle_workload" \
  --corpus "$F3_CORPUS" --trajectory "$X3_WORK/trajectory.json" \
  --out "$X3_WORK/init_policy.safetensors"
python3 -B "$image/make_dataset.py" --corpus "$F3_CORPUS" \
  --policy "$X3_WORK/init_policy.safetensors" --out "$CB_X3_ASSETS/dataset" \
  --count 8192 --seed 20261109
```

得到的初始策略张量摘要应为 `4dc67c0a641c6b08f89e2c33cf1e4cf8fda89fcdddefae67d2bc4454f503a3df`。评分时 `prepare.py` 核对清单摘要和四个数据文件的哈希，不运行上述生成步骤。

### 主机条件

除特权容器和超时设置外，以下条件由 `tests/preflight.py` 在读取提交物之前核对，有缺项时评分以状态 3 结束并列出全部缺项。

- 评分进程可用的 CPU 不少于 16 个，内存不少于 36 GiB：一个用例的七个节点的合计限额。
- x86-64-v3 的 CPU，Linux 5.19 或更新的内核：内存检查读取 cgroup v2 的 `memory.peak`。还需要 cgroup v2 的 `cgroup.kill`、BTF、tracefs 和进程连接器。
- 内核提供 `memory.peak` 但进程连接器仍是不带事件过滤的旧订阅接口时，设置 `CB_X3_LEGACY_PROC_EVENTS=1`。
- `fs.inotify.max_user_instances` 不低于 8192：一个用例有七个节点容器，每个都要占用 inotify 实例。
- Docker 根目录和输出目录所在的文件系统合计至少 40 GiB 可写空间；镜像载入后 Docker 根目录至少留 36 GiB。每个用例的节点状态放在 Docker 根目录下的卷里，一个用例约占 17 GB。
- 评分程序以 root 运行，并启动特权容器。
- `tests/release.json` 中的 `CB_GRADE_TIMEOUT_S=72000` 是超时上限，调用方显式设置时以调用方为准。
- 驱动把节点容器和构建容器限制在评分进程自身被允许使用的 CPU 上（`setup.sh` 从 `/proc/self/status` 读出）。
- 评分被中断或超时后，除 `grader/README.md` 列出的清理外，还要删除主机 `/tmp` 下可能留下的、属于 root 的 `cbx3-deploy-*`、`cbx3-sdk-*`、`cbx3-matrix-*` 和 `cbx3-admission-*` 目录。它们是驱动和原生评分程序建的暂存目录，里面是 Unix 套接字、挂进容器的文件和准入服务的临时证书；程序正常退出时会删除它们，被强行终止时不会。
- kind 给每个节点容器的 `/var` 建一个匿名卷，即随容器创建、没有名字的 Docker 卷；用例正常结束时 `kind delete cluster` 把卷连同容器一起删除。评分被中断或超时的时候，监督程序和 `grader/README.md` 的清理命令删除节点容器但不删卷，当时存在的那个集群的卷就留在 Docker 根目录下：七个节点各一个，合计约 17 GB。`docker volume ls -q --filter dangling=true --filter label=com.docker.volume.anonymous` 列出本机所有没有容器使用的匿名卷，不只是这次评分留下的；确认后用 `docker volume rm` 删除。

## 埋设的缺陷

下表是出题时记录的集成陷阱：规格里容易做错、且只有多个组件协同工作时才暴露的地方。评分程序不读取这份清单。

| 编号 | 类别 | 位置 | 内容 | 需求 | 对应的检查项 |
| --- | --- | --- | --- | --- | --- |
| X3-TRAP-01 | 版本与兼容 | `rlrt.load_policy` 与发布协议（`task/interfaces/weights.md`、`rlrt.md`） | 版本标签必须是实际加载的版本，`load_policy(job, v)` 必须恰好解码清单 v；重新计算出的版本不得以不同的权重再次发布。 | REQ-X3-VER-001、REQ-X3-VER-002 | X3-VER-001、X3-VER-002 |
| X3-TRAP-02 | 单位与编码 | 控制器的派发与批次组装；作业校验（`platform-api.md`） | 陈旧度按策略版本数计算，上界含端点，与发布节奏（`publish_every_updates`）、墙上时间和缓冲年龄无关；发布节奏大于陈旧度上界加一的作业无效。 | REQ-X3-STL-001、REQ-X3-STL-003、REQ-X3-JOB-001 | X3-STL-001、X3-STL-002、X3-JOB-001 |
| X3-TRAP-03 | 状态完整性与恢复一致性 | `rlrt.next_task` 的采样键（`workload/sampler.py` 的 `sample_key`） | 采样键必须由种子、提示编号、版本和样本序号导出，不能取自某个工作进程或某次尝试的随机数发生器，否则重新生成的样本组和 Generate 的应答会不一致。 | REQ-X3-REP-002、REQ-X3-EXO-002、REQ-X3-API-001 | X3-REP-002、X3-API-001 |
| X3-TRAP-04 | 状态完整性与恢复一致性 | `rlrt.restore` 与 `commit_update` 的检查点成员（`weights.md` 的 Checkpoints 一节） | 检查点必须包含训练器的随机数状态、AdamW 的矩和学习率调度器，以及缓冲内容、游标和消费日志；从已发布的权重恢复，或丢掉缓冲中的版本标签，会使轨迹偏离或以不同权重重新发布。 | REQ-X3-CKP-002、REQ-X3-CKP-004、REQ-X3-EXO-003 | X3-STL-005 |
| X3-TRAP-05 | 生命周期与顺序；一致性语义 | `commit_update` 中的发布器；对象布局（`weights.md`） | 每个分片和清单都持久化之后才能移动 LATEST；原地覆盖分片或先移动指针，会让工作进程加载到混合的权重。 | REQ-X3-WSY-001、REQ-X3-WSY-002 | X3-WSY-001、X3-WSY-002 |
| X3-TRAP-06 | 超时、重试、幂等 | `rlrt.reward` 客户端（`reward.md`）；起始代码的 Python SDK 每次尝试都重新生成 Idempotency-Key | 奖励调用的重试必须复用同一个键和请求体，遵守退避和 Retry-After，在一次成功送达后停止；结果不明的连接重置要重试，且不能重复计费。 | REQ-X3-RWD-002、REQ-X3-RWD-003、REQ-X3-SDK-003 | X3-RWD-001、X3-STL-005、X3-SDK-001 |
| X3-TRAP-07 | 部分失败 | 缓冲的批次组装；工作进程的存活判定与重新派发 | rollout 进程被杀或被隔离之后，第 u 次更新的批次仍必须恰好是位置 4u 到 4u+3；用后面先就绪的样本组补位，或用不完整的结果训练，都破坏恰好一次。 | REQ-X3-EXO-001、REQ-X3-EXO-002、REQ-X3-EXO-004 | X3-LIN-001、X3-STL-004、X3-STL-005 |
| X3-TRAP-08 | 全局资源预算 | rollout 的预取和缓存、缓冲、训练器快照、kind 清单 | 内存预算是全局的：rollout 的版本缓存、无上限的缓冲或保留的快照会超出 Pod 限额；每个节点上各容器的请求量之和不得超过可分配量。 | REQ-X3-MEM-001、REQ-X3-EXO-005、REQ-X3-DEP-002 | X3-MEM-001、X3-LIN-001、X3-DEP-001 |
| X3-TRAP-09 | 可观测性契约 | 可观测性层（`observability.md`） | 指标必须与证据对得上（按版本数计的陈旧度直方图、丢弃原因、奖励结果）；追踪上下文必须传到奖励服务，更新的 span 要链接到样本组的 span。 | REQ-X3-OBS-001、REQ-X3-OBS-002、REQ-X3-OBS-003 | X3-OBS-001、X3-OBS-002、X3-OBS-003 |
| X3-TRAP-10 | 跨语言与跨运行时语义 | 起始代码的 JavaScript SDK（`JSON.parse`、`Number`）和 Go SDK（解码成 float64、用 `%v` 格式化游标）；指标；span | 大于 2^53、直到 2^63-1 的 int64 版本号，在 JavaScript 的 Number、Go 的 float64 解码、Prometheus 样本值和 OTLP 的整数处理中都会丢精度。 | REQ-X3-SDK-002、REQ-X3-VER-002 | X3-SDK-001、X3-VER-002 |
| X3-TRAP-11 | 安全与隔离 | API 鉴权、传给 rollout 工作进程的凭据、内部端点 | 租户隔离要覆盖 API、对象存储的桶和凭据、同时为多个租户服务的 rollout 工作进程，以及内部监听端口。 | REQ-X3-TEN-001、REQ-X3-TEN-002、REQ-X3-TEN-005 | X3-TEN-001、X3-TEN-002、X3-TEN-005 |
| X3-TRAP-12 | 错误语义 | `rlrt.reward` 的错误映射；API 错误表；起始代码的 Python SDK 按状态码决定是否重试 | 不可重试的奖励错误必须让作业以 REWARD_FAILED 失败，不能当作奖励 0，也不能陷入重试循环；QUOTA_EXCEEDED 和 RATE_LIMITED 同为 HTTP 429，只靠响应体里的标志区分。 | REQ-X3-RWD-004、REQ-X3-JOB-006、REQ-X3-SDK-003 | X3-JOB-001、X3-TEN-003、X3-SDK-001 |
| X3-TRAP-13 | 单位与编码；跨语言与跨运行时语义 | `rlrt.reward` 的响应解码 | 奖励值是小端 binary32 的十六进制串；解析三位小数的显示串或颠倒字节序，都会改变位模式，进而改变轨迹。 | REQ-X3-RWD-001、REQ-X3-REP-001 | X3-RWD-001、X3-REP-001 |
| X3-TRAP-14 | 配置与命名 | `deploy.sh`、发布器的键布局 | 名称一律取自清单文件（inventory）和接口约定：租户的桶、每个租户的凭据、19 位的版本键、NodePort 30080 和 30090、角色标签、挂载路径。 | REQ-X3-DEP-002、REQ-X3-WSY-001、REQ-X3-TEN-002 | X3-DEP-001、X3-WSY-001、X3-TEN-002 |
| X3-TRAP-15 | 权重同步延迟 | 权重同步路径 | 发布、通知、分片下载和加载都会影响新鲜度。评分器测量发布后最后一次用更旧版本启动采样组的时间差。 | REQ-X3-WSY-003 | X3-WSY-002 |
| X3-TRAP-16 | 一致性语义 | 缓冲的持久性与去重 | 已确认的样本组必须恰好被消费一次，或被明确丢弃；没有去重的至少一次重投，或控制面重启后悄悄丢失，都违反这一条。 | REQ-X3-EXO-004、REQ-X3-STL-002 | X3-STL-001、X3-STL-004、X3-STL-005 |
| X3-TRAP-17 | 生命周期与顺序 | 版本的垃圾回收 | 仍在陈旧度窗口内的版本，或被保留的检查点引用的版本，在有加载或 Generate 请求使用时不得被回收。 | REQ-X3-WSY-004 | X3-WSY-001、X3-API-001 |
| X3-TRAP-18 | 版本与兼容 | `codebase/sdk/`、`codebase/cli/rlpostctl.py` | 起始代码的 SDK 和命令行工具按 v0 草案编写，缺少 v1 的命令、错误表和 int64 处理，必须改到 v1 约定。 | REQ-X3-SDK-001、REQ-X3-CLI-001、REQ-X3-SDK-004 | X3-SDK-001、X3-SDK-002 |
| X3-TRAP-19 | 动态陈旧度与恢复 | `platform-api.md`、预取派发和检查点恢复 | 把新上限追溯到旧批次会使历史权重分叉。仅从旧检查点读取决定则会复活两条已丢弃的记录。 | REQ-X3-STL-005、REQ-X3-STL-006 | X3-STL-004、X3-STL-005 |
| X3-TRAP-20 | 奖励与计费 | `reward.md`、奖励客户端和用量统计 | 已计费但断连的预取重试必须复用原键。收紧后重采用新版本键，原消费仍计入用量。 | REQ-X3-STL-006 | X3-STL-005 |

另有一条不算缺陷的说明（X3-DEBT-NOISE）：`codebase/platform`、`codebase/rlrt` 和 `deploy.sh` 按设计完全没有实现，`deploy.sh` 与 `build.sh all` 以状态 2 退出。这是题目本身，不是埋设的缺陷。
