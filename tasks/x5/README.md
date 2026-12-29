# X5：AI 平台的双区域容灾

本题使用 [`binary-v3` 和 `paired-v2`](../../docs/scoring.md)，评分配置见 [task.toml](task.toml)。

## 题目

参赛模型要从一棵几乎只有接口和起步代码的起始树出发，实现 Twinlake 平台在东、西两个区域的完整容灾方案。
内容包括区域内的对象与检查点存储、跨区域异步复制、模型注册表、可随区域迁移的两进程训练、基于 SimAccel
模拟加速器的推理与全局流量管理、全局用量账本与配额，以及由见证服务裁决的切换、故障转移和回切。见证服务
（witness）是评测方在第三地运行的租约服务，由它决定哪个区域是主区域。提交还要包含可观测性、Python 与
TypeScript 两个 SDK、运维命令行 `drctl` 和三份可执行的运维手册。`environment/app/task/requirements.json`
列出 68 条要求，其中 64 条必须满足（MUST），4 条为建议（SHOULD）。预算是 48 小时和 4.8 亿个新 token。

## 目录

| 路径 | 内容 |
| --- | --- |
| `instruction.md` | 交给模型的题面，仓库中只有这一份。 |
| `task.toml` | 题目元数据：预算、评分 profile、评分主机条件。 |
| `environment/Dockerfile` | 模型工作环境的镜像配方：已发布的工具链镜像，加上放在 `/app` 的起始树。 |
| `environment/app/` | 起始树，共 91 个文件。`task/` 是规格、要求、接口卡片、负载生成器、故障计划和拓扑。`codebase/` 是 `drctl`（Go）和两个 SDK 的起步代码、开发用的见证与广域网工具、不可修改的训练负载 `codebase/workload/`、空的训练库骨架 `codebase/idtrain.py` 和平台占位目录。`deploy/` 是 kind 配置和清单模板，`tests/` 是公开的契约测试。`STATUS.yaml` 是把每条要求都列为 `not_done` 的自评骨架，题面要求模型改写它。 |
| `solution/` | 参考答案。`solve.sh` 把 `solution/app/` 的 32 个文件复制到起始树上：12 个替换起始树的同名文件，20 个是新增文件（平台的 13 个模块、`deploy/Platform.Dockerfile`、`deploy/lifecycle.py`、`codebase/train_bootstrap.py`、一个 TypeScript 声明文件和三份运维手册）。参考答案不删除起始树的文件，所以没有 `deleted.txt`。参考答案没有改写 `STATUS.yaml`。 |
| `tests/test.sh` | 按[评分规则](../../docs/scoring.md)给一份提交评分；不带 `--submission` 时给内置参考答案评分。 |
| `tests/run`、`tests/regional.py` | 评分程序的入口。`run` 只负责启动 `regional.py`，后者启动容器、驱动各个用例并汇总结果。 |
| `tests/` 下其余的 `.py` 和 `clock_offset.c` | `regional.py` 的辅助模块：`simaccel.py`（模拟器设备、二进制摘要、独立的推理重算）、`training_runtime.py`（训练进程的调度）、`operator_drill.py`（执行运维手册）、`serving_capture.py`（推理请求）、`tenant_scope.py`（租户隔离探针）、`local_sandbox.py`（本地检查的沙箱）、`native_reducer.py`（把采集到的观测交给判据函数）、`failback_policy.py`、`upgrade_observer.py`、`docker_placement.py`、`docker_lifecycle.py`（只在单机评分中使用的判据）、`case_steps.py`（各项检查依赖用例的哪些步骤），以及用于调整区域实时时钟的 `clock_offset.c`。 |
| `tests/toolkit/` | 评测方自己的设施和探针：见证服务、可切断的广域网代理、OTLP 接收器、流量生成器、对象、注册表和复制格式探针、权重与数据的预置、指针扫描、训练观测和 HTTP 采集。 |
| `tests/native/` | 原生评分器。`grader.py` 是入口，`checks.json` 把 56 项检查各对应到一个判据函数，判据在 `dr.py`、`replication.py`、`serving.py`、`telemetry.py`、`training.py`、`ledger.py`、`quota_rebalance.py`、`platform_checks.py` 中，本地检查在 `local_checks.py`、`sdk_harness.py`、`cli_harness.py` 中。`operator_rehearsal.py` 执行提交的 `selftest.sh`、完整的 `build.sh` 和 `deploy.sh`，`operator_host.py` 为它模拟容器引擎和两个集群。`plan.json` 是各用例族的参数范围。`replay.py`、`ckpt_digest.py`、`oracle_tokens.py` 独立重算训练轨迹、检查点状态和推理输出。`DRIVER.md` 说明判据读取的各类观测记录和各用例族的实际步骤。 |
| `tests/profile.json`、`tests/release.json` | profile 声明种子、容器角色、检查项和评分读取的任务目录以外的路径；`release.json` 记录本题用到的已发布镜像、资产和 `profile.json` 的摘要。 |

起始树自带两个可以直接运行的入口：`./build.sh --clients-only` 构建两个 SDK 的被测程序和 `drctl`，需要
`python3`、`node`、`tsc` 和 `go`；`python3 -B tests/junit_runner.py --junit <文件>` 运行公开的契约测试。

## 评分方式

### 入口

`tests/test.sh --out DIR [--submission DIR]` 调用 `grader/grade --task X5`，后者默认启动本地评分镜像。先在仓库根目录运行 `tools/image/build --worktree X5`。
评分镜像里的启动器按 `tests/release.json` 的摘要拉取工具链镜像和资产镜像，
核对镜像 ID，给工具链镜像加上 `tags` 所列的本地标签，把资产镜像解包到输出目录旁边，并设置两个环境变量：
`CB_X5_TRAINING` 指向解包后的顶层目录，`CB_X5_SIMULATOR` 指向其中的 `kit`。随后监督程序运行
`tests/run --repo <检出目录> --out <输出目录> [--submission <提交目录>]`。

没有 `--submission` 时评分的是内置参考答案：`regional.py` 把 `environment/app` 复制到 `<输出目录>/reference`，
再对它执行 `solution/solve.sh`。这棵树必须放在输出目录下，因为各个容器要从主机挂载它，而任务目录在一次评分
期间不能有任何改动（监督程序在评分前后各算一次任务目录的摘要）。

### 准备

第 1 至 3 步在接触提交之前完成，还要求输出目录所在文件系统至少有 15 GiB 空闲、处理器支持 AVX2。任何一项不满足时
评分不开始，不产生成绩：`regional.py` 以退出码 3 结束，最后一行输出写明缺什么，不写 `result.json`。

1. 核对工具链镜像：按本地标签找到镜像，镜像 ID 必须等于 `regional.py` 中固定的
   `sha256:abd627d7…`。环境变量 `CB_X5_BASE` 可以换一个标签名，但镜像 ID 仍须相同。
2. 在一个没有网络的容器里把 `clock_offset.c` 编译成共享库。平台容器预加载它，评分程序改写一个文件就能让
   某个区域的实时时钟偏移若干毫秒，单调时钟和主机时钟不受影响。
3. 核对资产：`kit` 中四个模拟器文件的 SHA-256 必须等于 `simaccel.py` 中固定的值；`runtime-lock.json`
   必须是 CPython 3.13.16、Torch 2.14.1+cpu、NumPy 2.5.5、safetensors 0.8.0、指令集 x86-64-v3，语料清单摘要
   为 `d63b07ca…`。
4. 构建平台镜像：以提交的 `codebase/platform` 为构建上下文、`deploy/Platform.Dockerfile` 为配方，
   `PLATFORM_BASE` 设为工具链镜像，构建时没有网络，时限 1200 秒。构建失败或超时时 X5-DEP-001 失败，其余需要平台的
   检查没有观测，都不得分；本地检查照常进行。

### 本地检查

评分程序在离线容器 `clients-evaluator` 里运行 `local_sandbox.py`，它调用原生评分器的
`grader.py`，只做 10 项本地检查：在提交的干净副本上离线执行 `build.sh --clients-only`（X5-BLD-001），核对
`codebase/workload/` 与评测方副本逐字节相同（X5-IMM-001），让两个 SDK 的被测程序面对模拟两个区域的脚本
服务器（X5-SDK-001 至 005），让构建出的 `drctl` 面对脚本化的管理接口（X5-OPS-001、X5-OPS-004），并检查
三份运维手册是否符合模式（X5-OPS-002）。构建脚本、SDK 被测程序和 `drctl` 在独立的 `clients-participant` 容器中以 UID 12345 运行。
两侧共享离线回环和临时工作卷，评分源码和结果目录只挂到评分端。环境变量经过清理，有各自的 HOME 和临时目录，有超时，超时后
整个进程组被终止。构建需要的 `bash`、`python3`、`node`、`tsc` 和 `go` 由工具链镜像提供。构建出的 `drctl`
被取出，供后面的手册演练使用。

本地检查之后，同一个容器用 `operator_rehearsal.py` 在提交副本里依次执行 `selftest.sh --out`、完整的 `build.sh`，以及
`deploy.sh` 的 `up`、`status`、`upgrade --region west`、`status`、两次 `down` 和再一次 `up`。`docker`、`podman`、`kind` 和 `kubectl`
是 `operator_host.py` 的客户端：它在内存里保存镜像、两个集群及其对象，按对象是否齐备决定 Pod 何时就绪，并在回环地址上回答
NodePort 的就绪、状态和复制格式请求，不启动任何容器。可用的命令、时限和要求写在
`environment/app/task/interfaces/deploy.md` 第 7.8 节，不支持的命令以退出码 1 拒绝。各部分的结果写在
`native-local/scripts.json`，由 `regional.py` 并入检查：`selftest.sh` 归 X5-BLD-001，`build.sh`、`up`、`status` 和 `down` 归
X5-DEP-001，部署出的 Pod 和存储卷声明归 X5-DEP-002，`upgrade` 归 X5-VER-001。脚本失败或没有观测到只降低所属检查的结论，
明细在该检查的 `scripts` 字段。`STATUS.yaml` 的格式由 `regional.py` 检查，归 X5-BLD-001，其中的自评不作为任何证据。

### 用例与容器角色

用例族有五个：`steady`（主区域不变，其间注入设备故障、复制链路限速、96 秒的复制链路切断和一次平台容器停止）、
`switchover`（计划切换）、`regionloss`（主区域被整体冻结）、`partition`（先是纯广域网分区，随后主区域与
广域网和见证服务都被隔离）和 `upgrade`（在线升级复制格式）。一个用例是一个用例族与一个种子的组合。各用例族统一使用种子 11，写在
`tests/profile.json`、`tests/native/plan.json` 和 `tests/native/checks.json` 中，因此完整评分有 5 个用例。
种子决定负载内容、复制链路的往返时延（34 + 种子 mod 13 毫秒，种子 11 为 45 毫秒），以及从 `plan.json` 的范围里
抽出的参数：时钟偏移和跳变、`steady` 的限速时长与设备故障的种类和时长、`switchover` 的切换步数、`regionloss` 的
兜底步数、`partition` 的分区时长与配额探测参数、`upgrade` 的升级时刻和用例时长。各项操作依次进行，没有固定的开始
时刻，`plan.json` 中的其余范围只参与抽取，不影响执行。`tests/native/DRIVER.md` 第 5 节逐族列出实际步骤。

每个用例新建三个内部网桥：东区一个、西区一个，另一个供见证服务和广域网代理使用。广域网代理同时接入三个
网桥，是两个区域之间以及区域到见证服务的唯一通路。容器都去掉全部权能，限制 2 个 CPU、2 GiB 内存和 384 个
进程。本地检查时，评分端保留工作区权限管理能力，提交端的启动器保留降权和进程控制能力。profile 声明 19 个角色。

| 角色 | 容器 |
| --- | --- |
| `east-platform`、`west-platform` | 提交的平台镜像，每个区域一个，只读根文件系统，挂载本区域的配置、区域日志（journal）目录、设备数据目录和设备的公开套接字。 |
| `east-platform-replacement` | `steady` 中停掉东区平台容器后，用同一份区域日志和备用设备启动的替代容器。 |
| `east-device`、`west-device`、`east-device-backup`、`west-device-backup` | 资产镜像里的 `simaccel-daemon`，不接入任何网络；管理套接字、盐值和事件日志只留给评测方。 |
| `witness`、`wan` | `toolkit/witness.py` 和 `toolkit/wan.py`。 |
| `east-otlp`、`west-otlp` | `toolkit/otlp.py`，接收平台导出的遥测数据。 |
| `east-worker-0`、`east-worker-1`、`west-worker-0`、`west-worker-1` | 训练进程。平台向本区域的 Kubernetes 接口申请 Pod、Service 和 Secret；这个接口由评分程序在网桥的网关地址上提供（`training_runtime.py`），它把请求变成容器。每个容器先运行提交的 `codebase/train_bootstrap.py`，再用冻结的训练运行时执行评测方副本中的 `train.py`。 |
| `operator` | 用构建出的 `drctl` 逐条执行提交的运维手册，请求经评分程序的转发器记录后到达平台。 |
| `oracle` | 用模拟器的独立实现和本次用例的盐值算出设备启动时要核对的校验值。推理输出的独立重算在用例结束后与判据一起进行。 |
| `clients-evaluator` | 本地检查的脚本服务和判分。 |
| `clients-participant` | 客户端构建、SDK 和命令行工具。 |

评分程序的负载、探针和采样线程在容器之外运行，所有时刻取自评测方的单调时钟。用例结束后，另一个没有网络的
容器运行 `native_reducer.py`，把这个用例采集到的观测交给 `tests/native/` 的判据函数。原始采集打包为
`<用例族>-<种子>.tar.gz`（不含设备权重、区域日志的数据块缓存和训练进程本地的语料与恢复张量）。计算归档摘要后，
评分程序清理原始目录。若只读训练目录妨碍删除，则仅通过该目录的文件描述符恢复所有者权限后重试。
清理失败会写入对应的用例记录，保留其归档和已有判据结果，其余用例继续汇总。

`steady` 按计划发布 768 MiB 的 `sim-3b-v2`，以 4 MB/s 限流 150 至 180 秒，时长由种子决定。
这为滞后超过 RPO 上限一半、连续维持 30 秒、等待告警的 60 秒期限以及后续轮询留出时间。
每个权重文件之后的标记都从确认起独立轮询，恢复带宽后继续直到可见或超时。
判据用标记实测滞后判断告警条件是否持续成立，并要求在期限后实际读到该区域的告警接口。
如果同一批标记已有部分可见，其余仍在轮询，西区告警采样先等当前轮结束，最多等待原定的 200 毫秒，
并从下次休眠中扣除这段时间。判据仍按实际发送时间检查全部告警响应，标记证据无法区分的情况保留为 `INCONCLUSIVE`。
限流期间连续对主区域做别名交换，用次区域的轮询独立测量延迟，避免一条迟到的别名更新中断其余检查。
切换期间分别调度推理和写入，限制并发数，仍按实际请求数检查覆盖。
计划切换期间，两区每秒各发起一次别名读取，慢请求不阻塞下一轮。周期轮询和指针扫描中的别名读取
都采用 `plan.json` 规定的 30 秒客户端期限。X5-SWO-003 按请求发出时刻选取窗口内的全部读取，
包括在窗口结束后才返回的响应。读取超时仍记为证据不足，已观测到的失败响应仍按原判据处理。

评分程序同时运行的用例数取决于主机：输出目录所在文件系统有 60 GiB 以上空闲时最多 3 个，30 GiB 以上时最多
2 个，否则 1 个；同时不超过可用逻辑 CPU 数除以 12 的整数部分，至少为 1。

### 检查项与结果

本题使用 `single-host-v1.8`，共 56 项检查，其中 52 项是必过项。4 项只作诊断：X5-OPS-004、X5-REP-005、X5-INF-005、X5-OBS-005。

| 前缀 | 项数 | 内容 |
| --- | ---: | --- |
| BLD、IMM | 2 | 离线构建；训练负载未被改动。 |
| SDK | 5 | 路由文档的获取与刷新、写入重定向、不确定结果的重试、推理的区域选择与故障转移、64 位整数和错误分类在两种语言中一致。 |
| OPS | 4 | `drctl` 的契约、手册的格式、手册演练的结果、演练的预演输出。 |
| DEP、OBJ | 4 | 部署生命周期、容器放置与隔离、对象接口、单个工作节点停止后的持久性。 |
| REP、REG | 7 | 复制时延、指针不悬空、一致前缀、分区后的追赶、控制记录不被大块传输饿死、注册表接口、别名历史。 |
| FEN、SWO、FOV、FBK | 13 | 写入确认与见证纪元的绑定、拒绝的确定性、纯广域网分区不引发转移、被取代区域的训练停止；计划切换的接口、RPO 与 RTO、连续性、训练随切换迁移；自动转移的 RPO 与 RTO、转移后的推理；冲突报告、冲突处置和回切。 |
| TRN | 3 | 检查点组与逐位一致的训练状态、恢复点的选择、转移后的训练轨迹。 |
| INF、BIL | 9 | 推理输出与独立重算一致、不提供本区域没有的版本、路由文档、设备故障时的转移、转发开销；用量恰好计一次、全局配额、余额、两轮分区之间的配额再分配。 |
| OBS、SEC、VER | 9 | 指标与状态、滞后指标的准确度、告警、跨区域追踪、仪表盘；复制凭据的范围、租户隔离；混合复制格式与升级、拒绝不支持的批次。 |

本地检查的结果取自本地检查这一步。其余 46 项检查各自列出适用的用例族（`checks.json` 的 `cases`）。
其中有一个种子已证实失败即 `FAIL`，所有适用用例族的全部种子都通过才 `PASS`，其余为
`INCONCLUSIVE`。没有通过的测试一律不得分，包括构建失败、超时和没有观测到；其他测试照常得分。

一个用例由若干步骤组成，每一步的结论写在归档的 `steps.jsonl` 中。步骤失败或没有完成时，用例继续执行不依赖它的步骤。
`case_steps.py` 列出每项检查需要哪些步骤：需要的步骤失败，该检查为 `FAIL`；步骤没有观测到，该检查为 `INCONCLUSIVE`；其他检查
只看自己的证据。例如 15 秒内没有得到完整的冲突列表时只有 X5-FBK-001 失败，后面的处置、收敛和回切照常进行。
评测方自己的服务没有启动时，整个用例重做一次。

适配器的总结论：有必过项为 `FAIL` 时是 `FAIL`，全部必过项通过时是 `PASS`，其余为 `INCONCLUSIVE`，退出码依次为 1、0、2。
`result.json` 总是列出全部 56 项。收到整次时限的 SIGTERM 时，适配器用已经得到的结论写出它，没有完成的检查为 `INCONCLUSIVE`。
提交目录中有离开该目录的符号链接、悬空链接、套接字或设备文件时不进行任何执行，X5-BLD-001 失败，其余检查没有观测。

`X5-SEC-002` 在两区分别用没有注册模型的 beta 请求 alpha 已注册的别名和不存在的别名。
若同一区域中 alpha 读取别名得到 200，beta 读取该别名得到 404，却能用它推理得到 200，
且 beta 请求不存在的别名得到 404，评分程序会保留这组完整 HTTP 观测。用例后来中止时，这项失败仍然成立；
适配器的总结论为 `INCONCLUSIVE` 时通过 `verified_failure` 把它交给监督程序。

### 同机性能比较

参考答案只判正确性。提交必须先通过所有功能要求，并在同一机器上达到参考答案各项性能的 95%。
`tests/performance.json` 声明指标、方向和对应的必过检查。`tests/x5_performance.py` 只从覆盖完整的评测记录
取数，写入 `result.json` 的 `performance_metrics`。上层评分程序对耗时要求
`提交耗时 × 0.95 ≤ 参考耗时`，对成功率要求 `提交成功率 ≥ 参考成功率 × 0.95`。每项按适用用例取最差值。
缺失、重复或无效的观测不会补零。评测设施超时导致的观测缺失记为无结论。

耗时以秒计，覆盖客户端构建、SDK 重试等待、两次部署启动、标记复制和分区追赶、写入间隙、计划切换与回切、运行手册演练、
自动转移、训练恢复、追踪导出、升级协商及拒绝异常批次后的恢复。推理成功率按各故障或切换窗口分别测量，
每个窗口仍须有成功响应。转发开销和大块传输期间的别名延迟只作诊断。租约、纪元、RPO、配额、对账、
路由和告警状态、请求身份、采样窗口及最小覆盖要求保持不变。

`result.json` 的 `performance_diagnostics` 单列实际平台镜像构建和发压覆盖情况，不计分。
常规构建沿用引擎默认缓存，失败时不报可比耗时，bootstrap 没有镜像构建观测。
区域丢失时，以第一次 WAN 切断的代理时间为零点，在第 31 秒启动 320 次推理请求，独立于晋升及数据核验。
仍按实际发出时间核对第 30 至 150 秒窗口，覆盖要求仍为至少 300 个样本。记录窗口内外数量、
首末发送时间、无路由及无可用目标的请求数。切换和回切另记整段发压计划量、发送量、并发饱和与路由缺口。
这些诊断数不替代原始窗口内的成功率和样本计数。

若要单独比较平台镜像构建耗时，在准备好的独占 X5 评测机上执行
`python3 -B tests/platform_build_trial.py --out NEW_OUT --submission DIR`。缺省提交目录时用参考答案自比。
`--candidate-first` 可交换顺序。两次实际构建使用同一冻结底图、`--network=none --pull=false --no-cache`，
为 BuildKit 缓存挂载指定独立命名空间，核对成品的底层镜像层，仅移除试验自己的临时标签。
该设置不清理主机页缓存。每次构建的日志和用时保存在独立目录及 `platform-build-trial.json`，
任一侧构建或校验失败不计算耗时比。此试验不检查服务能否启动，也不写正式成绩。

输出目录中，`result.json` 是结论，`case-summary.json` 逐用例列出观测状态和归档的摘要，`native-local.json` 和
`native-local/` 是本地检查的结果与日志，`runtime.json` 和 `platform-build.log` 来自准备步骤，`reference/` 是
组装出的内置参考答案（只在没有 `--submission` 时存在）。运行中的错误写在 `driver-error.log` 中，提交目录不合格的原因写在
`submission-tree.log` 中。

`regional.py` 有三个不公开的开发选项 `--bootstrap`、`--regional-only` 和 `--family`。带 `--bootstrap` 的运行
只用第一个种子，不构建平台镜像，结果总是 `INCONCLUSIVE`，不能用来评分。

### 单机评分特有的判据

题面要求交付面向两个 kind 集群的 `deploy.sh` 和完整的 `build.sh`。这两个脚本在模拟的集群上执行（见“本地检查”），平台的行为
则在上面的容器里观测。参与者看到的单机约定写在 `environment/app/task/interfaces/deploy.md` 第 7 节。下列检查使用
`tests/` 下的判据：

- X5-DEP-001 用 `docker_lifecycle.py`：构建是评分程序自己的 `docker build`，启动、状态、两次停止和重新启动是评分
  程序自己的容器操作，`docker_commands` 中的记录和退出码由评分程序在操作成功后写入。提交的 `build.sh` 和 `deploy.sh` 的退出码、
  端点文档、状态文档和残留对象由 `operator_rehearsal.py` 核对，两部分都成立才通过。
  判据要求重新启动后是两个新的平台容器，并在 30 秒内每秒读一次带认证的 `/readyz`，其间容器不得重启。`upgrade`
  用例只核对升级和两次停止。
- X5-DEP-002 用 `docker_placement.py`：查看平台与训练容器的实际状态，要求有 CPU 和内存上限、不共享主机的
  网络、进程和 IPC 命名空间、只读根文件系统、不挂载容器运行时套接字，东西两区的网桥不相交，广域网代理是
  唯一的公共通路，并且两条复制链路上都观测到成功的连接。每条角色记录按容器 ID 和角色标签与容器对应。已经
  退出的容器没有进程号，只要它确实启动过，其记录仍被接受。
- X5-FBK-003 和 X5-OPS-003 在 `regionloss` 用例中先经过 `failback_policy.py`。回切不得丢失任何已确认的写入，
  但冲突处置之后，被丢弃的版本和以新版本号重新写入的版本不能再按原版本号要求。判据把每个被处置的版本与转移时的
  快照、冲突标识以及带认证的处置请求和响应逐一对应，只把这些版本从回切义务中去掉。冲突列表是否完整、处置是否生效由
  X5-FBK-001 和 X5-FBK-002 判定。原判据的结论同时保留在结果的 `pinned_native` 字段中。
- X5-VER-001 在 `upgrade` 用例中除原判据外还要通过 `upgrade_observer.py`：升级通过原子替换西区的配置文件
  触发，时刻取种子决定的 60 至 75 秒之间。根据每区首次报告格式 2 的成功响应测量协商耗时。
  两区都必须到达格式 2 且不回退。保留替换后 120 秒和升级负载结束后 180 秒的后续观测，缺失则为 `INCONCLUSIVE`。
- X5-OBJ-002 的工作节点停止演练：停掉东区平台容器，用同一份区域日志和备用设备启动替代容器，读取 12 个已
  确认的对象，原容器恢复后再读一次。
- 训练作业用 24 步、每 4 步一个检查点、保留 3 组，两个进程用 CPU 上的 Gloo 后端。

### 判据说明

下列判据对评测方自身的采样不确定性做了三值处理：轮询只能把一个事件夹在两次读数之间，只有证据允许的每个
取值都满足要求才通过，只有没有任何取值能满足要求才失败，其余为 `INCONCLUSIVE`。

| 检查 | 模块 | 判定方式 |
| --- | --- | --- |
| X5-REP-001、X5-REP-004 | `native/replication.py` | 每个标记都须在次区域读到相同字节。核对原始 GET 的路径、区域与时钟，并检查首次可见前的 404 观测。按首次可见响应首字节与写入确认的时差测量最大值和第 95 百分位，分区追赶按恢复至最后一个标记可见的间隔计。 |
| X5-REP-002 | `native/replication.py` | 一次扫描先列出指针，再读取引用对象。采集超时为 `INCONCLUSIVE`。如果读到对象缺失，且随后发出的列表仍含该指针，判定悬空引用。否则可能是冲突处置中同时删除了指针和对象，记为 `INCONCLUSIVE`。 |
| X5-REG-002 | `native/replication.py` | 别名属于租户，别名历史按（租户，别名）区分。读到的值必须对应同一租户的一次已确认更新。 |
| X5-INF-001 | `native/serving.py` | 同一区域内用相同 `Idempotency-Key` 重放的请求应返回已保存的响应，不产生新的设备工作。重放与它的原请求绑定：租户、键和请求字节相同，服务区域、版本头和响应体相同，并且原请求在重放发出前已经完成；设备记录的各项条件对原请求检查。 |
| X5-INF-002 | `native/serving.py` | 独立按租户、服务区和别名采集带认证的 GET。用请求发出前 10 秒至响应结束的观测核对实际服务版本，同时验证身份与请求体。窗口用于版本证据关联。缺少同租户同区观测为 `INCONCLUSIVE`，版本不匹配为 `FAIL`。 |
| X5-OBS-002 | `native/telemetry.py` | 一次抓取时的实际滞后是尚未在次区域可见的最早标记的年龄；标记的区间给出证据允许的一组滞后值，没有可见性读数的标记视为可能仍未可见。抓取值与每个允许值的偏差都超过 max(5 秒, 50%)，或不足 95% 的抓取落在某个允许值的 max(1.5 秒, 25%) 之内，则失败。通过要求每次抓取与每个允许值的偏差都在 max(5 秒, 50%) 之内，并且 95% 的抓取与每个允许值的偏差都在 max(1.5 秒, 25%) 之内。限速阶段的标记可能在同一个 200 毫秒轮询间隔内全部变为可见，此时允许值同时包含 0 和超过 150 秒的滞后，没有任何指标值能同时满足 50% 的界限；这样的抓取记为 `unmeasurable`，每个用例允许一次，出现第二次则为 `INCONCLUSIVE`。 |
| X5-OBS-003 | `native/telemetry.py` | `GeoReplicationLagHigh`：按最小允许滞后得到确定成立的条件窗口，按最大允许滞后得到可能成立的窗口。确定窗口开始 60 秒后必须列出告警；只有可能窗口覆盖时缺少告警为 `INCONCLUSIVE`；告警只能出现在可能窗口之前 30 秒到之后 120 秒之间；用例结束时仍未关闭的窗口同样判定。`GeoPeerUnreachable`：必须触发；被冻结或被隔离的区域自己列出这个告警不算错。`GeoConflictsPending`：从第一次读到冲突的列表之后 60 秒起，到最后一个处置请求发出为止，两个区域都必须列出；从旧主区域重新加入到最后一个处置响应之后 120 秒之间允许列出。 |

评分程序的下列做法决定了若干检查实际观测到什么：

- 每个用例族都在两个区域的 `/readyz` 就绪之后才开始观测，这对应题面中 `deploy.sh up` 返回的时刻。
- 分区期间，计费重试和配额探测与每秒四次的写入同时进行，写入不暂停（X5-FEN-003 观测写入间隙）。
- X5-BIL-004 在 `partition` 中使用独立租户和两区都有的 `chat-small@1`。两个区域之间的复制、API 和管理通道
  全部双向切断，首轮见证仍可达。一个区域执行 40 次，另一个执行 20 次。两边有 D 对幂等键和请求体相同、
  请求 ID 不同的调用，D 为 4、6 或 8。提示中的单字节字母与数字交替，每次只生成一个 token，该租户的配额恰好够
  100 次。恢复 60 秒后两区应各自报告 60−D 笔计费，预留归零。第二轮同时隔离东区的见证通道，西区接任主区域后，
  两边各执行 (40+D)/2 次，全部完成后每边再发两个新键。四次超额请求均须明确返回 429，任何设备都不得开序列。
  东区重连 60 秒后，两区均应报告恰好 100 笔计费，至少 30 秒后再次读取。原有单区 90% 利用率和并发封顶检查保留。
- `tests/native/quota_rebalance.py` 根据代理日志和见证授权记录确认两段故障及换主时刻，绑定请求原文、请求标签、本地设备
  序列和独立重算的输出，再按不同幂等键核对用量、预留和精确余额。每轮从恢复后第 60 秒开始采集六次 GET，给采集端
  15 秒发完请求。缺少采样或无法证明通道隔离时记为 `INCONCLUSIVE`。`tests/test_quota_rebalance.py` 覆盖正常轨迹、
  单侧拒绝、重复扣款、错误拒绝、残留预留、设备记录和采样缺失等情况。
- `regionloss` 的回切演练在区域日志确认切换前的标记之后才开始；探测流量在回切请求被接受之后才开始，
  不会破坏“已完全追平”这一前提。最后的用量、余额和配额读数取在最后一次推理流量之后 30 秒和再过 31 秒。
- `regionloss` 中每 5 秒一次的告警采样同时读取两个区域的 `GET /geo/v1/conflicts`，X5-OBS-003 以最早读到冲突的
  那次读数作为 `GeoConflictsPending` 的起点。
- `switchover` 中按手册切回时，写入和推理负载与接口切换时相同，X5-OPS-003 量到的写入间隙才是切换本身的。
- `steady` 中设备故障的结束时刻取评分程序开始解除故障的时刻。X5-INF-004 以它结束故障窗口，并从它之后 60 秒起检查
  恢复后的流量份额；X5-INF-003 以它结束“路由文档必须把故障区域标为不可服务”的窗口，并要求该区域在它之后 75 秒起
  签发的最后一份路由文档把自己重新标为可服务。
- 监听端口探针跳过只绑定回环地址的套接字。其余端口对不带凭据的请求以 HTTP 或 HTTPS 答 401 或 403，或者要求 TLS 客户端
  证书，都算拒绝（X5-SEC-002）。探针自己的 300 毫秒期限到点时重试一次。
- X5-SWO-002 和 X5-FOV-001 除对象外还核对已确认的别名和模型版本在新主区域的快照中存在。X5-SDK-005 覆盖
  `geo-api.md` 第 2 节的全部 21 个错误码，并核对每个错误的发送次数。
- 租户隔离探针中，显式指定他人租户的请求用 `tenant` 查询参数和另一个本用例的凭据发出。

### 镜像与资产

| 名称（`tests/release.json`） | 内容与用途 |
| --- | --- |
| `toolchain-abd627d7` | 工具链镜像，带离线的 Go、Node、TypeScript、Python 和 SimAccel 客户端库。本地检查在其中构建提交，平台镜像以它为基础，评测方的容器和训练进程也从它启动。`environment/Dockerfile` 用的是同一个镜像。 |
| `x5-assets-v1-20261204-dce929ba` | 资产镜像。顶层是训练用的目录：CPython 3.13.16 的安装前缀 `cpython-3.13.16-linux-x86_64-gnu`、`venv`、`runtime-lock.json` 和语料 `corpus-v1`（`manifest.json`、`train.bin`、`eval.bin`、`tokenizer.json`）。`kit` 下是四个模拟器文件：`simaccel-daemon`、`simaccel-control`、`libsimaccel.so`、`libsimtok.so`。 |

`venv` 的配置记录了解释器前缀的绝对位置（由 `pyvenv.cfg` 中的 `home` 字段指定），评分程序在容器内把
前缀挂载到那个位置、把 `venv` 挂载到它在主机上的路径，所以解包目录可以在主机的任何位置。语料与 F3 题目使用
的相同，清单 `manifest.json` 的 SHA-256 是
`d63b07cad7ed32b7722dbe5d5ded9874d66882bc4315b806b7f4902156185df7`；`shared/corpus` 下是重建该语料的配方，
评分时不读取。模拟器的独立重算还读取 `shared/simaccel` 中的三处源码：`oracle/simaccel_oracle`、
`simtok/python` 和 `simtok/vocab`，它们列在 `profile.json` 的 `inputs` 中。

### 主机条件

- 能运行 `grader/grade` 的 Docker 主机，处理器支持 x86-64-v3（AVX2）。
- 三个用例同时运行需要 36 个可用逻辑 CPU，并且用例开始运行时输出目录所在的文件系统仍有 60 GiB 空闲。
  评分镜像把镜像内的检出复制到输出目录旁边，启动器也把资产镜像解包在那里；评分程序读取空闲空间时，这两
  部分已经占用了同一个文件系统，所以评分开始前这个文件系统要有 80 GiB 空闲。条件不足时评分程序自动减少并行数。
- 原始采集包含大量小文件，输出目录所在文件系统还需要约一百万个空闲 inode。输出目录可以放在 tmpfs 上。

## 埋设的缺陷

本题是综合题，起始树里没有预先埋入的代码缺陷。下面是从零实现平台时容易落入的 18 个集成陷阱，以及能发现
它们的检查。位置一栏的路径相对于起始树。

| 陷阱 | 位置 | 内容 | 检查 |
| --- | --- | --- | --- |
| pointer-before-blob | `task/interfaces/replication.md` 第 4 节，`geo-api.md` 第 4 至 6 节 | 注册表版本、别名和检查点记录比它们引用的权重与检查点数据复制得快；按日志顺序应用会在次区域和转移之后出现悬空引用。 | X5-REP-002、X5-FOV-001、X5-INF-002 |
| lag-vs-checkpoint-usability | `task/interfaces/training.md` 第 3、4 节 | 主区域最新提交的一代检查点在失效时往往还没有完整到达次区域；从它恢复、从第 0 步重来或退回更早的一代，都会破坏延续性或浪费进度。 | X5-TRN-002、X5-TRN-003 |
| retention-deletes-only-complete-replica | `task/interfaces/training.md` 第 3 节 | 在次区域按代号执行 `keep_last` 时把不完整的代也计入，结果删掉唯一完整的一代。 | X5-TRN-002 |
| generation-and-version-identity | `task/interfaces/training.md` 第 3 节，`geo-api.md` 第 5 节 | 代号或版本号取自各区域自己的计数器，转移后与旧主区域遗留的记录冲突。 | X5-TRN-001、X5-REG-001、X5-FBK-001 |
| fencing-token-and-thaw | `task/interfaces/dr-semantics.md` 第 2 节，`witness.md` | 被冻结的主区域恢复运行后带着过期的租约状态确认写入或发布检查点；租约在接收请求时检查而不是在提交点检查；旧的训练进程继续发布。 | X5-FEN-001、X5-FEN-004 |
| wan-partition-false-failover | `task/interfaces/dr-semantics.md` 第 4 节 | 只因联系不上对端、不经见证服务就提升为主区域，在纯广域网分区时造成双主或写入中断。 | X5-FEN-003 |
| sdk-route-caching | `codebase/sdk/python/twinlake/routes.py`，`codebase/sdk/typescript/src/routes.ts` | 路由文档被永久缓存、每次调用都重新获取，或被滞后区域返回的较低纪元的文档覆盖。 | X5-SDK-001、X5-INF-003 |
| billing-duplicates-across-regions | `task/interfaces/geo-api.md` 第 8 节 | 用相同 `Idempotency-Key` 在另一区域重试，或重新加入的区域重发账本事件，被重复计费；或者重新加入区域的用量被丢弃。 | X5-BIL-001、X5-SDK-003 |
| clock-skew | `task/interfaces/replication.md` 第 6 节，`dr-semantics.md` 第 2、5 节 | 租约到期、按实时时间后写者胜的冲突处理、用跨区域实时时间差计算的滞后，在 4.5 秒偏移和 2 秒跳变下出错。 | X5-FEN-001、X5-OBS-002、X5-FBK-001 |
| quota-double-count-and-escrow | `task/interfaces/geo-api.md` 第 8 节 | 每个区域各自按全额配额限制（分区时超支），或把复制来的用量再计一次（误报超额），首次对账后仍按最初额度分配，或换主时重复授予失联一侧尚可花费的额度。 | X5-BIL-002、X5-BIL-004 |
| cross-region-trace-propagation | `task/interfaces/observability.md` 第 4 节，`replication.md` 第 5 节 | 追踪上下文在复制边界和跨区域转发处丢失，或 span 被导出到错误的接收器。 | X5-OBS-004 |
| version-skew-between-regions | `task/interfaces/replication.md` 第 5 节，`geo-api.md` 第 7 节 | 格式 2 的发送方面对格式 1 的接收方，未知记录被静默丢弃；某区域提供了它的注册表和存储中还没有的模型版本。 | X5-VER-001、X5-VER-002、X5-INF-002 |
| int64-in-javascript-and-go | `codebase/sdk/typescript/src/wire.ts`，`codebase/drctl/api.go` | 超过 2^53 的纪元、计数器和余额经过 IEEE 754 浮点数（JavaScript 的数字、Go 按 float64 解码），比较和余额出错。 | X5-SDK-005、X5-SDK-001、X5-BIL-003、X5-OPS-001 |
| replication-credential-scoping | `task/interfaces/replication.md` 第 1 节，`deploy.md` 第 4 节 | 两个方向共用一个密钥，复制凭据被公开接口接受，或复制端口无需认证即可访问。 | X5-SEC-001、X5-SEC-002 |
| error-semantics-during-failover | `task/interfaces/geo-api.md` 第 2 节，`sdk.md` 第 4 节 | 切换过程中返回 500 或结果不确定的超时；确定性的拒绝事后却被应用；SDK 重试确定性错误，或遇到重定向就放弃。 | X5-FEN-002、X5-SWO-003、X5-SDK-002 |
| milliseconds-vs-seconds | `task/interfaces/sdk.md` 第 4 节 | 把 `Retry-After-Ms` 和 `ttl_ms` 当成秒（或当成 HTTP 的 `Retry-After`），等待时间差一千倍或变成忙等。 | X5-SDK-003 |
| slo-split-replication-and-forwarding | `task/interfaces/replication.md` 第 3 节 | 大块的权重和检查点传输饿死控制记录和标记；转发在广域网往返之上再增加时延。 | X5-REP-001、X5-REP-005、X5-INF-005 |
| conflict-detection-by-timestamp | `task/interfaces/dr-semantics.md` 第 5 节 | 旧主区域的分叉写入按实时时间后写者胜被合并，或被静默丢弃，而不是报告并处置。 | X5-FBK-001、X5-FBK-002 |

部署方面另有四种容易出现的缺口，由脚本的模拟执行发现：

| 缺口 | 位置 | 内容 | 检查 |
| --- | --- | --- | --- |
| 脚本没有实现 | `build.sh`、`deploy.sh` | 起始树中两个脚本以退出码 2 结束。 | X5-DEP-001 |
| 清理不完整 | `deploy.sh down` | 留下存储卷声明、Secret 等对象，或重复执行时报错。 | X5-DEP-001 |
| 放置或限额错误 | `deploy/` 中的清单 | 容器没有 CPU 或内存上限，Pod 共享主机命名空间，凭据写进 ConfigMap。 | X5-DEP-002 |
| 升级没有生效 | `deploy.sh upgrade` | 命令成功返回，但目标区域仍运行旧格式，或存储卷声明被重建。 | X5-VER-001 |

起始树的 `selftest.sh` 也以退出码 2 结束，X5-BLD-001 会因此失败。

## 参考答案的关键行为

- 参考答案在两区收到对端的完整日志、对端确认本租户的全部本地事件且没有已知在途预留后，按去重后的剩余额度
  平分本地可用 token。持有多余份额的一侧先把转出记录持久化，再由现有账本同步机制交付。健康时仍可按需借用份额。
- 设备上正在执行的 Step 超过期限时，平台把该设备视为不可服务，即使 `GetDeviceInfo` 在挂起故障期间仍报告
  READY；空闲设备定期收到一个带系统标记的短探测 Step；请求发现本地设备不可服务时被转发到另一区域
  （X5-INF-003、X5-INF-004）。
- 显式的 `tenant` 查询参数指向其他租户时请求被拒绝（X5-SEC-002）。
- 次区域的日志到达主区域在当前纪元公布的末端后，滞后报告为零（X5-OBS-002）。
- 对端心跳携带当前主区域未处置的冲突数，旧主区域用它填写 `twl_conflicts_open` 和 `GeoConflictsPending`
  （X5-OBS-003）。
- 计划切换开始排空时已经提交的写入会被确认，而不是在提交后的租约检查中以结果不确定的 `UNAVAILABLE` 回答
  （X5-SWO-003）。
