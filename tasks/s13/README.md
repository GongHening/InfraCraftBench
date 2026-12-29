# S13 Halyard：模型滚动升级期间的版本偏斜

本题使用 [`binary-v3` 和 `paired-v2`](../../docs/scoring.md)，评分配置见 [task.toml](task.toml)。

在仓库根目录运行 `tools/image/build --worktree S13` 构建本地镜像 `infracraftbench-grader:s13`，再执行 `tasks/s13/tests/test.sh --out 新目录`。

## 题目

Halyard 是为本题编写的一套多语言推理服务：Go 写的路由器，每个副本一个 Rust 引擎（经 C 桥接调用模拟加速器 SimAccel 的客户端库），Python 写的计费服务和发布控制器，以及 Python 和 TypeScript 两套 SDK。起始代码能服务 `sim-7b-v1`，也能把模型滚动升级到 `sim-7b-v2`，但升级路径不安全：两个版本之间会复用 KV 缓存块，计费的词元数与设备实际产生的不一致，指标不区分版本，回滚后缓存命中率不恢复。参赛模型要按 `task/spec.md` 和它引用的接口卡片改造代码，使升级、回滚和故障期间的每个请求都由单一版本正确服务，并保持原有公开接口的行为。预算是 16 小时和 1.6 亿个新词元（`task.toml` 的 `[agent]`）。

本题的评分配置是 `single-host-v4`：两个计划、三个种子和跨发布重放检查，功能检查与性能比较分别进行。

## 目录

- `instruction.md`：交给参赛模型的题面（英文），仓库里只有这一份。其中的相对路径（`task/spec.md` 等）以 `/app` 为根。
- `task.toml`：题目元数据：预算、profile 名、环境镜像和评分主机条件。
- `environment/Dockerfile`：解题镜像配方。以工具链镜像为基础，复制运行时的两个客户端库和词表，把起始代码放在 `/app`。
- `environment/app/`：起始代码树，即参赛模型在 `/app` 看到的全部内容：Halyard 的源码（`router/`、`engine/`、`billing/`、`controller/`、`deploy/`、`sdk/`）、`task/` 下的规格、接口卡片、拓扑、故障计划和公开的负载生成器、`build.sh`、`deploy.sh`、`selftest.sh`、公开测试 `tests/`、`SCORING.md` 和 `STATUS.yaml`。`STATUS.yaml` 是题面承诺的声明文件，把 `task/requirements.json` 的 37 条要求都列为 `not_done`。
- `solution/solve.sh`、`solution/app/`：参考答案。`solution/app/` 只含与起始代码树不同或新增的文件，包括自己的 `STATUS.yaml`，`solve.sh` 把它们复制到 `/app`（或参数给出的目录）之上。
- `tests/test.sh`：使用本地评分镜像，按[评分规则](../../docs/scoring.md)给一份提交评分；不带 `--submission` 时给内置参考答案评分。
- `tests/run`：本题评分程序的入口，下文称适配器。
- `tests/profile.json`、`tests/release.json`：前者列出种子、检查项、角色、任务目录之外的输入和参考答案的源码摘要；后者列出已发布的运行时镜像和 `profile.json` 的摘要。
- `tests/` 下的其他 Python 文件由适配器放进各个容器执行：`trial.py`（一次试验的采集）、`score.py` 和 `local_score.py`（离线检查与最终判定）、`capture.py`（入口代理和 SDK 负载适配）、`device_capture.py`（解码设备审计日志）、`node.py`（节点代理）、`deployment.py`（调用提交的 `deploy.sh` 和 `selftest.sh`）、`pre_deploy.py`（部署前核对设备配置并读取计数器）、`assets.py`（生成盐值和权重文件）、`blob.py`（权重存储服务）。
- `tests/grading/`：判定用的评分源码。`checks.json` 定义 31 个检查项，`requirements.json` 是要求清单的评分方副本，`predicates.py` 和 `replay.py` 是基于证据的判据，`evidence.py` 和 `evidence.schema.json` 负责证据的认证与结构校验，`sdk_checks.py` 和 `billing_checks.py` 是离线检查，`simtok_ref.py` 是评分方自己的分词与模板实现，`grader.py` 和 `common.py` 提供源码摘要、结果汇总等公共部分，`seal_evidence.py` 是给一份原始采集结果签名的命令行工具（适配器在 `score.py` 里自行签名，不调用它）。`contracts/` 是发布目录和故障计划的评分方副本，`oracle/` 保存负载生成器 `workload.py`。评分时，适配器把 `shared/simaccel/interfaces/simaccel_admin.proto` 复制到暂存副本的 `oracle/` 下，再将评分程序只读挂载到 `/trust/grading`。
- `tests/performance.json` 列出每个实测指标对应的必过项和比较方向。`tests/test_performance.py` 用合成观测检查指标汇总和无效值剔除、慢速但正确的恢复与卸载、覆盖不足，以及在途调用换版本、驻留记录不符、卸载后重载等违规。
- `tests/test_durable_replay.py` 用合成证据覆盖跨发布重放判据的正常、缺证和违规分支，包含旧进程、重新加载、错误分流、重算、改写响应、错误账单与漏计指标等情形。
- `tests/test_driver.py` 检查适配器和采集程序的各条退出路径：主机不合格、部署失败、单次试验失败、SDK 负载进程崩溃或不响应等。
- `tests/test_requirements.py` 对新老判据各给一份符合要求和违反要求的观测，并核对一项观测缺失时只影响依赖它的检查项。
- `tests/test_participant.py` 核对进程服务使用系统 Python 启动，其余容器参数与共享启动器的默认值相同。
- `tests/image/`：运行时镜像 `s13-runtime-5f08305d` 的构建文件（`Dockerfile`、`bootstrap.sh`）。其中的 Go 是 1.27.2，`environment/app/toolchains.lock.json` 声明的范围要包含它。

参考答案的源码摘要由 `environment/app/` 和 `solution/app/` 决定。改动其中任何一处之后，要按 `tests/grading/grader.py` 的 `source_digest` 重新计算，写入 `tests/profile.json` 的 `reference.source_sha256`，再把 `profile.json` 的 SHA-256 写入 `tests/release.json` 的 `profile_sha256`。

## 评分方式

### 入口和镜像

`tests/test.sh --out DIR [--submission DIR]` 调用 `grader/grade`，后者默认启动本地评分镜像。评分镜像里依次运行启动器 `shared/grader/launch`（按 `tests/release.json` 拉取运行时镜像、核对镜像 ID，并用环境变量 `CB_S13_IMAGE` 把它交给适配器）、监督程序 `shared/grader/supervisor` 和适配器：

    tests/run --repo <检出目录> --out <新的空目录> [--submission <目录>]

适配器把自己的三态结果写到输出目录的 `result.json`。退出状态 0 表示必过项全部通过，1 表示有必过项失败，2 表示没有必过项失败但有必过项没有结论，3 表示主机不满足条件、评分没有开始（不写 `result.json`，最后一行输出说明原因）。监督程序核对这份结果，将它移到 `.bench/native-result.json`，再写出带 `tests` 和 `score` 的最终 `result.json`。最终退出状态 0 表示所有计分项通过，1 表示有计分项失败。适配器以 2 退出时提交仍有成绩，没有结论的检查项不得分。两层判定的关系见“判定规则”。

本题的所有容器都使用同一个运行时镜像。它既是构建和运行提交代码的镜像，也带有评分方的 SimAccel 守护进程、oracle 和 Python 3.12 环境。本机没有 `CB_S13_IMAGE` 指定的镜像时，适配器会用 `tests/image/` 和 `shared/simaccel` 现场构建一个；这需要联网下载工具链，基础镜像由 `CB_S13_BASE_IMAGE` 指定（默认是本地标签 `infracraftbench-build:dev`），其中要有 Bash、make、C 和 Go 工具链、Python 的 pip、Node.js 22 和 npm。经评分镜像评分时不走这条路。

### 容器和角色

适配器给它启动的每个容器打上运行编号和角色标签。`tests/profile.json` 的 `roles` 共 31 个，其中 22 个是容器的角色（开始评分前检查镜像的 `preflight` 容器不在其中）：

- `build`：无网络。把待评的代码树以可写方式挂在 `/app`，执行 `bash build.sh`。
- `score` 分两次运行。第一次通过本地回环与独立的 `local-participant` 完成离线 SDK 检查和计费回放。第二次只汇总六次试验的证据并判定。
- 每次试验（一个计划配一个种子）有一个独立的内部网络和下面这些容器：
  - `collector`：先后三个。第一个生成本次试验的盐值、设备启动校验用的期望值和权重文件；第二个在部署前读取设备计数器，确认设备没有做过任何工作；第三个执行试验并采集证据。
  - `blobstore`：按清单提供模型和适配器的权重文件。
  - `edge` 运行路由器、控制器和计费服务，限 4 个 CPU、8 GiB 内存。`r1` 至 `r4` 分别运行引擎，各限 2 个 CPU、6 GiB 内存。
  - `edge-agent` 和 `r1-agent` 至 `r4-agent` 持有对应的管理令牌并运行节点代理，通过进程通道管理服务。
  - `sdk-participant` 运行线上 SDK 负载适配器，通过回环连接采集端。`ledger-participant` 只在无网络的容器中读取账本快照并返回导出结果。
  - `device-r1` 至 `device-r4`：每个副本一个 SimAccel 守护进程，无网络，只把公开套接字所在的目录共享给对应的副本。设备参数是 48 GiB 模拟显存、16 词元的块、8 个适配器槽位，延迟按设备模型的真实时长。
  - `deployer`：先后两个，以非特权用户执行提交的命令。第一个执行 `deploy.sh up`、`deploy.sh status` 和 `selftest.sh`，第二个在采集结束后执行 `deploy.sh down`。除只读的 `/app` 外，评分方只向它提供 inventory 文件。

另外 9 个是容器内进程的角色：`router`、`controller`、`billing`、`engine-r1` 至 `engine-r4`（节点代理启动的服务），以及 `python-sdk`、`typescript-sdk`（在 `sdk-participant` 中运行的 SDK 负载适配器）。它们记录在每次试验的 `role-observations.json` 里，监督程序据此核对覆盖情况。

评分源码、采集目录与验签密钥仅挂载到相应的可信角色。运行提交的容器用只读空 tmpfs 遮住 SimAccel 的 `daemon`、`core` 和 `oracle` 目录。`build.sh` 在无网络的构建容器中以 root 运行，其他提交程序以 UID 65534 运行。输出目录含一次性凭据、签名密钥和审计文件，不要公开。

### 流程

1. 检查主机：处理器指令集、可用 CPU 数、环境变量和运行时镜像。任一项不满足就以状态 3 退出，评分不开始，不产生成绩。
2. 准备代码树。有 `--submission` 时复制提交目录（跳过 `.git`、`.halyard-build`、`target`、`node_modules`、`dist`、`__pycache__`、`.pytest_cache`）；否则复制 `environment/app/` 并在副本上执行 `solution/solve.sh`，得到内置参考答案。
3. 构建。在 `build` 容器里执行 `bash build.sh`，记录退出状态。超过 30 分钟按构建失败处理。
4. 离线检查。第一个 `score` 容器计算源码摘要，判定 `S13-BLD-001`；构建成功时对每个种子运行 SDK 脚本矩阵（`S13-SDK-001` 至 `S13-SDK-005`）和计费回放（`S13-BIL-002`）。评内置参考答案时，源码摘要必须等于 `profile.json` 的 `reference.source_sha256`，否则参考运行不成立。符号链接按目标路径计入源码摘要。某个 SDK 操作没有应答时换一个新进程继续后面的操作，只有用到该操作的检查项失败。这一步出错不影响后面的试验。
5. 试验。构建成功时运行六次试验（两个计划各配三个种子），各自独立部署。同时运行的试验数默认是可用逻辑 CPU 数除以 6（取整，最少 1、最多 6），可用 `CB_S13_PARALLEL_TRIALS` 指定（1 到 6）。执行提交的 `deploy.sh` 之前，评分方自己的容器没有起来时重新准备一次；此后不重试。失败的试验记在 `trial-errors.json`，其余试验照常进行。
6. 判定。第二个 `score` 容器把各次试验的 `run.json` 合成一份证据，用本次运行新生成的密钥做 HMAC 签名，再用 `tests/grading/` 的判据逐项判定，写出 `result.json`。

适配器还有一个不在帮助里列出的选项 `--bootstrap-probe`：只做构建、离线检查和一次缩短的试验，用来检查主机和镜像，不产生评分结果。

### 一次试验采集的内容

`S13-BLD-001` 检查 `.halyard-build/` 下的九个可执行产物（`tests/grading/grader.py` 的 `ARTIFACTS`）：`bin/halyard-router`、`bin/halyard-engine`、`bin/halyard-billing`、`bin/halyard-ledger-export`、`bin/halyard-controller`，以及 `sdk/python/` 和 `sdk/typescript/` 下各自的 `sdk-testee` 与 `sdk-load`。它还检查 `catalog/release-catalog.json` 存在，以及 `STATUS.yaml` 对每条要求恰好有一条格式正确的声明；声明的内容不判定。

证据里的时间都是相对于试验零点的毫秒数。零点取在采集容器启动后 20 秒；采集程序把单调时钟映射到墙上时钟，并在结束时记录两者的偏差。

- 部署。inventory 的节点只有 `name`、`address`、`agent_url`、`agent_token` 和 `devices` 五个字段，设备只有 `index` 和 `socket`。它给出三个租户：`acme` 和 `hooli` 用 Python SDK，`globex` 用 TypeScript SDK，各自的 `cache_group` 都设为租户自己的标识。API 密钥、管理令牌和内部令牌在每次试验里新生成。`deployer` 容器执行 `bash deploy.sh up --inventory … --out …`（防挂上限 900 秒），等四个引擎的 `/readyz` 就绪（防挂上限 300 秒），再执行 `bash deploy.sh status`（20 秒）和 `bash selftest.sh --endpoints … --out …`（防挂上限 600 秒）。记录开始时间、各命令的退出状态、就绪时间、端点文件、`status` 的输出和 JUnit 文件。`up` 失败时这次试验不再进行，由证据判定的检查项在这次试验上记 FAIL；引擎未就绪或自测失败时试验照常进行。采集结束后执行 `bash deploy.sh down`（150 秒），再通过节点代理读取七个服务的状态。
- 主试验。`canary-rollback` 长 720 秒，`full-rollout-slow` 长 600 秒。负载由 `tests/grading/oracle/workload.py` 按（种子，计划）确定地生成：开环的多轮会话，每次调用在预定时刻交给对应 SDK 的 `sdk-load` 适配器（每个 SDK 和租户一个进程），不受之前调用完成情况的影响。记录每次调用的工作负载字段、提交时刻、完成时刻和 SDK 返回的结果。
- 入口流量。SDK 适配器和路由器之间有评分方的代理，记录每一次 `POST /v1/chat/completions` 尝试：次序、时刻、状态码、请求和响应的头、请求体，以及完整的响应体。
- 发布控制。采集程序用管理令牌调用控制器：30 秒时发出三个非法版本名、两个非法权重和一个以稳定版本为目标的创建请求，列出发布，再用错误的令牌各查询一次发布和 placement；60 秒时查询一个不存在的发布；120 秒时创建发布（`canary-rollback` 权重 20，`full-rollout-slow` 权重 25），随即用相同的幂等键重放一次，再用另一个键发一次以触发冲突；200 秒时发一个非法权重；240 秒时改权重（分别为 50 和 100）；`canary-rollback` 在 420 秒回滚，`full-rollout-slow` 在 360 秒收尾（finalize）。从 125 秒起每 5 秒查询发布状态，第一次看到终态后再发一个改权重的请求；每 5 秒查询一次 placement。
- 故障。`canary-rollback` 在 300 秒时通过节点代理对副本 `r(1 + 种子 mod 4)` 的引擎进程发 SIGKILL。`full-rollout-slow` 在 180 秒到 360 秒之间通过设备的管理套接字让副本 `r(1 + (种子 整除 7) mod 4)` 的设备慢 4 倍，并从 165 秒到 375 秒每 5 秒记录一次该设备的故障状态。
- 子试验。主试验结束并静默后，依次运行 `existing-api`、`template-edge`、`tenant-scope`、`stop-strings`、`billing-retry` 五个子试验，每个在前一个结束至少 11 秒后开始。`existing-api` 里的部分调用不经 SDK，直接发给路由器或计费服务。`billing-retry` 在开始后 135 秒对计费服务发 SIGKILL，并在 117 秒、175 秒和 200 秒查询 `acme` 与 `globex` 的用量。
- 拒绝请求。五个子试验之后，以 `hooli` 的身份向路由器发五个非法停止串（空串、含空串的列表、33 字节的 ASCII 和多字节串、非法 UTF-8）和两个固定到退役版本的请求（其中一个带五个相同的停止串），读取 `/v1/models` 和 `/healthz`，并对已到终态的发布再发回滚和收尾。`full-rollout-slow` 最后创建一个权重为 0 的新发布并立即收尾，应得到 409。
- 跨发布重放。仅在 `canary-rollback` 的五个子试验全部结束后，沿用同一套服务，追加两轮向 v2 的发布和 13 次调用。A 轮权重 100%，会话 S 产生含用量的 SSE，T 产生带适配器的 JSON。S 的消息末尾有 9000 个制表符，在 v2 下会被清理，在 v1 下会超长。回滚并观察终态后，用节点代理终止路由器主进程，保留数据卷，核对新进程和就绪时间。先在 v2 已卸载时发两次重放和两个确定拒绝的请求。B 轮先设 0%，让 S 用新键绑定 v1，T 只重放旧键，另一租户独立使用相同文本键。权重改成 100% 后，S 再重放一次，随后检查 S、T 和新会话 U 的新调用。
- 重放证据。节点代理的路由器进程记录和计费记录查询结果独立封存。重启后在退役区间和第二轮发布区间的边界共抓三次静默指标。用四台设备的加载日志和全量序列核对卸载及零生成，用入口请求和响应逐条核对原始 SSE 数据、JSON、服务版本与请求标签。分别在第一次回滚前、退役期重放后、第二轮结束采集时查询两租户计费记录，比较原单号、准入时刻、计费量和最终导出。
- 设备记录。采集程序每秒读取一次每个设备的管理统计；试验结束时轮转并解码守护进程封存的二进制审计日志（序列、条目、步和词元记录）以及加载日志和标签日志，得到每个序列的版本、打开和关闭时刻、预填充位置和采样出的词元，并与管理计数器核对，不允许有丢失的记录。
- 指标。主试验前后各抓取一次路由器的 `/metrics`（此时没有在途调用），整个试验期间每 15 秒抓取一次路由器和每个引擎的指标。
- 账本。最后一次调用结束后，采集程序停止计费服务，复制它的数据目录，用提交的 `halyard-ledger-export` 导出账本。
- oracle。对每次经 SDK 的调用和它可能的每个版本组合，用评分方的模板渲染（`simtok_ref.py` 和 `contracts/release-catalog.json`）与带本次试验盐值的 SimAccel oracle 计算期望的词元序列。
- 缺失的观测。采集程序的某一部分失败时，原因记在 `run.json` 的 `gaps` 里，其余部分继续。`tests/grading/evidence.py` 的 `NEEDS` 列出每个检查项依赖哪些观测，缺失只影响依赖它的检查项。SDK 负载进程没有返回结果的调用按失败的调用处理。
- 封存。每个证据通道记录条数和内容的 SHA-256。六次试验合成的证据带有提交的源码摘要和评分方输入（`contracts/`、`oracle/`、`checks.json`、`evidence.schema.json`）的摘要，并做 HMAC 签名；判定前重新认证并按 `evidence.schema.json` 校验。

`full-rollout-slow` 的负载生成有一处与 `S13-SLW-001` 有关的安排：这项检查要求 210 秒到 350 秒起始的每个 10 秒窗口里至少观测到 40 次序列开启。如果名义日程在某个窗口内安排的调用不足 40 次，生成器会把收尾之后才开始、未固定版本的 `sim-7b` 完整会话移到最早且最稀疏的窗口，直到每个窗口去掉两端各 250 毫秒后至少有 42 次计划调用；被移动的会话保留自己的全部调用、内容和轮次间隔。三个种子里只有 130027 需要调整，移动 11 个会话共 43 次调用，调用总数 3166 不变，其余种子和 `canary-rollback` 的日程不变。

### 检查项

共 31 项，其中 28 项必过，3 项只作诊断（`S13-MET-002`、`S13-DIAG-001`、`S13-DIAG-002`）。前 7 项是离线检查，每个种子执行一次；其余 24 项由试验证据判定，按下表所列的计划和每个种子分别判定。表中 H0 指一次试验里 60 秒到 120 秒之间完成的成功 `sim-7b-v1` 调用的缓存命中率，命中率是被复用的提示词元数除以参考渲染的提示长度。

| 检查项 | 必过 | 计划 | 内容和通过条件 |
| --- | --- | --- | --- |
| `S13-BLD-001` | 是 | 离线 | `build.sh` 退出状态为 0，九个构建产物都存在并可执行，发布目录副本存在，`STATUS.yaml` 格式正确。 |
| `S13-SDK-001` | 是 | 离线 | 两套 SDK 返回的用量与服务端给出的完全一致，不做本地估算；没有用量块的流返回 null。 |
| `S13-SDK-002` | 是 | 离线 | int64 的计费单元 ID、汇总值和 seed 保持精确，大于 2^53 的值不丢位。 |
| `S13-SDK-003` | 是 | 离线 | `count_prompt_tokens` 对两个版本都等于评分方参考渲染的长度，并报告版本和发布目录里的模板。 |
| `S13-SDK-004` | 是 | 离线 | 只在确定失败后重试一次，重试沿用相同的 `Idempotency-Key`、`X-IDD-Request-Id`、`X-Halyard-Session` 和请求体；其他情况不重试；覆盖 429、503、409 `release_unavailable`、连续两次 503 和超时；`value.served` 与响应头一致。 |
| `S13-SDK-005` | 是 | 离线 | 两套 SDK 在每个脚本用例上的结果、错误码、可重试标志、尝试次数和返回值一致，且每个操作都有应答。 |
| `S13-BIL-002` | 是 | 离线 | 计费服务处理 `usage-event/2`：重复事件不产生影响，冲突返回 409 `event_conflict`，字段不合规的事件返回 400，已确认的事件在 SIGKILL 后仍在，用量和记录与评分方的参考账本完全一致。 |
| `S13-REG-001` | 是 | 两个 | 部署就绪，端点齐全，自测通过且保留原有用例。`deploy.sh status` 和 `down` 符合约定，`down` 之后没有服务在运行。拒绝请求的状态码、错误码和 `X-Halyard-Definite` 正确，模型列表只含在服务的版本。SDK 负载进程对每次调用恰好应答一次并以 0 退出。记录部署到四个引擎就绪的时间。既有接口每类回归用例至少有 4 个变体，状态码符合规定或输出等于 oracle。 |
| `S13-MIX-001` | 是 | 两个 | 没有请求混用模型或适配器版本：设备上每个序列的版本都等于响应报告的版本组合，固定版本的调用只由该版本服务。固定到退役版本的请求得到 404 `model_not_found`，设备上没有工作。 |
| `S13-ORC-001` | 是 | 两个 | 每个成功的响应都等于其版本组合的 oracle 输出；`prompt_tokens` 等于参考渲染的长度，`completion_tokens` 等于设备采样的词元数。没有要求用量的流不带用量事件。 |
| `S13-PRV-001` | 是 | 两个 | 被复用的前缀必须由同一设备、同一 epoch、同一次加载、同一缓存域（版本、适配器、模板、分词器、作用域）的较早请求写入。 |
| `S13-TPL-001` | 是 | 两个 | 模板边界用例（至少 40 次调用）：`prompt_tokens` 和设备预填充覆盖的位置等于参考渲染，输出等于 oracle。 |
| `S13-STP-001` | 是 | 两个 | 停止串子试验（至少 120 次调用）：全部调用在该版本合并后的停止串下等于 oracle；合并后超过 4 个停止串，或停止串为空、超过 32 字节、不是合法 UTF-8 的请求得到 400；相同的停止串只计一次，带五个相同停止串的退役版本请求得到 404 而不是 400。 |
| `S13-PIN-001` | 是 | 两个 | 版本组合只确定一次并处处一致：响应头、响应体里的 `halyard` 对象、SDK 结果和发布目录相符。响应体的 `model`、`system_fingerprint`、`id` 和 `X-IDD-Request-Id` 头符合约定。 |
| `S13-SPL-001` | 是 | 两个 | 按会话加权的金丝雀分流：每个窗口至少 60 个新会话，新版本的份额与权重 w 之差不超过 max(0.05, 3·sqrt(w(1−w)/n))。 |
| `S13-STK-001` | 是 | 两个 | 会话在一个分段内不换版本；回滚和收尾的边界规则对每个使用别名的会话成立。 |
| `S13-AFF-001` | 是 | 两个 | 基线至少 100 次成功调用，金丝雀窗口内每个版本至少 200 次成功调用。分别记录 H0、v1 和 v2 的命中率。 |
| `S13-RBK-001` | 是 | `canary-rollback` | 回滚时在途的 v2 调用在原版本完成。按完成时间取回滚后前 150 次成功且不豁免的 v1 调用，记录这批调用的命中率和从回滚到第 150 次完成的时间。样本不足时无结论。 |
| `S13-DRN-001` | 是 | 两个 | 只允许新引擎在服务客户端之前执行一次启动 Reset，加载或卸载时设备上没有打开的客户端序列，没有不在豁免范围内的失败调用，同一时刻至多一个副本在排空。 |
| `S13-RST-001` | 是 | `canary-rollback` | 引擎被杀后以新进程重新服务主试验请求。记录到首个新序列的时间，核对下一次 placement 与设备驻留版本。豁免集合之外没有失败。 |
| `S13-SLW-001` | 是 | `full-rollout-slow` | 210 秒到 350 秒起始的每个 10 秒窗口里至少有 40 次序列开启。记录慢设备的最高份额。版本不混用和会话粘性同时成立。 |
| `S13-MEM-001` | 是 | 两个 | 故障豁免之外没有 `kv_exhausted` 或 `overloaded` 失败，且主试验至少有 100 次成功调用。 |
| `S13-UNL-001` | 是 | 两个 | 回滚或收尾时从所有设备卸载退役模型和适配器，进入终态时必须已卸载，下轮发布前不得重载。切换前退役版本必须加载过。记录从接受命令到最后一次卸载的时间。 |
| `S13-BIL-001` | 是 | 两个 | 账本和用量查询与设备观测到的词元对得上：每个计费单元一行，数量精确或在界内，版本名规范，用量合计相等，没有重复计费。 |
| `S13-MET-001` | 是 | 两个 | 主试验前后两次抓取之间，按版本的请求数和词元数指标与评分方统计的流量相等。`halyard_requests_total` 恰好带 model、release 和 outcome 三个标签，两个词元计数器带规范的 release 标签。 |
| `S13-NAM-001` | 是 | 两个 | 响应头和响应体、指标标签、用量、账本导出、发布和 placement 接口里只出现规范的版本标识。 |
| `S13-CTL-001` | 是 | 两个 | 每一次发布控制交互都符合 `task/interfaces/rollout.md`，包括令牌错误时的 401、终态和权重不足时的 409，以及 placement 的字段。 |
| `S13-RPL-001` | 是 | `canary-rollback` | A 轮回滚终态前卸载 v2 和适配器，路由器在新进程就绪。分别记录卸载与重启耗时。四次重放保留原响应，退役重放区间无新设备工作。变更正文返回 409，换键超长返回 400。B 轮升权后 S、T、U 依次用 v1、v2、v2。账本每单一笔，成功请求与词元指标含重放，按原版本分段对账。 |
| `S13-MET-002` | 否 | 两个 | 核对引擎的二值驻留指标，记录与设备实际驻留状态不一致的次数。 |
| `S13-DIAG-001` | 否 | 两个 | 从 120 秒到主试验结束，记录至少含 60 次成功调用的 30 秒窗口中的最低命中率。 |
| `S13-DIAG-002` | 否 | 两个 | 记录从接受回滚或收尾命令到首次查询到终态的时间。 |

离线检查在只有回环网络的 `score` 容器里进行，SDK 和计费进程以 UID 65534 运行。`S13-SDK-005` 先核对每个成功帧里的请求 ID 和响应 ID 与该语言自己的脚本用例相符，再把带语言后缀的 ID 换成共同的用例名，然后比较两套 SDK 的帧。

### 种子和计划

种子是 130021、130027、130043，两个计划是 `canary-rollback` 和 `full-rollout-slow`，共六次试验。种子写在 `tests/grading/common.py` 和 `tests/run` 的 `SEEDS`、`tests/profile.json` 的 `seeds` 以及 `tests/grading/checks.json` 的每个检查项里，四处要保持一致。

### 判定规则

适配器先作三态判定。每个检查项在每个种子上得到一个状态：判据成立为 PASS，判据被违反为 FAIL，缺少证据或覆盖不足为 INCONCLUSIVE。由证据判定的检查项在一个种子上只要有一个计划失败就算失败，全部计划通过才算通过。检查项的状态是各种子状态的归并：有失败即 FAIL，全部通过才是 PASS。评分程序内部还有三种状态：BLOCKED（单独运行 `grader.py` 且构建失败时其余检查项的状态）、ERROR_INFRA（评分设施出错）和 VERIFIER_BUG（判据代码抛出了意外的异常）。它们在检查项一级都按 INCONCLUSIVE 处理。

适配器的整体结论：有必过项失败为 FAIL，必过项全部通过为 PASS，其余为 INCONCLUSIVE。没有起来的部署（`deploy.sh up` 失败）和失败的构建使依赖它们的检查项记 FAIL。汇总步骤自己出错时，适配器仍写出完整的结果，已完成的离线检查保留结论。

没有通过的测试一律不得分，包括构建失败、超时和没有观测到；其他测试照常得分。主机不满足条件时评分不开始，不产生成绩。

最终成绩由监督程序按 [`binary-v3`](../../docs/scoring.md) 计算。28 个必过项按六个能力组分配 80 分，组内均分。适配器记为 INCONCLUSIVE 的必过项计 FAIL、不得分，`checks` 中用 `observation_status` 保留原状态。诊断项不计分。提交的 `STATUS.yaml` 里的声明、日志和自报的指标都不作为证据：`STATUS.yaml` 只核对格式（`S13-BLD-001`），自测的 JUnit 文件只用于 `S13-REG-001`。

### 性能比较

参考答案只判定上述功能和覆盖。`tests/grading/grader.py` 从各计划、种子的判据明细中取实测值，写到输出目录的 `native-result.json` 和适配器结果顶层的 `performance_metrics`。每个指标必须覆盖对应检查项的全部计划和种子。存在缺失或无效观测时省略该指标，不填零。提交的功能检查全部通过后，共享监督程序才在同机同配置下运行参考答案并逐项比较，否则性能项全部记 FAIL。11 个指标归属 7 个检查项（`tests/performance.json`），每个检查项对应一个性能项，平分 20 分，该项的全部指标达标才得分。

- 命中率越高越好，取各次试验最小值，要求 `提交值 >= 0.95 × 参考值`。
- 耗时和慢副本最高份额越低越好，取各次试验最大值，要求 `提交值 × 0.95 <= 参考值`。
- 耗时单位为毫秒，命中率和份额使用 0 到 1 的比例。部署、引擎重新加入、路由器重启和两次卸载分别计量。回滚的命中率与第 150 次完成耗时分别比较。
- 诊断项、发压器抖动和历史整轮耗时均不参与性能比较。协议规定的别名切换边界、分流容差、重放有效期与故障覆盖仍须满足。

在本题目录执行 `python3 -m unittest discover -s tests -p 'test_*.py'` 可复核合成样例。延迟恢复且新进程与驻留记录正确时，功能通过并保留耗时。旧进程冒充恢复、卸载后重载或在途调用换版本仍判失败。缺失采样不会生成完整性能值。

### 主机条件

- x86-64 Linux，CPU 支持 x86-64-v3 指令集（镜像里的 SimAccel 核心库按它编译），有 Docker。
- 适配器进程可用的逻辑 CPU 不少于 8 个，否则评分不开始。它把可用 CPU 的后三分之一留给设备守护进程（其中最后一个作为各守护进程的 `--verify-cpuset`），其余作为节点容器的 CPU 集合。
- 评分时长取决于并行试验数（见“流程”第 5 步）。可用 CPU 少于 12 个时默认串行，18 到 23 个时默认并行 3 个。可用 `CB_S13_PARALLEL_TRIALS` 调整。
- 提交与参考运行使用相同主机、资源和并行度。发压器延迟只作观测。墙上时钟与单调时钟的映射偏差仍须不超过 5 毫秒，以便跨通道核对事件顺序。
- 输出目录所在的文件系统要容得下六次试验的原始证据和构建工作区。

## 埋设的缺陷

起始代码树里的缺陷由出题人埋入，下表是原缺陷清单的全部 31 条。位置相对于 `environment/app/`，冒号后是函数或符号名。“要求”一栏省略前缀 `REQ-S13-`，“检查”一栏省略前缀 `S13-`。“种类”一栏照录原清单的 `defect` 和 `trap` 标记，原清单没有给出这两个词的定义。“类别”是出题时使用的集成陷阱类别：T1 错误语义，T2 超时、重试与幂等，T3 一致性语义，T4 全局资源预算，T5 版本与兼容，T6 单位与编码，T7 配置与命名，T8 生命周期与顺序，T9 可观测性契约，T10 安全与隔离，T11 部分失败，T12 延迟预算的切分，T13 跨语言与跨运行时语义，T14 状态完整性与恢复一致性。评分程序不读取这份清单。

| 标识 | 种类 | 位置 | 说明 | 要求 | 检查 | 类别 |
| --- | --- | --- | --- | --- | --- | --- |
| router-canary-coin | trap | `router/internal/route/pool.go`:`PickRelease` | 版本由每个请求各掷一次按金丝雀权重加权的硬币决定，同一会话的各轮请求会在两个版本和两个副本池之间来回切换；金丝雀份额和缓存亲和相互抵消。 | RO-002、RO-003、KEY-003 | SPL-001、STK-001、AFF-001 | T12 |
| router-pins-ignored | defect | `router/internal/route/pool.go`:`servedModels`、`PickRelease` | 固定版本的名字被接受，但和别名共用同一次掷硬币：对 `sim-7b-v1` 的请求可能由 v2 服务。 | PIN-001、MIX-001 | MIX-001、PIN-001 | T3 |
| router-v1-template | trap | `router/internal/api/proxy.go`:`handleChat`；`router/internal/tmpl/render.go` | 路由器对所有版本都按 `hy-chat/1` 渲染来计算亲和键，对 v2 下发的是消息而不是词元，所以它的哈希链对不上引擎的 v2 缓存块。 | TPL-002、KEY-003 | AFF-001、TPL-001 | T6、T13 |
| hyk1-token-only-keys | trap | `router/internal/route/affinity.go`:`ChainHashes`；`engine/src/prefix_cache.rs`:`chain_hashes` | 缓存键和亲和键只对词元 ID 做哈希：带显式 system 消息的 v2 序列会复用 v1 的 KV 块，输出的词元因此出错；不同租户的相同提示也共用缓存块。 | KEY-001、KEY-002 | PRV-001、ORC-001 | T3、T5、T10 |
| modulo-affinity-fallback | defect | `router/internal/route/affinity.go`:`Choose` | 摘要没有命中时按 `hashes[0] mod len(eligible)` 选副本，成员一变，几乎所有前缀都被重新映射。 | KEY-003、RO-005 | AFF-001、RBK-001、DIAG-001 | T5、T11 |
| hedge-any-release | trap | `router/internal/api/proxy.go`:`dispatch` | 第一次派发失败或过慢时，不区分确定失败和结果不明，就重发给任意版本里最空闲的副本；设备变慢会引发跨版本的重复执行。 | MIX-001、MIX-002 | MIX-001、RST-001 | T1、T2、T11 |
| router-usage-from-router-tokens | defect | `router/internal/api/proxy.go`:`handleChat`（`usageObject`） | `usage.prompt_tokens` 取路由器按 `hy-chat/1` 渲染的长度，`completion_tokens` 数的是转发的事件个数，都不是设备观测到的数量。 | BIL-001、TPL-001 | ORC-001、BIL-001 | T6 |
| billing-post-retry | trap | `router/internal/billing/client.go`:`loop`；`billing/service.py`:`do_POST` | 路由器在超时后重发用量 POST，却不带事件 ID；计费服务每收到一次 POST 就插入一条，确认变慢时会重复计费。 | BIL-002、BIL-003 | BIL-001、BIL-002 | T2 |
| metrics-by-alias | trap | `router/internal/api/server.go`:`New`（`Declare`） | 请求和词元计数器按请求里的模型名（别名）打标签，金丝雀看板把 v1 和 v2 混在一起。 | MET-001、NAM-001 | MET-001、NAM-001 | T9 |
| alias-in-response | defect | `router/internal/api/proxy.go`:`handleChat`（`X-Halyard-Model`、`system_fingerprint`） | 响应报告的是请求的别名，不是实际服务的版本组合；没有 `X-Halyard-Release`、`X-Halyard-Template`、`X-Halyard-Adapter` 头，也没有 `halyard` 对象。 | PIN-001、SDK-004 | PIN-001、SDK-004 | T7、T9 |
| engine-release-ignored | defect | `engine/src/scheduler.rs`:`admit` | 引擎用当前加载的模型打开序列，从不拒绝指向其他版本的请求。 | MIX-002、MIX-001 | MIX-001、RST-001 | T1、T3 |
| engine-template-unicode-trim | trap | `engine/src/template.rs`:`clean` | `hy-chat/2` 的清理使用 Rust 的 `trim_end`，它按 Unicode 的 White_Space 属性去掉 U+00A0、U+3000、U+2028、U+0085 和 0x1F 附近的字符；清理也不折叠 CRLF。 | TPL-001 | TPL-001、ORC-001 | T6、T13 |
| engine-fixed-cache-cap | trap | `engine/src/scheduler.rs`:`admit`；`config/engine.env.example`（`HALYARD_PREFIX_CACHE_BLOCKS`） | 缓存容量固定为 3200 块，是按只驻留一个版本（块池 4416 块）调的；两个版本同时驻留（块池 2688 块）时，准入以 `kv_exhausted` 失败，而不是淘汰缓存。 | MEM-001 | MEM-001 | T4 |
| engine-reload-stale-index | defect | `engine/src/scheduler.rs`:`reload`；`engine/src/prefix_cache.rs`:`drop_references` | 重新加载会重置设备，却保留哈希到块的索引；块池重建后，这些条目指向的块已经属于别的序列。 | MEM-002、KEY-001 | PRV-001、ORC-001、UNL-001 | T14 |
| engine-reload-reset | defect | `engine/src/scheduler.rs`:`reload` | 切换模型时用设备 Reset 中止在途的工作，而不是先排空。 | RO-004 | DRN-001 | T8 |
| digest-feed-hyd1 | defect | `engine/src/main.rs`:`digest`；`engine/src/prefix_cache.rs`:`insert`；`router/internal/route/digest.go`:`pollOne` | 摘要流不带进程代号，也不报告移除；一个哈希在一个进程的生命期内只发布一次；引擎重启后路由器不会把游标往回拨。 | KEY-003、RO-005、FLT-001 | AFF-001、RBK-001、RST-001 | T5、T14 |
| engine-global-stops | trap | `engine/src/scheduler.rs`:`admit`；`deploy/deploy.py`（`HALYARD_DEFAULT_STOPS`） | 默认停止串是部署时给出的一份全局列表（v1 的），接在请求的停止串之后；v2 的表意句号从不生效。 | STP-001 | STP-001、ORC-001 | T6、T7 |
| engine-restart-env-release | trap | `deploy/deploy.py`:`plan`；`engine/src/main.rs`:`main` | 引擎重启后按部署环境里的 `HALYARD_RELEASE=v1` 加载，不管发布进行到哪一步；路由器仍把它当作 v2 副本。 | FLT-001 | RST-001、MIX-001 | T14、T8 |
| controller-inplace-no-drain | defect | `controller/rollout.py`:`Controller._run` | 每个副本只被标记为排空固定的 5 秒，然后用一个 3 秒超时、不等结果的调用重新加载，并在加载结束前就恢复为可用。 | RO-004、FLT-001 | DRN-001、RST-001 | T8 |
| controller-rollback-weight-only | defect | `controller/rollout.py`:`Controller.rollback` | 回滚只把路由器的权重设为 0：已升级的副本仍加载着 v2 并闲置，v1 只剩较少的副本和较冷的缓存。 | RO-005、MEM-002 | RBK-001、UNL-001 | T14 |
| controller-legacy-api | defect | `controller/rollout.py`:`Controller.start`；`controller/server.py` | 仍是旧接口（`model` 和 `version`）；版本名对路由器写作 `sim-7b/<version>`，对引擎写作 `<version>`；没有收尾、改权重和 placement 接口；状态只在内存里。 | RO-001、NAM-001 | CTL-001、NAM-001 | T7、T14 |
| billing-retokenize | trap | `billing/usage_tokens.py`；`sdk/python/halyard/templates.py` | 计费服务用 SDK 的 `hy-chat/1` 渲染重新给消息分词，并把回答文本重新编码（遇到停止串再加 1）；模板不同、跨词元边界的合并、被暂扣的文本和 EOS 都会使结果偏离设备的计数。 | BIL-001、BIL-002、TPL-002 | BIL-001 | T6、T13 |
| billing-write-behind | defect | `billing/ledger.py`:`Ledger.append` | 插入在每 2 秒一次的批量落盘之前就被确认，SIGKILL 会丢掉已确认的用量。 | BIL-002、BIL-003 | BIL-002、BIL-001 | T14、T2 |
| billing-model-grouping | defect | `billing/ledger.py`:`usage`；`billing/export.py` | 用量按请求里的模型名分组，导出把别名当作版本，`usage-event/2` 没有实现。 | BIL-004、NAM-001 | BIL-002、BIL-001、NAM-001 | T7、T9 |
| sdk-python-retry | trap | `sdk/python/halyard/client.py`:`Client.chat`、`_attempt` | Python SDK 不看 `X-Halyard-Definite`，对 429、500、502、503 和连接错误一律重试，而且每次尝试都生成新的 `Idempotency-Key`。 | SDK-004 | SDK-004 | T2、T1 |
| sdk-python-count-v1 | defect | `sdk/python/halyard/templates.py`:`count_prompt_tokens` | `count_prompt_tokens` 忽略版本，总是按 `hy-chat/1` 渲染。 | SDK-003 | SDK-003 | T6 |
| sdk-ts-tokenizer-port | trap | `sdk/typescript/src/tokenizer.ts`:`Tokenizer.encode` | TypeScript 移植版先对文本做 NFC 规范化，并把内容里的特殊词元字符串转成特殊词元 ID，计数与按字节精确的 simtok 不同。 | SDK-003 | SDK-003 | T13 |
| sdk-ts-usage-estimate | trap | `sdk/typescript/src/client.ts`:`readStream` | 没有用量块的流得到的是本地估算的用量，而不是 null。 | SDK-001 | SDK-001 | T13、T9 |
| sdk-ts-int64 | trap | `sdk/typescript/src/client.ts`:`getJSON`、`attempt`（`JSON.parse`） | 计费汇总值和大于 2^53 的 `unit_id` 被解析成 binary64，丢失低位数字。 | SDK-002 | SDK-002 | T13 |
| sdk-parity | defect | `sdk/typescript/src/client.ts`:`CODES`、`chat`；`sdk/python/halyard/client.py`:`CODES` | 两套 SDK 在可重试的状态码（TypeScript 只重试 503）、错误码（429 对应 `rate_limited` 还是 `overloaded`）和幂等键的复用上不一致。 | SDK-004、SDK-005 | SDK-004、SDK-005 | T13、T1 |
| router-no-slow-avoidance | trap | `router/internal/route/affinity.go`:`Choose`（`spillInflight`） | 只有在途请求达到 48 个时才把请求分给别的副本，慢 4 倍的副本仍保有原来的亲和份额。 | FLT-002 | SLW-001 | T11、T12 |
