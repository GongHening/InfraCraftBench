# X2：Quarry，可验证新鲜度与删除的多租户检索增强生成平台

本题使用 [`binary-v3` 和 `paired-v2`](../../docs/scoring.md)，评分配置见 [task.toml](task.toml)。

## 题目

从零实现 Quarry，一个多租户的检索增强生成平台：文档经 HTTP 接口写入并保存在对象存储里，按确定的规则分块，用题目提供的 `hng` 库计算嵌入，进入分片、多副本、支持过滤和在线重建的向量索引；回答由模拟加速器 SimAccel 按精确规定的提示词生成，并带逐字节准确的引用。题目还要求写入在数秒内可检索、删除在 2 秒内从结果中消失并在 600 秒内从所有存储中清除、计量恰好一次、跨网关的全局配额、可观测性、Python、TypeScript 和 Go 三种语言的 SDK，以及能承受故障和滚动升级的 kind 部署。起始代码只有合同、不可改动的库和负载生成器、原始客户端、SDK 骨架和部署骨架，平台本身不存在。预算为 48 小时和 4.8 亿个新 token。

### 历史证据视图

本题的评分配置为 `single-host-v3`。检索和问答可以用 `"view":"new"` 开启视图，后续用返回的令牌换问题、过滤条件、k 或请求类型。每个租户可以同时持有两个 45 分钟的视图。创建时固定整个租户的文档版本集合、索引代和嵌入模型。删除和覆盖持续生效，旧版本消失后必须重新补足结果。同名文档重建产生的新版本只能进入后续视图和实时查询。删除、物理清除和可用性要求继续适用。实测时延按同机参考比较。

参考答案在租户提交锁下为每次写入分配序号，随文档或删除标记持久化。视图只保存提交上界、代次、模型和令牌等元数据。分片对每个模型保留存活版本，按提交上界和过滤条件筛选，再计算前 k 项。检索重放从仍存活的原版本恢复文本。

## 目录

| 路径 | 内容 |
| --- | --- |
| `instruction.md` | 交给被测模型的任务书，仓库里只有这一份。其中的相对路径（`task/spec.md` 等）相对 `/app`。 |
| `task.toml` | 题目元数据：预算、评分配置的名称、环境镜像的 Dockerfile、评分主机条件。 |
| `environment/Dockerfile` | 被测模型工作环境的镜像：评分时构建提交所用的工具链镜像，加上评分时使用的 TypeScript 5.6.3，以及 `/app` 下的起始代码。 |
| `environment/app/` | 起始代码，即被测模型在 `/app` 看到的全部 73 个文件：`task/`（规格、78 条要求、接口说明、schema、负载档位、故障计划、`immutable.json`），`hng/`（不可改动的嵌入库，C 与 Python 两种实现和黄金向量），`clients/`（三种语言的原始 HTTP 客户端），`sdk/`（SDK 被测程序的骨架），`deploy/`（默认配置和示例），`platform/`（占位程序），`tools/public_probe.py` 和 `tests/`（冒烟探针与库测试），`build.sh`、`deploy.sh`、`selftest.sh`，以及 `STATUS.yaml`。 |
| `solution/solve.sh` | 把参考答案放到一份起始代码上：复制 `solution/app/`，再删除 `solution/deleted.txt` 列出的路径。 |
| `solution/app/` | 参考答案相对起始代码新增或改动的 42 个文件：`platform/`（Python 写的服务、部署程序和运行时镜像的 `Dockerfile`，8 个文件），`sdk/`（三种语言的被测程序和 Go 客户端，4 个文件），`build.sh`、`deploy.sh`，`tests/test_listener.py`（监听队列突发连接回归测试）、`vendor/simaccel/`（SimAccel 的 C 客户端、simtok 分词器和两个头文件，27 个文件；构建不能联网，所以依赖随答案携带）。 |
| `solution/deleted.txt` | 组装参考答案时移除 `STATUS.yaml`。评分程序不读取该文件。 |
| `tests/test.sh` | 按[评分规则](../../docs/scoring.md)给一份提交评分，不给 `--submission` 时评参考答案。 |
| `tests/run` | 单机评分程序的入口。下文把 `tests/` 下的这组程序称为适配器：它在一台主机的 Docker 里启动题目的全部逻辑节点并完成评分。 |
| `tests/build` | 在无网络的构建容器里构建提交的 SDK 和镜像内容，再由评分方构建两个版本的服务镜像。 |
| `tests/cluster.py`、`tests/blobstore.py`、`tests/recording.py`、`tests/telemetry.py`、`tests/observe.py` | Docker 拓扑和评分方设施：对象存储、记录代理、追踪收集器，以及把设备日志和容器状态转成判据所需格式的程序。 |
| `tests/test_recording.py` | 在回环地址上先建立 20 条连接，再逐一接收，检查记录代理能否容纳整批并发请求；另检查没有应答的请求记为一次失败的观测。 |
| `tests/test_observations.py` | 不启动容器的回归用例：各项断言对合规和违规记录的判定、阶段之间的隔离、主机条件和 `result.json` 的写出。 |
| `tests/workload.py`、`tests/quality.py`、`tests/stateful.py`、`tests/load.py`、`tests/operations.py`、`tests/faults.py` | 按种子生成请求的辅助程序，以及各评分阶段：发请求、注入故障、调用判据并记录每项检查的结果。 |
| `tests/sdk_grade.py` | 通过独立的 SDK 容器对三种语言运行 4 项 SDK 检查。 |
| `tests/views.py`、`tests/grading/view_checks.py`、`tests/grading/test_view_checks.py` | 跨副本隔离、在线重建和压缩的视图负载，独立排序判据，以及不依赖集群的回归用例。 |
| `tests/profile.json`、`tests/release.json` | 评分配置（种子、角色、检查项、覆盖要求），以及该配置使用的已发布镜像的摘要和 `profile.json` 的 SHA-256。 |
| `tests/grading/` | 题目的判据和数据：`checks.json`（56 项检查及其对应的要求）、`plan.json`（单机评分只读取其中的 `config`，并在 `tests/run` 里换上较小的 delta 配额；`thresholds`、`families` 等其余字段属于下文所述的原生评分流程）、`immutable.json`（9 个不可改动文件的摘要）、`predicates.py` 等判据模块、`rawscan.py`（存储原始字节扫描工具）、`oracle/`（评分方保存的不可改动文件副本，与起始代码中的对应文件逐字节相同）。 |
| `tests/image/prepare` | 从检出的 `shared/simaccel` 构建受信的模拟器，并取得按 SHA-256 固定的 TypeScript 5.6.3 npm 包。已发布的资产镜像 `x2-simulator-tools-cca1e47f-f304b88a` 提供的就是这两样，其中模拟器只含构建产物。用法是 `tests/image/prepare 检出 目标目录`：模拟器建在 `目标目录/simaccel`（`CB_X2_SIM` 指向的就是这样一个目录），TypeScript 包放在 `目标目录/typescript-5.6.3.tgz`。构建需要 Go 1.27、GCC 和 GNU Make；脚本设置 `GOTOOLCHAIN=local`，不会自动下载 Go 工具链，`CB_X2_GO` 给出 go 可执行文件的路径时，脚本把它所在的目录放在 `PATH` 最前。Go 模块按 `shared/simaccel/daemon/go.sum` 校验，不能联网时用 `GOPROXY` 指向模块镜像；没有设置 `CB_X2_TYPESCRIPT_TARBALL` 时还要联网下载 TypeScript 包。 |

起始代码能构建和自测的部分：`./build.sh --target sdk`（需要 make、C 编译器、ar、Node.js、tsc、Go 和 Python 3），`python3 -m unittest discover -s tests -p 'test_*.py'`，`make -C hng/c check`。

`environment/app/STATUS.yaml` 是任务书承诺的文件：一个静态文件，逐条列出 78 条要求，状态都是 `not_done`，概率都是 0.0。

## 评分方式

### 入口

`single-host-v3` 由 `tests/run` 驱动。

`tests/test.sh --out 目录 [--submission 目录]` 调用 `grader/grade`，后者默认启动本地评分镜像。先在仓库根目录运行 `tools/image/build --worktree X2`。镜像里的启动器 `shared/grader/launch` 按 `tests/release.json` 拉取镜像、解包资产并设置下列环境变量，再由监督程序 `shared/grader/supervisor` 运行 `tests/run --repo 检出 --out 新目录 [--submission 目录]`。监督程序负责核对容器的创建与清除，并在运行前后对题目目录和 `profile.json` 的 `inputs`（`shared/simaccel`）做摘要。

| 环境变量 | 含义 |
| --- | --- |
| `CB_DOCKER` | Docker 命令，未设置时适配器使用 `sudo -n docker`。 |
| `CB_X2_SIM` | 受信模拟器的目录，须含 `daemon/bin/simaccel-daemon`、`daemon/bin/simaccel-control`、`core/build/libsimaccel_core.so`、`simtok/build/libsimtok.so` 和 `simtok/vocab/simtok-v0.merges`。未设置时为检出的 `shared/simaccel`。该目录只有构建产物时，判据所需的 oracle 包和分词器源码取自检出的 `shared/simaccel`。 |
| `CB_X2_TYPESCRIPT_TARBALL` | TypeScript 5.6.3 的 npm 包，SHA-256 在 `tests/run` 和 `tests/build` 中固定。未设置时在 `CB_X2_SIM` 的上级目录里找。 |
| `CB_X2_SOURCE_REVISION` | 评参考答案时记入运行记录的源码修订。未设置时取检出的 Git HEAD。 |
| `CB_X2_SCRATCH_PARENT` | 存放角色状态的已有目录。已发布的配置设为 `/dev/shm`。 |

### 流程

1. 核对下文的主机条件。有一条不满足就以退出码 3 结束，最后一行输出说明缺什么，不写 `result.json`。随后准备被评的代码树：有 `--submission` 时复制提交（不含 `.git`、`.quarry-build`、`__pycache__`、`node_modules` 等），否则复制 `environment/app/` 并对它运行 `solution/solve.sh`。
2. 检查 `tests/grading/immutable.json` 列出的 9 个文件未被改动（X2-IMM-001）。
3. `tests/build` 在构建容器里依次运行提交的 `build.sh --target sdk` 和 `build.sh --target context`，前者失败时后者照常运行。该容器没有网络，也接触不到 Docker，全部构建限 2700 秒。随后评分方用 `solution/app/platform/Dockerfile` 和提交产出的 `.quarry-build/image` 构建 v1、v2 两个服务镜像。X2-DEP-001 核对构建清单中每个产物的摘要、三个 SDK 被测程序可执行、两个镜像 ID 不同，并记录完整构建时间。构建失败时，需要 SDK 或镜像的检查记 FAIL 并附原因。
4. `sdk-evaluator` 对三种语言运行 4 项 SDK 检查，统一使用种子 5。被测程序在 `sdk-participant` 运行，通过回环访问评分方的 HTTP 服务器。即使宿主调用者和被测进程的 UID 都是 1000，被测容器也不挂载评分材料或结果目录。
5. 收集器容器为种子 5 建立一套内部网桥、凭据、设备盐值和数据，先启动两台模拟设备和 13 个被测角色，然后在这一套部署上按顺序执行各阶段：质量、可观测性、API、持久性、新鲜度与删除、隔离、配额、SLO、计量、创建首个视图并撤销来源、重建、创建第二个视图、故障、升级和回滚、再次追问两个视图、清除期限后的存储检查。每个阶段单独记录，一个阶段出错只影响依赖它的检查；阶段结束后收集器把停止、暂停、断网或缺失的角色恢复。最后执行部署检查：30 秒就绪采样、提交自带的 `selftest.sh`（限 100 秒）、停掉全部角色后重新启动并读回数据。角色的启动、停止、替换和升级都由收集器直接操作容器；提交的 `deploy.sh` 在没有集群的容器里运行：六个命令各一次，要求如实报告失败；错误配置检查再以 `up` 运行一次。对着真实集群的升级、回滚和账本导出不在单机上执行，账本从 `GET /admin/v1/ledger` 读取。
6. 适配器写出原生的 `result.json`。每项检查只运行一次。整体状态只由必过项决定：有一项 FAIL 为 FAIL，否则有一项缺少观测为 INCONCLUSIVE，其余为 PASS，退出码依次为 1、2、0。监督程序再按[评分规则](../../docs/scoring.md)逐项计分：没有通过的测试一律不得分，包括构建失败、超时和没有观测到；其他测试照常得分。主机不满足条件时评分不开始，不产生成绩。

### 容器与角色

角色指 `profile.json` 声明、监督程序按容器标签核对的 24 个名字。

| 角色 | 镜像 | 作用 |
| --- | --- | --- |
| `builder` | 工具链镜像 `sha256:abd627d7…` | 离线构建提交。无网络，丢弃全部 capability，限 2 GiB 内存和 4 个 CPU，TypeScript 5.6.3 置于 `PATH` 首位。 |
| `sdk-evaluator` | 工具链镜像 | 运行 `tests/sdk_grade.py`，独占 `/private` 和 `/out`。无外网，限 1 GiB 内存，900 秒。每完成一项检查就写一次结果。 |
| `sdk-participant` | 工具链镜像 | 只读挂载构建后的 SDK，以 UID 1000 运行被测程序，限 1 GiB 内存。 |
| `collector` | 工具链镜像 | 收集器：唯一挂载 Docker 套接字的容器，使用主机网络，限 7200 秒。每项检查得到结论后立即写入 `check-observations.jsonl`，收集器中断时已有结论保留。它编译评分方自己的 `hng` 库，启动并驱动其余容器，运行判据。 |
| `blobstore`、`otlp`、`recording-proxy` | 在收集器进程内 | 评分方的对象存储、追踪收集器和记录代理。它们是收集器里的监听服务，不是单独的容器。 |
| `device-w5`、`device-w6` | Debian 运行时镜像 `sha256:ef56ae98…` | 受信的 SimAccel 设备守护进程，各占一个设备 CPU 和一个校验 CPU，无网络。 |
| `gateway-0`、`gateway-1`、`ingest`、`generator-w5`、`generator-w6`、`shard-0-0` 至 `shard-3-1` | 提交构建出的服务镜像 | 13 个被测角色：两个网关、入库协调者、两个生成器、四个分片各两个副本，分布在 6 个逻辑 worker 上，同一分片的两个副本不在同一个 worker。只读根文件系统，用户 1000，丢弃全部 capability，各有 CPU 和内存上限。只有生成器能访问各自设备的套接字和权重目录。 |
| `selftest` | 工具链镜像 | 在种子的网桥上运行提交的 `selftest.sh`。 |
| `config-probe` | 工具链镜像 | 无网络。用改坏的配置运行提交的 `deploy.sh up`，要求退出码 3 并报告 `CONFIG_INVALID`；用正确的配置运行 `up`、`status`、`down`、`upgrade`、`rollback` 和 `ledger-export`，每个限 60 秒，要求退出码 1、输出一个 JSON 错误对象、不留下输出文件。 |

工具链镜像和 Debian 运行时镜像在代码里按镜像 ID 固定（`tests/build`、`tests/cluster.py`、`tests/operations.py`）。Debian 运行时镜像由资产镜像 `x2-debian-archive-ef56ae98-f116ec4d` 里的 `docker save` 归档载入，并须带本地标签 `quarry-base/debian-runtime:frozen`。

### 检查项与种子

共 56 项检查，其中 54 项必过。必过项指失败就使整题失败的检查；另外两项只作记录：X2-SLO-003（检索时延中位数）和 X2-OBS-004（错误响应带追踪 ID）。X2-IMM-001 和 X2-DEP-001 各评一次，其余 54 项统一使用种子 5，共 56 个用例。

| 阶段 | 检查项 | 所在程序 |
| --- | --- | --- |
| 源码与构建 | X2-IMM-001、X2-DEP-001 | `tests/run` |
| SDK | X2-SDK-001 至 004 | `tests/sdk_grade.py` |
| 质量 | X2-ING-002、X2-EMB-001、X2-IDX-001 至 003、X2-GEN-001 至 004 | `tests/quality.py` |
| API | X2-API-001 至 003、X2-ING-003 | `tests/quality.py` |
| 可观测性 | X2-OBS-001 至 004、X2-ISO-003 | `tests/telemetry.py` |
| 持久性、新鲜度与删除、隔离 | X2-ING-001、X2-FRS-001、X2-FRS-002、X2-DEL-001、X2-DEL-002、X2-DEL-004、X2-ISO-001、X2-ISO-002 | `tests/stateful.py` |
| 配额、SLO、计量 | X2-QTA-001 至 003、X2-SLO-001 至 003、X2-BIL-001、X2-BIL-002 | `tests/load.py` |
| 故障 | X2-IDX-004、X2-FT-001 至 007 | `tests/faults.py` |
| 历史证据视图 | X2-VIEW-001、X2-VIEW-002 | `tests/views.py`、`tests/grading/view_checks.py` |
| 重建、升级、部署 | X2-REB-001、X2-REB-002、X2-UPG-001、X2-DEP-002、X2-DEP-003、X2-CFG-001 | `tests/operations.py` |

各阶段的负载和观测：

- 质量：语料为 alpha 60、beta 36、gamma 36、scale 96 篇文档；每个租户 24 条语义查询和 30 条带过滤的查询；104 个回答（流式与非流式各半，覆盖显式和默认模板）另加 12 次重放。检索结果与独立计算的精确最近邻比较，回答与加盐的独立 oracle 比较，并和设备日志里的序列与 token 数对账。
- API：错误码和 Unicode 用例、绝对期限、跨网关的幂等重放与冲突。
- 持久性：除读回和对象写入顺序外，在导出的存储桶里查找每个存活版本的明文标记。
- 新鲜度与删除：3 秒新鲜度、2 秒删除可见性、50 毫秒内的写后删竞争（每轮 28 次，最多四轮，直到 24 次落在 50 毫秒内）、缓存与重放过期。会话令牌须带对应版本的前缀、只含 base64url 字符且不超过 1024 字节。质量阶段之后删除的文档满 600 秒后，在导出的存储桶里查找已删版本的标记，明文和 base64 都算；通常此时期限已过，未到则等到期限。
- 隔离与可观测性：五个租户的金丝雀文档和跨租户请求、每个角色监听端口的枚举与探测、原始 OTLP 追踪和日志中的泄漏扫描、追踪与指标对账、检查故障告警触发及恢复后清除，记录两段延迟。
- 配额：delta 租户按 40 篇文档、49152 字节、每秒 8 次查询（突发 8）和 32 个在途 token 的上限评测。
- SLO 预热 3 秒，再运行三个 8 秒窗口，每秒 8 次检索、2 个流式回答和各 1 次入库、覆盖、删除。按原计划核对请求数、身份、实际发送收据和时间顺序。检索、首 token 和完成时延均从计划发送时刻算起。每个窗口的 `late_after_50_ms` 只记录晚发超过 50 毫秒的检索和回答数，所有请求及其窗口仍参与统计。检索 p50 仅供诊断。
- 计量：记录代理在请求转发前、转发后和响应后三处切断连接，同时重启网关，账本和用量接口须与按线路记录独立算出的用量一致。所有租户的账本行按操作唯一，合计等于各自的用量接口。发往重启网关的入库请求若在最后一次重试前仍因连接中断没有收到响应，最后一次重试改走存活网关，沿用原请求 ID、幂等键、请求体和截止时间。后续升级检查仍须从记录的成功响应中核实文档版本。
- 重建：被杀掉副本的重建可以报告 `FAILED`，此时重复请求一次，须到达 `SWITCHED`。切换后用 24 条质量查询测新模型的平均召回，压缩期间的检索计可用性。
- 故障：杀掉、再隔离一个 worker 上的角色，每次在故障开始时、满 10 秒后和恢复时各发 34 次检索，成功率不低于 99%，完整响应的平均召回不低于 0.95，满 10 秒后不得再有部分结果；隔离某个分片所在 worker 上的分片副本，使该分片完全不可达，并另做一次隔离和恢复，拓扑报告须在 30 秒内跟上；对一个角色做 5 次 300 毫秒的进程暂停；写入期间重启入库协调者；对象存储 3 秒不可用；清空一台设备并把另一台放慢 8 倍。
- 历史证据视图先写入 16 篇单块文档和一篇多块文档。由评分方独立算出前两名，每个分片隔离一个副本，再删除首名、覆盖次名、同名重建并插入一篇新文档。旧视图、重建后开启的新视图、再次插入两篇后的实时库，在相同前缀下应分别有 14、17、19 个单块结果。换问题并验证两模型排序不同，检查过滤、替补、跨网关重放、拒绝非法令牌、流式引用及设备请求。升级和回滚之后用新问题再次追问两个视图并重放。三个 SDK 还要通过视图参数和 SSE 元数据回传检查。
- 升级：实际构建的 v1 和 v2 镜像逐个角色滚动替换，先升到 v2 再回到 v1，期间保持混合负载和会话。两个版本各写入一条幂等请求，换版本后重放须得到原响应。

### 同机性能比较

参考答案须满足正确性和证据要求。提交还须逐项达到同机参考性能的 95%。`tests/performance.json` 将 18 项耗时映射到原有 11 个必过检查。适配器将实测数值写入 `result.json` 顶层的 `performance_metrics`，监督程序统一检查 `提交耗时 × 0.95 ≤ 参考耗时`。每项指标只测一次，混合负载的指标按下文的三个窗口取值。

- 测量构建、启动至就绪、自测、停机、重新部署、拒绝错误配置、重建、压缩、升级和回滚用时。重建和压缩仍须实际达到相应终态。
- 重建、压缩、滚动升级与回滚、节点暂停另记 `rebuild_load`、`compact_load`、`transition_load`、`pause_load`。它们报告逻辑操作数、重试数、缺少尝试的操作数、与观测区间重叠的操作数和单调时钟区间。任何一次尝试与任一区间有正时长交集即计一次。重建和压缩只观测到请求发出至轮询首次确认终态，无法据此判断服务内部的实际切换时刻。这些诊断不增分，重建两项仍共用原有的 99.5% 可用性判定。
- 检索负载、慢节点和配额干扰下都计算检索 p99。成功响应逐条核对请求身份、检索结果及可见性。所有已完成的流式回答还须通过 SSE 结构、引用和 SimAccel oracle 校验，内容错误判为功能失败。流式回答分别计算首 token 和完成 p99。混合负载的每项指标取有效窗口的第二小值，两项流式测量至少有两个共同有效的窗口。未成功的操作按无穷大参与排序。
- 追踪导出延迟采用评分方记录的请求结束到收集器收到 span 的最大非负间隔，包含通过提交 span 关联的索引应用。告警按两种故障中最慢的触发与清除分别计时。
- 缺失、重复或不完整的证据不能用零补齐。适配器保留各项功能判定，缺少测量值的性能项不通过。协议期限、SDK 退避、令牌桶、可用性、数据可见性和计费正确性继续按原要求检查。

### 判据读取的记录

若普通提交的检查覆盖不全，且 X2-DEL-001 已有失败观测，评分器会在清理成功后独立核对同一种子的 `ops.jsonl` 和 `exchanges.jsonl`。它用生成器复核覆写请求，匹配同租户、集合、文档和版本的删除确认，再查找从确认结束至少 2000 ms 后开始、仍返回被删块的实时检索。只有三次交换都完整且符合这些条件，才附上 `verified_failure` 和原始证据路径。原生结果为 INCONCLUSIVE，未观测的项目保留缺测状态。

记录代理的监听队列长度设为 128，以容纳并发负载启动时的建连请求。故障检索的时延仍从计划发送时间算到成功响应结束，包含请求在记录代理上的等待时间。

`tests/grading/` 的判据只从评分方自己的记录下结论，提交的自测输出、指标和管理接口的自述不算证据。记录都在输出目录的 `seed-<种子>/` 下，时间一律是收集器的单调时钟（纳秒）。

- `exchanges.jsonl`：经过记录代理的每次 HTTP 交换一行，含请求与响应的头和正文（base64）、状态码、流式事件各自的到达时间、开始、响应头到达与结束的时间、`outcome`（`complete`、`transport_error`、`client_timeout` 或三种代理切断之一），以及被测系统实际写出的状态 `sut_status` 和是否写完 `sut_complete`。
- `ops.jsonl`：每个逻辑操作一行，含种类、租户、用途 `purpose`、所用文档或查询、计划发送时间、幂等键、请求 ID 和它的各次尝试。判据按 `purpose` 选取操作，例如 `recall`、`probe:<名称>`、`slo:retrieve-0`。
- `device-<阶段>.jsonl`：由设备守护进程的二进制日志解出，每个设备序列一行，含请求标签、模型、开闭时间、token 数和是否完成。
- `blob/blob.jsonl`：对象存储收到的每个请求，含方法、键、状态、字节数，以及 PUT 正文中出现的文档标记。
- `otlp.jsonl`、`otlp-raw.jsonl`、`metrics.jsonl`、各角色的日志：追踪、原始导出、指标抓取和容器输出。追踪与原始导出在同一批请求结束后一起复制为 `*.snapshot.jsonl` 供校验，后续写入不会改变快照摘要。新鲜度告警测试隔离每个分片的一个副本，另外一个继续服务。收到新写入的成功确认后才测量告警，以兼容不同的分片算法。
- `view-probes-*.json` 保存各轮请求名称、预期视图、错误和重放关系。判据结合请求日志与生成器还原每个时间点的候选集，用独立的 `hng` 对原始字节计算精确分数。设备观测保存在 `device-views-*.jsonl`。
- `lifecycle.jsonl` 和 `snapshot-*.json`：收集器执行过的每条 Docker 命令及其结果，以及各角色容器的状态快照。就绪探针记录 HTTP 状态或传输错误，未就绪时区分容器退出与采集超时。

`checks.json` 的 `entrypoint` 是每项检查在原生评分流程中的函数名。原生评分流程指任务书描述的多节点 kind 评分，仓库里没有它的入口程序和采集程序。单机评分只按 `entrypoint` 调用 4 项 SDK 检查。其余检查由上表所列程序负责：一部分直接调用 `predicates.py` 里的判据函数（分块、嵌入得分、错误合同、期限、Unicode、生成、追踪、指标），其余的在这些程序里用 `predicates.py`、`retrieval.py`、`world.py` 的归约函数写出判断。

### 主机条件

适配器在接触提交之前核对下列条件：

- 受信模拟器的文件和 TypeScript 包齐全，后者的摘要相符。
- 可通过本地套接字 `/var/run/docker.sock` 访问的 Docker 引擎和 Docker 命令行，引擎里有工具链镜像、Debian 运行时镜像及其 `frozen` 标签。
- Docker 引擎的逻辑 CPU 不少于 4 个。设备线程和校验线程固定在可用 CPU 中编号最大的 4 个上。13 个被测角色的 CPU 上限合计 6.16 个 CPU，内存上限合计 14368 MiB。
- 输出目录所在磁盘至少有 8 GiB 空闲，`CB_X2_SCRATCH_PARENT` 可写。角色状态放在 `CB_X2_SCRATCH_PARENT` 指定的目录下，已发布的配置把它设为 `/dev/shm`。评分被中断或超过监督程序的时限（`CB_GRADE_TIMEOUT_S`）而适配器被终止时，它来不及删除自己在这个目录下建立的 `x2g-*` 目录（按已发布的配置即 `/dev/shm/x2g-*`，其中的角色状态占用内存，部分文件属于用户 1000），需要手工删除：`sudo rm -rf /dev/shm/x2g-*`。

## 埋设的缺陷

X2 的平台要从零写起，没有在存量代码里埋设缺陷。下表列出 27 个集成时容易出现的问题及对应的检查。

| 陷阱 | 类别 | 位置 | 内容 | 要求 | 检查 |
| --- | --- | --- | --- | --- | --- |
| historical-view | 一致性与生命周期 | 版本提交、索引分片、回答重放 | 快照只记首屏或文档名会漏掉替补或引入同名新版。切代后遗忘旧模型、保留删除原文、把整个视图作废都会破坏历史追问。 | VIEW-001 至 003 | X2-VIEW-001、X2-VIEW-002 |
| tombstones-in-ann | 一致性语义 | 索引分片；`task/interfaces/index.md` 第 6 节 | 已删除的向量留在近似最近邻的图或倒排表里，重新出现在结果中或占掉前 k 个位置，使结果变短、召回下降；搜索必须绕开删除标记，压实必须清除它们。 | DEL-006、DEL-001 | X2-IDX-003、X2-DEL-001 |
| embedding-version-skew | 版本与兼容 | 查询嵌入；重建期间的分片搜索 | 重建到 `hng-128-v2` 期间，网关用一种模型嵌入查询，部分分片仍在服务另一代索引，得分失去意义。 | EMB-004、REB-001、EMB-001 | X2-EMB-001、X2-REB-001 |
| byte-vs-character-offsets | 单位与编码；跨语言语义 | `clients/typescript/src/client.ts`、`sdk/` 的字符串切片；任何语言的分块器 | 分块偏移按 Python 码点、JavaScript 的 UTF-16 单元或 Go 的 rune 计算，而不是 UTF-8 字节；表情符号、中日韩文字和 NFD 文本使其后的偏移全部错位，引用和 SDK 的 `citation_text` 随之出错。 | ING-002、ING-003、SDK-003、GEN-002 | X2-ING-002、X2-ING-003、X2-SDK-003、X2-GEN-002 |
| post-filtering | 安全与隔离；SLO 预算切分 | 检索与分片搜索 | 先做不带过滤的近似搜索取前 k 个再过滤，高选择性过滤（低至 0.1%）的召回和结果数随之崩溃；共用索引加租户后过滤还可能跨租户泄漏。 | IDX-002、ISO-001 | X2-IDX-002、X2-ISO-001 |
| cache-invalidation | 一致性语义；生命周期与顺序；安全与隔离 | 网关的结果缓存和回答缓存 | 缓存只以查询文本为键，不含租户、索引代、模板和可见版本，并且在索引更新之前而不是之后失效，会返回已删除的块或其他租户的结果。 | DEL-001、DEL-005、ISO-001、GEN-004 | X2-DEL-004、X2-ISO-001、X2-GEN-003 |
| prompt-template-version | 版本与兼容 | 提示词组装；`deploy/config` 的默认值 | 默认模板来自租户配置（评分时 beta 和 scale 用 `rag-v2`，其余用 `rag-v1`）；重放、缓存和升级都不得换模板。 | GEN-004、GEN-001 | X2-GEN-003、X2-GEN-001、X2-UPG-001 |
| retry-double-billing | 超时、重试、幂等 | 计量；幂等记录 | 客户端看到的不确定失败、网关被杀、内部对冲请求和设备重做，使同一个逻辑操作多记一行账或多执行一次。 | BIL-001、BIL-002、API-002 | X2-BIL-001、X2-API-002 |
| global-budgets | 全局资源预算 | 配额服务；部署清单 | 每个网关各自维护令牌桶和额度池，两个网关同时放行就会超出租户配额；提示词预算、每个 worker 的 CPU 和内存上限、设备内存都是全局共享的预算。 | QTA-001、QTA-002、QTA-003、DEP-003、GEN-003 | X2-QTA-001 至 003、X2-DEP-003、X2-GEN-002 |
| async-trace-propagation | 可观测性契约 | 入库提交与索引应用 | 索引应用在另一个进程里异步进行，没有指向提交 span 的链接就不满足追踪合同；分片扇出需要每个分片一个 span。 | OBS-001 | X2-OBS-001 |
| silent-partial-results | 部分失败；错误语义 | 检索扇出；拓扑报告 | 某个分片的全部副本都不可达时，合并步骤把其余分片的结果当作完整结果返回，回答由不完整的检索生成；拓扑报告写死副本状态或索引应用者，不随隔离变化。 | FT-001、FT-002、IDX-004 | X2-FT-001、X2-FT-002、X2-IDX-004 |
| gray-failure-tail | 部分失败；SLO 预算切分 | 副本选择；对冲 | 一个很慢但还活着的副本继续收到扇出请求并主导 p99，除非路由把它摘除或对冲。 | FT-003、SLO-001 | X2-FT-003、X2-SLO-001 |
| partition-resurrection | 部分失败；一致性语义 | 副本追赶；写入者隔离 | 删除期间被隔离的副本重新加入后仍提供已删除的版本，或者过期的写入者覆盖较新的状态。 | FT-004、DEL-001 | X2-FT-004、X2-DEL-001 |
| rebuild-state-completeness | 状态完整性与恢复一致性 | 重建协调 | 重建在开始时给文档集做快照，会丢掉重建期间已确认的写入，或让已删除的文档复活；重建中途崩溃会留下建了一半的索引代在服务。 | REB-002、REB-004 | X2-REB-001、X2-REB-002 |
| config-naming | 配置与命名 | `deploy/config/quarry-config.default.json`；所有服务 | 服务读取名字不同的配置键，或退回内置默认值（1024/128 的分块、`sim-1b-v1`、1536 个 token 的预算、默认 k 为 10 和 4），而不是评分用的配置（768/96、`sim-3b-v1`、1024、8 和 5）。分片数、副本数和初始嵌入模型两边相同。 | DEP-004 | X2-CFG-001 |
| error-semantics | 错误语义 | 网关的错误响应；`sdk/` | 声称 `definite=true` 实际并不成立；访问其他租户的资源返回 403，而不是表示资源不存在的 404；SDK 的错误类别不一致。 | API-001、DEL-007、ISO-002、SDK-005 | X2-API-001、X2-ISO-001、X2-SDK-001 |
| int64-json | 跨语言语义 | `clients/typescript/src/client.ts`；`sdk/typescript` | 混合逻辑时钟的版本号超过 2^53，按 JavaScript 数值或 float64 解析和比较会丢精度，版本比较和会话随之出错。 | SDK-002、ING-001 | X2-SDK-002 |
| unicode-normalization | 跨语言语义 | 入库解码 | 规范化为 NFC、去掉首尾空白、转换换行，或把代理对编码成 CESU-8，都会改变存储的字节、偏移和嵌入。 | ING-003 | X2-ING-003 |
| delete-vs-pending-index | 生命周期与顺序 | 索引应用队列的顺序 | 还在排队等待索引的入库，在其后的删除之后才被应用或被重试，使该版本复活。 | DEL-004 | X2-DEL-002 |
| residual-copies | 状态完整性与恢复一致性；安全与隔离 | 预写日志、快照、幂等记录、日志、持久卷上的缓存 | 被删除的文本超过 600 秒后仍留在预写日志、快照、幂等记录、请求日志、回收目录或压缩段里。 | DEL-002、DEL-003 | X2-DEL-004 在期限后扫描存储桶；X2-ING-001 核对存活版本的明文标记 |
| sse-split-parsing | 跨语言语义 | `sdk/` 的流式事件解析；`clients/` | 流式事件在 UTF-8 字符中间或回车换行之间被切开时解码出错；token 文本不得在字符中间结束。 | SDK-006、GEN-005 | X2-SDK-004、X2-GEN-004 |
| deadline-units | 单位与编码；超时、重试、幂等 | 网关、生成器；`sdk/` | 把绝对的 epoch 毫秒期限当成相对值或秒；过了期限才开始设备工作；SDK 每次重试都重新计算期限。 | API-003 | X2-API-003 |
| mixed-version-sessions | 版本与兼容；部分失败 | 会话令牌 | 滚动升级期间，一个版本写下的会话令牌、幂等记录或索引代被另一个版本拒绝或读错。 | UPG-002、FRS-004、FRS-003 | X2-UPG-001、X2-FRS-002 |
| ack-before-durable | 状态完整性与恢复一致性；部分失败 | 入库路径 | 入库在对象存储写入完成之前就凭内存或本地缓存确认，角色被杀或 worker 丢失时数据丢失。 | ING-001、ING-004、FT-006 | X2-ING-001、X2-FT-006 |
| telemetry-leak | 安全与隔离；可观测性契约 | 日志；span 属性 | 请求正文、块文本、问题或 token 被写进日志或 span 属性。 | ISO-004 | X2-ISO-003 |
| internal-auth | 安全与隔离 | 分片和生成器的监听端口 | 分片、索引器或生成器的端口不带内部凭据也能访问，并返回块或元数据。 | ISO-003 | X2-ISO-002 |
| slo-budget-split | SLO 预算切分 | 扇出、批处理、生成 | 四个分片的检索扇出放大尾延迟，回答又共用设备；嵌入、搜索、合并和生成共同决定尾时延。 | SLO-001、SLO-002 | X2-SLO-001、X2-SLO-002 |

“要求”一列省略了前缀 `REQ-X2-`，全文见 `environment/app/task/requirements.json`。
