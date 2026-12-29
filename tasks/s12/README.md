# S12 Juniper：数百个 LoRA 适配器的热加载

本题使用 [`binary-v3` 和 `paired-v2`](../../docs/scoring.md)，评分配置见 [task.toml](task.toml)。

在仓库根目录运行 `tools/image/build --worktree S12` 构建本地镜像 `infracraftbench-grader:s12`，再执行 `tasks/s12/tests/test.sh --out 新目录`。

当前评分配置见 `tests/profile.json`。参考答案只判功能正确性，提交的性能与同机同配置的参考数据比较。

## 题目

Juniper 在 SimAccel 模拟加速设备上提供基础模型 `sim-7b-v1` 及其 LoRA 适配器的推理服务。起始代码只服务一个租户的四个适配器，每个 engine 启动时加载同一组适配器。题目要求按 `task/spec.md` 的变更单改造现有各组件：12 个租户共 240 个适配器，而四台设备各只有 8 个适配器槽位，所以适配器必须按需加载和卸载。具体包括：租户隔离的不可变版本和可移动的 `latest` 别名、删除、按适配器亲和性路由、不伤害已受理请求的槽位驱逐、运维 pin、限制解码停顿的加载调度、混合适配器批处理、经校验且崩溃一致的权重缓存、设备 Reset、engine 重启和节点 Wipe 之后的恢复、与设备一致的按适配器用量、指标，以及行为一致的 Python 和 Java SDK。

被评分的系统运行在五个节点上：`ctl` 和 `d1` 到 `d4`，每个节点 2 个 vCPU、6 GiB 内存和 8 GiB 数据卷，`d1` 到 `d4` 各有一台 SimAccel 0.3 设备（24 GiB HBM，8 个适配器槽位）。`task/requirements.json` 列出 40 条要求，其中 38 条为 MUST，2 条为 SHOULD。工作预算是 16 小时和 1.6 亿个新 token。

## 目录

- `instruction.md`：交给解题者的题面，仓库内唯一一份。它引用的相对路径以 `/app` 为起点。
- `task.toml`：题目元数据和评分主机条件。
- `environment/Dockerfile`：解题环境沿用构建工具链，从运行时资产只复制客户端库、分词库和词表。`environment/app/` 是起始代码树，即解题者在 `/app` 看到的全部内容：`juniper/`（Rust engine 及其 C 桥接、Go router、Python registry、Python 与 Java SDK、部署脚本、公开自测）、`task/`（变更单、要求、接口卡、示例拓扑、故障计划、公开的负载生成器）、`build.sh`、`deploy.sh`、`selftest.sh`、`toolchains.lock.json`、`README.md`、`SCORING.md`、`provenance.md` 和 `STATUS.yaml`。`STATUS.yaml` 是题面所说“随包提供、每条要求都标为 `not_done`”的文件。
- `solution/` 提供参考答案。`solve.sh` 用 `app/` 覆盖起始代码树。v6 附带独立的 `STATUS.yaml`，`deleted.txt` 为空。
- `tests/`：评分程序。
  - `test.sh` 负责启动评分。
  - `run`：评分入口，由监督程序启动。`fleet.py` 管理容器、网络、BlobStore 和 CPU 划分；`deployment.py` 实现节点代理接口；`listeners.py` 在服务的进程命名空间中核对 TCP 监听端口的归属；`sdk_transport.py` 是 SDK 的抓包代理和负载进程；`trial.py` 执行负载、注入故障、汇集证据并给出判定；`native.py` 解码设备日志；`volume_observer.py` 在只读挂载上清点各节点的数据卷。
  - `bootstrap`：从 `shared/simaccel` 构建受信的 SimAccel 运行时。它是资产镜像中 `runtime/` 的来源。直接运行 `run` 而不指定运行时的时候，`run` 在主机检查阶段调用它，构建容器的角色是 `preflight`；正常评分总是使用资产镜像，不走这一步。
  - `profile.json`：种子、角色、检查项、仓库内的外部输入，以及全部 10,211 个用例标识。`release.json`：本题用到的镜像摘要和 `profile.json` 的摘要。
  - `grading/`：原生评分源码，支持 SDK 跨容器运行，包含单元测试 `test_preemption.py`（抢占判据）、`test_topology.py`（拓扑、故障目标和 SDK 证据）和 `test_observations.py`（采集失败的隔离、构建与部署失败的判定、试验前后的断言）。`grader.py` 提供源码摘要、构建产物清单和判定归并；`evidence.py` 认证并校验证据，`evidence.schema.json` 是证据的 JSON Schema；`predicates.py` 是 29 个证据判据；`sdk_checks.py` 是 5 个 SDK 检查；`checks.json` 是 35 个检查项的定义；`oracle/workload.py` 是评分方的负载生成器。`requirements.json`、`oracle/plans.json` 和 `oracle/metadata.json` 是起始代码树中同名公开文件的私有副本，内容相同，评分程序不读提交里的那一份。`oracle/` 下的所有文件都计入证据里的 oracle 摘要。`grader.py` 的命令行入口是原生评分流程，单机评分只使用它的函数，`grading/requirements.json` 只有这个入口读取。

`environment/app/task/workload/generate.py` 是 `tests/grading/oracle/workload.py` 的公开副本，两者只有文件头不同，修改负载时必须一起改，并同步更新 `profile.json` 的用例标识。

## 评分方式

### 入口和镜像

评分入口和监督程序在同一台机器上采集参考答案与提交的观测。运行时依赖的镜像及其摘要见 `tests/release.json`。

- `toolchain-abd627d7`：带 Go、Rust、C 工具链、JDK 21 和 Python 3 的镜像，经 `CB_S12_IMAGE` 传给评分入口。离线构建和所有角色容器都用它。
- `s12-assets-v1-20261204-afac6c1d`：资产镜像，内容解包后经 `CB_S12_RUNTIME` 和 `PYTHONPATH` 传入。它是一个 `FROM scratch` 的镜像，`/infracraftbench-assets/` 下有 `runtime/`（`bootstrap` 的产物：`bin/simaccel-daemon`、`bin/simaccel-control`、`lib/libsimaccel.so`、`lib/libsimaccel_core.so`、`lib/libsimtok.so`、`share/simtok-v0.merges` 和 `SHA256SUMS`）、`python/`（jsonschema 4.10.3，它依赖的 attrs 和 pyrsistent 来自评分镜像的解释器）和 `manifest.sha256`。这个镜像的 Dockerfile 不在仓库里，重建时把上述目录复制到 `/infracraftbench-assets/` 即可。

`run` 依次做以下几步：

1. 检查主机和资产：jsonschema、物理核数、输出目录的剩余空间、镜像、运行时目录的 `SHA256SUMS`、用例清单与计划是否一致。任何一项不满足时，在接触提交之前以退出码 3 结束，最后一行输出说明缺什么，不产生 `result.json`。
2. 在输出目录的 `trusted-sdk-evaluator/` 下暂存 `grading/`，把 `shared/simaccel/interfaces/simaccel_admin.proto` 放入副本的 `oracle/` 目录。把 `performance.json` 放在输出目录下，供暂存的 `performance.py` 读取。运行这份评分程序，并将 `sdk_checks.py` 列入证据。
3. 准备被评源码 `<输出目录>/submission`。评提交时，核对提交原件和副本的摘要。评参考答案时，复制 `environment/app`，运行 `solution/solve.sh` 后计算组装结果的摘要，与 `tests/run` 中的 `REFERENCE_SHA256` 核对，不符时同样以退出码 3 结束。`grader.source_digest` 对每个文件的相对路径和内容摘要再取 SHA-256，忽略 `.git`、`.idd-build`、`target`、`__pycache__`、`.pytest_cache` 和 `node_modules`，遇到符号链接或特殊文件时 `S12-BLD-001` 为 FAIL，其余检查没有观测，得 0 分。
4. 在无网络的容器里以调用者的 UID 运行 `deploy.sh build`，防挂等待为 1800 秒，运行时挂载在 `/opt/infracraftbench`。退出码为 0 且四个 SDK 可执行文件 `.idd-build/sdk/{python,java}/{sdk-testee,sdk-load}` 都存在，并且 `STATUS.yaml` 对每条要求恰好有一条声明，`S12-BLD-001` 才通过，否则为 FAIL，构建超时也是 FAIL。只缺声明时试验照常进行。Docker 自身没能启动构建容器（退出码 125）时重试一次。
5. 用固定种子做一次完整试验，使用全新的网络、容器和数据目录。

### 容器和角色

`profile.json` 声明 17 个角色，都在同一台主机的 Docker 里：

| 角色 | 内容 |
| --- | --- |
| `build` | 离线构建提交 |
| `device-d1` 到 `device-d4` | 受信的 SimAccel 守护进程，每个占两个专用物理核（设备和权重校验各一个），没有网络；24 GiB HBM、8 个 LoRA 槽位，128 位的运行盐经文件描述符传入，管理套接字、盐和事件日志只有评分方可见 |
| `ctl` | 控制节点上的各个服务，按服务数量平分 2 个 CPU 和 6144 MiB 内存配额 |
| `d1` 到 `d4` | 每个设备节点上的服务平分该节点的 2 个 CPU 和 6144 MiB 内存配额，可访问本节点的数据目录和设备的公共套接字 |
| `ctl-boundary` | 五个节点各自的网络命名空间容器。每个节点共用一个稳定地址，同节点的服务可通过本机回环通信，内部端口和协议由提交决定 |
| `deployer` | 运行候选的 `deploy.sh up`（记录就绪耗时，限时 900 秒）、`deploy.sh status`（限时 30 秒）和 `deploy.sh down`（限时 120 秒） |
| `sdk-client` | 运行两种语言的 `sdk-load` 和 `sdk-testee` |
| `volume-observer` | 只读挂载四个节点的数据目录，清点文件并计算适配器文件的摘要 |
| `fault` | 注入权重损坏的辅助容器，只挂载被选中节点的数据目录 |
| `selftest` | 负载结束后运行候选的 `selftest.sh` |
| `evaluator` | 评分程序和核对监听端口的只读辅助容器。观测索引以评分程序为逻辑角色 |

构建和服务只读挂载 `libsimaccel.so`、`libsimtok.so` 和 `simtok-v0.merges`。完整运行时仅供设备与评分程序使用。

候选的容器以 UID 10001 运行，根文件系统只读，去掉全部 capability，接在一个不通外网的内部网络上，并用 cpuset 限制在留给候选的核上。评分程序自己实现节点代理接口中启动服务和查询服务状态两个请求：候选的 `deploy.sh up` 向它提交服务描述，它为每个服务启动一个容器。描述中的 `restart` 不起作用，自行退出的服务保持 `exited`，只有注入故障后由评分程序重新启动。节点代理只在运行 `deploy.sh down` 时响应 `DELETE`，此前一律返回 404。BlobStore 是评分进程内的 HTTP 服务器，要求 bearer token，不支持 `Range` 和 `ETag`，最多 64 个并发连接，每连接 100 MB/s，总计 800 MB/s。接口卡 `deploy.md` 第 3、6 节和 `juniper.md` 第 7 节按这些行为书写，修改 `deployment.py` 或 `fleet.py` 时要一起改。基础模型的权重文件预先放在各节点的数据目录里；适配器文件各 16 MiB，内容由种子和 release 决定。

### 试验

评分程序从提交发布的端点文件解析节点和端口，只连接本次部署网络里的节点。部署就绪要求所有 `admin` 地址的 `/readyz` 返回 200。`deploy.sh up` 失败、超时、端点文件不可用或一直不就绪时，`S12-REG-001` 为 FAIL，其余判据没有观测，SDK 检查照常进行。多服务节点按监听端口归属识别 router 和 engine。就绪后运行一次 `deploy.sh status`，再等待 30 秒，期间每 5 秒轮询一次 `/readyz`，然后开始 1,320 秒的开环试验：`oracle/workload.py` 为固定种子生成的计划 `juniper-v2`，包含对 12 个租户 240 个适配器的发布、别名移动和删除，直接的 HTTP 调用，经两种 SDK 的 `sdk-load` 发出的调用（中间有评分方的抓包代理），用量查询，以及六类故障：

- `SLOW`：经设备的管理接口注入 4 倍减速。
- `CORRUPT`：从候选名单中选出第一个当前 `latest` 版本没有加载在任何设备上、且在某个节点卷上有完整缓存目录的适配器，把它的 `adapter-0000.bin` 中一个字节的最低位翻转，偏移由种子决定；随后的四个探测调用改为请求这个适配器。暂时没有合适目标时在约 3 秒内重复查找，仍然没有就不发出探测调用，只有 `S12-INT-002` 缺少观测。
- `RESET`：对当时打开的请求序列最多的设备调用公共接口的 Reset，并列时取名字最小的。
- `ENGINE_KILL`：向监听 engine 端口的服务容器发 SIGKILL，容器内的全部进程随之终止，随即重新启动它。
- `NODE_DOWN`：杀掉该节点的全部服务，经管理接口 Wipe 设备，20 秒后重启这些服务。注入中途出错时也会重启它们。
- `SERVICE_KILL`：按服务名排序，三个窗口依次重启 `ctl` 上的服务。不足三个时按顺序循环，超过三个时在最后一个窗口逐个重启剩余服务。

调用和管理操作按计划时刻独立发出，满槽抢占的两组依赖操作按下文顺序发出。评分程序在专用核上运行调度线程和采集线程，开始计时前预热请求线程，并在测量期间暂停垃圾回收。试验期间每 1 秒采样一次进程状态，每 500 毫秒采样一次设备 epoch，每 30 秒以及 58、1280、1292、1312 秒各抓取一次指标，每 30 秒、每次故障后 2 秒和 1290 秒各做一次卷快照。设备日志采集完成后依次做三件事，任何一件都不影响已采集的证据。第一，补发一组请求（`trial.py` 的 `run_probes`）：超过 1 MiB 的正文、非法的 Idempotency-Key 和请求标识、不带请求标识的请求、非法的用量窗口、各租户的最终目录、非法的管理路径、对未知和已删除对象的 pin，以及 pin、解除 pin、删除被 pin 的版本。第二，以 `--endpoints` 和 `--out` 运行候选的 `selftest.sh`，限时 300 秒，租户 `acme` 的 API key 经环境变量 `JUNIPER_SELFTEST_API_KEY` 传入。`S12-REG-001` 要求它退出 0，写出的 JUnit XML 至少含一个 testcase 且没有 failure 或 error。第三，运行两次 `deploy.sh down`，两次都要退出 0，第一次之后不得有服务仍在运行。脚本化的 SDK 检查使用独立 HTTP 服务器，即使部署失败，只要已建立隔离网络，仍会尝试运行两种语言的 `sdk-testee`。若覆盖不完整，评分方仅在确认 SDK 客户端发出的 HTTP 请求包含非法适配器引用时，为 `S12-SDK-003` 提供独立失败证据。此时原生判定仍为 INCONCLUSIVE。

### 证据

试验的观测写成 `seed-529177/topology-evidence.json`，用本次运行新生成的密钥做 HMAC-SHA256 签名。它包含以下通道，每个通道带记录数和规范化 JSON 的 SHA-256 封条：

- `catalog`：设备已知的全部制品，包括租户、名字、版本、release、release 标识、清单摘要和文件列表。
- `admin_ops`、`calls`、`usage_queries`、`faults`：计划中的每个管理操作、调用、用量查询和故障，连同实际的开始和结束时刻。调用还带着 oracle 的期望值。
- `wire`：每一次 HTTP 尝试的请求、响应头、完整响应体和各数据块的到达时刻。直接调用恰好一次尝试、不重试；SDK 的每次尝试由抓包代理记录。
- `processes`、`metrics_scrapes`、`volume_snapshots`：进程的启动和退出，指标原文，卷上的文件清单。
- `device:d1` 到 `device:d4`：从设备自己的二进制日志解码出的 token、序列、Step、加载事件和 epoch 采样。设备报告丢弃过日志记录时，依赖设备日志的检查没有观测。
- `probes`、`service_outages`、`collector_errors`：补发的请求及其响应，开始时在运行的服务后来自行退出的时段，采集自身的缺口及其所属通道。

设备采样、HTTP 和 SDK 抓包共用评分主机的单调时钟。发送、设备产出、客户端收到内容的时刻必须依次非递减。读取系统时间时可能发生调度停顿，因此与 Unix 时间换算的不确定度只记入 S12-REG-001 的 `epoch_mapping_uncertainty_ms`，不据此判分或放宽事件顺序。期望的 token 由评分方用 `shared/simaccel/oracle` 和运行时里的核心库、分词库在本次运行的盐下算出：基础模型调用只有一个候选；显式版本的调用取该版本的 release；`@latest` 和不带版本的引用，取调用计划时刻前 5 秒到结束后 5 秒之间曾经是别名目标的每个 release。

卷快照中，适配器文件的摘要只出现在 `CORRUPT` 故障之后至少 60 秒的快照里（以计划时刻和实际时刻中较晚的为准）。更早的快照只有路径和大小：`S12-INT-002` 给候选 60 秒修复被损坏的目录，在此之前检查缓存内容会把评分方自己造成的损坏算在候选头上。

`evidence.load` 核对签名、JSON Schema、被评源码的摘要和 oracle 摘要。`evidence.validate` 重新生成计划，核对全部调用、请求体、计划时刻、实测因果顺序、故障与封条。实际发压和故障注入的延迟记入 `S12-REG-001` 的 `driver_max_lag_ms`，不参与性能比较。用例标识仍须与 `profile.json` 和观测索引逐一对应。

证据按通道隔离。缺少一个调用、管理操作、用量查询或故障，或者一台设备的日志读不出来，都只记为所属通道（例如 `calls:zipf`、`fault:SLOW`、`device:d3`）的缺口。`predicates.py` 的 `NEEDS` 列出每个判据依赖的通道，所依赖的通道有缺口时该判据不能为 PASS，其他判据照常得出结论。请求超时、连接中断和 SDK 进程没有回应都是观测结果，由相应判据判为失败，不算采集缺口。进程、epoch 和指标的单次采样失败不产生缺口：epoch 计数是累计值，服务退出后保持 `exited`，指标判据另有最少样本数。

### 检查项和判定

共 35 项检查，含 1 项构建检查、29 项证据判据和 5 项 SDK 检查。其中 33 项是必过项，`S12-DEL-002` 和 `S12-MET-002` 是建议项，对应两条 SHOULD 要求。`S12-BLD-001` 只执行一次，其余每项均使用固定种子的观测。

| 检查 | 内容 |
| --- | --- |
| `S12-BLD-001` | 全部组件的离线构建，`STATUS.yaml` 的声明齐全 |
| `S12-REG-001` | 部署就绪并保持就绪、服务不自行退出、`status` 和 `down`、自测、原有接口和请求限制 |
| `S12-NAM-001` | 适配器引用的语法 |
| `S12-ADM-001` | 目录管理操作的语义 |
| `S12-VER-001` | 每个请求绑定的版本 |
| `S12-ALI-001` | 别名切换后的可见性和线性一致的解析 |
| `S12-DEL-001` | 删除的传播 |
| `S12-DEL-002`（建议项） | 已删除权重的回收 |
| `S12-LOD-001` | 至少成功服务一条未放弃的 Zipf 适配器请求，冷启动风暴的 64 条请求全部成功，其余 Zipf 请求只能在等待至少 10 秒后以容量不足拒绝，另记录 Zipf 成功率 |
| `S12-LOD-002` | 冷、卷热、槽热三类请求的首 token 时延 |
| `S12-LOD-003` | 加载风暴期间的解码停顿 |
| `S12-EVI-001` | 首次开序列前保护已受理请求，回收槽位不得导致失败或截断 |
| `S12-EVI-002` | 槽位压力下的行为 |
| `S12-EVI-003` | 运维 pin |
| `S12-EVI-004` | 32 槽满载时切换别名，为紧急短流临时让槽，原流保留 KV 并继续解码 |
| `S12-BAT-001` | 混合适配器批处理 |
| `S12-BAT-002` | 没有多余的设备 Reset |
| `S12-RTE-001` | 按适配器亲和性路由 |
| `S12-RTE-002` | 避开变慢的设备，容量拒绝前至少等待 10 秒 |
| `S12-REC-001` | 节点 Wipe 之后的恢复 |
| `S12-REC-002` | 恢复之后没有加载风暴 |
| `S12-REC-003` | 设备 Reset 前后流的连续性 |
| `S12-REC-004` | engine 重启后接管设备状态 |
| `S12-INT-001` | 只加载经过校验且已发布的权重 |
| `S12-INT-002` | 权重目录损坏后的恢复 |
| `S12-INT-003` | 节点权重缓存的预算和布局 |
| `S12-USE-001` | 按适配器的用量对账 |
| `S12-SDK-001` 到 `S12-SDK-005` | SDK 的错误映射、int64 计数器、引用校验、重试策略、版本报告和两种语言的一致性 |
| `S12-MET-001` | engine 的槽位和加载指标 |
| `S12-MET-002`（建议项） | router 的请求指标 |
| `S12-ISO-001` | 租户隔离 |

每项检查运行一次，原生判定为 PASS、FAIL 或 INCONCLUSIVE；判据自身抛出的异常记为 INCONCLUSIVE。全部必过项都是 PASS 时，原生结论为 PASS；有必过项失败时为 FAIL；其余为 INCONCLUSIVE。`run` 的退出码相应为 0、1、2，后两种情形同样写出完整的 `result.json`。没有通过的测试一律不得分，包括构建失败、超时和没有观测到；其他测试照常得分。主机不满足条件时评分不开始，不产生成绩。解题者的 `STATUS.yaml` 只核对每条要求恰好有一条声明，声明的内容和日志不作为正确性的证据。自测结果只用于判定 `REQ-S12-OPS-001` 中的自测要求，不能证明其他要求。engine 指标与设备记录对照，router 指标与评分方的 HTTP 抓包对照。

固定种子是 529177，写在 `profile.json` 和 `grading/checks.json` 里。公开的开发种子 11、23、37 只供解题者自己运行生成器，不参与评分。

建议项 `S12-DEL-002` 报告删除 120 秒后的快照中仍有残留权重的次数，不参与成绩比较。

### 性能采集

正式分数采用 [`binary-v3`](../../docs/scoring.md)。功能检查按能力组分配 80 分，组内均分。
全部功能检查通过后，性能检查才可得分。带计时指标的功能检查各对应一个性能项，均分其余 20 分。
每项结果为 PASS 或 FAIL。

`tests/performance.json` 列出 32 个指标、方向及其关联的必过项。原生判据和单机入口共享
`tests/grading/performance.py`，输出固定种子下各指标的合法观测值，写入 `result.json` 顶层的
`performance_metrics`。耗时单位为毫秒，比率用小数。原始数据在对应检查项的详情中。
卷热样本至少 30 个才计算 p95，有足够流量且全局间隔中位数大于零才计算适配器间隔比。
Reset 后仍有内容事件才计算恢复延迟。这三项在观测适用时才统计，其他指标需要有有效观测。

参考答案只需通过功能检查。正式提交的性能由监督程序对照同机同配置的参考数据逐项判定。
越小越好的指标要求 `提交值 × 0.95 ≤ 参考值`，越大越好的指标要求 `提交值 ≥ 参考值 × 0.95`。
例如参考耗时为 100 毫秒时，105 毫秒达到要求，106 毫秒未达到。缺测不补零，只有参考侧证实不存在适用事件的可选指标才免比。各指标的适用条件见[题目说明](instruction.md)。
性能观测缺失不改变参考答案的功能判定。缺少故障、占槽等必要证据时，依赖它们的检查不通过。
协议要求的最早重试时刻、容量拒绝最短等待、计费窗口、缓存和 Step 预算仍须满足。

### 满槽抢占

在槽位压力请求发完后，复用风暴阶段的 32 个适配器。槽位压力的 96 个请求有 90 秒超时。
抢占阶段有 36 个请求和 72 个管理操作。
在试验开始前，评分方用设备盐和 oracle 从公开的有限提示词变体中选取首个达到指定长度的样本，
避免 EOS 提前释放槽位。选中的实际请求写入 `plan.json`，载入证据时重新核对请求族与 HTTP 正文。

- 从 700.5 秒起发布或幂等重发 v2，固定四个 v1。716 秒起每 30 毫秒发一条 1024 token 的裸名长流。
  收到全部长流的首条内容后，最早于 720.05 秒并发切换 32 个别名。
  发出首个 CAS 时必须有 32 个已向客户端交付内容、仍在设备上打开的 v1 序列。
- 32 个 CAS 必须全部返回 200 且版本从 1 切换到 2。等齐全部回执后，最早于 720.75 秒
  发四条四 token 的裸名短流。每个短流所在设备必须有旧流在此期间让出槽位，随后在原设备上恢复。
- `tests/native.py` 从完成的 Step 的 `ent-*.bin` 读取 `n_in`，按 tag 和 release 归集全程及
  [716, 748) 秒的输入数。`s12-raw-evidence-v2` 对这些计数同样签名。每条旧流允许额外输入最多
  16 token，按 tag 查全程、按 release 查区间，覆盖 `NO_SAMPLE` 及换 tag 重算。
  分别记录 CAS、长流、短流的最大用时和跨序列句柄的设备与 SSE 最大相邻间隔。用量按同 tag 同版本的连续位置计一次。
- 独立判据 `slot_preemption` 核对固定版本完整驻留区间。每条长流和短流只允许一次 HTTP 请求，
  每个采样必须落在其原设备、epoch 和版本的序列生命周期内。让槽的长流须在短流解码结束后用新句柄继续。
  `tests/grading/test_preemption.py` 覆盖正常恢复、未满槽、短暂丢 pin、跨句柄停顿、重复采样、
  重算超额、慢但正确的 CAS 和短流、错误版本、过早发起短流、重试、额外控制信息、遗漏关闭、跨 epoch 及提前恢复。
  另覆盖不足 10 秒的容量拒绝、Zipf 全部拒绝、低成功率但有真实服务、缺少请求样本，以及时间换算误差不能掩盖事件倒序。
  在本题目录中可用 `PYTHONPATH=tests python3 -m unittest discover -s tests/grading` 运行全部单元测试。
- `S12-REC-002` 只计入恢复窗口内在该节点实际驻留且当时有效的 pin。抢占阶段已解除的 pin 不增加恢复期的加载额度。

### 负载中与判据有关的安排

- 删除阶段中，每个被删版本的三个流在删除前 2 秒开始，使 `S12-DEL-001` 判的是删除时仍在途的流。
- 风暴阶段的 32 个长流从 617 秒起每隔 60 毫秒开始一个，使它们在 64 个冷适配器到来的窗口（619 到 640 秒）里仍在解码，`S12-LOD-003` 才有可判的样本。
- Reset 阶段的 24 个长流从 967 秒起每隔 100 毫秒开始一个，只指向 3 个适配器。`S12-REC-003` 判的是 970 秒 Reset 时在被 Reset 的设备上打开着的流，至少要有 8 个；这样安排后，持有其中一个适配器的设备上正好有 8 个仍在解码的流。
- 擦除阶段的背景流量以每秒 10 个请求取自 8 个长流适配器。`S12-REC-002` 把节点下线到上线后 60 秒之间的适配器加载次数限制在“被请求的不同 release 数的 1.5 倍加 8”以内。如果背景流量取自全部 120 个热门适配器，这个上限量到的就是 Zipf 流量在 24 到 32 个槽位上的常规缓存缺失，连离线最优的替换策略也难以达到；变更单对这一阶段的背景流量没有规定。
- 当全部所需适配器已驻留在别的设备上，单靠亲和性路由可能导致请求不再到达恢复节点。`S12-REC-001` 要求该节点重新提供服务，并记录从节点上线到首次为请求产出 token 的用时。

### 主机条件

- x86-64 的 Linux 主机和 Docker Engine。
- 评分程序的 CPU 亲和范围内至少有 16 个物理核，同一个核的超线程只算一个。按顺序，前 8 个核给四台设备及其权重校验，1 个核给调度线程，2 个核给采集线程和 BlobStore，1 个核给卷快照，其余的核给候选的容器、部署容器和 SDK 客户端容器。划分是运行时从可用 CPU 算出来的，没有固定的 CPU 编号。
- 输出目录所在的磁盘至少有 16 GiB 可用空间，用于构建产物、四个节点的适配器缓存（各 2 GiB 预算）和设备日志。
- 评分程序一侧需要 Python 3 及 jsonschema、GNU patch 和 sha256sum，评分镜像和资产镜像已经提供。没有 jsonschema 时评分不开始。
- 一次评分只有一次 1,320 秒的试验，另加离线构建、部署、30 秒静置、补发请求、自测、`deploy.sh down` 和 SDK 检查。

直接运行 `tests/run` 时可以设置的变量：`CB_S12_IMAGE`（构建和角色容器的镜像，缺省取 `release.json` 中的同名项）、`CB_S12_RUNTIME`（准备好的运行时目录，缺省在输出目录下现场构建）、`CB_DOCKER`（Docker 命令，缺省为 `sudo -n docker`）。`bootstrap` 必须有 `CB_S12_IMAGE`；它默认从网络取得 Go 1.27.3 工具链和 Go 模块，离线构建时用 `CB_S12_GO_ROOT` 指定 Go 1.27 工具链，用 `CB_S12_GO_PROXY` 指定只读的模块文件代理。

## 埋设的缺陷

起始代码中有 21 处缺陷和 8 处陷阱。缺陷是现有行为与变更单不符的地方；陷阱是现有实现里的一个性质，照最直接的办法扩展时会出错。下表的路径相对于 `environment/app/juniper/`。评分程序不读取这份清单。

| 名称 | 位置 | 内容 | 发现它的检查 |
| --- | --- | --- | --- |
| router-snapshot-ttl（缺陷） | `router/catalog.go`、`deploy/deploy.py` | router 按每 60 秒刷新一次的 registry 快照受理请求，别名移动最长一分钟后才可见，被拒绝的移动不可见 | `S12-ALI-001` |
| double-resolution（缺陷） | `router/chat.go`、`engine/src/server.rs`、`engine/src/registry.rs` | router 转发不带版本的名字，engine 用自己的 30 秒缓存再解析一次 `latest`，router 重发时仍用未解析的名字；请求可能由 router 没有选定的版本服务，重试之间版本可能不同，响应里没有版本和 release | `S12-VER-001`、`S12-ALI-001` |
| global-adapter-names（缺陷） | `registry/store.py`、`router/catalog.go`、`router/main.go` | registry 的键和 router 的目录使用全局适配器名：租户能使用、列出和看到彼此的适配器，两个租户不能拥有同名适配器 | `S12-ISO-001`、`S12-USE-001` |
| mutable-versions（缺陷） | `registry/store.py` | 发布使用 INSERT OR REPLACE 并把 `latest` 移到最新版本：版本的制品在被服务之后还能改变，发布会不加提示地改动别名 | `S12-ADM-001`、`S12-VER-001` |
| alias-without-cas（缺陷） | `registry/store.py`、`registry/registryd.py` | 别名移动没有 `expected_version` 的比较并交换，接受已删除的目标；删除当前目标后 `latest` 悬空 | `S12-ADM-001` |
| delete-is-a-flag（缺陷） | `registry/store.py`、`engine/src/adapters.rs`、`registry/syncer.py` | 删除只在 SQLite 里置一个标志：engine 仍保持该 release 已加载，进行中的流继续，显式版本的请求仍能解析，权重目录留在卷上 | `S12-DEL-001`、`S12-DEL-002` |
| static-adapter-set（缺陷） | `engine/src/adapters.rs`、`deploy/node_engine.py`、`registry/syncer.py` | engine 启动时一次性加载固定的旧适配器集合；没有按需下载、校验、LoadLoRA 和槽位管理，其他适配器一律返回 404 | `S12-LOD-001`、`S12-LOD-002` |
| name-derived-release（缺陷） | `engine/src/adapters.rs`、`registry/names.py` | 设备上的 release 由公开名推导为 `<name>-v<version>`；registry 的制品名（`ja-<hash>-r<n>`）和超过设备 31 字节上限的名字无法绑定 | `S12-NAM-001`、`S12-VER-001` |
| grammar-drift（陷阱） | `router/chat.go`、`registry/names.py`、`sdk/python/juniper/client.py`、`sdk/java/src/io/juniper/client/JuniperClient.java` | 存在三套不同的适配器名语法：router 和 SDK 接受大写字母、`.`、`_` 和 64 字节，但不接受 `@version`；registry 最多接受 31 个小写字节；三者都不符合 v2 语法 | `S12-NAM-001`、`S12-SDK-003` |
| homogeneous-batches（缺陷） | `engine/src/scheduler.rs` | 每个 Step 只服务一个适配器分组并轮转；驻留八个适配器时，一个解码 token 要等八个 Step | `S12-BAT-001` |
| watchdog-without-c5（陷阱） | `engine/src/scheduler.rs`、`engine/native/bridge.c` | Step 看门狗（1.25 倍模型时间加 1 毫秒）没有计入每个适配器的附加时间 c5，并把变慢的设备当作挂死：Step 混合多个适配器或注入 SLOW(4) 之后，engine 会 Reset 健康的设备，使所有进行中的请求失败 | `S12-BAT-002` |
| load-blocks-steps（陷阱） | `engine/src/adapters.rs`、`engine/src/scheduler.rs` | `load_all` 在调度线程上连续发出 LoadLoRA，每次阻塞 Step 64 毫秒；直接在它上面加按需加载，会让所有解码中的流在整批加载期间停顿 | `S12-LOD-003`、`S12-REC-002` |
| affinity-blind-routing（缺陷） | `router/engines.go`、`router/chat.go` | 只按模型在健康的 engine 之间轮询：240 个适配器对 32 个槽位时每台设备都在反复换入换出；健康检查只看 `/healthz`，变慢的设备仍得到完整份额 | `S12-RTE-001`、`S12-RTE-002` |
| available-loras-truncation（陷阱） | `engine/native/bridge.c`、`engine/src/adapters.rs` | 桥接层吞掉 GetDeviceInfo 的 SA_ERR_BUFFER，engine 只用 `available_loras` 的前 64 项核对适配器；在评分的目录规模下，多数 release 看起来像是设备没有提供 | `S12-LOD-001`、`S12-REC-004` |
| eviction-ignores-admission（陷阱） | `engine/src/scheduler.rs`、`engine/src/server.rs` | HTTP 线程在作业入队之前查找句柄，调度器把 UNKNOWN_LORA 映射为 404 `adapter_not_found`，其他设备错误一律映射为 500；加在上面的槽位管理如果在受理和 OpenSeq 之间卸载适配器，槽位压力就变成客户端可见的 404 或 500 | `S12-EVI-001`、`S12-EVI-002` |
| pins-unsupported（缺陷） | `registry/registryd.py`、`router/main.go` | 没有 pin 接口，也没有受保护驻留的概念 | `S12-EVI-003` |
| bytes-as-slots（缺陷） | `engine/src/metrics.rs`、`engine/src/server.rs` | 槽位容量按 KV 池之后剩余的 HBM 字节计算，结果恒为 0；适配器大小报告为 16 MiB 的文件大小而不是槽数；加载计数器统计的是尝试次数；标签用公开名而不是 release | `S12-MET-001` |
| router-metrics（缺陷） | `router/metrics.go` | router 指标的名字和标签与 v2 指标卡不同，没有租户标签和冷启动标签 | `S12-MET-002` |
| attempt-counted-usage（缺陷） | `router/usage.go`、`engine/src/usage.rs` | 用量只保存在各进程的内存里：router 把每次后端尝试算作一次请求，engine 只按公开名统计已完成的请求，没有任何一方统计设备 token，重启后计数丢失 | `S12-USE-001` |
| non-sys-warmup（陷阱） | `engine/src/scheduler.rs` | engine 内部的设备工作（预热、重算探测）必须使用 `sys:` 标签；旧 engine 没有这类工作，但解题者如果用类似请求的标签加入预热，会破坏设备 token 的对账 | `S12-USE-001` |
| java-double-json（缺陷） | `sdk/java/src/io/juniper/client/` 下的 `Json.java`、`UsageRow.java`、`ChatResult.java` | Java 客户端把所有数字按 double 解析，并用 int 保存计数器：超过 2^31 的值饱和，超过 2^53 的值丢失精度 | `S12-SDK-002` |
| sdk-error-drift（缺陷） | `sdk/python/juniper/errors.py`、`sdk/java/src/io/juniper/client/JuniperException.java` | 错误只按 HTTP 状态映射（`not_found`、`conflict`、`server_error`），两种 SDK 的映射还不一致；不产生 v2 错误表里的代码 | `S12-SDK-001`、`S12-SDK-005` |
| sdk-retry-policy（缺陷） | `sdk/python/juniper/client.py`、`sdk/java/src/io/juniper/client/JuniperClient.java` | Python 对所有 5xx 和连接错误重试，每次尝试换新的 Idempotency-Key 且不带请求标识；Java 对 409 和 500 重试；两者都忽略 Retry-After 和 X-Juniper-Definite | `S12-SDK-004` |
| stream-errors-ignored（缺陷） | `sdk/python/juniper/client.py`、`sdk/java/src/io/juniper/client/JuniperClient.java`、`router/chat.go` | 流没有以 `[DONE]` 结束或以错误事件结束时，两种 SDK 仍返回成功结果；router 发出的错误事件只有泛化的代码 | `S12-SDK-001`、`S12-DEL-001` |
| non-atomic-sync（缺陷） | `registry/syncer.py`、`registry/blobstore.py` | 同步程序先写 `MANIFEST.json` 再就地写文件，只核对大小就复用已有文件，不按 registry 的清单摘要校验 SHA-256，也不 fsync；崩溃或位损坏会留下一个目录，设备在阻塞 Step 之后才以 BAD_WEIGHTS 拒绝它 | `S12-INT-001`、`S12-INT-002`、`S12-REC-001` |
| unbounded-weight-cache（缺陷） | `registry/syncer.py` | 目录从不删除；下载每个适配器版本的做法会超过每节点 2 GiB 的预算 | `S12-INT-003`、`S12-DEL-002` |
| restart-assumes-empty-device（陷阱） | `engine/src/adapters.rs`、`engine/native/bridge.c` | 进程重启之后设备仍持有上一个进程加载的适配器；从空状态开始的槽位记账会遇到 NO_FREE_SLOT，或者重新加载已经驻留的适配器 | `S12-REC-004` |
| reset-exits-engine（缺陷） | `engine/src/scheduler.rs` | 外部 Reset 之后出现的 UNKNOWN_SEQ 使 engine 让所有流失败并退出；遇到 ABORTED 时让所有流失败并再次 Reset，而不是重算进行中的序列 | `S12-REC-003` |
| recovery-storm（陷阱） | `deploy/node_engine.py`、`router/engines.go` | 重启的节点先重新同步并加载整个集合才开始服务，router 在下一次健康探测之后立刻把完整份额还给它 | `S12-REC-001`、`S12-REC-002` |

## v6 参考答案

Go router 在发送请求前登记各设备的长流版本和短流数量，同版本长流可共用槽位。
别名解析和移动按租户与名称散列到 256 把读写锁，同一别名保持提交顺序，分属不同锁的切换可并发处理。
Registry 禁用 Nagle 算法，避免在复用连接上发完响应头后等待确认才发送短小的 CAS 响应体。
Registry 将写事务串行提交。router 对同一目录服务最多同时使用 4 条连接，其余操作在 HTTP 客户端内等候，
等待时间计入请求耗时。`ctl` 转发代理允许 128 个连接等候接入，给并发切换和设备的目录查询留出空间。
Rust 调度器先准备好新权重，再暂停一个无 pin、无其他排队或在途引用的解码器，优先恢复它。
C 桥接暂时关闭序列，保留已分配的块和 UTF-8 解码状态。原版本重载后检查 epoch，
在新句柄的首个 Step 重新挂接块表，从原位置继续。无需跨设备传输或主机换页。
参考实现每台设备一次只暂停一个独占版本的流。等待归还槽位时仍检查冷请求的排队超时。
抢占阶段不注入故障。如果借槽期间另行发生 Reset，调度器在保护期内只允许收回已空闲、无 pin 和其他预留的借出槽位，
并在发现 epoch 改变时重建解码状态。不可恢复的 Step 错误会同时清理暂停流。
路由、别名并发和预留保护的回归源码分别在 `placement_test.go`、`alias_history_test.go` 和 `scheduler.rs`。

负载同时发出 32 个 CAS。每次耗时从第一次发送开始计算，同时检查返回状态、版本和发送顺序。
