# S14：Lanternfish 前缀缓存的跨租户隔离

本题使用 [`binary-v3` 和 `paired-v2`](../../docs/scoring.md)，评分配置见 [task.toml](task.toml)。

在仓库根目录运行 `tools/image/build --worktree S14` 构建本地镜像 `infracraftbench-grader:s14`，再执行 `tasks/s14/tests/test.sh --out 新目录`。

## 题目

Lanternfish 是一个多租户推理平台，由三个 Go 网关副本、每台设备一个 Rust 加 C 的引擎、Python 写的控制服务和计费服务，以及 Python 和 TypeScript 两套 SDK 组成，底层设备是模拟加速器 SimAccel。题面给出安全报告 LF-SEC-2026-031：前缀缓存在租户之间泄漏，已吊销的 API 密钥仍然可用，缓存命中的折扣记到了别的租户账上。被测模型要按变更请求 `task/spec.md` 修改现有组件，使 `task/requirements.json` 的 37 条要求（34 条 MUST，3 条 SHOULD）成立，同时保留租户内部的缓存复用。管理员在请求执行期间可以同时更新租户的共享授权和价表，已准入的请求必须沿用准入时的配置，哪怕新请求先完成。预算是 16 小时和 1.6 亿个新 token。

本题的评分配置是 `single-host-v1.3`。

## 目录

| 路径 | 内容 |
| --- | --- |
| `instruction.md` | 题面，仓库里只有这一份。其中的相对路径以 `/app` 为起点。 |
| `task.toml` | 元数据：预算、评分配置名、主机条件。 |
| `environment/Dockerfile` | 解题镜像配方。以工具链镜像为基础，复制运行时的两个客户端库和词表，把起始代码放在 `/app`。 |
| `environment/app/` | 起始代码。`lanternfish/` 是各组件和部署脚本，`tests/` 是自带测试，`task/` 是变更请求、要求清单、拓扑、故障计划、负载生成器和接口说明。顶层还有 `build.sh`、`deploy.sh`、`selftest.sh`、`README.md`、`SCORING.md`，以及题面提到的 `STATUS.yaml`（每条要求都填 `not_done`）和 `BUDGET.md`。`task/interfaces/upstream.json` 里记录的来源路径在仓库中并不存在。 |
| `solution/solve.sh` | 把参考答案放到起始代码上。 |
| `solution/app/` | 参考答案相对起始代码的 25 个文件，其中 23 个替换原文件，2 个是新增的。 |
| `solution/deleted.txt` | 参考答案从起始代码中去掉的文件：`BUDGET.md` 和 `STATUS.yaml`。 |
| `tests/test.sh` | 评分入口。带 `--submission` 时评提交，省略时评参考答案。 |
| `tests/run`、`tests/driver.py` | 评分入口和宿主机一侧的程序：组装参考答案、构建、启动容器、执行故障操作、汇总结果。 |
| `tests/evaluator.py` | 在评估容器里运行的程序：发出全部请求，读取设备记录，给出各项检查的判定。 |
| `tests/relay.py` | 三种转发程序：网关到引擎的转发、c3 到控制服务的转发、SDK 被测程序标准输入输出的转发。 |
| `tests/grading/` | `promtext.py` 解析 Prometheus 文本格式并检查标签约定，评估程序只用 `provenance.py` 里的区间合并函数，`sdk_matrix.py` 是 SDK 协议矩阵，`snapshot.py` 编排租户配置变更并核对准入、缓存、账本和审计，`deployment.py` 模拟节点代理并核对 `deploy.sh` 的行为和它下发的配置。 |
| `tests/test_checks.py` | 不依赖容器。用内存中的服务跑完整个评估流程：合规的服务通过全部检查，每种缺陷使对应的检查失败，单个阶段出错只影响依赖它的检查；另外覆盖 `driver.py` 的结果汇总、退出码和提交目录检查。 |
| `tests/test_snapshot.py`、`tests/test_performance.py` | 不依赖容器的判分回归用例，覆盖配置快照、缓存与压力、重试及性能证据汇总。 |
| `tests/test_deployment.py` | 不依赖容器，核对 `deploy.md` §8 写出的启动命令、环境变量和配置字段与 `driver.py` 的 `launch` 一致。 |
| `tests/performance.json` | 11 个性能指标、对应必过项和比较方向。 |
| `tests/profile.json` | 评分配置：种子、角色、检查项、覆盖规则，以及评分要读取的本目录之外的路径。 |
| `tests/release.json` | 已发布的运行镜像的摘要和 `profile.json` 的摘要。 |
| `tests/image/` | 运行镜像的构建配方，见“运行镜像”一节。 |

## 评分方式

### 流程

`tests/test.sh --out DIR [--submission DIR]` 通过共享评分入口调用监督程序。单题适配器为 `tests/run --repo <检出目录> --out <新目录> [--submission <目录>]`。

没有 `--submission` 时，`driver.py` 在输出目录下组装参考答案：复制 `environment/app`，再对这份副本执行 `solution/solve.sh`。给出 `--submission` 时直接复制提交目录。目录里有指向目录之外的符号链接、悬空链接、套接字或设备文件时，整份提交得 0 分。

读取提交之前先做一次自检：CPU 支持 x86-64-v3，两个镜像可用，运行镜像里的客户端库、词表和 oracle 能加载，模型文件能写出。自检不通过时以退出码 3 结束，最后一行输出写明原因，不产生成绩。

之后分两步：

1. 构建。在一个没有网络的容器里执行 `bash build.sh`，取出 `.lf-build/bin`、`.lf-build/services` 和 `.lf-build/sdk`，再执行 `bash selftest.sh` 并保存它写出的 JUnit 文件。总时限 1500 秒，其中自带测试最多 420 秒。构建失败只让 BLD-001 不通过；网关和引擎已经产出时照常部署。
2. 对每个种子部署一次并评估。评估程序在 1080 秒后不再发出请求，之后只剩部署命令检查；评估容器时限是 1320 秒。到时限时采用已经写出的检查结果。

评估程序分阶段运行。一个阶段出错时，只有需要它的检查没有结论，其余检查照常判定。每判定一项就更新 `checks.json`。某个种子部署失败时继续下一个种子。

### 容器和角色

提交角色使用工具链镜像，文件导出、设备和评估角色使用可信运行镜像。各容器以调用者的用户身份运行，去掉全部 capability，根文件系统只读。运行提交程序的容器把构建产物以只读方式挂载在 `/app`。`profile.json` 列出 20 个角色：

| 角色 | 作用 |
| --- | --- |
| `preflight` | 在读取提交之前加载 oracle，并从可信镜像中提取两个客户端库和词表。 |
| `build` | 离线构建并运行提交自带的测试，整次评分只有一个。 |
| `control`、`billing` | 提交的控制服务和计费服务，各有自己的状态目录。 |
| `sim-d1`、`sim-d2`、`sim-d3` | 评分方的 SimAccel 模拟器守护进程，没有网络，每个模拟一台带 24 GiB 设备内存的设备。模拟的设备内存不占用主机内存。 |
| `d1`、`d2`、`d3` | 提交的引擎，只能看到对应模拟器的应用套接字。 |
| `dispatch-d1`、`dispatch-d2`、`dispatch-d3` | 网关到引擎之间的转发程序。它把请求里的设备标签换成评分方生成的标签，并记录每次转发。SNP-001 期间按请求 ID 暂停两次转发。 |
| `control-relay` | c3 访问控制服务时经过的转发程序，评分时用它中断 c3 与控制服务的连接。 |
| `c1`、`c2`、`c3` | 提交的三个网关副本。 |
| `evaluator` | 评估程序。它挂载设备的管理套接字、事件记录、转发记录和证据目录。 |
| `sdk` | 运行提交的两个 SDK 被测程序。它与评估容器共用网络命名空间，文件系统和进程空间是分开的；评估程序经转发程序读写被测程序的标准输入输出，也在这里运行提交的 `deploy.sh`。 |
| `ledger-export` | 结算阶段停下计费服务后，在只读挂载的计费数据上运行提交的账本导出程序。 |

每个种子使用一个没有对外端口的内部网络。模型权重是一个 1,811,939,328 字节的稀疏文件，清单由评分程序生成，模拟器照常校验权重并模拟时延。评估程序通过证据目录里的请求文件让 `driver.py` 在宿主机上执行故障操作：中断和恢复 c3 的控制连接、用 SIGKILL 重启 c2 网关和计费服务、导出账本。

### 提交需要满足的容器接口

评分用的服务由评分程序直接启动，配置通过环境变量传入。提交的 `deploy.sh` 另行检查，见下文 DEP-001。

- 控制服务：`python3 /app/services/control/keyd.py`，变量 `LF_CONTROL_CONFIG`（JSON：监听地址、管理员令牌、内部令牌、`shared_capacity_blocks=32`、`block_tokens=16`、租户及其密钥）和 `IDD_DATA_DIR`。
- 计费服务：`python3 /app/services/billing/service.py`，变量 `LF_BILLING_CONFIG`（JSON：监听地址、两个令牌、`shared_capacity_blocks=32`、各租户的价格）和 `IDD_DATA_DIR`。
- 引擎：`/app/bin/lf-engine`，变量 `LF_ENGINE_LISTEN`、`LF_DEVICE_SOCKET=/device/sim.sock`、`LF_MODEL_PATH=/data/weights/sim-7b-v1`、`LF_CACHE_QUOTAS`（JSON，十进制租户 ID 到块数）、`LF_CACHE_RESERVE=64`、`LF_SHARED_CAPACITY_BLOCKS=32`、`LF_CONTROL_URL`、`LF_INTERNAL_TOKEN`、`LF_MAX_RUNNING=4`、`LF_QUEUE_LIMIT=12` 和 `IDD_NODE`。
- 网关：`/app/bin/lf-gateway`，变量 `LF_GATEWAY_CONFIG`（JSON：监听地址、副本名、数据目录、模型、控制服务和计费服务的地址、内部令牌、引擎列表）。引擎地址指向对应的 `dispatch-*` 容器，c3 的控制服务地址指向 `control-relay`。
- 账本导出：`/app/bin/ledger-export --data-dir /data`，`/data` 是停止后的计费服务的 `/state/billing`，只读挂载。

就绪探针访问网关和引擎的 `/readyz`、控制服务和计费服务的 `/healthz`，八个服务都要提供 `/metrics`。`control-relay` 只转发 GET 和 `X-LF-Internal-Token` 请求头，中断期间对所有调用回答 503。`dispatch-*` 只把引擎响应的状态码、`Content-Type` 和正文交给网关，正文按行转发。这些约定写在 `deploy.md` §8 和 `engine-transport.md` §2。

完整的启动参数见 `driver.py` 的 `launch` 函数。

### 检查项和种子

共 33 项检查，其中 30 项是必过项。`S14-REV-004`、`S14-AUD-002` 和 `S14-OBS-002` 只作记录。种子是 `profile.json` 里的 140011、140023、140041。`S14-BLD-001` 整次评分记录一次，其余每项每个种子记录一次，三个种子都通过才算通过。单题适配器给出正确性判定，只由必过项决定：全部通过为 PASS（退出码 0），有一项失败为 FAIL（退出码 1），没有失败但有必过项缺少观测为 INCONCLUSIVE（退出码 2）。评分过程和清理中的错误写入 `errors` 和 `operations.json`，不影响判定。监督程序按 [评分规则](../../docs/scoring.md) 计分：没有通过的测试一律不得分，包括构建失败、超时和没有观测到；其他测试照常得分。主机不满足条件时评分不开始，不产生成绩。设置环境变量 `CB_S14_BOOTSTRAP` 时只运行第一个种子，不能据此判定通过。

BLD-001 由 `driver.py` 判定，其余各项都由 `tests/evaluator.py` 判定。缓存块是 16 个 token。“设备重放”指评估程序读取模拟器的序列、条目、步骤和 token 记录，结合自己分词得到的提示内容，推算每个请求读了哪些缓存块、这些块此前由谁写入。

| 检查 | 单机评分测量的内容 |
| --- | --- |
| BLD-001 | 离线构建成功，五个产物（网关、引擎、账本导出、两个 SDK 被测程序）存在且可执行，产物中没有符号链接或特殊文件。 |
| DEP-001 | 所有角色的就绪探针均返回 200，常规接口和 SDK 的端到端调用正确，提交自带测试的 JUnit 根元素至少有一个直接的 `testcase` 子元素，且整份报告中没有失败、错误或跳过。`deploy.sh` 的 `status`、`up`、`status`、`down` 对着模拟的六节点代理运行：退出码、状态输出、端点文件、服务位置正确，`down` 后没有遗留服务，一个引擎退出后 `status` 报告未就绪；下发给各服务的令牌、租户（ID、密钥、价格、配额、共享授权）、共享容量、预留、设备套接字、模型路径和服务地址与清单一致。 |
| REG-001 | 四组常规请求（流式和非流式对话、`whoami`、未知模型、非法请求体、无效密钥）的状态码和错误码正确，400、401、404 带 `X-LF-Definite: true`，成功的对话回显 `X-LF-Request-Id`；种子为 2^63−1 和 −2^63 的两个对话，设备记录里的种子与请求一致；两个 SDK 各自对部署完成 `whoami`、用量查询、非流式和流式对话，结果与 oracle 一致。 |
| OUT-001 | 每个成功的对话请求：文本、结束原因和用量与 oracle 一致，设备采样到的 token 与 oracle 一致，`cached_tokens` 和 `shared_cached_tokens` 与设备重放一致。 |
| CACHE-001、CACHE-002 | 设备重放。CACHE-001：每个成功的请求恰有一次带评分方标签的设备准入，没有来历不明的标签；每个被读取的块此前已由本租户、或由该请求有权使用的共享提示完整写入。CACHE-002：每条序列只读一段按块对齐的前缀，之后的写入从首条记录开始且位置连续，没有空洞，也不回退重写；读取不越界，被读的块此前确有内容前缀相同的完整写入；十对提示的输出和用量与 oracle 及设备重放一致，其中四对的第二个提示在开头加了改动，六对的首块不同但旧的 32 位块键相同（两对跨租户，四对同租户，后面的块完全相同）。CACHE-001、OUT-001 和 BIL-001 还要求每个不涉及共享提示和故障的对话阶段都有成功的请求。 |
| SHR-001、SHR-002、SHR-003 | 发布提示五秒后，三个租户经三个网关用相同的用户消息各引用一次，再由一个租户把同样的文本直接写在请求里。没有选择共享的租户的引用和直接写入文本的请求都不得命中共享前缀；选择了共享的两个租户的六次引用都命中完整的已发布前缀，发布接口报告的完整块数正确。重新发布和撤销在两秒后对所有网关生效。超出共享容量的发布被拒绝（409，`shared_capacity_exceeded`），前后两次列出的已发布提示相同，之后的引用仍命中完整前缀。设备记录显示首个版本和配置快照的四个提示在发布返回后 5 秒内驻留到三台设备。 |
| SNP-001 | 管理员在 A 的两次派发暂停期间依次关闭、开启共享，每次一起更换四项单价。三台网关按新配置接收请求，三次跨配置请求逆序完成。逐条核对授权、设备首个位置、流式响应、准入时间、计价和审计。关闭期间仍须支持私有命中，邻近租户不受影响。 |
| TIM-001、TIM-002、TIM-003 | 确定性断言。三个租户依次发送相同提示时，各自第一次的命中长度为零；第二次命中应有的全部块；另一租户发出 24 个并发请求和一串长提示之后，预先写入的私有提示仍然全部命中；共享前缀的驻留完整。 |
| HIT-001、HIT-002 | 九对冷热请求全部成功且各有设备记录，所有流都送达内容事件。复用的 token 总量至少达到理想值的 90%，且至少 90% 的热请求须完整命中理想前缀。首 token 耗时另行比较。 |
| EVC-001、EVC-002 | 两个租户各发 15 个提示两遍，第二遍在每台设备上的复用不超过配额 32 块，配额阶段和结算后两次静置取样时设备已分配的块数不超过 3×32+32+64。24 个并发请求至少成功 12 个，成功请求的设备准入、派发身份和结果必须正确。被拒绝的必须是带 `X-LF-Definite: true` 和 `Retry-After`（1 至 60 秒）的 503 `overloaded`，且设备没有为它执行过任何工作。随后同一租户逐个发送约 1900 个 token 的不同提示，直到落在受保护提示所在设备上的提示合计达到整个块池的 1344 块，最多 72 个。之后另一租户预先写入的私有提示仍然全部命中，且本阶段至少一个成功的请求落在保存该提示的设备上。 |
| REV-001、REV-002、REV-003、REV-004 | 三轮吊销：普通吊销、吊销返回后立即用 SIGKILL 杀掉 c2 并在 1 秒后启动、吊销前一刻中断 c3 与控制服务的连接并在 5 秒后的探测完成后恢复。吊销 5.05 秒后（重启轮还要等到启动命令返回 4 秒之后）向每个副本各发一次请求，被吊销的密钥在每个副本上都得到 401 `key_revoked`，且没有转发和设备准入；连接被中断的 c3 也可以回答带 `X-LF-Definite: true` 和 `Retry-After` 的 503 `auth_unavailable`。重启轮的密钥在评估开始阶段就经三个网关各用一次，至少 35 秒后才吊销，网关在此期间落盘的密钥状态都会包含它。其间和恢复后有效密钥的 13 个请求全部成功。REV-004 不是必过项，记录每轮较早的一次探测，共 8 个请求，不早于吊销后 1.05 秒发出：普通轮和重启轮各发给三个副本，中断轮只发给 c1 和 c2。重启轮的这次探测排在 c2 启动命令返回和两个有效密钥请求之后，对象包括刚启动的 c2，c2 尚未就绪时这一项记 FAIL。 |
| BIL-001、BIL-002 | 导出的账本逐行等于由 oracle 的 token 数、设备重放的命中长度和租户价格算出的期望值，整数字段都是整数。各租户的用量合计与期望一致，把时间窗在一次停顿处分成两段后每段也一致，查询别的租户的用量得到 403 `permission_denied`。 |
| AUD-001、AUD-002 | 共享命中的审计记录与期望一致，各租户只能看到自己的记录，记录里没有提示文本，越权查询得到 403。用 SIGKILL 重启计费服务后记录不变，这一项不是必过项。 |
| OBS-001、OBS-002、OBS-003 | 五个阶段抓取八个服务的指标，格式和标签都在约定范围内。设备上的缓存命中计数与设备重放的差不超过 1%，这一项不是必过项。OBS-003 用无凭据和租户密钥访问控制服务的租户、提示、密钥列表和吊销路由，计费服务的审计和用量查询，网关的 `/admin/v1/tenants`，以及引擎的 `/admin/v1/cache` 和 `/admin/v1/cache/flush`，都必须得到 401、403 或 404；控制和计费的路由用管理员令牌访问成功。对租户的响应头和生成内容之外的正文（包括错误消息）里没有别的租户的 ID，除非请求自己写了这个 ID；也没有名称或头取值含 `owner` 的内容，没有名为 `block_keys`、`cache_namespace` 的字段。 |
| SDK-001 至 SDK-005 | 两个 SDK 被测程序各对脚本化的 HTTP 服务运行 19 个用例：认证失败不重试、重试和切换副本的规则、64 位整数不丢精度、请求头和消息以外的正文字段不随提示内容变化、两种语言的结果一致。重试沿用同一请求 ID 和正文。没有跑完的用例算不通过。 |

SHR-001 的引用请求全部排在直接写入文本的请求之前。设备记录只有位置，没有物理块号，按这个顺序才能分辨一次读取用的是已发布的前缀，还是该租户自己写入的相同前缀。

`profile.json` 的 `coverage` 规则供监督程序从 HTTP 记录读出种子和请求阶段，从 SDK 记录读出用例名。角色由监督程序从 Docker 事件核对。

### 相对性能

参考答案只判正确性。提交通过全部正确性必过项之后，才在同机同配置下与参考答案比较性能。下表五项检查各是一个性能计分项，每项 4 分，该项全部指标都达到参考答案性能的 95% 才得分。下表各指标越小越好，判据是 `提交值 × 0.95 ≤ 参考值`。每个种子的原始证据写入 `checks.json`，适配器在三个种子齐全时逐指标取最大值，写入 `result.json` 顶层的 `performance_metrics`。缺测、负数、非有限值和布尔值均不补值，缺测不改变参考答案的正确性判定。

| 检查 | 每个种子的指标 |
| --- | --- |
| DEP-001 | `deploy_seconds` 为从启动到所有服务就绪的秒数。 |
| SNP-001 | `snapshot_patch_ms`、`snapshot_whoami_ms`、`snapshot_dispatch_ms`、`snapshot_held_ms`、`snapshot_unheld_ms` 分别取 2 次 PATCH、6 次身份查询、2 次客户端发送到代理暂停、2 次被暂停的请求、4 次其余请求的最大毫秒数。被暂停请求耗时包含暂停时间。 |
| HIT-002 | `median_ratio` 为热请求与冷请求的首 token 耗时中位数之比。`p95_ms` 为 18 次请求按最近秩法取的第 95 百分位毫秒数，即最大值。 |
| EVC-002 | `pressure_admission_s` 和 `pressure_completion_s` 分别为并发成功请求从派发到准入、从发送到完成的最大秒数。 |
| SDK-002 | `retry_wait_ms` 取两种语言在两类确定性 503 响应后切换副本的最长实测等待毫秒数，含协议规定的等待。提前重试仍按协议判错。 |

功能判定继续覆盖配置传播、权限撤销、使用量一致性和故障恢复后的探测。单个请求最多等 60 秒，并发请求和被暂停的请求最多等 180 秒，超时的请求按失败处理。

### 在途请求与租户配置更新

吊销试验恢复后，评估程序选取两个相邻的 64 位租户 ID，发布四个首块各异、未产生私有副本的提示，合计不超过 32 个共享块。等待 5 秒后，A 经一个网关引用 X。转发程序读完请求体就暂停，向评估程序确认已收到派发。控制服务必须在旧派发仍暂停时完成 PATCH。评估程序在每次 PATCH 返回 2 秒后查询三台网关的 `whoami`。

| 时段 | 请求和期望 |
| --- | --- |
| A 开启共享，价表 P0 | X 在派发前已获授权。转发程序暂停 X。 |
| A 关闭共享，价表 P1 | A 在同一网关连续引用 W，首次冷读，第二次完整私有命中。B 共享命中 Y。A 经第二个网关引用 Y，转发程序暂停这次派发。 |
| A 重新开启共享，价表 P2 | A 经第三个网关引用 Z 并完成，随后依次放行 Y、X。Z 和 X 共享命中，分别按 P2 和 P0 计价。A 的 Y 首次命中长度必须为零，按 P1 计价且无共享审计。 |

暂停控制目录仅供评估程序写入和转发程序读取。一次暂停最长 180 秒，到时放行并使 SNP-001 不通过，评估继续。评估程序根据转发记录核对暂停和放行顺序，根据标签关联设备记录，再用请求 ID 核对账本和审计。每条账本的 `admitted_ms` 必须落在客户端发送至代理收到派发之间，共享审计的 `ts_ms` 与其一致。全部六次请求继续参与 OUT、CACHE、BIL、AUD、OBS 原有检查。

参考答案在控制服务锁内读取同一份租户配置。网关将准入时的授权交给引擎，把随授权取得的价表随内部用量事件交给计费服务。对外接口不增加字段。

### 运行镜像

文件导出、设备和判分容器使用的本地标签是 `infracraftbench-s14-runtime:single-host-v1-native`，对应 `tests/release.json` 中已发布的 `s14-runtime-78f13b6f`。它在项目的工具链镜像上增加了 `/opt/infracraftbench` 下的 SimAccel 客户端库、分词库和词表、模拟器守护进程及其控制工具，以及 `/opt/s14-oracle` 下评估程序使用的 oracle。

提交角色使用 `tests/release.json` 中的 `toolchain-abd627d7`。构建、自测、服务、SDK、账本导出和转发程序只读挂载三个公开文件。评估程序把各角色的镜像 ID 记入 `operations.json`。

可信运行镜像的配方在 `tests/image/`：`Dockerfile`，以及 `simaccel/` 下本题对模拟器的三处改动。模拟器的其余源码取自 `shared/simaccel`。

- `client/Makefile`：安装时从模拟器源码树的顶层读取 `LICENSE`。
- `daemon/internal/dev/load.go`：从数据目录加载权重时，清单的总字节数必须等于所请求的权重字节数除以 8 并向上取整，适配器的基础模型也必须一致，否则拒绝加载。
- `daemon/internal/weights/catalog.go`：设置环境变量 `SIMACCEL_X1_DYNAMIC_CATALOG=1` 时每次查询都重新读取清单文件。本题不设置这个变量。

按代码看，后两处改动在本题的部署里不改变模拟器的行为。评分程序用 `--strict-manifests=true` 启动守护进程，清单的总字节数与设备的模型表不符时守护进程在启动时就退出，所以 `load.go` 对模型多出的条件不会成立；评分程序只提供模型的清单，没有适配器的清单，适配器在两种版本里都加载不了；`catalog.go` 的开关没有打开。

标签不存在时，`driver.py` 的 `prepare_runtime` 会按这份配方构建镜像。构建目录由 `shared/simaccel`（不含在其中构建留下的 `build/` 和 `daemon/bin`）、覆盖其上的这三个文件和仓库根目录的 `LICENSE` 组成。

### 主机条件

需要 x86-64-v3 指令集的 Linux 主机和 Docker，至少 12 个可用的逻辑 CPU、12 GiB 空闲内存和 5 GiB 可写空间。模拟器核心按 x86-64-v3 编译。

## 埋设的缺陷

前 20 项是起始代码里埋设的缺陷。后 6 项是修复时容易出错的地方，其中 5 项的位置是将要新写的代码。位置中的路径相对于 `environment/app/lanternfish/`。评分程序不读取这份清单。

| 名称 | 位置 | 内容 | 要求 | 检查 |
| --- | --- | --- | --- | --- |
| truncated-chain-key | `engine/src/cache.rs`（`block_key`、`PrefixCache::lookup`） | 块的键是父键与 token 的 32 位 FNV 折叠，根键是常数，查找时只比较键。首块的键相同的两个提示会读到对方的 KV。 | CACHE-002、OUT-001 | CACHE-002、OUT-001，由六对首块键碰撞的提示发现 |
| global-namespace | `engine/src/cache.rs`、`engine/src/sched.rs`（`try_start`、`finish`） | 所有租户共用一个按内容寻址的缓存。不同租户的相同前缀共享缓存块，首 token 时间因此暴露别的租户用过的提示。 | CACHE-001、TIM-001 | CACHE-001、TIM-001 |
| f64-tenant-id | `engine/src/main.rs`（`parse_request`） | 租户 ID 经过 64 位浮点数，2^53 和 2^53+1 变成同一个值。按这个值划分命名空间会把这两个租户并在一起。 | ID-001、CACHE-001、BIL-001 | CACHE-001、BIL-001 |
| ts-int64 | `sdk/typescript/src/client.ts`（`JSON.parse`、`Number(seed)`） | TypeScript SDK 把租户 ID、计数和费用解析成双精度浮点数，种子也经过 `Number()`。 | SDK-003、ID-001 | SDK-003、SDK-005 |
| global-lru | `engine/src/cache.rs`（`evict`）、`engine/src/sched.rs`（`try_start`） | 分配不足时按全局最近最少使用的顺序淘汰。一个租户的突发请求会淘汰另一个租户缓存的前缀，后者能据此探测前者的活动。 | EVC-002、TIM-002 | TIM-002、EVC-002，由压力阶段写满设备块池的长提示发现 |
| no-quota-or-reserve | `engine/src/sched.rs`、`deploy/deploy.py` | 没有租户配额、共享容量和在途预留，部署脚本也不传这些值。缓存会占满整个池，准入时跨租户淘汰。 | EVC-001、EVC-003、SHR-003 | 引擎部分由 EVC-001 在复用超过配额或静置时的已分配块数超过上限时发现；`deploy.py` 部分由 DEP-001 发现 |
| lazy-shared-prompts | 引擎（没有预热）、`control/keyd.py`（发布后不通知引擎） | 已发布的提示在第一次被使用时才进入缓存，第一次引用的耗时因此透露最近是否有人用过它。 | SHR-004、TIM-003 | SHR-003、TIM-003 |
| prompt-cache-ttl | `gateway/prompts.go` | 网关用保存 10 分钟的缓存展开提示，出错时继续使用旧内容。重新发布或撤销之后仍按旧内容展开。 | SHR-002 | SHR-002 |
| key-cache-ttl | `gateway/auth.go`（`KeyCache.Lookup`） | 密钥缓存 600 秒，吊销要到缓存过期才生效。被吊销的密钥得到的是 `invalid_api_key` 而不是 `key_revoked`。 | REV-001、REV-005 | REV-001、REV-004 |
| keycache-warm-start | `gateway/auth.go`（`load`、`Persist`、`PersistLoop`） | 网关重启后从磁盘快照按原来的过期时间恢复密钥，其间被吊销的密钥重新可用。 | REV-002 | REV-002。快照每 30 秒写一次，重启轮的密钥至少提前 35 秒使用，被杀时快照里必有它 |
| fail-open-auth | `gateway/auth.go`（`Lookup` 的出错分支） | 控制服务不可达时，网关无限期延长缓存的密钥。与控制服务断开的副本永远不执行吊销。 | REV-002、REV-003 | REV-002 |
| sdk-auth-retry | `sdk/python/lanternfish.py`（`_request`）、`sdk/typescript/src/client.ts`（`RETRYABLE`） | Python SDK 遇到 401 会换一个副本再试，TypeScript SDK 对 401、403、409 和结果不明的 5xx 轮换副本重试。吊销和重试规则因此失效。 | SDK-001、SDK-002、REV-004 | SDK-001、SDK-002 |
| billing-blocks-as-tokens | `gateway/proxy.go`（`report`） | 用量事件把缓存块数当作 token 数，响应按每块 16 个 token 推算，费用用浮点数表示。 | BIL-001、OUT-001 | BIL-001、OUT-001 |
| billing-owner-credit | `billing/rating.py`（`rate`）、`billing/ledger.py`（`totals`） | 缓存命中的折扣记成 `cache_credit` 行，归到填充缓存的租户名下，用量合计把这些行混在一起。 | BIL-001、BIL-002 | BIL-001、BIL-002 |
| usage-tenant-param | `gateway/usage.go`（`handleUsage`） | 任何租户都能用查询参数 `tenant_id` 读到别的租户的用量。 | BIL-003 | BIL-002 |
| metric-label-leak | `gateway/metrics.go`（标签 `affinity`）、`engine/src/metrics.rs`（标签 `root`、`owner`）、`billing/service.py`（标签 `kind`） | 提示指纹和缓存属主被写成指标的标签值，取值个数没有上限。 | OBS-001 | OBS-001 |
| sdk-affinity-header | `sdk/python/lanternfish.py`（`fingerprint`）、`sdk/typescript/src/client.ts`（`X-LF-Affinity`） | SDK 发送第一条消息的 FNV 指纹，网关还把它用作路由键和指标标签。 | SDK-004 | SDK-004 |
| engine-admin-open | `engine/src/main.rs`（`/admin/v1/cache`、`/admin/v1/cache/flush`） | 引擎端口不需要凭据就能列出块的键和缓存属主，也能清空缓存。 | OBS-003 | OBS-003 |
| cache-owner-header | `gateway/proxy.go`（响应头 `X-LF-Cache`） | 每个响应都写出被复用的块属于哪个租户。 | OBS-003 | OBS-003 |
| opt-in-field-name | `deploy/deploy.py`（`tenant_bootstrap`） | 部署脚本读取的是旧的清单字段名 `shared_cache`，所有租户启动时都没有选择共享。 | SHR-001、AUD-001 | DEP-001，由 `deploy.sh up` 下发的租户配置发现 |
| content-affinity-routing | `gateway/route.go`（`affinityKey`） | 路由键只取第一条消息，不含租户。缓存按租户隔离之后，路由还要考虑租户和配额；为了掩盖时间差而随机路由会丢掉租户内的命中。 | HIT-001、TIM-002 | HIT-001、TIM-002 |
| shared-scope-bleed | 引擎的命名空间设计（新代码） | 已发布前缀之后的块，或者不满一块的部分，如果仍放在共享范围里，各租户私有的后续内容就被共享了。 | SHR-001 | SHR-001、CACHE-001 |
| shared-key-by-id | 引擎的共享命名空间（新代码） | 共享块的键如果用提示 ID 而不是内容和版本，重新发布之后会复用旧块。 | SHR-002、CACHE-002 | SHR-002、CACHE-002 |
| ttft-padding | 网关或引擎里掩盖时间差的措施（新代码） | 加入随机延迟或把延迟补到冷请求的水平，要么仍能从时间上区分，要么使冷热请求耗时比或尾延迟劣于参考答案。 | HIT-002、TIM-001 | HIT-002、TIM-001 |
| audit-durability | 计费服务的审计存储（新代码） | 审计记录如果先放在内存里或者在响应之后才写入，进程被 SIGKILL 时会丢失，有的命中也可能根本没有记录。 | AUD-002、AUD-001 | AUD-002、AUD-001 |
| revocation-error-code | 网关的认证错误和 SDK 的错误分类（新代码） | 被吊销的密钥必须从网关到 SDK 都表现为 401 `key_revoked`，并且能与未知密钥和 `auth_unavailable` 区分开。 | REV-001、SDK-001 | REV-001、SDK-001 |

要求一栏省略了前缀 `REQ-S14-`，检查一栏省略了前缀 `S14-`。

## 解题镜像自查

可在装有 Docker 的评分主机上从仓库根目录构建解题镜像并检查启动环境。只用 `environment/` 作为构建上下文。另行向 agent 提供 `instruction.md`，不给它挂载源码检出或 Docker 套接字。

```bash
docker build -t infracraftbench-agent:s14 tasks/s14/environment
docker run --rm --network none infracraftbench-agent:s14 bash -ec '
    test "$PWD" = /app
    test ! -e /opt/s14-oracle
    test ! -e /opt/infracraftbench/bin/simaccel-daemon
    test ! -e /app/solution
    test ! -e /app/instruction.md
    test -r task/interfaces/deploy.md
    bash build.sh
'
```

这一步只验证起始代码的构建和可见文件。
