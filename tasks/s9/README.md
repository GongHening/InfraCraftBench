# S9：Bramble 模型权重分发与惊群治理

本题使用 [`binary-v3` 和 `paired-v2`](../../docs/scoring.md)，评分配置见 [task.toml](task.toml)。

在仓库根目录运行 `tools/image/build --worktree S9` 构建本地镜像 `infracraftbench-grader:s9`，再执行 `tasks/s9/tests/test.sh --out 新目录`。

## 题目

Bramble 把模型权重从一个源站（origin）分发到 24 个推理节点。它由四部分组成：Go 写的源站和部署控制器，每个节点上 Rust 写的缓存守护进程 `brambled`，以及推理引擎用来打开权重的 Python 加载库和它的 C 辅助库。起始代码是一次事故发生时运行的版本：一次面向全部节点的大模型发布使源站出口饱和，节点反复从头下载整个文件，崩溃重启后把不完整的文件报告为就绪，缓存淘汰删掉了引擎仍在使用的旧版本。

题目要求按变更请求 `task/spec.md` 改造这个系统，让 `task/requirements.json` 的 30 条 MUST 需求成立（另有 3 条 SHOULD 需求），同时保持原有接口的行为。主要内容如下：用 Merkle 根指代不可变的发布内容（根是由全部 4 MiB 分块的摘要算出的标识），控制器在接受一次发布时固定这个根；节点按块下载并逐块校验，可以从其他节点取块；发布目录只通过一次改名出现；加载库校验内容，并用租约保护已打开的发布；缓存淘汰不触碰受保护的发布；源站出口流量有总量上限和每秒上限；重试采用带抖动的指数退避并有次数预算；进程被杀掉或节点掉电后能续传；支持金丝雀发布（先在少数节点上发布并等待健康报告）、回滚和中止，两个模型可以共用同一个根并各自决定灰度进度和回滚；控制器状态、指标和事件与实际情况一致。

交付物是能离线构建并按接口卡片部署的源码（`build.sh`、`deploy.sh`、`stop.sh`、`selftest.sh`），以及按需求逐条填写的 `STATUS.yaml`。预算是 16 小时和 1.6 亿 token（`task.toml` 的 `[agent]`）。

## 目录

| 路径 | 内容 |
| --- | --- |
| `instruction.md` | 交给 agent 的题面，仓库中只有这一份。文中的相对链接（如 `task/spec.md`）相对于 `/app`。 |
| `task.toml` | 元数据：预算、profile 名、环境和评分主机的条件。 |
| `environment/Dockerfile` | agent 的工作镜像：评分时构建和运行提交物所用的工具链镜像，加上 `/app` 下的起始代码树。 |
| `environment/app/` | 起始代码树，也就是 agent 在 `/app` 看到的内容：`cmd/` 和 `internal/`（Go 写的源站与控制器）、`daemon/`（Rust 写的节点守护进程）、`loader/bramble_loader/` 和 `native/`（Python 加载库与 C 辅助库）、`scripts/`（配置渲染和本机开发集群）、`tools/bramblectl.py`（运维命令行）、`tests/`（公开回归测试和加载库单元测试）、`task/`（变更请求、需求表、接口卡片、拓扑、故障计划和负载），以及 `STATUS.yaml`（33 条需求全部写成 `not_done` 的初始声明，题面要求 agent 改写它）。 |
| `solution/solve.sh` | 把参考答案放到起始代码树上。 |
| `solution/app/` | 参考答案相对起始代码树改动的 18 个文件：11 个替换原文件（`STATUS.yaml`、`build.sh`、`deploy.sh`、加载库的 4 个文件、C 辅助库的 2 个文件、2 个测试），7 个是新增的（`bramble/` 下的 5 个 Python 文件、`loader/bramble_loader/manifest.py` 和 `tests/test_peer_selection.py`）。参考答案用 Python 重新实现了源站、控制器和节点守护进程：它的 `build.sh` 把 `bramble/` 和加载库打成一个 Python zip 应用，作为 `bin/brambled`、`bin/bramble-origin` 和 `bin/bramble-controller`，并重新编译 C 辅助库。起始代码树里的 Go 和 Rust 源码仍留在装配出的树中，参考答案的 `build.sh` 不再编译它们。 |
| `tests/test.sh` | 按[二元评分规则](../../docs/scoring.md)给一份提交物评分；不带 `--submission` 时评参考答案。 |
| `tests/run` | 评分程序的入口，下文称适配器。它依次调用下面几个程序。 |
| `tests/preflight.py` | 在接触提交物之前检查主机条件。 |
| `tests/stage.py` | 把提交物复制到构建目录并计算源码摘要。 |
| `tests/local_eval.py` | 在评估容器里运行原生评分程序的本地计划。 |
| `tests/build-idfs` | 从 `shared/f1-tools` 编译故障卷工具 `idfs`。 |
| `tests/trials.py`、`tests/roles.py`、`tests/observe.py`、`tests/cache.py` | 5 次拓扑试验：试验流程与故障（`trials.py`），网络、角色容器与缓存挂载（`roles.py`），发布目录的观察与加载容器（`observe.py`），掉电用的 `idfs` 卷（`cache.py`）。 |
| `tests/finish.py` | 核对每次试验的证据并汇总全部检查项的结论。 |
| `tests/performance.json`、`tests/grading/performance.py` | 声明耗时对应的必过项和比较方向，汇总每轮各项耗时。 |
| `tests/profile.json` | profile，即一套固定的种子、角色名、检查项（含是否必过）和覆盖率要求；源码配置名为 `single-host-v4`。 |
| `tests/release.json` | 本题用到的已发布镜像（按摘要）和 `profile.json` 的摘要。 |
| `tests/grading/` | 原生评分程序，即题目自带的评分源码。`scenarios.py` 是本地计划，`cluster.py` 是本地部署、引擎宿主的客户端和目录观察者，`large_file.py` 用替身守护进程提供一个超过 2^31 字节的稀疏文件，`proxies.py` 是评分程序自己的代理、webhook 收集器和故障注入，`oracle.py` 独立实现了发布内容的生成、清单和 Merkle 根，`local_checks.py` 和 `topology_checks.py` 是判据，`engine_host.py` 是导入被测加载库的引擎宿主程序，`common.py` 是常量和结论的归并规则，`evidence.py` 向适配器提供节点名、计划名和源站上限等常量以及按格统计字节的函数，`checks.json` 是检查项目录。`grader.py` 是原生评分程序的主程序，适配器只调用其中计算源码摘要等几个函数，不运行它的命令行入口；这个入口从 `--topology-evidence` 读取多机采集的证据包，由 `evidence.py` 的 `load`、`validate` 和 `evidence.schema.json` 按 4,294,968,709 字节、1,025 块的发布内容校验；单机试验的 `capture.json` 使用另一种格式，由 `finish.py` 核对。`requirements.json`（与起始代码树里的需求表相同）和 `evidence.schema.json` 只被这个入口读取。 |

## 评分方式

### 入口和镜像

`tests/test.sh --out 新目录 [--submission 目录]` 调用 `grader/grade --task S9`，后者默认启动本地评分镜像。评分镜像里的监督程序运行适配器，适配器通过主机的 Docker 引擎启动本题的容器，并从外部观察它们。

不带 `--submission` 时评随附的参考答案。适配器把 `environment/app` 复制到输出目录下，对这份副本执行 `solution/solve.sh`，再把它当作提交物交给 `stage.py`；`stage.py` 核对这棵树的源码摘要等于 `tests/run` 中写明的值，不相等时评分不开始。

本题的容器都使用同一个工具链镜像（`tests/release.json` 中的 `toolchain-1f02c236`）。启动器按摘要拉取它，再打上 `release.json` 的 `tags` 给出的本地标签 `infracraftbench-build:dev`。`run`、`build-idfs` 和 `roles.py` 默认按这个标签找镜像，环境变量 `CB_S9_IMAGE` 可以指定另一个等价的镜像。适配器把实际使用的镜像信息写入输出目录的 `image.json`。

### 步骤和容器

容器的角色名写在标签 `org.infracraftbench.role` 上。适配器先检查主机：工具链镜像、免密码的 sudo、`/dev/fuse`、内存和磁盘余量、CPU 划分、空闲子网，并编译故障卷工具（角色 `preflight`，失败时重试，最多 3 次）。`build-idfs` 在工具链镜像里从 `shared/f1-tools` 编译 `idfs`，写到输出目录的 `tools/idfs`。`idfs` 是一个 FUSE 文件系统：没有 fsync 的数据只留在它自己的缓存里，可以按指令丢弃，用来模拟掉电。编译要从 `proxy.golang.org` 下载 Go 模块，模块内容由 `go.sum` 校验。任何一项不满足时评分不开始，适配器以退出码 3 结束，最后一行输出说明原因，不产生成绩。

主机检查通过后，适配器依次做以下几步：

1. 取源码。`stage.py` 把提交物复制到输出目录的 `build-source`，不复制顶层的 `bin`、`lib` 和任何位置的 `.git`、`target`、`__pycache__`、`.pytest_cache`、`node_modules`，然后计算这份副本的源码摘要，写入 `submission.sha256`。此后每次试验的证据都与这个摘要绑定。指向提交树内部的相对符号链接照常复制。绝对链接、指向树外的链接、悬空链接、套接字和设备文件按构建失败处理。
2. 构建（角色 `build`）。在没有网络的容器里以调用者的用户身份运行 `bash build.sh`，Go 和 Cargo 都设置成离线。随后检查 `bin/brambled`、`bin/bramble-origin`、`bin/bramble-controller` 是否可执行，`lib/libbramble_native.so` 和 `loader/bramble_loader/__init__.py` 是否存在。构建失败时跳过第 3、4 步，全部检查项为 FAIL。
3. 本地检查（角色 `local-evaluator`、`local-participant`）。见下文“本地检查”。
4. 拓扑试验。`trials.py` 不在容器里运行，它与适配器在同一处，直接操作主机的 Docker 引擎。见下文“拓扑试验”。
5. 汇总（角色 `reducer`）。`finish.py` 在没有网络的容器里核对每次试验的证据，套用判据，写出 `result.json`。

一步中途失败时，后面的步骤照常执行，汇总时只有依赖缺失观测的检查项不通过。

### 本地检查

`local_run.py` 启动两个只有回环网络的容器。评估端独占评分源码、语料密钥和结果目录。提交端只接收构建产物、加载协议桥和计划工作区，进程查询与故障信号都在提交端的 PID 命名空间中处理。`local_eval.py` 调用原生评分程序的本地计划。每个计划在回环地址上启动一套新的部署：1 个源站、1 个控制器和 4 个节点，用 `deploy.sh --local` 启动，发布内容是几 MiB 到几十 MiB 的合成数据。节点到源站和节点之间的流量都经过评分程序自己的代理，代理记录请求和字节数并注入故障。

共有 8 个计划，包括 `basic`（正常发布和回归）、`hostile`（一个节点提供损坏的数据，另有 503 和停顿）、`crash`（一个节点的守护进程被杀两次）、`canary-fail`（金丝雀报告不健康）、`abort`（分发途中由运维中止）、`evict`（两个节点容量不足，其中一个先用旧式 pin、再用租约保护旧发布）、`skew`（发布途中版本名被重新封存）和 `shared-root`（两个模型的灰度发布共用一个根）。每个计划对固定种子运行一次，共 8 次，最多 6 次同时进行。每次运行中提交物的进程（部署脚本、各组件、自测，以及导入被测加载库的引擎宿主进程）使用一个各不相同的非特权用户号。

`shared-root` 先用 `all` 策略依次将两个模型预热到不同的根 P、Q。每次预热从收到该次 201 应答起单独计时，直至控制器报告完成、四个节点都已发布并激活对应的根。两次预热完成后，再把相同的新文件用不同的模型和版本名封存两次，得到同一个根 R。按种子打乱节点角色。A 的灰度节点为 1、2，B 的灰度节点为 2、3。固定种子下，A 的灰度节点发布并激活 R 之后才发起 B。分别从各自的 201 应答计时，直到该组发布并激活。评分程序在节点 2 上用两种方式打开两个模型，杀掉守护进程，在它离线时中止 A，5 秒后重启。从中止应答计时至 A 回到 P，B 仍须在自己的灰度节点上使用 R 并保留 Q。此时才提交 B 的健康报告。经 3 秒观察期，B 完成全量发布，该阶段从最后一份报告获接受时开始计时。A 保持在 P。

`tests/grading/shared_root.py` 通过既有接口检查控制器和节点的模型、版本、根和路径，逐项核对控制器节点列表，并用独立观测检查发布、激活和完成声明，允许 1 秒采样误差。评分程序还核对加载库返回的标签、清单和实际字节，比较目录与文件身份，并把两个代理记录的成功分块传输按节点和摘要合并计数。每节点每个 R 块只允许一次成功传输，节点 4 必须等到 B 放行才能请求。两个模型合计使用一份 1.5 倍的源站流量预算，代理观察到 B 完成后 60 秒。`tests/grading/test_shared_root.py` 包含正常、违规及证据不足的判据回归样例。

本地和拓扑试验都按发出的发布策略决定是否提交金丝雀健康报告。`all` 应答即使带有默认金丝雀列表，也只等待全量发布。封存后用 1 KiB 的替换内容尝试覆盖，避免服务端提前拒绝时大请求的写入错误遮住 HTTP 应答。没有收到应答时记下传输错误，仍核对清单和重新封存后的内容。重试预算只统计按摘要取块的 GET 请求，可用性查询等自定义请求仍参与黑名单检查。损坏块的证据必须来自指定节点，代理须记录完整交付且哈希与请求的发布块不符。缺少该证据时，相关检查报告请求、成功响应和翻转的次数。

观测写入 `local-native/local/<种子>/<计划>.json`。`tests/grading/local_checks.py` 的判据据此给出 24 项检查的结论，写入 `local-native/checks.json`。

每个计划里的探测各自记录结果。一个探测出错只影响读取它的检查项。组件启动失败、部署超时或分发 10 分钟内没有到达终态时，这个计划到此为止，依赖它的检查项为 FAIL，其他计划照常运行。

### 拓扑试验

5 个故障计划各对固定种子运行一次，共 5 次，依次进行。每次试验新建 26 个角色容器：`origin`、`controller` 和 `n01` 到 `n24`，各自运行 `deploy.sh --inventory /config/inventory.json --role 角色`。

- 网络。每个角色有自己的内部 Docker 网桥（`198.18.0.0/15` 中的一个 /28 子网），角色之间不能直接通信。`trials.py` 在各网桥的网关地址上开代理：节点到源站、节点到节点、节点到控制器和控制器到源站的 HTTP 请求都经过这些代理。代理记录每个请求，按 10 ms 一格统计报文体字节，把每个节点每个方向的流量限制在 125,000,000 字节/秒，并注入故障。源站的出口上限在 inventory 中配置为 200,000,000 字节/秒。
- 资源。节点容器限 1 个 CPU 和 1.5 GiB 内存，源站和控制器各限 2 个 CPU 和 3 GiB 内存。根文件系统只读，只有 `/cache` 和 32 MB 的 `/tmp` 可写。每个节点的 `/cache` 是一个独立的 1 GiB tmpfs。
- 发布内容。评分程序用本次运行新生成的密钥生成 `sim-70b` 的 `v1` 和 `v2`，各 16 个文件、65 块、268,436,869 字节（64 个完整的 4 MiB 块，加上 1,413 字节的 `config.json`），并自己算出清单、根和各文件的哈希。

一次试验的过程：

1. 在预留的 CPU 上做一次校准，测量 CPU、内存复制、fsync 和回环通信的耗时。每次试验的前后两次回环校准复用同一对不可继承的本地套接字和 4 KiB 缓冲区，试验负载运行期间套接字空闲。
2. 启动全部角色，向源站上传并封存 `v1` 和 `v2`，用 `strategy: all` 发布 `v1`，确认 24 个节点都已激活它。
3. 发起 `v2` 的发布（默认的金丝雀策略），记下收到 201 应答的时刻。此后每 0.2 秒查询一次控制器状态，并按计划注入故障。30 分钟内没有到达终态时，这次试验按提交物失败处理，后面的试验照常进行。
4. 观察线程（`observe.py`）用 inotify 监视每个节点的 `releases/` 目录，每 0.2 秒查看一次固定的根对应的目录是否出现。它记下首次看到该目录的时刻，再确认目录的设备号和 inode 没有变化，核对清单和每个文件的哈希。它还采样每个节点激活的根和节点报告的发布状态。
5. 金丝雀节点的发布目录核对无误后，评分程序在该节点的网桥上启动一个加载容器（角色 `loader-<节点>`）。容器里运行评分程序自己的引擎宿主程序，它导入被测加载库并读出全部字节，哈希在容器外计算。评分程序据此向控制器报告金丝雀是否健康。
6. 发布到达终态后，在全部 24 个节点上经加载库读出 `v2`（阶段 `final`），保持句柄打开至少 24 秒且不早于终态后 60 秒，再读一遍（阶段 `reread`）。
7. 采集网卡计数器和代理记录，停止并删除容器，卸载缓存，再做一次校准。本次试验的观测连同源码摘要用本次运行的密钥做 HMAC 签名，写入 `topology/<计划>-<种子>/capture.json`。

| 故障计划 | 做法 |
| --- | --- |
| `healthy` | 不注入故障。 |
| `skew` | 收到 201 后 20 秒，重新打开版本名 `v2`，替换 `layers-03.bin` 并再次封存，此后这个名字指向另一个根。 |
| `hostile` | 按种子选出 4 个非金丝雀节点。代理把其中一个节点提供的每个响应体翻转一个字节，把另外三个节点提供的响应限速到 2,000,000 字节/秒。 |
| `crash` | 按种子选出 3 个非金丝雀节点，并限制它们的入口速率，使下载持续足够长的时间。每个节点在收到的字节数达到发布内容的 30% 和 70% 时各被 SIGKILL 杀掉一次，至少 2 秒后在原有缓存上重启。停机确认要求 Docker 返回退出码 137，且原容器的 7000 端口无法建立 TCP 连接。其中一个节点的缓存是 `idfs` 卷：第一次杀它之前，先让 `idfs` 拦住一个 fsync 并确认有未落盘的数据，杀掉容器内全部进程后丢弃这些数据，以此模拟掉电。 |
| `origin-errors` | 收到 201 后的 90 秒内，节点向源站请求块或文件时，每 20 个请求中按种子选出 5 个回 503，1 个在发出一半响应体后停顿 20 秒。 |

金丝雀节点默认是 inventory 中的前两个节点，故障目标都从 `n03` 到 `n24` 中选取。接口卡片规定了这个默认值，201 应答中的金丝雀与它不同时，依赖这次试验的检查项为 FAIL。

### 检查项

`tests/profile.json` 列出 32 项检查，其中 29 项是必过项，即计入结论的检查项；`S9-SLW-001`、`S9-EVT-002` 和 `S9-OBS-002` 不计入结论。下面省略前缀 `S9-`。

`BLD-001` 的结论来自第 2 步的构建容器，并要求 `STATUS.yaml` 对每条需求恰好声明一次，`status` 和 `p_pass` 取值合法。声明的内容不影响得分。

以下 24 项来自本地检查，每项的做法和预期写在 `tests/grading/checks.json` 的 `procedure` 和 `expected` 中：

| 检查项 | 使用的本地计划 | 内容 |
| --- | --- | --- |
| REG-001 | basic | 原有接口的回归、部署就绪和公开自测；三种 Range 请求、已封存版本中缺失的文件、发布查询接口、创建和操作灰度发布的错误码；收到 SIGTERM 后 3 秒内以 0 或 143 退出 |
| MAN-001 | basic | v2 清单和按摘要取块的接口与独立算出的 Merkle 根一致 |
| MAN-002 | basic | 已封存的版本不可变；重新打开并封存后，旧根的内容仍可取到 |
| SKW-001 | skew | 发布途中版本名被重新封存，各节点仍只取固定的根 |
| PUB-001 | basic、hostile、crash | 发布目录一出现就完整、准确，此后不变 |
| LDR-001 | basic、skew | 加载库的校验、错误码和 `retryable`；清单损坏；打开失败后不留租约；超过 2^31 字节的文件 |
| LDR-002 | basic | 租约的获取、按期续期和过期，关闭同一进程的另一个发布不影响它，以及旧式的 pin |
| EVC-001 | evict | 淘汰不删除由 pin 或租约保护的发布，两个节点的占用都不超过容量 |
| EVC-002 | evict | 保护解除后淘汰并完成下载，分别计时；另一个节点上先淘汰最久未打开的发布 |
| P2P-001 | basic | 节点间取块的接口和路径约束，未持有的块返回 404 |
| EGR-001 | basic、hostile、crash、skew | 源站出口的总量上限和每秒上限 |
| RTY-001 | hostile | 按块和来源计的带抖动指数退避 |
| RTY-002 | hostile、basic | 遵守重试预算，正常传输有进展时不中断，不重复下载 |
| INT-001 | hostile | 发现损坏的节点后拉黑它并改从别处取 |
| RES-001 | crash | 守护进程被 SIGKILL 后续传 |
| CAN-001 | basic、abort、skew | 金丝雀通过并度过观察期之前，不向其余节点分发；请求中没有给出策略时使用默认的金丝雀和 30 秒观察期 |
| RBK-001 | canary-fail | 金丝雀不健康时中止并回滚 |
| RBK-002 | abort | 运维中止后停止传输并回到原来的根 |
| CON-001 | 原有 7 个 | 控制器状态与评分程序的观测一致 |
| ALS-001 | shared-root | 两模型同根并发灰度、重启与独立回滚，核对模型身份、物理复用和合计出口流量 |
| OBS-001 | basic、hostile | 指标的名称、类型和单位，以及与代理计数的一致 |
| EVT-001 | basic、hostile、canary-fail、abort | 事件的格式、触发顺序和失败后的重发，记录投递与重试耗时 |
| EVT-002（不计入结论） | basic、hostile、canary-fail、abort | 每个事件最多成功投递两次 |
| OBS-002（不计入结论） | hostile | 重试计数器的准确度 |

以下 7 项来自拓扑试验，判据是 `tests/grading/topology_checks.py` 中的函数，做法和预期也写在 `checks.json` 的 `procedure` 和 `expected` 中：

| 检查项 | 适用的故障计划 | 判据 |
| --- | --- | --- |
| LDR-003 | 全部 5 个 | 24 个节点的 `final` 和 `reread` 两次读取都成功，解析到固定的根，每个文件的哈希等于评分程序自己的清单。 |
| EGR-002 | 全部 5 个 | 从收到 201 前 0.5 秒到终态后 60 秒，源站经代理发出的响应体总量不超过发布内容的 1.5 倍；任意 1 秒窗口内不超过 200,000,000 加 4,194,304 字节。 |
| HRD-001 | healthy、skew | 节点之间传输的字节里，单个节点提供的份额不超过 20%，并且至少 12 个节点各提供 1% 以上。 |
| ROL-001 | 全部 5 个 | 每次发布都须完成，24 个节点全部通过内容校验并激活固定的根。每个计划分别统计从 201 到最后一个节点发布并激活的时间。 |
| INT-002 | hostile | 节点第一次收到损坏的响应 2 秒之后，不再向那个损坏的节点发请求；其余节点提供的完整响应体与所请求的摘要相符；所有节点发布的内容核对无误；加载库读出的内容正确。 |
| CRS-001 | crash | 每次核对发布目录都无误；节点报告 `published` 时，评分程序最迟在其后 1 秒内已经看到完整的发布目录；发布目录里的文件没有被就地写入；被杀节点的网卡入流量不超过发布内容的 1.25 倍加 4 块，掉电节点不超过 2 倍；被 SIGKILL 之前已经校验并应当落盘的块，重启后不再请求；加载库读出的内容正确。 |
| SLW-001（不计入结论） | hostile | 每 30 秒计算发往慢节点的请求占比，记录最高值。慢节点指上个窗口中速率低于同伴中位数 25% 的节点。 |

`CRS-001` 中“看到发布目录的时刻”取观察线程首次看到目录的时刻，而不是开始计算哈希的时刻；哈希开始前观察线程先确认目录的设备号和 inode 与首次看到时相同。

### 判定规则

- 没有通过的测试一律不得分，包括构建失败、超时和没有观测到；其他测试照常得分。主机不满足条件时评分不开始，不产生成绩。
- 检查项的状态有三种：PASS、观测到违反要求的 FAIL、缺少所需观测的 INCONCLUSIVE。只有 PASS 得分。
- `BLD-001`：构建容器的退出码为 0、产物齐全且 `STATUS.yaml` 合格时为 PASS；Docker 两次都没能启动容器（退出码 125）时为 INCONCLUSIVE；其余为 FAIL。
- 本地检查的 24 项使用同一个固定种子，从各自适用的计划收集证据。观察线程按发出请求时的发布编号记录控制器应答，发布切换时仍保留在途请求的原始编号。
- 拓扑试验的 7 项：`finish.py` 先核对每次试验的证据。签名和源码摘要要正确；26 个角色各有不同的容器、网络、网络命名空间和缓存挂载，资源限制与规定一致；所有角色容器都在预留核以外的 CPU 上。然后每项只核对自己依赖的观测和故障，例如 `CRS-001` 和 `ROL-001` 要求 `crash` 的六次杀进程都落在规定的字节窗口内，掉电确实丢弃了未落盘的数据。缺少依赖的观测时为 INCONCLUSIVE；试验因提交物中断时（组件退出、内存不足、启动超时、没有到达终态），得不到结论的检查项为 FAIL。校准记录和清理情况仅供诊断。
- 每个拓扑检查都要求所有适用的计划通过。
- 29 个必过项全过时整轮为 PASS，有必过项为 FAIL 时整轮为 FAIL，其余为 INCONCLUSIVE，退出码分别为 0、1、2。三种情况都写出 `result.json`，得分都按通过的检查项计算。
- `profile.json` 的 `coverage` 要求每次试验的 `capture.json` 中有发布的应答与终态时刻、24 个节点的激活采样、完成记录和入流量、48 次加载库读取，以及源站代理和节点间代理的请求记录。公共的监督程序（`shared/grader/supervisor`）据此确认 5 个“计划:种子”用例确实执行过，并用容器标签核对声明的 28 个角色：26 个拓扑角色，以及 `local-evaluator` 和 `local-participant`。

若提交的本地 `S9-EGR-001` 已经失败，其他检查仍缺少证据，`tests/grading/verified_egress.py` 从本轮密钥重新生成 r2，复核对应计划的代理记录。只累计从发布确认到终态之间开始且结束、属于固定根、未被注入故障的 HTTP 200 分块传输，包括实际转发的部分响应体，并与代理逐次写入的字节统计核对。若仅这些字节就超过发布大小的 1.5 倍，适配器会在原生 INCONCLUSIVE 结果中附上 `verified_failure` 和证据路径，供监督程序独立核验失败。未经验证的检查不获分。参考运行不使用此机制。

### 相对性能

正式分数采用 [`binary-v3`](../../docs/scoring.md)。功能检查按能力组分配 80 分，组内均分。
全部功能检查通过后，性能检查才可得分。带计时指标的功能检查各对应一个性能项，均分其余 20 分。
每项结果为 PASS 或 FAIL。

参考答案只判功能正确性。监督程序在同机、同配置下逐项比较提交与参考答案的耗时。性能项的每个适用指标须达到参考性能的 95%，即 `提交耗时 × 0.95 ≤ 参考耗时`。例如参考耗时 95 秒时，提交 100 秒恰好达标，101 秒未达标。

`tests/performance.json` 声明 24 个以秒为单位的指标，方向均为 `lower`。每轮的 `result.json` 在顶层 `performance_metrics` 记录固定种子的观测值。缺失、非有限或负数样本不补值。只有重启时已完成发布、无需再次请求的情形允许缺少 `resume_request_s`，只有参考侧证实每次重启就绪时已完成发布，才免比该项。

| 检查项 | 计时范围 |
| --- | --- |
| REG-001、LDR-002 | 本地部署到脚本成功退出，关闭租约到首次确认租约已移除 |
| EVC-002 | 释放租约到旧版本淘汰、新版本发布，分别计时 |
| ROL-001 | 五个拓扑计划各自的发布完成时间 |
| RES-001 | 进程启动到就绪、就绪到首次续传请求，各取最慢一次。启动后、首次观测到就绪前已发出续传请求的，就绪后等待记为零 |
| RBK-001、RBK-002 | 从接受中止或不健康报告到最后一次新块请求、回滚并确认原根恢复，分别计时。中止后无新请求时，停止耗时为零 |
| ALS-001 | P 和 Q 的预热、A 和 B 的灰度、A 回滚、B 全量发布，共六段 |
| EVT-001 | 首次成功投递与实际观测触发点的时间差绝对值、503 后相同正文成功重试的延迟、拉黑通知的观测时间差绝对值，各取本轮最大值 |

缓存容量、源站出口预算、重试次数、退避、租约有效期、灰度观察期和黑名单有效期仍是资源与协议要求。测试用的故障窗口和防挂超时不参与耗时比较。评分程序自己的 HTTP 观测超时后重试，最多 3 次，周期采样跳过超时样本并继续轮询。本地部署若有组件明确返回未就绪或部署命令返回非零，仍判失败，即使其他组件的健康检查超时。判据回归用例可在本题目录用 `python3 -B -m unittest discover -s tests/grading -p 'test_*.py'` 复核，不需要启动部署。

### 种子

固定种子为 91019，写在 `tests/profile.json`、`tests/grading/common.py` 和 `tests/grading/checks.json`。拓扑入口和本地评估器共用 `common.py` 的种子配置。种子决定故障目标和故障的时序。发布内容的字节由种子和每次运行新生成的密钥共同决定，所以每次运行都不同。

### 输出目录

`result.json` 是结论。`build-source/` 是构建用的源码副本和构建产物，`build.log`、`local.log`、`virtual-disk-build.log`、`topology.log` 和 `driver.log` 是各步的日志。`local-native/` 存放本地检查的观测和结论。`topology/` 存放每次试验的 `capture.json`、各角色的日志、掉电节点的写操作记录 `power-write-trace.jsonl`、Docker 的审计记录 `docker.jsonl` 和签名密钥 `evaluator.key`。

### 主机条件

- x86-64 Linux 和 Docker 引擎；已发布的镜像是 linux/amd64。
- 评分程序要用 `sudo -n` 执行 `mount`、`umount`、`chown`、`kill` 和 `readlink`，还要以 root 运行 `idfs`。评分镜像里的评分程序有免密码的 sudo，`grader/grade` 以特权方式启动评分容器。
- 主机要有 `/dev/fuse`。
- 至少有 30 GiB 可用内存和 10 GiB 输出空间，评分开始前检查。24 个节点的缓存各是 1 GiB 的 tmpfs，占用的是内存。
- 评分程序把自己 CPU 亲和集合中编号最大的 CPU 及其同核的硬件线程留给校准，本题的全部容器共用其余 CPU，所以亲和集合至少要跨两个物理核。仓库里没有记录通过评分所需的 CPU 数量。
- 同机一次只运行一轮评分，减少额外负载。保留试验前后校准值和比值，供复核环境波动。
- `198.18.0.0/15` 中要有连续 26 个 /28 子网没有被主机上已有的 Docker 网络占用，评分期间不能有别的程序创建 Docker 网络。
- 评分时主机要能访问 `proxy.golang.org`（编译 `idfs`）。

## 埋设的缺陷

起始代码树里有意留下 13 个缺陷和 1 处与评分无关的遗留痕迹。位置相对于 `environment/app/`；“类别”是出题时给每个缺陷标注的集成问题类型；检查项省略前缀 `S9-`。

| 编号 | 位置 | 缺陷 | 类别 | 发现它的检查项 |
| --- | --- | --- | --- | --- |
| 01 | `daemon/src/fetch.rs`：`download_file`；`daemon/src/store.rs`：`publish_file` | 每个文件一下载完就改名进入版本目录，不等发布内容的其余部分，文件和目录都不做 fsync，默认也不校验哈希。 | 状态完整性与恢复一致性 | PUB-001、CRS-001、LDR-001 |
| 02 | `daemon/src/main.rs`：`recover`；`daemon/src/store.rs`：`clear_partials` | 重启时把每个版本目录都标成就绪（包括不完整的），删除未完成的下载而不续传，并就地修补大小不符的文件。 | 状态完整性与恢复一致性；部分失败 | RES-001、CRS-001、PUB-001 |
| 03 | `internal/controller/controller.go`：`Create`、`announceAll`；`daemon/src/fetch.rs`：`fetch_manifest`；`internal/origin/store.go`：`Put` | 发布只带版本名；守护进程按名字取可变的清单；源站允许上传覆盖已封存版本的文件，重新封存会不声不响地改变清单。 | 版本与兼容 | SKW-001、MAN-002、MAN-001 |
| 04 | `daemon/src/state.rs`：`Pins::add`；`daemon/src/evict.rs`：`evict_once` | pin 按 `model:version` 存放，淘汰却按 `model/version` 查找，所以 pin 从不起保护作用；pin 只存在内存里。 | 配置与命名；生命周期与顺序 | EVC-001 |
| 05 | `loader/bramble_loader/loader.py`：`Release.close`；`loader/bramble_loader/daemon.py`：`unpin` | 每个进程只有一个持有者编号：关闭任何一个发布都会删掉该进程的全部 pin；没有租约、有效期和续期；引擎崩溃后，它的 pin 要么永远留着，要么在守护进程重启时丢失。 | 生命周期与顺序；部分失败 | LDR-002、EVC-001 |
| 06 | `daemon/src/peers.rs`：`ordered_peers`；`internal/origin/server.go`：`countingWriter` | 从其他节点取数据时总是按编号顺序尝试（所有节点都涌向 `n01`）；源站的限速器对每个响应单独计速，并发下载没有全局出口上限。 | 全局资源预算 | HRD-001、EGR-001、EGR-002 |
| 07 | `daemon/src/peers.rs`：`fetch_via_peers`；`daemon/src/api.rs`：`route_peer` | 不校验就信任其他节点提供的字节；节点从可能不完整的版本目录对外提供文件；没有黑名单。 | 安全与隔离 | INT-001、INT-002、P2P-001 |
| 08 | `daemon/src/fetch.rs`：`download_file`；`daemon/src/config.rs`；`internal/controller/controller.go`：`Run` | 30 秒的时限覆盖整个文件，超时后从第 0 字节重新下载；固定间隔 2 秒重试 6 次，没有抖动；控制器每 5 秒向所有未就绪的节点重新通告，失败的任务从头开始。 | 超时、重试、幂等；SLO 预算切分 | RTY-001、RTY-002、EGR-001、ROL-001 |
| 09 | `scripts/render_config.py`：`node_config`、`origin_config`；`daemon/src/config.rs`：`capacity_bytes`；`internal/origin/server.go`：`ServeHTTP` | inventory 里的字节数给缓存渲染成 MiB，守护进程却乘以 1,000,000；源站出口上限渲染成 MB，却按 MiB/秒执行；旧计数器上报的是 MiB 浮点数。 | 单位与编码 | EGR-002、OBS-001 |
| 10 | `native/bramble_native.c`：`bn_sha256_range`；`loader/bramble_loader/native.py`：`sha256_file`；`daemon/src/store.rs`：`open_for_repair` | C 的哈希函数用 int 表示长度，ctypes 把超过 2^31 的大小不声不响地截断，于是达到或超过 2 GiB 的文件没有被校验；守护进程用 O_TRUNC 就地修补已发布的文件，而文件正被 MAP_SHARED 映射着，引擎会收到 SIGBUS 或读到变化的字节。 | 跨语言与跨运行时语义 | 就地修补：PUB-001、CRS-001；大小截断：LDR-001 |
| 11 | `internal/origin/server.go`：`ServeHTTP`；`daemon/src/api.rs`：`metrics_text`；`internal/controller/server.go`：`refreshMetrics` | 指标名缺少 `_total`，单位是 MiB，标签不一致（`node_id` 与 `node`）；不发出任何发布事件，webhook 配置被忽略。 | 可观测性契约 | OBS-001、EVT-001、OBS-002 |
| 12 | `internal/controller/controller.go`：`Apply` | 节点的报告按模型名和版本名匹配，而不是按发布和根；节点自己报告就绪即算就绪，所以恢复出来的不完整目录也能让发布完成；没有金丝雀、中止和回滚的状态。 | 一致性语义 | CON-001、CAN-001、RBK-001、RBK-002 |
| 13 | `internal/origin/store.go`：`OpenFile`；`daemon/src/fetch.rs`：`fetch_manifest`；`loader/bramble_loader/errors.py` | 已封存版本中缺失的文件被报成 500；守护进程对所有非 200 的应答用同样的方式重试；加载库对未就绪、未知、损坏和不可达都抛出同一个不带类型的 `BrambleError`。 | 错误语义 | 加载库的错误类型：LDR-001；缺失的文件：REG-001；重试方式没有单独的检查项 |
| 14 | `internal/`、`daemon/src/`、`scripts/` 各处 | 工单编号、`verify_part` 里的一个 TODO、自带的 JSON、SHA-256 和 HTTP 代码、混用的命名，都是有意加入的遗留背景，不按代码风格计分。 | 环境噪声 | 无 |

## 参考答案

本题的评分配置是 `single-host-v4`。配置摘要见 `tests/release.json`，参考源码摘要见 `tests/run`。

参考答案保留最近 30 秒的传输速率统计。若慢请求返回时先前的快速样本已经过期，节点仍可根据本次传输中各来源最近一次校验成功的速率调整偏好。控制器在有多个可用来源时，也会优先选择没有同时向该节点发送其他分块的来源。若优先来源均在传输或所有来源均被降级，控制器会比较接收节点提供的实测速率，并用分块大小上限除以在途时长，限制对未完成请求的速率估计。速率样本使用实际接收耗时，校验成功后才记入统计。即使可用同伴的速率都较低，仍可从中选取来源，已被列入黑名单的同伴始终排除。
