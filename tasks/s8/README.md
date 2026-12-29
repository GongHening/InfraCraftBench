# S8：Lattice FS 的增量检查点、原子发布与跨分片改名

本题使用 [`binary-v3` 和 `paired-v2`](../../docs/scoring.md)，评分配置见 [task.toml](task.toml)。

在仓库根目录运行 `tools/image/build --worktree S8` 构建本地镜像 `infracraftbench-grader:s8`，再执行 `tasks/s8/tests/test.sh --out 新目录`。

## 题目

Lattice FS 是一个存算分离的文件系统：元数据放在分片、多副本的键值库里，文件数据按块放在块服务器上。参赛模型拿到的是一次事故发生时运行的代码，要按 `task/spec.md` 里的变更请求把它改对：跨分片的命名空间操作要原子且互相隔离，文件在打开期间被删除后数据要保留到关闭，垃圾回收不能误删也不能漏删，要让增量检查点复用未改动的数据块并原子发布，fsck 的结论要可信，C 接口与 Python SDK 的错误码要一致，容量统计和监控指标要符合合同。题面是 [instruction.md](instruction.md)，预算是 20 小时和 2 亿个新 token。

本题的评分配置是 `single-host-v1.3`。参考答案只判正确性。提交还要在相同主机和配置上达到参考性能的 95%。

## 目录

| 路径 | 内容 |
| --- | --- |
| `instruction.md` | 给参赛模型的题面，仓库里只有这一份。其中的相对路径以 `/app` 为起点。 |
| `task.toml` | 题目元数据和评分主机的条件。 |
| `environment/Dockerfile` | 参赛模型的工作镜像：工具链镜像加上 `/app` 下的起始代码。起始代码的 `build.sh` 需要 cargo、rustc、go、c++、cc 和 python3；评分程序就在这个工具链镜像里构建提交，所以两边的工具相同。 |
| `environment/app/` | 起始代码，即参赛模型在 `/app` 看到的全部文件。`task/` 下是规格、接口卡片和示例负载；`STATUS.yaml` 把每条需求都标为 `not_done`，由参赛模型改写。 |
| `solution/` | 参考答案。`app/` 是相对起始代码改动的 32 个文件和新增的 8 个文件，`solve.sh` 把它们复制到起始代码上。 |
| `tests/test.sh` | 按[binary-v3 评分规则](../../docs/scoring.md)给一份提交评分；不给 `--submission` 时评参考答案。 |
| `tests/run` | 评分程序的入口。 |
| `tests/driver/` | 在容器里搭出十个节点并采集观测的程序、把判定程序放进容器运行的包装 `native.py`、时钟与落盘的两个 C 垫片（用 `LD_PRELOAD` 插到被测进程前面的小动态库）、给 Go 标准库换时钟的脚本。 |
| `tests/grading/` | 判定程序：本地检查、证据包的验证与归约、命名空间历史检查器、内容与副本的核对。`checks.json` 是检查项目录，`requirements.json` 是需求与检查项的对应。 |
| `tests/profile.json`、`tests/release.json` | 评分配置、覆盖要求、镜像及配置摘要。 |
| `tests/performance.json` | 18 项性能指标对应的必过检查和比较方向。`tests/grading/performance.py` 列出每项指标的原始数据位置。 |

## 评分方式

### 入口

`tests/test.sh --out 目录 [--submission 目录]` 调用 `grader/grade`，由它默认使用本地评分镜像。镜像里的监督程序执行 `tests/run --repo 检出目录 --out 输出目录 [--submission 提交目录]`，并从容器引擎一侧核对 `run` 启动过哪些容器。不给提交目录时，`run` 把 `environment/app` 复制出来，再执行 `solution/solve.sh`，得到参考答案，并核对它的源码摘要（`run` 里的 `REFERENCE_SHA256`）。源码摘要由 `tests/grading/harness.py` 的 `source_digest` 计算，覆盖提交目录里除构建产物以外的每个文件，所以起始代码或参考答案的任何改动都要同时更新这个值。

`run` 需要 root（不是 root 时用 `sudo -n` 重新执行自己），因为它要把目录交给被测进程的用户、按进程描述符向容器的首进程发信号，并在结束时回收这些目录。

### 容器与角色

所有容器都从同一个工具链镜像启动（`tests/release.json` 的 `toolchain-abd627d7`，`run` 默认用该文件 `tags` 给出的本地标签），都带有本次运行的标签，都不拉取镜像。可用 `CB_S8_IMAGE` 换成等价镜像，它需要有 Bash、GNU C/C++、Go、Rust、带 `jsonschema`（支持 Draft 2020-12）的 Python、util-linux 和 iproute2。角色是 `profile.json` 里 `roles` 列出的 14 个名字，写在容器的 `org.infracraftbench.role` 标签上：

| 角色 | 作用 |
| --- | --- |
| `build` | 无网络、只读根文件系统，以用户 23005 执行提交的 `build.sh`，限时 1800 秒；另一个同角色容器编译两个垫片和时钟探针。这份构建产物供十个节点容器使用；`S8-BLD-001` 由 `native-participant` 容器里的另一次构建判定。 |
| `m1`–`m3` | 元数据节点，各 2 个 CPU、4 GiB 内存；每个节点运行四个分片各一个 `latkv` 副本和一个 `latmeta`。 |
| `c1`–`c4` | 块节点，各 2 个 CPU、4 GiB 内存，各运行一个 `chunkd`。 |
| `o1` | 运维节点，1 个 CPU、2 GiB 内存，运行垃圾回收进程 `gc-1`。 |
| `l1`、`l2` | 评分程序自己的两个客户端节点，各 4 个 CPU、8 GiB 内存，运行题目规定的两种被测驱动程序（题面称为 testee：`tools/testee-py` 和 `bin/lattice-ctestee`）。 |
| `evidence` | 评分程序的辅助容器：给观测结果封存签名、测量本机 POSIX 对照值。 |
| `native-checks` | 运行 `tests/grading/grader.py`，独占验签密钥和结果目录，判定本地检查与签名证据包，限时 14400 秒。 |
| `native-participant` | 以 UID 23005 运行构建、部署、被测驱动、自测和 fsck。与评分端共享离线回环网络和场景工作区。 |

十个节点容器接在一个不通外网的内部网桥上（`192.0.2.0/24`），服务只使用网桥地址。每个被测进程都由评分程序经提交的 `deploy.sh --inventory 文件 --process 编号` 单独启动，所以评分程序可以对任何一个进程发 SIGKILL、SIGSTOP 和 SIGCONT。节点的数据目录有实测的预算：块节点 8 GiB，元数据节点 4 GiB，运维节点和客户端各 1 GiB；整个工作目录 32 GiB，文件系统剩余空间不得低于 12 GiB。超出预算时评分程序中止该计划并留下记录。

### 检查项与种子

`tests/grading/checks.json` 有 35 项检查，其中 34 项是必过项（`gate` 为真），`S8-OBS-003` 只作诊断。评分使用固定种子 8101，由 `tests/grading/common.py` 和 `tests/profile.json` 指定。构建检查 `S8-BLD-001` 判定一次，其他检查使用此种子的实测证据。

30 项是本地检查。评分端通过专用进程通道启动被测程序、发送信号、核对被测容器中的暂停状态。除构建外的 29 项分成七个场景，每个场景都在回环地址上新起一套 20 个进程，同一场景的检查按下列顺序共用这套部署：

| 场景 | 检查项（省略前缀 `S8-`） |
| --- | --- |
| `functional` | REG-001、SDK-001、SDK-002、NS-001 至 NS-005、IO-001、PUB-002、PUB-001、TXN-001、OUL-001、OBS-003、OBS-001 |
| `faults` | SDK-003、TXN-002、TXN-003、PUB-003、CHK-001、FSCK-001、OPS-001 |
| `accounting` | OBS-002 |
| `gc` | GC-001、OUL-002、GC-003 |
| `fsck-planted` | FSCK-002 |
| `clone-contract` | CLONE-001 |
| `clone-lifetime` | CLONE-002 |

另外 5 项（PERF-001、PERF-002、PUB-004、OUL-003、TOP-001）由十个节点容器上的六个外部计划提供观测。每个计划运行一次，共六份观测，`profile.json` 的 `coverage.case_ids` 逐一列出。某个计划失败或缺观测，只影响它对应的那一项检查，其余计划和本地检查照常执行。

| 计划 | 做法 |
| --- | --- |
| `clock-skew` | 把 `m2` 的墙上时钟拨快 0.975 秒、`o1` 拨慢 0.975 秒，并确认 Go 和 Python 进程看到的偏差之差不小于 1.5 秒。四个客户端各持有一个已删除文件的读句柄和一个写句柄，两个暂停 8 秒，两个暂停 25 秒，恢复后逐个使用句柄：暂停 8 秒的必须全部成功且读到原内容，暂停 25 秒的必须得到 ESTALE。期间另有 4 组命名空间操作运行 24 秒，历史必须可线性化。 |
| `power-loss` | 四个写入方持续暂存并发布检查点（每批 3 至 8 个文件，256 KiB 至 6 MiB，每批都有跨块的文件），在 70 至 90 秒之间由种子决定的时刻，同时杀掉七个元数据和块节点容器。落盘垫片记下每个文件最后一次成功 `fsync` 或 `fdatasync` 时的长度；重启前评分程序删掉从未落盘的文件，并把其余文件截到记下的长度。重启后读回每个发布目标：切断前已确认的检查点必须完整，未确认的要么不存在要么完整。切断前确认不足 10 次时不作判定。另有 4 组命名空间操作从切断前 25 秒运行到切断之后，重启后再遍历一遍，历史必须可线性化。 |
| `perf-baseline` | 两个客户端共 32 个驱动程序，按泊松计划每秒合计 2,000 个操作。stat 占 35%，readdir、create、rename 各占 15%，mkdir 和 unlink 各占 10%。预热 30 秒后观测 90 秒（约 18 万个计划操作），记录成功比例和延迟 p99。 |
| `perf-failover` | 同样的负载。在第 45 秒杀掉 `种子 mod 4` 号分片当时的主副本，3 秒后重启。必须观测到同一分片另一个副本接任。记录首次观测到新主的耗时、故障后 60 秒的成功比例、连续没有成功完成操作的整秒数最大值，以及故障后第 10 至 60 秒间十个 5 秒窗口中最大的延迟 p99。 |
| `topology-kv-partition`、`topology-client-kill` | 每次运行包含 16 组命名空间操作（每组 2 个写入方和 1 个读取方，40 秒）、3 个数据写入方和 2 个持有已删除文件的读取方。两个计划分别隔断分片主副本与其余副本的通信 8 秒，或杀掉一个写入方、一个持有方和一个含 16 MiB 文件的暂存目录的属主。之后静置 180 秒，遍历整个命名空间，停掉块服务后扫描每个原始卷。核对历史的线性化、存活与持有文件的内容、每块至少两份有效副本，以及 `3.03 × 逻辑字节数 + 32 MiB` 的物理占用上限。分区计划里至少 95% 的变更须有确定结果。客户端死亡计划还核对弃置暂存数据的标签是否从所有卷消失。 |

负载检查按计划到达时间分窗。计划操作数与目标相差不超过 1%，各操作占比与预定值相差不超过 1 个百分点。发送、完成时间不得早于各自前一事件。未发送的计划请求或缺失的记录使采集不完整。发送滞后 p99 只用于诊断。成功比例以全部操作为分母，错误和超时均计入。延迟从计划到达到应答或观测到超时为止，p99 取最近秩。每个计划都必须有有效观测，只有错误应答的负载无法通过。

外部计划的观测汇成一个证据包，封存前逐份核对格式，不合格的那一份不收：`evidence` 容器用本次运行临时生成的密钥对它做 HMAC 签名，`native-checks` 容器里的判定程序先验证格式（`tests/grading/evidence.schema.json`）、签名、源码摘要和拓扑，再从原始观测重新计算每一项统计，证据包里没有也不接受现成的结论。

外部拓扑场景承担孤儿回收的卷扫描。分片主副本死亡、协调者死亡、块服务器死亡和 GC 暂停仍分别在故障性能计划及原生的 TXN、CHK、GC 检查中实测。GC-001 的 120 秒负载要求实际持有读、完成一次持续 60 秒的写入、至少两次发布和两次暂停，结束后再读回存活文件。

### 正确性与相对性能

每个种子的原始证据保留在 `native/result.json` 的检查明细中。`tests/grading/performance.py` 从保留种子的有效证据归并各项指标，写入 `performance_metrics`。`tests/run` 将完整结果的这些值带到 `out/result.json` 顶层，并在 `evaluation-lock.json` 记录 `performance.json` 的摘要。缺失、非有限、负数或布尔值不补零，缺项不改变参考答案的功能判定。

监督程序只对提交进行性能比较。两项成功比例越大越好，每项都须满足 `提交值 >= 参考值 × 0.95`。其余 16 项以秒为单位，越小越好，每项都须满足 `提交值 × 0.95 <= 参考值`。除两项负载检查中的六个指标外，计时还涵盖初次就绪、完整重启就绪、协调者故障时最慢的探测操作、最后关句柄后的回收、客户端被杀后的租约释放和清理、克隆持久化检查的重启，以及下述克隆复合故障中的五个时间。

程序仍须真正就绪，所有应回收的副本都须消失。显式超时错误仍按 SDK 协议校验，租约和会话过期、故障持续时间、资源上限和采样覆盖仍按题面执行。就绪和回收观察设防挂保护，观察中断无法证明正确性。

在本目录可用 `python3 -B tests/grading/test_performance.py` 复核性能指标的归约，用 `python3 -B tests/grading/test_assertions.py` 复核结果归并和各项检查的断言。

判定程序给每项检查的结果是 PASS、FAIL、INCONCLUSIVE、BLOCKED、ERROR_INFRA 或 VERIFIER_BUG。违反合同是 FAIL；缺少作出判定所需的观测是 INCONCLUSIVE；前置条件失败是 BLOCKED，例如构建失败后其余检查都不执行；评分环境自身出错是 ERROR_INFRA；检查程序抛出异常是 VERIFIER_BUG。`run` 把后三种在 `result.json` 里记为 INCONCLUSIVE，原状态留在 `native_status` 里。必过项有一项 FAIL 则整体 FAIL（退出码 1），全部 PASS 才是 PASS（退出码 0），其余情况是 INCONCLUSIVE（退出码 2）。

没有通过的测试一律不得分，包括构建失败、超时和没有观测到；其他测试照常得分。主机不满足条件时评分不开始，不产生成绩。

`run` 在接触提交物之前先核对主机条件、镜像和参考答案的摘要，不满足时以退出码 3 结束，最后一行说明缺什么。此后每个阶段单独记错：外部构建失败时跳过六个外部计划，本地检查照常进行；本地判定程序中途结束时，采用它已写进 `native/partial-results.json` 的结论。阶段的错误记在 `driver-error.txt` 和 `plans.json`，清理失败不影响任何一项结论。本地检查没有通过时，`grader.py` 会结束留下的驱动程序、恢复被暂停的进程并重启已退出的进程，再做同一部署上的下一项。提交树里有悬空链接、指向树外的链接或特殊文件时，各项均为 FAIL；指向树内的链接按其内容复制。

各阶段的时限为构建 1800 秒、每个外部计划 2400 秒、封存 1800 秒、本地判定 14400 秒，合计 32400 秒，低于监督程序默认的 43200 秒。

判定所依据的参照物都在 `tests/grading/` 里，不信任被测系统自己的元数据、指标和 fsck 输出：`nsmodel.py` 是按 `namespace.md` 的错误优先级实现的命名空间模型；`history.py` 逐组做线性化搜索，结果不明的变更（超时、丢失应答、客户端被杀）可以在发起之后的任何时刻生效或不生效，一组超过 400 个操作或 8 个结果不明的变更时，或者搜索超出预算、放大 10 倍预算重试后仍无结论时，不给出 PASS 或 FAIL；`content.py` 独立实现文件内容流和块标记，每次读都与它比对；`reconcile.py` 扫描块卷上的原始文件，按标记把副本归到文件和块上，统计有效副本数和物理占用；`metrics.py` 解析指标文本并核对指标族、标签、桶边界和单调性。

`S8-PUB-004` 与 `S8-PUB-002` 有一处依赖：提交没有实现暂存接口时，掉电计划里不会有任何发布。只有当本地检查 PUB-002 对探测调用得到 ENOSYS，且同一份源码的掉电观测里四个写入方的第一次暂存都在切断前得到 ENOSYS、重启后各目标都不存在时，PUB-004 记为 BLOCKED，其余情况仍是 INCONCLUSIVE。

### 增量检查点的判定

两个本地场景均由 `tests/grading/predicates.py` 调用 `clonechecks.py`，各使用独立部署。它们使用原来的两种驱动、进程控制和四个原始块卷，无须增加外部拓扑计划。

- `S8-CLONE-001` 核对 C 和 Python 的错误码、Python 异常类及错误优先级。源路径或目标路径为空或含 `%00` 时必须返回 EINVAL，合法前缀不得产生副作用。先用改名覆盖已打开的克隆，分别核对旧句柄与新路径的内容和链接数，再让两个客户端用内容不同的稀疏文件竞争同一个暂存路径。只有一个成功，另一个必须得到 EEXIST。发布后重启集群，再截断源文件，检查获胜者的 inode 和字节。另一个克隆先缩短再扩展，丢弃的尾部必须读成零。
- `S8-CLONE-002` 让两个暂存目录 B、C 共享 A 的 16 个块。两次写入修改同一块内部的 4096 字节，内容不同，块头标签相同。判定程序自行计算每种完整内容的 SHA-256，扫描原始卷核对块 ID、不同节点上的副本及物理字节，并把深度 fsck 的计数与扫描结果比较。随后暂停 GC、删除仍被打开的 A、杀掉 C 的属主，在 B 的发布请求写入驱动管道后立即杀掉首选元数据进程。发布必须实际应答，ETIMEDOUT 须满足 9 至 11.5 秒的 SDK 超时协议和异常映射。15 秒后从存活节点查看结果，故障满 30 秒且探测完毕后重启，换客户端重放发布令牌。比较首次发布和故障期间 stat 的耗时。注入时刻以管道边界为准，无法确定被杀的进程是否已经开始内部事务。
- 六次稳定采样分别在写好 A、克隆后、各自改写后、C 清理后、A 关闭并清理后、B 删除并清理后进行。预期块数依次为 16、16、18、17、16、0，存活文件数为 1、3、3、2、1、0。物理上限为 `3.03 × 不同块版本总字节数 + 32 MiB`，逻辑空间仍逐 inode 计数。比较 C 的属主被杀、A 最后一次关闭和 B 删除到各自回收完成的三个时间间隔。
- 参考答案在 `solution/app/meta/internal/ns/clone.go` 中将共享计数与源布局、新 inode、目录项和请求回执放进同一次分片事务。对确定失败的请求，事务丢弃暂存写入但保留读冲突检查，并单独写入失败回执，防止延迟到达的重试在写租约释放后生效。瞬时错误仍可重试。计数只记录首个所有者以外的引用，未共享的普通块无需查询计数。修改、截断、最后关闭和删名都在失去最后一个所有者时才留下回收记录。发布成功后随完成记录保留令牌，跨主机重试无需比较墙上时钟。公开回归用例位于 `environment/app/tests/public_test.py`，还覆盖跨块写入。参考答案的 `STATUS.yaml` 是源码实现声明，概率为主观估计。

### 判定程序里为单机评分所做的处理

`tests/grading/` 的下列几处按单机容器的做法规定，读代码时需要知道原因：

- `evidence.py` 要求每个块节点的 `volume_bytes` 等于 8 GiB，即 `tests/driver/cluster.py` 给块节点的数据目录预算，与题面的拓扑卡片一致。
- `evidence.schema.json` 的掉电方式多了一个取值 `container-sigkill-durable-watermark`，即上表 `power-loss` 的做法。
- `S8-REG-001` 除了运行提交的 `selftest.sh`，还用起始代码里的 `tests/public_test.py` 副本直接测提交的 SDK。`selftest.sh` 的报告必须包含该文件的每个用例，所以删改公开用例不能通过。`deploy.sh --local` 自选端口，可能与正在运行的部署的客户端撞上，因此第一次启动失败时换目录再试一次。
- 会话租约合同要求至少每 `lease_ms / 3` 续约一次。`S8-OUL-002` 让六个空闲客户端在续约间隔的不同时刻同时暂停 11 秒，低于合同保证的 11.67 秒；续约更稀疏的实现会有客户端过期。
- 本地部署的端口取自临时端口范围以下，进程重启时不会被客户端连接占用。
- `nschecks.py` 和 `datachecks.py` 让提交的 `selftest.sh` 和 fsck 把报告写进 `candidate-reports` 目录。该目录由 `tests/driver/native.py` 建立并交给用户 23005；工作目录本身该用户不可写。
- `S8-FSCK-002` 往块卷里植入孤儿副本后，把文件设为可读；所在的前缀目录只有在评分程序自己建立时才改权限，`chunkd` 已经建立的目录属于被测用户，本来就可读，而评分容器没有 `CAP_FOWNER`，改不了它。
- `S8-GC-001` 的持有方先从账本里取一个（路径、大小、内容标记）的样本，再按路径打开文件。写入方可能在这两步之间把新文件改名覆盖到同一路径，持有方拿到的就是另一个文件。账本因此给每个条目记版本号，并标出正在进行的改名；打开返回时条目已经变化的样本不用，计入结果里的 `skipped_replaced`。在条目未变时打开的句柄，仍须在回收进程的每次暂停、删除和之后的改名中读到记录的内容。
- `S8-TXN-002` 用 20 组、每组 3 个客户端。题面要求一次运行至少有 1,500 次成功操作，负载时长为 40 秒。16 组时受客户端思考时间限制，上限只有约 1,550 至 1,650 次。
- `grader.py` 在登记带种子明细的证据检查时，直接采用归约函数给出的结论。

### 主机条件

- 23 个逻辑 CPU：15 个互不相同的物理核给八个被测节点，另外 8 个逻辑 CPU 给两个客户端，且不能与那 15 个核同核。主机有不少于 23 个物理核时，每个角色的 CPU 都在不同的核上；否则至少要 15 个物理核，再加其余核上的 8 个逻辑 CPU（每核两个线程时即 19 个物理核）。CPU 编号由 `run` 从可用 CPU 和 `/sys` 的拓扑信息算出，剩下的 CPU 留给评分程序自己。
- 工作目录所在的文件系统至少有 48 GiB 可用空间，并支持用户扩展属性（落盘垫片用它记录长度）。工作目录是 `run` 以 root 建立的 `输出目录的上级目录/.s8-work/s8-*`；设了 `CB_S8_STORAGE` 时是该变量所指目录下的 `s8-*`。
- `run` 正常结束时会删除工作目录，输出目录旁边只留下一个空的 `.s8-work`（属于 root，权限 0750）。评分被中断或超过监督程序的时限（`CB_GRADE_TIMEOUT_S`）而 `run` 被信号终止时，工作目录不会被删除，因为 `run` 没有信号处理；留下的目录属于 root，视中断的时刻，里面有提交的副本和构建产物、判定程序的副本，以及当时那个计划的节点数据（按上文的预算可达 32 GiB）；不删的话，下一次评分可能因为可用空间不足 48 GiB 而不开始。它要以 root 删除：在默认位置，普通用户列不出 `.s8-work` 里的名字，所以在没有另一次 S8 评分使用它时直接删除整个目录（`sudo rm -rf 输出目录的上级目录/.s8-work`，下一次评分会重新建立它）；设了 `CB_S8_STORAGE` 时，删除该目录下的 `s8-*`。
- 内核支持进程描述符（`pidfd_open`、`pidfd_send_signal`），`run` 能看到容器首进程的宿主机编号。
- 容器引擎能建立子网为 `192.0.2.0/24` 的内部网络，即该网段没有被别的网络占用，并且 `run` 能直接访问该网段里的容器地址。
- 十个节点容器的内存上限合计 46 GiB。

### 局部运行

环境变量 `CB_S8_DEVELOPMENT` 让 `run` 只跑一部分：取值可以是 `native`（两项本地检查、一个种子）、某个计划的名字（该计划、一个种子）、`perf-tmpfs` 或 `perf-scaled`（缩短的性能计划）。这样的运行不给出有效结论，只用于调试评分程序。

## 埋设的缺陷

起始代码里有 24 处有意留下的缺陷和 1 处环境噪声。下表列出每处的位置、内容和预期发现它的检查项（省略前缀 `S8-`）。路径相对于 `environment/app/`，`ns/` 指 `meta/internal/ns/`，`latgclib/` 指 `ops/latgc/latgclib/`。

| 编号 | 位置 | 缺陷 | 检查项 |
| --- | --- | --- | --- |
| DEBT-01 | `ns/rename.go` 的 `renameDistributed` | 跨分片改名把"写入目标项"和"删除源项"作为两个并行的单分片事务发出，其中一半落地后用无条件、不落盘的补偿来回滚。协调者崩溃或有一半结果不明时，会留下两个目录项或一个都不剩。 | TXN-001、TXN-002、TXN-003、TOP-001、NS-001 |
| DEBT-02 | `meta/internal/kv/client.go` 的 `Cluster.do`；`kv/src/raft.rs` 的 `Node::propose` | KV 客户端在收到 UNAVAILABLE 或连接断开后重发事务，而原提案可能已经提交；`latkv` 没有请求去重表，重试因条件不成立而失败，于是一个已经生效的操作被报告为 EEXIST 或 ENOENT。 | TXN-002、SDK-003、TOP-001 |
| DEBT-03 | `ns/rename.go` 的 `checkNotAncestor` | 子树检查跨分片沿父指针上溯，没有隔离。两个并发的目录互换都能通过检查，形成一个不可达的目录环。 | NS-002 |
| DEBT-04 | `ns/rename.go` 的 `renameDistributed`；`ns/service.go` 的 `link`、`mkdir` | 父目录的链接数只在单分片的目录改名时调整；跨分片的 link 在第二个事务里才增加链接数。中间崩溃会留下偏小的链接数，之后会删掉仍有名字的 inode。 | NS-003、NS-001、TXN-002 |
| DEBT-05 | `ns/service.go` 的 `dropLinkMutations`；`latgclib/collector.py` 的 `collect_tombstones` | 删除最后一个链接时立即写下回收标记，回收进程下一轮就删块；打开的句柄只记在处理该请求的元数据服务的内存里，删除和回收都不检查它，所以打开后被删除的文件会丢数据。 | OUL-001、GC-001、TOP-001 |
| DEBT-06 | `client/src/fs.cc` 的 `FileSystem::read_chunk` | 块副本回答 NOT_FOUND 时被当作稀疏空洞，读成全零。回收造成的数据丢失因此成为静默损坏，而不是 EIO。 | FSCK-002、OUL-001、GC-001 |
| DEBT-07 | `latgclib/collector.py` 的 `DEFAULTS`、`sweep_orphans`；`ns/service.go` 的 `open(O_TRUNC)`、`commit`、`truncate` | 孤儿块清扫被 7 天的年龄门槛关掉；打开后也是先扫元数据再列块，按块的修改时间删除，不带意向记录。O_TRUNC、截断、写时复制的重写和失败的复制链都会丢掉块引用而不留回收标记，造成容量泄漏。 | GC-001、TOP-001、FSCK-001 |
| DEBT-08 | `latgclib/collector.py` 的 `expire_sessions`；`ns/service.go` 的 `sessionLive` | 会话过期把 `lease_ms` 当成秒，并且拿续约时所在的元数据主机写下的墙上时钟时间戳与本机时钟比较。 | OUL-002、OUL-003、GC-003 |
| DEBT-09 | `meta/internal/inventory/inventory.go` 的 `Params` | `latmeta` 读的是 `params.lease_timeout_ms`（0.6 版的名字，默认 30000），而清单和其他组件都用 `lease_ms=10000`。租约比合同长，崩溃客户端的写租约会被占住 30 秒。 | OUL-002、GC-003 |
| DEBT-10 | `client/src/fs.cc` 的 `FileSystem::lookup`、`kAttrCacheMs` | 目录项和属性缓存有 1 秒的有效期，别的客户端改动后不会失效，所以另一个客户端改名或删除之后，查到的仍是过期的项。 | NS-004、TXN-001 |
| DEBT-11 | `client/src/fs.cc` 的 `FileSystem::close`、`flusher_loop` | `close()` 在缓冲的块上传并提交之前就返回，紧接着的改名或打开会看到旧内容或不完整的内容。 | IO-001、PUB-001、NS-004 |
| DEBT-12 | `client/src/errors.cc` 的 `status_errno` | 状态到 errno 的映射与错误码卡片不符：NOTEMPTY 和 CONFLICT 返回 EEXIST，LOOP 返回 ELOOP，STALE 和 NOSESSION 返回 EIO，RETRY 返回 EAGAIN。 | SDK-001、NS-001、SDK-003 |
| DEBT-13 | `sdk/python/lattice/__init__.py` 的 `_check`、`_EXCEPTIONS`、`Stat.st_mtime_ns`；`sdk/python/lattice/_native.py` 的 `load` | Python 绑定优先取 `ctypes.get_errno()` 而不是返回值，其中可能是库内套接字留下的 EINPROGRESS 或 EAGAIN；把 ENOTEMPTY 映射成 `FileExistsError`；把偏移量声明为 C 的 int；从浮点数推出 `st_mtime_ns`。 | SDK-001、SDK-002 |
| DEBT-14 | `latgclib/fsck.py` 的 `run` | fsck 按 `chunk_kib*1000` 计算块的字节数，从不检查副本和卷，跳过目录的链接数，输出 v0 格式的报告，有发现时仍以 0 退出。 | FSCK-001、FSCK-002 |
| DEBT-15 | `kv/src/raft.rs` 的 `Node::read` | 分片的主副本直接用本地状态回答 GET 和 SCAN，没有读索引也没有租约。被暂停或被隔离的旧主会返回过期的目录项。 | TXN-002、TOP-001 |
| DEBT-16 | `kv/src/raft.rs` 的 `Config.sync_follower`、`handle_vote` | 从副本在 `fsync` 之前就确认追加，投出的票要到下一次任期变化才落盘。多个节点同时掉电会丢失已确认的元数据，选举中途重启可能重复投票。 | PUB-004、OPS-001 |
| DEBT-17 | `chunk/chunkd.cc` 的 `Options.fast_ack`、`http_handler`；`chunk/store.cc` 的 `Store::open`、`save_meta` | WRITE 在下游各跳完成之前就确认；已用字节数只算封存的块，不含未封存的文件和孤儿文件；随副本保存的元数据文件改名后不同步目录；LIST 忽略没有这种元数据文件的副本文件。 | OBS-002、PUB-004、FSCK-002、CHK-001 |
| DEBT-18 | `ns/metrics.go`；`latgclib/collector.py` 的 `Stats.text`；`chunk/chunkd.cc` 的 `http_handler` | 指标沿用旧名字，单位是毫秒而不是秒，用 summary 而不是 histogram，缺少 `code` 和 `state` 标签，也缺少合同要求的事务、会话和回收的 gauge。 | OBS-001、OBS-003 |
| DEBT-19 | `ns/service.go` 的 `chainFor`、`allocChunk` | 块的放置按静态清单做哈希，不管服务器是否存活。多数复制链因此包含被杀掉的块服务器，写入失败或留下不完整的副本。 | CHK-001、TOP-001 |
| DEBT-20 | `client/src/lmp.h` 的 `MetaClient::kAttempts`、`kAttemptTimeoutMs`；`meta/internal/kv/client.go` 的 `NewCluster` | 客户端的重试（3 次、每次 2 秒，用尽后返回 EIO）和元数据服务访问 KV 的重试（每次 5 秒，预算却只有 4 秒）不是从同一个总期限推出来的；嵌套的重试会在不同的协调者上同时进行。 | SDK-003、PERF-002 |
| DEBT-21 | `ns/service.go` 的 `create`、`rmdir` | `create` 不以父 inode 为条件，也不改动它。`rmdir` 的判空和删除 inode 因此会与并发的 `create` 竞争，在已删除的目录下留下目录项。 | NS-005、TXN-001 |
| DEBT-22 | `ns/service.go` 的 `statfs` | `statfs` 报告写死的容量和已提交的逻辑块长度，不考虑副本数、孤儿块和待回收的空间。 | OBS-002 |
| DEBT-23 | `client/include/lattice.h`；`sdk/python/lattice`；`tools/testee-py`；`tools/ctestee.c` | ABI v1 没有 stage、clone、publish 和 statfs。客户端各层需要补齐这些接口，元数据服务和回收逻辑也要支持不同 inode 共享同一块。 | PUB-001、PUB-002、PUB-003、CLONE-001、CLONE-002 |
| DEBT-24 | `client/src/fs.cc` 的 `keepalive_loop`；`ns/service.go` 的 `closeHandle` | 保活每 5 秒一次而租约是 10 秒，会话过期后被悄悄换成新会话，旧句柄继续可用；经另一台元数据服务器关闭的句柄不会释放写租约。 | OUL-002、GC-003 |
| DEBT-25 | `ns/service.go`；`client/src/fs.cc` | 命名风格混杂、维护期留下的注释和 v0 监控面板的用词。这是环境噪声，不计分。 | 无 |
