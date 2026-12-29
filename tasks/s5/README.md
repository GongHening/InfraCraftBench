# S5：Tidewater 从三副本到纠删码的在线迁移

本题使用 [`binary-v3` 和 `paired-v2`](../../docs/scoring.md)，评分配置见 [task.toml](task.toml)。

在仓库根目录运行 `tools/image/build --worktree S5` 构建本地镜像 `infracraftbench-grader:s5`，再执行 `tasks/s5/tests/test.sh --out 新目录`。

## 题目

Tidewater 是一个存放 AI 数据集和检查点的对象存储。对象切成 4 MiB 的块，每块在三个机架各存一份副本；12 个块节点分在三个机架，元数据服务由一主一热备和一个见证节点组成。题目要求在读写不中断的情况下，把冷对象从三副本在线迁移到 RS(6,3) 纠删码，并修好起始代码中上一次迁移尝试留下的问题：丢数据、返回错误字节、修复风暴和空间统计错误。

下文用到几个 Tidewater 的名词。迁移后每 6 个块组成一个条带，另算出 3 个校验分片，条带里的每一份都叫分片。一个副本或一个分片在节点上存成一个带头部和 CRC 表的文件，下文叫数据容器，以区别于 Docker 容器。布局是元数据里记录的一个对象的块和分片放在哪些节点上。代号（generation）是一个条带每次编码尝试的编号。巡检（scrub）是块服务在后台定期校验数据容器。

交付物是能离线构建和部署的源码（C++ 块服务、Go 元数据服务、Python 与 Java SDK、命令行工具 `tidectl`），以及按 `task/requirements.json` 逐条填写的 `STATUS.yaml`。预算是 20 小时和 2 亿 token（`task.toml` 的 `[agent]`）。

题目还包含同一主节点任期内的副本误删问题。某个块先被回收，回滚后又写回原节点，此时旧的 DELETE 仍指向同一对象、块号和节点，主节点任期也没有变化。`REQ-S5-RBK-003` 要求区分两次写入的副本，重启后也要能拒绝迟到的旧删除请求，同时允许下一次正常回收。

## 目录

| 路径 | 内容 |
| --- | --- |
| `instruction.md` | 交给 agent 的题面，仓库中只有这一份。文中的相对链接（如 `task/spec.md`）相对于 `/app`。 |
| `task.toml` | 元数据：预算、profile 的版本名、环境和评分主机的条件。profile 是一套固定的种子、角色名、检查项和覆盖率要求。 |
| `environment/Dockerfile` | agent 的工作镜像：评分时构建和运行提交物所用的工具链镜像，加上 `/app` 下的起始代码树。 |
| `environment/app/` | 起始代码树，也就是 agent 在 `/app` 看到的内容：`chunkserver/`（C++17 块服务）、`meta/`（Go 元数据服务和见证）、`sdk/python/` 与 `sdk/java/`、`tools/tidectl/`、`scripts/local_cluster.py`（本机 15 个进程的开发集群）、`tests/public_test.py`（公开回归测试）、`task/`（变更请求、需求表、接口卡片、拓扑、负载和故障计划），以及 `STATUS.yaml`（41 条需求全部写成 `not_done` 的初始声明，题面要求 agent 改写它）。 |
| `solution/solve.sh` | 把参考答案放到起始代码树上。 |
| `solution/app/` | 参考答案覆盖 35 个原文件，新增 5 个 Go 测试文件。它补齐了元数据租约与见证、对旧主的隔离、重新加入时的 WAL 前缀对齐、`tidectl` 的 `pause`、`resume` 和 `rollback`、巡检发现损坏后的重建、修复延迟过后在同机架重建丢失的分片、过期和垃圾数据容器的回收、接口卡片规定的指标与告警，并对后台流量限速、降低它的 CPU 和 I/O 优先级。 |
| `solution/deleted.txt` | 参考答案从起始代码树删除的文件清单。当前为空，`solution/app/STATUS.yaml` 随参考答案一起装配。 |
| `tests/test.sh` | 评分入口。省略 `--submission` 时评参考答案。 |
| `tests/run`、`tests/driver.py` | 评分程序的入口。`driver.py` 在主机一侧启动全部容器并汇总结论。 |
| `tests/profile.json` | profile：种子、角色名、检查项（含是否计入结论）和覆盖率要求，本题使用 `single-host-v6`。 |
| `tests/release.json` | 本题用到的已发布镜像（按摘要）和 `profile.json` 的摘要。 |
| `tests/performance.json` | 记录每个性能指标对应的必过项与优劣方向。`tests/fixture/measurements.py` 从本地和拓扑实测数据计算可比较的值。 |
| `tests/fixture/` | 在评分容器里运行的程序，只读挂载到容器的 `/fixture`：`native_suite.py`（运行原生评分程序）、`trial.py`（一次拓扑试验的负载、故障和判据）、`fabric.py`（机架中继）、`fast_crc.py` 和 `crc32c.c`（CRC32C 的加速实现）。`replica_aba.py` 负责同任期回收重试的操作和判定，`test_replica_aba.py` 是判据的回归用例。 |
| `tests/grading/` | 原生评分程序，即题目自带的评分源码；评分容器在 `/grading` 读到它的一份私有副本。`grader.py` 是主程序，`local_checks.py` 和 `sdk_checks.py` 是本地检查和 SDK 检查，`client.py`、`codec.py`、`content.py`、`common.py`、`history.py` 是协议客户端、独立实现的编码器与数据容器解析、负载内容生成、常量和版本历史检查，`checks.json` 和 `requirements.json` 是检查项目录和需求表，`evidence.py` 只因 `grader.py` 导入它而保留。 |

## 评分方式

### 入口和镜像

`tests/run` 和 `tests/driver.py` 负责本题原生检查、容器调度和证据采集。统一监督程序读取本轮结果，核对覆盖记录，按同一主机和配置的参考数据评价提交物的性能。

本题的容器都使用同一个工具链镜像（`tests/release.json` 中的 `toolchain-abd627d7`，内有 Go、GCC、JDK 和 Python），不用另外存放数据的镜像。启动器按摘要拉取它，再打上 `release.json` 的 `tags` 给出的本地标签；`driver.py` 默认按这个标签找镜像，环境变量 `CB_S5_IMAGE` 可以指定另一个等价的镜像。`driver.py` 把实际使用的镜像 ID 记入 `raw/image.json`。

### 容器和角色

角色名写在容器的 `org.infracraftbench.role` 标签上。

1. `builder`：把提交物复制一份（不含顶层的 `bin`、`build`、`target`、`node_modules`、`.git`），在没有网络的容器里运行 `bash build.sh`。构建失败时不做拓扑试验。
2. `native-checks` 在独立容器中执行 `fixture/native_suite.py`，判定离线构建、12 项本地检查和 3 项 SDK 检查。评分端先核对提交摘要、符号链接及特殊文件，保管 `/grading` 和判分结果。`native-participant` 在干净副本中以 UID 65534 执行构建、部署、自测、`tidectl` 和 SDK 驱动，使用私有的 HOME 和临时目录。两端共享离线回环网络和工作区。评分端通过专用通道控制提交端的进程组。`build.sh` 失败时跳过后续检查；缺少个别交付文件只影响用到它的检查。每项本地检查对每个种子各启动一次新部署，最多三个同时进行。
3. 拓扑试验共 21 次。6 个原有计划和 1 个独立的副本回收计划各对 3 个种子运行一次。每次试验启动 15 个角色容器（`meta-a`、`meta-b`、`w1`、`c01` 到 `c12`，各自运行 `deploy.sh --inventory 文件 --node 角色名`）、1 个机架中继容器（角色 `rack-fabric`）和 1 个试验评估容器（角色 `trial-evaluator`），并建立 4 个内部 Docker 网络：三个机架 r1 到 r3 和一个核心网。每个角色容器限 2 个 CPU、512 MB 内存和 160 个进程，根文件系统只读，只能写自己的数据目录和 32 MB 的 `/tmp`，单个文件不超过 64 MiB，数据目录合计不超过 384 MiB。提交物的容器挂载不到评估容器和证据目录。

机架中继（`fixture/fabric.py`）转发全部协议连接，按来源地址识别角色。它对跨机架流量按每个方向 2.5 Gbit/s 限速，以 100 ms 为一格记录实际传输的报文体字节数，记录被拒绝的跨机架请求，并充当告警 webhook 的接收端：每个不同的请求体第一次回 503，之后回 204。评分不改动主机路由、裸盘、device mapper 和主机防火墙，也不使用外部服务。

`driver.py` 先核对主机：输出目录至少空闲 6 GB，工具链镜像存在且能运行，并带有所需的工具；评参考答案时，装配出的源码摘要须等于 `EXPECTED_SOURCE`。有一条不满足就打印原因并以退出码 3 结束，不接触提交物，也不写结果。

`driver.py` 同时最多运行 4 项工作（原生检查占一项，其余是拓扑试验）。一次试验的防挂时限一般是 240 秒，`rack-partition` 是 420 秒，`node-loss` 是 510 秒，`bitflip` 是 360 秒，`replica-aba` 是 600 秒。试验按阶段进行，一个阶段中断后继续下一阶段；到时限前留出 30 秒取最终样本。每项检查只依据自己需要的观测单独判定，每判一项就写入 `private/verdicts.json`。如果 Docker 在提交代码运行之前出错，这次试验重新布置一次。结束时删除本轮的容器、网络和角色数据目录，保留原生检查的结果、每次试验的角色日志和故障日志、操作记录、布局、集群采样、指标采样、空间报告、观察到的数据容器哈希和少量数据容器原始字节。

### 负载和故障

原有 6 个计划先写入由种子生成的两块冷对象，以及因占用空间规则而始终保持副本形式的 2 KiB、65,538 字节和 5 MiB 对象，在迁移暂停时测一段基线流量，然后打开迁移，测前台流量和回收的逻辑字节数，再写入一个晚到的迁移对象，注入该计划的故障，然后密集读取已迁移的对象，触发题面规定的热对象回滚，最后测最终读取和存储占用。前台范围读跨块边界读 128 字节，基线和无故障阶段读 5 MiB 对象，故障窗口读冷对象。试验用的 inventory 设 `cold_after_s` 8、`scrub_period_s` 4、`reclaim_deadline_s` 10、`garbage_deadline_s` 30、`encode_stall_s` 30、`repair_delay_s` 300、`rollback_hold_s` 1800，与 `deploy.md` 的示例一致。可用性不计故障开始后 15 秒内发起的操作，这是公开需求规定的。

| 故障计划 | 单机上的做法 |
| --- | --- |
| `encode-crash`：两个机架中的编码崩溃 | 观察到 ENCODING 后选一个待写分片的目标角色，用 SIGKILL 杀掉它，2 秒后在它保留的数据目录上重启，然后用第二个晚到的对象在另一个机架重复一次。中继暂时扣住发往 `/internal/v1/encode` 的请求（最多 8 秒），使进行中的尝试能被观察到。这条路径是 `chunk-api.md` §3 规定的固定接口。 |
| `meta-failover`：元数据主节点切换 | 用 SIGKILL 杀掉观察到的主节点，等待备机升主和第一个被确认的 PUT，并向新主查询此前读过的对象的 `reads_60s`，再重启原主并探测它是否拒绝写入。 |
| `rack-partition`：机架分区 | 中继拒绝一切跨该机架的协议请求。第一个种子隔离主节点所在机架，其余种子隔离备机所在机架。分区保持 180 秒，愈合后从未隔离的成员读取主节点身份和任期，向隔离过的成员探测写入，并在最终样本核对其是否重新成为备机。 |
| `node-loss`：节点和卷丢失 | 用 SIGKILL 杀掉按种子选出的一个分片持有者，只清空该角色的数据目录，不再启动它，然后检查由此产生的放置。 |
| `bitflip`：位翻转和回滚竞争 | 分三轮各改动 6 个数据容器的一个字节并回读确认，样本覆盖副本、数据分片和校验分片。对第一轮受影响的对象发出运维人员的回滚请求。 |
| `slow-disk`：慢盘 | 中继用载荷摘要或分片标识匹配冷对象的首次后台写，选定实际接收节点。此后发往该节点 `peer_url` 的 GET 延迟 40 ms，其他方法延迟 240 ms（写 40 ms 加刷盘 200 ms），直到该对象迁移完成。发往 `url` 的前台请求和节点的本地磁盘不受影响。按来源、实测延迟、应答和已提交布局核实写入，单独的健康探针不足以证明故障生效。 |

独立的 `replica-aba` 计划在全新集群上运行。`cold_after_s` 改为 600，`rollback_hold_s` 改为 2，`reclaim_deadline_s` 仍为 10。每轮等到目标布局和物理清理完成，逐次记录耗时。缩短的回滚等待只用于此计划，原有 18 个用例的参数不变。

1. 选一个约 7 MiB 的两块对象，保持键、对象编号和版本不变。每轮先确认 2 个数据分片和 3 个校验分片确实在盘上，旧副本全部删除，再回滚并确认每块有 3 份跨机架副本，分片已全部删除。中继从连接来源记录主节点实际发出的 DELETE、目标、任期、副本代次和返回码。判据独立计算载荷、校验分片和 CRC 表，核对布局、磁盘头部和文件清单。
2. 只选曾经成功删除的非零代次。每个机架只有 4 个块节点，最多 5 次回滚就会有同一个块再次写到同一节点。杀掉并重启该节点，确认它已就绪，再临时停止该块另外两个副本所在的进程。此时唯一可达的副本仍应可读，整个过程不销毁卷，也不要求从不足 6 个已知位置的条带中恢复数据。
3. 按捕获的路径、任期和旧代次重发请求，要求返回 `409 STALE_REPLICA`。另测缺少请求头、非规范数字、越界值、零和未来代次。检查布局、文件编号、修改时间和内容均未变化，直接读唯一可达的副本并核对全部字节。
4. 恢复两个节点，等回滚保护期结束后再迁移一次。中继暂扣主节点对同一路径的新 DELETE。评估端从与旧请求相同的入口重试当前代次，确认文件实际消失后再放行原请求。两者和后续空重试都应返回 204。保留副本、轮换位置、统一拒绝外部 DELETE 或只对旧任期设防都不能通过。

进程被 SIGKILL 杀掉后，已写入的文件全部保留，未刷盘的数据也不会丢弃。`node-loss` 另外清空数据目录。快照直接扫描各数据目录中可见的文件。需求中的 fsync、重命名和先记录 `EC_DURABLE` 再删除副本仍是对系统的要求。

角色被杀掉并经 Docker 确认停止后，中继立即对发往它的请求回 503 `NETWORK_UNREACHABLE`，与连接失败时相同，所以故障的时间点由试验时钟决定，不受主机网桥 ARP 重试的影响。

### 检查项

`tests/profile.json` 列出 36 项检查，其中 33 项是必过项，即计入结论的检查项；`S5-OBS-002`、`S5-ALR-002` 和 `S5-PLC-002` 不计入结论。前 16 项来自原生检查，后 20 项来自拓扑试验（`fixture/trial.py` 及其调用的 `fixture/replica_aba.py`）。

| 检查项（省略前缀 `S5-`） | 依据 |
| --- | --- |
| BLD-001、REG-001、COD-001、PLC-001、RD-001、RD-002、SCR-001、RBK-001、SPC-001、MDS-001、MDS-002、CLI-001、OBS-001、SDK-001、SDK-002、SDK-003 | 原生评分程序的检查函数，对每个种子各执行一次。CRC32C 使用 C 写的加速实现，使用前先与评分程序自带的实现交叉核对。SDK 的过期布局场景里，超出对象末尾的范围读按协议截到对象末尾来计算期望长度。 |
| DUR-001、MIG-001、MIG-002、MIG-003 | 独立生成的负载内容和校验分片的摘要，数据容器的原始头部和 CRC 表，计划的放置与观察到的放置，任意两个角色同时失效的枚举，以及试验过程中布局状态的变化。各项的具体断言见下文。扫描磁盘前后各取一次布局，遇到变化则保留状态历史和未变对象的证据并重新采样。永久丢失后的修复对每个存活的布局逐一核对，观察到的数据在布局列出的节点上独立校验。 |
| SAF-001、AVL-001 | 记录下来的 PUT、GET 和范围读结果，版本历史，独立生成的期望字节，以及故障窗口内的成功率。 |
| SLO-001、THR-001 | 迁移进行且没有故障的阶段各类前台操作的 p99，以及每秒回收的逻辑字节数。 |
| BW-001、OBS-002 | 中继按端口、角色、机架和方向独立统计的报文体字节数。`BW-001` 对后台字节取一秒滑动窗口，节点的收、发两个方向各自不超过 40,000,000 字节，两者之和不超过 48,388,608 字节（中继把一个报文体整个记在一格里，每个方向允许多计一个 4 MiB 的报文体），机架上行每个方向不超过 100,000,000 字节，没有观测到后台流量时无结论。前台跨节点字节数按需求中的公式核对，块节点之间经 `url` 发送分片直接判为失败。`OBS-002` 是它与被测系统上报的后台字节计数器的对比。重启前后若观测到计数回退，则累计上个进程的计数。 |
| RPR-001、RPR-002、SCR-002、RBK-002、SPC-002、MDS-003、ALR-001、ALR-002、PLC-002 | 角色和故障的时间点，故障前后的放置，有效数据容器的重建，热读触发的回滚和运维人员请求的回滚，观察到的字节数与空间接口报告的对比，对原主的探测，以及 webhook 投递记录。巡检结果按回滚之后的当前布局核对，已退役代号的数据容器重新出现另行判定。 |

拓扑检查的断言如下：

- `S5-DUR-001` 核对可见数据容器的头部、CRC 表和内容，分片放置（节点互不相同，每个机架不超过 3 个），`preload` 和 `healthy` 样本中副本的三机架分布，以及任意两个节点失效后的可读性。
- `S5-MIG-001` 要求代号不回退，从 REPLICATED 重新进入 ENCODING 时使用更大的代号，`healthy` 和 `final` 样本中已回收对象的已提交分片齐全，每个布局视图的副本、条带和待定条带与状态相符。两次采样之间可以经过多个状态。每次状态变化都要增加 `layout_epoch`，所以增量不得小于两个状态之间最短合法路径的步数；从 ENCODING 直接跳到 REPLICAS_RECLAIMED 只增加 1，因此能被发现。
- `S5-MIG-002` 要求晚到的对象，以及既未被热读也未被运维人员回滚的冷对象，在 `final` 样本中都是 REPLICAS_RECLAIMED。
- `S5-MIG-003` 要求打开迁移之前全部对象是 REPLICATED，离开 REPLICATED 的对象都满足占用空间规则，除强制迁移外写入已满 `cold_after_s`，回滚之后不再进入编码。`meta-failover` 还要求新主报告的 `reads_60s` 不少于杀掉原主 10 秒之前完成且仍在 60 秒窗口内的读次数。为此，评测器在最后一次前台操作 11 秒后才写入晚到的对象。
- `S5-SAF-001` 要求没有内容或版本错误的读，历史可线性化，每次试验的 36 次基线操作和最后对每个存活对象的读取全部成功。其他阶段的成功次数只作记录。
- `S5-AVL-001` 对故障窗口的范围读、整对象读和 PUT 分别要求 99% 成功。
- `S5-RPR-001` 比较故障前与杀掉节点 290 秒后的放置，再核对修复后的布局和内容。`S5-RPR-002` 在 `rack-partition` 和 `encode-crash` 中要求放置不变，每节点 67,108,864 字节的后台流量上限只在 `rack-partition` 中计算。
- `S5-RBK-002` 核对热对象和运维回滚对象的最终状态，以及三次回滚请求的 202 应答。`S5-PLC-002` 核对分区期间写入的对象在 `final` 样本中的三机架放置。

`S5-RBK-003` 单独适用于 `replica-aba`，三个种子都须通过。证据包括 `fabric/fabric.jsonl` 中真实请求及暂扣记录、`private/images.jsonl`、`listings.jsonl`、`faults.jsonl` 和 `verdicts.json` 中的旧请求、新请求、返回码及直读摘要。

### 性能指标

参考答案只判功能正确性。每项性能指标在每个适用计划内取三个种子的中位数。提交物与同一主机、同一配置的参考答案逐项比较，要求达到参考性能的 95%。耗时单位为秒，满足 `提交耗时 × 0.95 ≤ 参考耗时` 即达标。吞吐单位为逻辑字节每秒，要求 `提交吞吐 ≥ 参考吞吐 × 0.95`。例如，参考耗时 19 秒时，20 秒达标，21 秒未达标。参考吞吐 100 字节每秒时，95 达标，94 未达标。

- `S5-SLO-001` 对每个无故障迁移窗口的范围读、小对象 GET、PUT 各发起 12 次操作。每次均须成功，按最近秩计算三类 p99，此时各等于本类最大值。迁移暂停时的 p99 比值仅供诊断。`S5-THR-001` 对照评测器的原始写入记录检查初始冷对象的编号、大小和回收状态，再用其逻辑总字节数除以实际迁移用时。
- 本地 `S5-MDS-002` 保持旧版备机握手。若创建上传的应答超时，记录原始超时和轮询次数，单次将旧版轮询间隔拉至 3 秒，给旧同步复制请求退出的机会。核实同一任期、同一旧版备机恢复轮询，且仍报告不兼容、迁移阻塞后，用原上传令牌重试一次。明确的错误应答不会被重试。没有终态观测时该项不通过。
- 本地还测量启动、巡检修复、回滚、升主、故障后的首次提交及两个 SDK 中较慢的超时应答。SDK 不得提前伪造超时或在调用期限后发起新请求。进程防挂、故障持续时间和热读触发窗口各自服务于观测或协议语义。
- 拓扑计划还记录从故障采样到首次观察到冷对象迁移完成、节点丢失到修复确认、热读开始到回滚确认、停止负载到观察到旧文件清除的时间，以及切主后的首次确认写入。副本重用计划取各轮迁移与回滚耗时的最大值，另取各次节点重启耗时的最大值。
- 告警按实测的同内容重试、触发和解除延迟比较，取每个用例中最慢的一次。持久性告警的解除从机架恢复或节点修复等待期结束计时，损坏告警只要求触发和重试。原协议中的身份、事件顺序、故障验证和修复前最短等待仍然必过。后台流控和短分区期间的总字节数是资源配额，仍须遵守。
- `result.json` 顶层的 `performance_metrics` 最多包含 60 个指标，对应 `tests/performance.json` 中的 14 个必过项。缺少样本时省略相应指标，不能补零或用功能结论代替。数据缺失不影响参考答案的功能判定，提交物必须有完整的比较证据。

### 判定规则

- 原生检查的 16 项：构建检查判一次，其余 15 项对三个种子各判一次，有一个种子失败即失败，三个都通过才通过。
- 拓扑试验的 20 项：`tests/grading/checks.json` 的 `plans` 字段列出每项适用的故障计划。所有适用的"计划/种子"组合都通过才通过，有一个失败即失败，其余情况在适配器结果中为 INCONCLUSIVE（无结论）。拓扑构建失败时这 20 项均为 FAIL。
- `S5-SLO-001` 和 `S5-THR-001` 的功能检查同样需要所有种子通过。中位数只用于性能比较。
- 适配器结果由 `driver.py` 写出，监督程序核对后保存为 `.bench/native-result.json`。33 个必过项全部通过为 PASS，有任何一项 FAIL 为 FAIL，其余情况为 INCONCLUSIVE，`driver.py` 的退出码依次为 0、1、2。每项检查都有一行结果和说明。残留的容器和网络记入 `raw/terminal.json`，不影响任何检查。
- 最终成绩由监督程序按 [binary-v3 规则](../../docs/scoring.md) 写入输出目录的 `result.json`，包括 `tests` 清单和百分制 `score`。33 个必过项按能力组分配 80 分，组内平分。60 个性能指标归入 14 个性能项，平分 20 分，功能全部通过后才运行同机参考实现并比较。
- 没有通过的测试一律不得分，包括构建失败、超时和没有观测到；其他测试照常得分。全部计分项通过时退出码为 0，有任何一项失败时为 1。
- 主机不满足条件时评分不开始，不产生成绩。单独评参考答案也不计分。
- `profile.json` 的 `coverage` 要求每次试验在 `private/case-observation.jsonl` 中记下种子、"计划/种子"编号、至少 36 次操作、4 次布局采样和 1 次故障观测，并且故障已经核实。公共的监督程序据此确认 3 个种子和 21 个用例确实执行过，并用容器标签核对声明的 17 个角色（15 个拓扑角色，以及 `native-checks` 和 `native-participant`）。

### 种子

三个种子是 52711、52727 和 52733，写在 `tests/profile.json` 和 `tests/grading/common.py` 中，两处相同。原生检查的每一项和每个故障计划都对这三个种子各运行一次。

### 主机条件

评分主机需要 Docker 引擎，已发布的镜像是 linux/amd64。每个角色的数据目录都是输出目录下的绑定挂载。文件和目录的 fsync 会直接影响实测延迟，按 `task.toml` 准备本地 SSD 上的 ext4 文件系统，至少留 6 GB 空闲，并避免其他高负载任务同时读写。

### 判分回归

在本题目录运行 `python3 -B -m unittest discover -s tests/fixture -p 'test_*.py'`。小规模用例覆盖慢速正确响应、错误操作、单个种子失败、伪报迁移大小、缺少指标、告警重试身份和顺序，同任期副本回收、慢盘写入、布局变更、状态转换、迁移资格、带宽预算、主备身份、旧版轮询和计数器重置。`tests/test_driver.py` 覆盖容器编排，以及一次试验、构建或原生检查出错时其余检查照常判定。

## 埋设的缺陷

起始代码树里有意留下 21 个缺陷，另有 1 处与评分无关的遗留痕迹。位置相对于 `environment/app/`；"类别"是出题时给每个缺陷标注的集成问题类型；需求省略前缀 `REQ-S5-`，检查项省略前缀 `S5-`。最后一列按单个缺陷的直接表现填写，“无”表示现有断言不直接判定该缺陷，相关需求仍然有效。

| 编号 | 位置 | 缺陷 | 类别 | 涉及的需求 | 能直接发现它的检查项 |
| --- | --- | --- | --- | --- | --- |
| 01 | `meta/internal/migrate/migrate.go`：`Scheduler.migrate` | 编码请求一返回，原型就从 ENCODING 直接跳到 REPLICAS_RECLAIMED 并删除全部副本，从不记录 EC_DURABLE，也不确认分片已经持久化。 | 状态完整性与恢复一致性；一致性语义 | MIG-001、MIG-002、DUR-001 | MIG-001 |
| 02 | `chunkserver/src/server.cc`：`ChunkServer::put_fragment`；`chunkserver/src/store.cc`：`Store::write` | 分片写入不做 fsync 就确认（`durable=false`），数据容器写入在 rename 之后也不对父目录做 fsync，已确认的分片和新副本会在掉电后消失。 | 生命周期与顺序 | COD-002、MIG-002、DUR-001 | COD-001（文件 fsync） |
| 03 | `meta/internal/migrate/migrate.go`：`plan`；`chunkserver/src/store.cc`：`fragment_path`；`chunkserver/src/server.cc`：`reconstruct` | 每次编码尝试都重用代号 1，分片文件只按位置命名而不含代号，读分片时忽略 `?generation=`，重建既不检查来源分片的代号，也不用 `chunk_crc32c` 校验重建出的块，所以混合代号的条带会返回错误字节。 | 一致性语义 | MIG-003、RD-002、SAF-001 | RD-002、RBK-003 |
| 04 | `chunkserver/src/gf256.cc`：`kPoly`；`chunkserver/src/rs.cc`：`coefficient` | 原型编码器使用 AES 的域多项式 0x11B（生成元 0x03）和以"列号加一的幂"构造的校验矩阵，而接口卡片规定的是 0x11D 和柯西矩阵。校验分片自洽，但与接口卡片不逐位一致；分片还被写成格式版本 1、编码器编号 0。 | 单位与编码 | COD-001、COD-002 | COD-001、DUR-001 |
| 05 | `chunkserver/src/server.cc`：`ChunkServer::encode`；`meta/internal/api/admin.go`：`spaceReport` | 编码器把每个数据位置都填充到 4 MiB，不满的条带也存满九个位置（包括虚拟位置）；空间统计按固定的 4 MiB 分片槽计算；没有按占用空间把小对象挡在纠删码之外的规则。 | 单位与编码 | COD-001、MIG-005、SPC-001 | COD-001、PLC-001、MIG-003、SPC-001、SPC-002 |
| 06 | `meta/internal/placement/placement.go`：`Fragments`；`meta/internal/repair/repair.go`：`repairChunk` | 分片放置取用量最少的九个节点而不看机架，一个机架里有四个或更多分片时，丢一个机架就丢数据；修复时任选副本集合之外的节点，破坏机架分散。 | 部分失败 | PLC-001、DUR-001、RPR-001 | PLC-001、DUR-001、RPR-001 |
| 07 | `meta/internal/repair/repair.go`：`Monitor.Run`、`repairNode`；`chunkserver/src/server.cc`：`repair` | 节点 10 秒没有心跳就立即修复它涉及的每个块，每块一个 goroutine，不等 `repair_delay_s`，没有单节点和机架上行链路的流量预算，传输还走前台端口。 | 全局资源预算；部分失败 | RPR-001、RPR-002、BW-001 | RPR-001、RPR-002 |
| 08 | `sdk/python/tidewater/client.py`：`Client._read`、`_read_chunk`；`sdk/java/src/io/tidewater/sdk/TideClient.java`：`readChunk` | Python SDK 永久缓存布局，从不按对象编号刷新，并把缺失的副本报成 NOT_FOUND；Java SDK 对同一个过期布局重试五次后报 IO_ERROR；两者都不做重建读。 | 超时、重试、幂等；错误语义 | SDK-001 | SDK-001 |
| 09 | `sdk/java/src/io/tidewater/sdk/TideClient.java`：`keyPath`、`getRange`；`sdk/java/src/io/tidewater/sdk/Json.java`：`toInt` | Java SDK 用 URLEncoder 编码键（空格变成 `+`），把大小和偏移解析成 int，把数字解析成 double，所以超过 2 GiB 的对象和带空格的键会出错。 | 跨语言与跨运行时语义 | SDK-002 | SDK-002 |
| 10 | `chunkserver/src/scrub.cc`：`ChunkServer::scrub_loop` | 巡检跳过分片，对损坏的副本只写日志，不隔离、不修复、不告警，也没有按当前布局决定是否修复的路径，所以损坏一直留着，而直接加上修复又会与回收竞争。 | 状态完整性与恢复一致性 | SCR-001、SCR-002 | SCR-001、SCR-002、SPC-002 |
| 11 | `meta/internal/migrate/migrate.go`：`Scheduler.Enabled`；`meta/internal/state/state.go`：`Apply` 的 default 分支；`meta/internal/cluster/core.go`：`Features` | `ec_migrate` 开关取自各成员自己的 inventory 条目，而不是复制的状态；备机不声不响地跳过不认识的 WAL 记录类型；成员只声明 wal-v2，主节点从不检查备机的特性。 | 版本与兼容 | MIG-006、MDS-003、MIG-004 | MDS-001、MDS-002、MIG-002、CLI-001 |
| 12 | `meta/internal/cluster/core.go`：`Mutate`；`meta/internal/replication/replication.go`：`renewLoop`；`chunkserver/src/server.cc`：`handle` 的 DELETE 分支 | 提交在本地 fsync 之后就确认，WAL 异步传给备机；续不上租约的主节点继续服务；备机回答按键读取；块服务忽略 `x-tide-meta-epoch`。 | 一致性语义；部分失败 | MDS-001、MDS-002、SAF-001 | SAF-001、MDS-001、MDS-002、MDS-003 |
| 13 | `meta/internal/api/admin.go`：`metrics`、`spaceReport`、`migrationStatus`；`chunkserver/src/server.cc`：`metrics` | 指标名和标签与接口卡片不同（`tidewater_objects`、`node_id`、`tidechunk_scrub_errors`）；逻辑字节数把正在编码的对象算了两次；没有发送告警的代码。 | 可观测性契约 | OBS-001、SPC-001、ALR-001 | OBS-001、SPC-001、SPC-002、ALR-001 |
| 14 | `meta/internal/config/config.go`：`Inventory.Duration`；`chunkserver/src/scrub.cc` 中的 `scrub_interval_ms` | `cold_after_s` 用 `time.Duration(v)` 转换，等于按纳秒理解，于是每个对象都算冷对象；巡检读取 inventory 从不设置的 `scrub_interval_ms`，忽略 `scrub_period_s`。 | 单位与编码；配置与命名 | MIG-005、SCR-001 | PLC-001、SCR-001 |
| 15 | `chunkserver/src/server.cc`：`read_response`；`tools/tidectl/tidectl.py`：`show`、`main` | 块服务对缺失的副本回 404 NOT_FOUND 而不是 410 STALE_LAYOUT；`tidectl` 在服务端出错时仍以 0 退出，并且没有 `pause`、`resume`、`migrate`、`rollback` 命令。 | 错误语义 | SDK-001、OPS-002、RD-001 | CLI-001、RBK-003 |
| 16 | `meta/internal/cluster/core.go`：`Touch`、`LastAccess` | 读访问记录只保存在主节点的内存里，切换之后新主节点不知道哪些对象是热的，会去编码刚被读过的对象。 | 状态完整性与恢复一致性 | MIG-005 | MIG-003 |
| 17 | `sdk/java/src/io/tidewater/sdk/TideClient.java`：`readChunk`；`sdk/python/tidewater/client.py`：`_read_chunk` 的分片路径 | Java SDK 从不检查 `x-tide-crc32c`；Python SDK 检查副本的应答，但不检查就返回分片字节。 | 错误语义；跨语言与跨运行时语义 | SDK-003 | SDK-003 |
| 18 | `chunkserver/src/main.cc`（从不绑定 `peer_url`）；`chunkserver/src/server.cc`：`encode`、`repair` | 只有前台监听端口；迁移和修复流量走 `url` 而不是 `peer_url`，后台带宽既没有分类也没有预算。 | 配置与命名；全局资源预算 | BW-001 | BW-001、OBS-002 |
| 19 | `sdk/python/tidewater/client.py`：`Client._meta`、`put`；`sdk/java/src/io/tidewater/sdk/TideClient.java`：`put`、`meta` | 超时按单个请求计，每个 URL 列表重试三轮（Python）或五轮（Java），一次调用可以超出预算许多倍；Java SDK 在 PUT 失败后换一个新的上传令牌重来，可能提交两次。 | SLO 预算切分；超时、重试、幂等 | SDK-001、SDK-004 | SDK-001 |
| 20 | `meta/internal/api/server.go`：`collect` | 被覆盖和被删除的对象在提交后立即失去副本，没有宽限期，它们的分片却从不删除；这既留下垃圾，也让已经解析到旧对象的读取失败。 | 一致性语义；生命周期与顺序 | SPC-002、AVL-001 | SPC-001（分片残留） |
| 21 | `meta/internal/migrate/migrate.go` 中的 TODO TW-1182；tidechunk 与 tidemeta 指标命名不一致 | 过期的 TODO 和不一致的命名是有意加入的遗留背景，不是计分的风格要求。 | 环境噪声 | 无 | 无 |
| 22 | `chunkserver/src/server.cc` 的副本 DELETE、`meta/internal/chunkclient/client.go` 的 `DeleteReplica` 和 `meta/internal/state/state.go` 的布局回放 | 副本回收只按对象编号、块号和节点寻找文件。同一任期内的位置复用会让迟到的原请求删掉新副本。 | 幂等；生命周期与顺序 | RBK-003 | RBK-003 |

## 当前参考答案与摘要

参考答案以原始副本代次 0 起步，回滚结束时把第 0 条带的已提交代号作为所有新副本的 `replica_cycle`。元数据通过已有的 WAL 布局记录重建当前代次和待回收代次，修复沿用当前值。块节点在 v2 头部偏移 76 的 4 字节里存放该值，头部 CRC 覆盖它。删除先检查任期，再在同一把锁内核对磁盘代次并删除，迟到的上传也不能把已恢复的副本改回代次 0。旧 v1 副本继续按 0 读取。元数据管理视图增加同名字段，1.4 客户端不必修改请求。

- 配置摘要见 `tests/release.json`。`tests/grading/requirements.json` 是 `environment/app/task/requirements.json` 的逐字节副本。
- 更新 `tests/driver.py` 的 `EXPECTED_SOURCE` 时，按源文件相对路径合并起始树和参考覆盖层并应用删除清单，按 `grader.py` 中的规则独立计算。`solution/app/STATUS.yaml` 的证据是源码位置，概率为估计。
- 块节点将一次后台交换的收发字节一起计入本地累计值，按类别和方向保存到数据目录的 `background-bytes`。快照通过临时文件、fsync 和重命名发布。进程重启时读取上次快照，保存失败时保留内存值并在下次交换时重试。
- 三个机架连续可达 60 秒后，修复循环为仅分布在两个机架的三副本块选择缺失机架上的目标节点。先在 WAL 记录复制计划，再沿用带校验、限速和代次检查的后台修复请求。目标确认持久化后，同一条 WAL 记录发布新布局并登记要回收的旧副本。复制未确认时仍使用旧布局，重放后可继续复制。
- 回归用例见 `chunkserver/tests/unit_tests.cc` 的 `test_background_restart` 和 `meta/internal/repair/rebalance_test.go`。完成构建后，在装配出的参考答案根目录运行 `bin/tidechunk-unit-tests` 和 `(cd meta && go test ./internal/repair)`。
