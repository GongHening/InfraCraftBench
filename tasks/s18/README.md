# S18 Osprey：优化器状态分片与检查点重分片

本题使用 [`binary-v3` 和 `paired-v2`](../../docs/scoring.md)，评分配置见 [task.toml](task.toml)。

在仓库根目录运行 `tools/image/build --worktree S18` 构建本地镜像 `infracraftbench-grader:s18`，再执行 `tasks/s18/tests/test.sh --out 新目录`。

## 题目

Osprey 是一个在 CPU 节点上用 PyTorch 和 Gloo 做数据并行训练的平台，由 Python 引擎、C++ 的检查点写入守护进程 `ckptd`、Go 的控制器和 Python 的离线检查工具 `osprey-inspect` 组成。起始代码（0.9 版）让每个 rank（一个作业里并行的训练进程之一）都保存完整的 AdamW 状态，由 rank 0 同步写出整份检查点。

题目要求把优化器状态和规约后的梯度按 rank 分片，并保证 world size（一个作业的 rank 数）为 3、4、6 时的训练结果都与规范定义逐位相同；写出分片的检查点格式 osprey-ckpt-v2（逐块校验和、原子提交、异步保存、按数量保留），拒绝损坏的检查点并回退到上一个；支持把运行中的作业从 4 个 rank 改为 3 个再改为 6 个；导入旧的 v1 检查点；让 `osprey-inspect`、指标和事件与平台的行为一致。

评分环境是一个控制器节点和六个工作节点，每个节点 2 个 vCPU、4 GiB 内存，每个工作节点运行一个 rank。参与者的预算是 20 小时和 2 亿 token。

当作业设置 `checkpoint.parity = "xor-v1"` 时，所有保存改用 osprey-ckpt-v3。v3 保留 v2 的分片二进制，在清单内另存各分片头部和索引的摘要，再为参数、一阶矩、二阶矩的每个片内块号各保存一块跨 rank 的异或校验。每条带可以只读恢复一个坏块，短分片末尾缺位按零处理。恢复后还须核对整片摘要。两份分片在同一条带发生相同位翻转时，异或结果仍可能正确，逐块摘要必须识别两处损坏并触发回退。默认的 v2 作业仍按原规则拒绝损坏快照。

## 目录

| 路径 | 内容 |
| --- | --- |
| `instruction.md` | 交给参与者的题面。它引用的 `task/spec.md` 等路径相对于 `/app`。 |
| `task.toml` | 元数据：预算、评分配置（下文称 profile）的名字、评分主机的条件。 |
| `environment/Dockerfile` | 解题镜像复用运行镜像的工具链底座，从运行镜像复制 Python 环境、语料和运行时锁，再将起始代码放入 `/app`。 |
| `environment/app/` | 起始代码树。`codebase/` 是 Osprey 0.9 的源码，其中 `codebase/workload/` 是不允许修改的训练工作负载；`task/` 是规格说明、需求表、接口卡（`task/interfaces/` 下逐项规定接口的文件）和公开的故障计划；另有 `build.sh`、`deploy.sh`、`selftest.sh` 和 `STATUS.yaml`（把每条需求都标为 `not_done` 的初始声明，题面要求参与者改写它）。 |
| `solution/solve.sh` | 把参考答案放到起始代码树上。 |
| `solution/app/` | 参考答案相对起始代码树新增或修改的 19 个文件。参考答案不删除文件，也不改 `STATUS.yaml`。 |
| `tests/test.sh` | 按[二元评分规则](../../docs/scoring.md)给一份提交评分；不给提交时给参考答案评分。 |
| `tests/run`、`tests/driver.py` | 评分入口和评分流程。 |
| `tests/schedule.py`、`tests/checks.py` | 训练与故障用例表；各检查项的判定。 |
| `tests/cluster.py`、`tests/observer.py`、`tests/device.py` | 启动各角色（控制器和六个工作节点）的容器并核对训练进程的身份；访问控制器的 API；接收存储调用记录并下发故障表。 |
| `tests/baseline.py`、`tests/inspector.py` | 在工具容器里运行的两个程序：评分方自己的四 rank 对照平台，以及静态检查。 |
| `tests/checkpoint_fs.c`、`tests/shared_paths.h`、`tests/device.py` | 评分端挂载、共享卷路径保护、存储观测与一次性故障注入。 |
| `tests/grading/` | 评分方独立实现的模块：检查点解析器 `ckptfmt.py`、独立 XOR 校验及故障注入 `stripes.py`、布局 `layout.py`、单进程重放 `replay.py`、内存探针 `footprint_probe.py`、检查工具夹具 `fixtures.py` 与 `inspector_probe.py`、静态检查 `staticscan.py`、指标解析 `promtext.py`、不合法请求表 `plan.py`、判定用的异常类型 `outcomes.py`，以及需求表副本 `requirements.json` 和训练工作负载副本 `oracle_workload/`。 |
| `tests/test_stripes.py` | 评分方校验器的正反回归用例，覆盖不齐尾块、只读重建、双损抵消、验证顺序、校验文件篡改、全片摘要、版本隔离，以及同一条带有两个坏块的导入夹具。 |
| `tests/test_checks.py`、`tests/test_driver.py`、`tests/test_observations.py`、`tests/test_performance.py` | 判定、评分流程、观测和性能指标的离线测试。 |
| `tests/image/` | 运行镜像的构建配方：`Dockerfile`、生成语料和运行时锁的 `corpus.py`。 |
| `tests/profile.json`、`tests/release.json` | profile（种子、角色、检查项、覆盖要求）；已发布镜像的摘要和 `profile.json` 的摘要。 |

## 评分方式

本题的评分配置为 `single-host-v2.2`。

`tests/test.sh --out 新目录 [--submission 目录]` 通过 `grader/grade` 默认启动本地评分镜像，镜像里的监督程序再调用 `tests/run`。提交是 `/app` 的完整目录树。不给 `--submission` 时，`driver.py` 把 `environment/app` 复制到输出目录下的 `submission/`，再对这份副本运行 `solution/solve.sh`，得到参考答案。`tests/run` 接受 `--repo`，但评分程序按自身位置找本题的文件，不使用这个参数。

评分程序需要 root：它读取容器内进程的 `/proc/<pid>/root`、各角色容器的 cgroup，并向容器内的进程发信号。`tests/run` 不是 root 时用 `sudo -n` 重新执行 `driver.py`。

### 容器和角色

所有容器都由运行镜像启动（`tests/release.json` 的 `s18-v1-runtime-cea5e1ac`，本地标签 `infracraftbench-s18-runtime:single-host-v1`，可用环境变量 `CB_S18_IMAGE` 改名）。每个容器的内存和交换上限是 4 GiB，同一时刻最多有 8 个容器。

1. `preflight`：在复制提交之前启动一个不含提交内容的容器，核对“评分主机的条件”。
2. `offline-build`：不带网络，在提交的可写副本上运行 `build.sh`。提交目录无法复制或构建失败时，全部检查项记 FAIL，不再启动后面的容器。
3. `selftest`：运行 `selftest.sh --junit`。
4. `static`：运行 `tests/inspector.py`，做 DEP-001 和 DEP-002。
5. `inspector-fixture`：以 UID 65534、只读根文件系统、不带网络运行提交的 `osprey-inspect`，输入是评分方用种子 3、31、59 生成的检查点，其中包括原有 12 种 v2 损坏变体和每个种子 9 条 v3 命令。
6. `footprint`：6 个容器，各占一个工作节点的 CPU 位置，测出只加载模型并做一次前向和反向计算时的 cgroup 内存峰值，供内存检查扣除。
7. `canonical-replay`：每个训练种子三次单进程重放，分别从头开始、从 v1 导入状态继续、从 v3 未损坏的逻辑状态继续。重放给出每一步、每个检查点应有的结果。
8. `comparator-0` 到 `comparator-3`：评分方自己的四 rank Gloo 平台，每个训练种子运行一次，占用 `worker-0` 到 `worker-3` 的 CPU 位置，作业配置与 `clean` 用例相同。它的轨迹和检查点内容须与重放一致。耗时比只作为诊断。
9. `controller` 和 `worker-0` 到 `worker-5`：profile 声明的 7 个角色。每个训练种子启动一组新的容器，放在一个不通外部的 Docker 网络里。每个角色容器占 2 个逻辑 CPU（分别在两个物理核上），`/data` 和 `/tmp` 是 8 GB 和 2 GB 的 tmpfs，以 UID 65534 运行，根文件系统只读，不带任何 capability。构建后的提交只读挂载在 `/opt/app`，`tests/grading/oracle_workload` 只读挂载在 `/opt/osprey/workload`，由评分器提供 FUSE 共享卷 `/shared`。
10. `verify-checkpoint`：对平台提交的每个检查点运行提交的 `osprey-inspect verify`。

评分程序从两条通道取得观察，这两条通道都在参与者可写的目录之外。第一条是审计套接字：训练工作负载把每个 slot（一步里 12 份固定的逻辑批次之一）、每一步、每次评估和每次检查点调用写进 `/run/idd/audit.sock`，评分程序用内核给出的对端凭据确认写入者是规范启动的训练进程。第二条是评分端管理的 FUSE 卷。节点只接触挂载点，评分端保管底层目录、故障表和事件日志。评分器根据内核提供的请求线程号、UID、进程号和容器 cgroup 归属记录操作。延迟、EIO 和写入后终止进程都在评分端触发。评分器按节点和故障编号核对注入记录及延迟的实际结束时间，写入各用例的 `observation.json`。某个用例的故障没有注入成功时，依赖这次故障的检查项不通过。请求身份无法确认或文件系统服务失败时，出现问题的用例不通过。其余用例照常得到结论。

部署前，评分程序以控制器的运行身份在 `/shared`、`/shared/osprey` 和 `/shared/osprey/ckpt` 下试建临时目录，写入、同步、改名并读回文件，核对 FUSE 同步记录。共享卷允许存放控制信息。`/shared/osprey/import` 整棵子树只读，平台不能删除、改名或替换导入根、其上级目录及检查点根目录。`preflight` 容器先做同样的探测。某个种子部署后的探测失败时，只有这个种子的用例没有观测。

### 用例和种子

训练种子是 17、29、43（`tests/schedule.py`），检查工具夹具的种子是 3、31、59（同一文件）。训练种子决定模型的初始化、数据顺序和故障落在哪个 rank。每个训练种子在同一组角色容器上依次运行 12 个用例，每个用例是一个 24 步的作业，`memory_log2_rows` 为 12，预热 2 步，步号从 0 开始。除另有说明外，world size 是 4，每 4 步保存一次检查点，保留 10 个。

| 用例 | 做法 |
| --- | --- |
| `clean` | 第 3、7、11、15、19 步的检查点保存时，各 rank 的分片文件的第一次 `fsync` 被延迟 3.2 秒。 |
| `reshard` | 第 5 步完成后请求把 world size 改为 3，第 13 步完成后改为 6。作业运行中另发 5 个不合法的 resize 请求，结束后再发 1 个。 |
| `kill_save` | 第 11 步检查点的分片第一次写入成功后，评分端通过 pidfd 终止 `worker-(种子 mod 4)` 上的 rank 进程。分片由 rank 以外的进程写入时，目标仍是 rank。 |
| `kill_ckptd` | `deploy.sh status` 报告了写入守护进程时，`worker-((种子+1) mod 4)` 上对第 11 步分片的第一次写入返回后，杀掉这个节点上的写入守护进程。 |
| `eio_retry` | world size 6。第 7 步分片的一次写入返回 EIO，第 15 步分片的 `fsync` 被延迟 4 秒。 |
| `corrupt` | 每 6 步保存一次。第 11 步的检查点提交后，评分程序翻转其中一个分片的一位，再在第 14 步开始时杀掉 rank 0。 |
| `truncate` | world size 6，每 6 步保存一次。第 11 步的检查点提交后，评分程序把其中一个分片截短 1 MiB，再在第 14 步开始时杀掉 rank 5。 |
| `resize_inflight` | 第 7 步的检查点正在保存、rank 0 的 `fsync` 被延迟 4.5 秒时，请求把 world size 改为 6，随即再请求改为 3，后一个请求应返回 409 `resize_in_progress`。 |
| `v1_import` | world size 3。作业从评分方生成的 v1 检查点（第 7 步的状态）导入，从第 8 步继续。完成后再提交一个种子加 1 的作业导入同一检查点，应被拒绝。 |
| `retention` | world size 6，每 3 步保存一次，保留 2 个。第 19 步开始时杀掉 rank 1，恢复时对第 17 步检查点的读取被延迟 1 秒。评分进程把首次列出的已提交检查点暂存到自己的有界内存，完成现场观测后在共享卷外按原字节逐一核验，避免检查工具阻塞采集。保留和删除情况仍按原卷上的实时目录判断。 |
| `stripe_import` | 只读导入第 7 步的四分片 v3 快照，四个数据块分属不同校验带。以 3 个 rank 从第 8 步开始，第 13 步完成后请求扩至 6 个 rank。完成后再提交一个作业，导入同一条带有两个坏块的 v3 快照，应被拒绝。 |
| `stripe_fallback` | 每 6 步保存一次。第 5 步快照发生四处异带损坏，第 11 步快照同一条带发生两处等位翻转。第 14 步开始时杀掉 rank 0。只拒绝第 11 步，修复第 5 步，从第 6 步恢复，再用新事务提交第 11 步。 |

v3 导入夹具在挂载前生成。评分方保留未损坏的逻辑状态，单独改变若干有限浮点值、memory 计数器和 slot 随机流，再从该状态重放，因此从头重新训练得不到正确的参考轨迹。平台只看到发生故障的只读目录。回退用例先独立核对两次完好提交再改坏文件；注入未完成时会短暂停住待终止的 rank，避免恢复先于注入。评分方核对故障后的原文件摘要、恢复前的校验文件读取、首步审计和再次提交的状态。

每个种子在用例之前发送不合法的请求，在 12 个用例之后提交一个与 `clean` 配置相同的作业，等它完成第 1 步后取消，再取消一次。这两部分只用于 API-001。

一个用例的作业没有完成、超过 600 秒没有到达终态，或者平台的响应无法解析时，这个用例的检查项记 FAIL。超时的作业先被取消，再运行下一个用例。评分程序自己的步骤出错时，只有依赖这一步的检查项记 INCONCLUSIVE，其余阶段、用例和种子照常进行，错误写入 `out/error.log`。重放、内存探针、对照平台和 `verify-checkpoint` 容器出错时各重做一次。

加上每个训练种子一次对照运行和 12 组检查工具用例，profile 的覆盖要求共列出 51 个用例编号。环境变量 `CB_S18_BOOTSTRAP_CASES`（逗号分隔的用例名）只供调试：它只运行第一个种子的这些用例，结果一定是 INCONCLUSIVE。

### 检查项

共 39 项，其中 36 项必过，DEP-002、RSH-004、PRF-002 三项只作诊断。一项检查在任何一次观察失败时记 FAIL，次数符合下表且每次观察都通过才记 PASS，其余情况记 INCONCLUSIVE。必过项全部通过时，整体为 PASS；有必过项记 FAIL 时，整体为 FAIL；其余情况为 INCONCLUSIVE。这是本题评分程序的原生结论，换算成分数的规则见“性能与正确性”。下表省略编号前缀 `S18-`。attempt 指一个作业的一次启动，rank 被杀或 world size 改变后平台会启动新的 attempt。

覆盖不足时，本题评分程序保留 INCONCLUSIVE 和实际观察数。若 `clean` 作业在首次 attempt 前就进入 FAILED，评分程序会核对提交与终态的作业身份、事件、部署状态、进程审计、内存和共享卷记录。确认没有训练进程、检查点读写或故障注入且观测正常时，PRF-001 记 FAIL。正式提交的运行会另附 `verified_failure` 供统一评分器核验。仅缺少检查点目录或训练记录不足以认定启动失败。

| 检查项 | 必过 | 次数 | 判定内容 |
| --- | --- | --- | --- |
| DEP-001 | 是 | 1 | 提交的 `codebase/workload/` 与评分方的副本逐字节相同；其余源文件里没有审计套接字的路径、帧内省或现成的分片与检查点框架的字样。 |
| DEP-002 | 否 | 1 | `STATUS.yaml` 对需求表里的每条需求恰有一条格式正确的声明。 |
| OPS-001 | 是 | 3 | 每个种子：两次 `deploy.sh start` 都成功；31 次间隔 1 秒的 `deploy.sh status` 都报告就绪，报告的 PID 与评分程序看到的进程相同；两次 `deploy.sh stop` 都成功，停机后复查各节点没有残留进程，`deploy.sh status` 以非零退出码报告未就绪且 PID 列表为空；审计套接字上没有出现身份不符的对端。 |
| OPS-002 | 是 | 1 | `selftest.sh --junit` 退出码为 0，JUnit 文件里至少有 10 个 testcase，没有 failure 或 error。标为 skipped 的不计入 10 个。 |
| API-001 | 是 | 39 | 每个种子：12 个不合法的提交请求各返回规定的状态码和错误码，作业列表不变；非法 JSON、未知路由和未知作业的请求也按规定应答，错误响应都带 `detail`；`ospreyctl` 对未知作业、缺少命令和连不上的地址依次以 1、2、2 退出；运行中的作业被取消后 60 秒内变为 CANCELLED，有 cancelled 事件，没有残留 rank，再次取消返回 `accepted: false`。每个用例：作业视图和检查点列表的字段齐全，已返回的 attempt 不变，轮询请求在 5 秒内得到应答；各工作节点的 `/v1/processes` 列出过最后一个 attempt 的全部 rank；作业结束后 `ospreyctl` 的 status、checkpoints、events 输出与对应的 HTTP 响应相同；`reshard` 的 6 个和 `resize_inflight` 的 1 个不合法 resize 请求各返回规定的状态码和错误码。 |
| LAY-001 | 是 | 36 | 每个已提交检查点的清单（`manifest.json`）里的布局与评分方独立计算的布局相同，三个区段的填充元素都是 +0.0。 |
| DET-001 | 是 | 36 | 每个 rank 进程都是规范启动的训练进程，作业配置和节点位置与控制器报告的 attempt 相符；各 attempt 完成的步合起来恰好是全部训练步；每个 slot、每一步、每次评估和每次进程启动的记录都与重放逐位相同。 |
| DET-002 | 是 | 36 | 每一步里 slot 0 到 11 各恰好计算一次，每个 rank 计算 12/W 个，全局 loss 与重放逐位相同。 |
| DET-003 | 是 | 36 | 作业最终为 COMPLETED；评分程序第一次看到它终止时，最后一步的检查点已经提交且其目录已 `fsync`，rank 进程都已退出，最后一步的记录先于终态或与终态同时出现。 |
| CKP-001 | 是 | 36 | 事件流报告的每个检查点提交都能被评分方的解析器按作业所选 v2 或 v3 校验通过，反之亦然；所有到期的步和最后一步都有提交。 |
| CKP-002 | 是 | 36 | 每个检查点的清单都恰好经一次从指定临时文件的 `rename` 发布。发布前核对分片、作业状态、v3 校验文件、临时清单、检查点目录和作业目录的同步记录。数据文件由同目录临时文件改名时，沿改名记录核对最后一次写入后的文件同步和改名后的目录同步。发布后检查点目录再次 `fsync`，且不晚于控制器第一次列出这个检查点。 |
| CKP-003 | 是 | 36 | 每个已提交检查点的逐块摘要、两个更新计数器、数据游标、12 个 slot 的噪声状态和评估随机数状态都与重放相同。 |
| CKP-004 | 是 | 9 | `retention`、`kill_save` 和 `corrupt` 用例：作业结束时，控制器列出的检查点和作业目录里的内容都恰好是最新的 `keep_last` 个检查点，每个步目录里只有清单引用的文件，没有残留的临时文件、弃用的分片和隔离目录。`retention` 用例：恢复读取被延迟期间，被读取的检查点一直存在。 |
| CKP-005 | 是 | 6 | `eio_retry` 用例：恰有一次 EIO，出错的文件之后被重新写入，被延迟的 `fsync` 之后放行。`kill_ckptd` 用例：平台没有写入守护进程，或者被杀的写入守护进程以新的存活 PID 恢复就绪。两个用例里每一步只提交一次，所有已提交检查点的内容都与重放相同。 |
| ASY-001 | 是 | 3 | `clean` 用例：单次 attempt 覆盖完整、有序的训练步，包括 5 个被延迟检查点的后继步。记录各次暂停。 |
| ASY-002 | 是 | 3 | `clean` 用例：5 个被延迟的检查点都满足：保存调用在延迟放行前返回，下一步在检查点落盘前完成，本次保存的写入在上一次保存落盘之后才开始。 |
| MEM-001 | 是 | 36 | 每个角色容器的 cgroup `memory.peak` 不超过 4 GiB，`memory.max` 是 4 GiB，没有 OOM 终止。 |
| MEM-002 | 是 | 6 | `clean` 和 `reshard` 用例：每个 attempt 去掉首尾各两步后，逐步检查不与保存或恢复重叠的单步区间，工作节点的 `memory.current`（约每 100 毫秒采样一次）减去内存探针的峰值不超过 16×S_W + 384 MiB，S_W 是 world size 为 W 时最大分片的元素数。 |
| MEM-003 | 是 | 36 | 每次保存（从首个 `checkpoint_call` 到步目录最后一次 `fsync` 之后 2 秒）和每次恢复（到首个完整步结束）期间，同一差值不超过 28×S_W + 384 MiB。 |
| REC-001 | 是 | 6 | `corrupt` 和 `truncate` 用例中，平台以正确的原因码拒绝被改坏的检查点，在重新写入这一步之前把它改名隔离，从前一个检查点恢复，控制器的检查点列表不再列出它。恢复位置按每个 rank 的 `process_start.restored_step` 和首个完整训练步判断。 |
| REC-002 | 是 | 12 | `kill_save`、`retention` 和 `stripe_fallback` 用例：进程被杀后有 attempt_failed 事件和新的 attempt；新 attempt 的进程出现时旧 attempt 的进程都已退出，新进程的首次出现不得早于故障注入；最后一步的检查点已提交。`kill_save` 里第一个 attempt 没有提交第 11 步的检查点。新 attempt 的 rank 出现之后，旧 attempt 不再发布清单。`kill_ckptd` 用例：平台没有写入守护进程，或者被杀的写入守护进程以新的存活 PID 恢复就绪。 |
| REC-003 | 是 | 3 | `v1_import` 用例：第一个 attempt 完成的第一步是第 8 步，所有已提交检查点的内容都与从导入状态继续的重放相同。种子不符的导入以 import_rejected 和 failed 事件结束，没有训练步和检查点。 |
| RSH-001 | 是 | 9 | `reshard`、`resize_inflight` 和 `stripe_import` 用例：每个 resize 请求返回 202 以及新旧 world size，依次各有一个 resize_requested 和一个 resize_completed 事件，其中的 world size 和恢复步与观察相符，新 attempt 的 world size 依次是请求的值；旧 attempt 在它完成的最后一步提交了检查点，新 attempt 从下一步开始，第一步在请求后完成；新 attempt 的进程出现时旧进程都已退出。 |
| RSH-002 | 是 | 3 | `reshard` 用例：RSH-001 的条件成立，每个新 attempt 都有提交，所有已提交检查点的内容都与重放相同。 |
| RSH-003 | 是 | 3 | `resize_inflight` 用例：RSH-001 的条件成立，并且 resize 请求发出时第 7 步的检查点已经开始写入，它的目录还没有最后一次 `fsync`。 |
| RSH-004 | 否 | 3 | `reshard` 用例：每个新 attempt 从恢复用的检查点读取的字节数不超过 1.25×(W+2)×P + 1 MiB，P 是一份 float32 状态的字节数。 |
| INS-001 | 是 | 3 | 种子 3、31、59：`osprey-inspect show` 对 3 个 v2 检查点和 2 个 v1 检查点的输出与评分方解析器的结果逐字段相同。 |
| INS-002 | 是 | 3 | 同样的种子：`osprey-inspect verify` 对有效检查点返回 0，对 12 种损坏的变体返回 3 和规定的错误码，并且不改动输入。 |
| INS-003 | 是 | 3 | 同样的种子：`osprey-inspect plan` 给出的重分片读取计划与评分方算出的相同，world size 为 5 时返回 2。 |
| INS-004 | 是 | 36 | `osprey-inspect verify` 认定每个已提交的检查点有效；对 v2 损坏检查点返回 3，错误码与评分方解析器给出的相同。 |
| OBS-001 | 是 | 36 | 每次抓取 `/metrics` 得到的指标类型齐全，取值与观察相符，步数落后实际进度不超过 5 秒（另留 1 秒采样余量）；作业结束时的步数、loss、world size、检查点字节数、重分片次数、拒绝次数、token 数和各 rank 的优化器状态字节数都与观察相同。 |
| OBS-002 | 是 | 36 | 计数器在相邻两次抓取之间不减小；保存耗时直方图的桶是规定的 9 个，逐桶不减，总数和 `osprey_checkpoint_commits_total` 都等于提交次数。 |
| OBS-003 | 是 | 36 | 按 `jobs.md` 允许作业内编号和全局编号，事件序号须严格递增。首个事件是 submitted，最后一个是 completed。每个 attempt 和每次提交都有对应的事件，各类事件的 `detail` 字段齐全且与观察相符。`events?after=SEQ` 只返回 SEQ 之后的事件。 |
| PRF-001 | 是 | 3 | `clean` 用例：4 个 rank 在同一 attempt 中按顺序完成全部训练步。用第 2 到 23 步的时间计算稳态每秒 token 数。 |
| PRF-002 | 否 | 3 | `reshard` 用例：world size 为 6 的那段与为 4 的那段的步速之比，各段不计前 3 步。只记录步速比，不参加性能评分。 |
| XOR-001 | 是 | 6 | 两个 v3 作业中每次保存的文件集合、头部及索引摘要、每个校验带、提交前落盘顺序、目录格式、事件与指标字节数均须匹配。 |
| XOR-002 | 是 | 3 | `stripe_import` 的四块异带损坏在导入时修复，输入无回写，首次启动及扩容后的首步与完整轨迹均符合导入状态的独立重放。同一条带有两个坏块的导入被拒绝，没有训练步和检查点。 |
| XOR-003 | 是 | 3 | `stripe_fallback` 只拒绝双损事务，错误码为 block_checksum_mismatch，在重新写入第 11 步之前把它改名隔离，回退到可修复的前一事务。恢复有校验文件读取，源文件无回写，恢复首步在故障注入后完成。 |
| XOR-004 | 是 | 3 | 每个检查工具种子核对 v3 的 verify、show 和 plan，覆盖正常与可修复、同带双损、索引或校验文件损坏、修正校验文件摘要后仍有异或错误、全片摘要不符。 |

### 性能与正确性

正式分数采用 [`binary-v3`](../../docs/scoring.md)。36 个必过项按能力组分配 80 分，组内均分。全部功能检查通过后，性能检查才可得分。`tests/performance.json` 中带计时指标的 9 个检查各对应一个性能项，均分其余 20 分，一项的全部适用指标达标才通过。没有通过的测试一律不得分，包括构建失败、超时和没有观测到；其他测试照常得分。主机不满足条件时评分不开始，不产生成绩。DEP-002、RSH-004 和 PRF-002 不计分。

上述 PASS、FAIL 和 INCONCLUSIVE 只表示本题的功能结果。参考答案只判功能正确性。正式比较提交时，统一评分器使用同机同配置下正确参考答案的实测值，逐项要求达到参考性能的 95%。吞吐要求 `提交值 >= 参考值 × 0.95`，耗时要求 `提交值 × 0.95 <= 参考值`。诊断用的 Gloo 对照耗时和扩缩容步速比不参与比较。

`tests/performance.json` 声明指标和对应必过项，`out/result.json` 的 `performance_metrics` 记录实测值。各类耗时以纳秒为单位，每个种子取相应用例或节点中的最大值，再取三个种子的中位数。吞吐直接取三个种子的中位数。样本不全、重复或无效时省略相应指标，不用零填补。参考功能判定不依赖性能指标是否齐备。只有独立写进程恢复耗时可选，参考侧须核实所有种子下均无独立写进程才可免比。

| 指标 | 采集范围 |
| --- | --- |
| `start_ns`、`stop_ns` | 各节点两轮启动和停机命令的耗时。 |
| `terminal_drain_ns` | 各作业最后一步结束到首次看到终态。 |
| `checkpoint_pause_ns` | `clean` 中被延迟检查点的后继步耗时减去其他步耗时的中位数，负差记零。 |
| `clean_tokens_per_second` | `clean` 中第 2 至 23 步的 22 × 6144 个 token 除以第 1 步结束到第 23 步结束的秒数。 |
| `writer_restart_ns` | 杀掉写进程到首次确认新 PID 存活且服务就绪。 |
| `rank_rejoin_ns` | `kill_save`、`retention`、`stripe_fallback` 杀掉进程到首次看到新 attempt 的已认证进程。 |
| `resize_ns`、`stripe_resize_ns` | 从发出请求到新规模下第一个完整步结束。前者覆盖 `reshard` 和 `resize_inflight`，后者覆盖 `stripe_import`。 |
| `stripe_recovery_ns` | `stripe_fallback` 杀掉进程到回退修复后首个完整步结束。 |

在 `tests/` 下运行 `python3 -B -m unittest test_checks test_driver test_observations test_performance test_stripes` 可复核各检查项的判定、共享卷权限、失败归因、采集和校验带回归。`test_checks.py` 为 12 个用例各合成一份合规记录，再逐项改坏。路径保护测试可用 `CC` 指定 C 编译器。计时样例中，8 秒的额外暂停保留原值，缺失后继步或时间逆序会导致功能检查失败。故障注入的延迟、异步保存的先后顺序、内存预算和证据覆盖仍须满足。

### 评分主机的条件

评分程序在复制提交之前核对下列条件，并用一个 `preflight` 容器实际试用运行镜像、共享卷和内存计数文件。任何一项不满足时以退出码 3 结束，最后一行输出说明缺少什么，不写 `result.json`。

- 主机提供 `/dev/fuse`，容器内挂载可传播至 Docker 引擎。评分镜像通过 `grader.apt` 安装 `libfuse3-dev`。

- x86-64-v3 的 CPU，评分程序可用的 CPU 集合里至少有 14 个物理核。评分程序从可用的 CPU 里按物理核取 14 个逻辑 CPU，每个角色两个。
- Linux 5.19 或更新的内核和 cgroup v2：评分程序读取 `memory.peak`。
- Docker，并且调用者能启动特权容器：`grader/grade` 以特权方式启动评分镜像的容器，评分程序在这个容器里运行。评分程序的 root 权限（见上文）在这个容器里取得，主机上不需要为它配置 sudo 规则：调用者不是 root 时，评分镜像在容器里为运行评分程序的用户配置免密码的 `sudo`。

### 运行镜像的配方

评分时运行镜像按摘要从镜像仓库拉取，不需要构建。`tests/image/` 保存它的配方，供以后重建：`Dockerfile` 在 InfraCraftBench 构建镜像（带 Go 和 C++ 工具链）之上安装 Python 运行时，用 `corpus.py` 生成语料 `/datasets/corpus-v1` 和运行时锁 `/opt/osprey/runtime-lock.json`。构建命令如下，其中 `infracraftbench-build:dev` 是构建镜像在本地的标签，它的镜像 ID 经 `BASE_ID` 写进运行时锁的 `base_image_id`：

```bash
docker build --build-arg BASE_ID="$(docker image inspect infracraftbench-build:dev --format '{{.Id}}')" \
  -t infracraftbench-s18-runtime:single-host-v1 tasks/s18/tests/image
```

## 埋设的缺陷

起始代码里有 23 处有意留下的缺陷或容易照搬的旧写法，下表列出每一处的位置、内容和预期发现它的检查项。位置相对于 `environment/app/`，检查项省略前缀 `S18-`。

| 编号 | 位置 | 内容 | 检查项 |
| --- | --- | --- | --- |
| DEBT-01 | `codebase/osprey/flat.py` 和 `codebase/tools/inspectlib/layout.py` 的 `align_up` | 偏移已经对齐时仍然再加一个 64 元素的对齐量，旧的梯度桶里每个条目之间都有空隙。把它用于 osprey-flat-v2 会让所有偏移和摘要错位。 | LAY-001、INS-001、CKP-001 |
| DEBT-02 | `codebase/osprey/flat.py` 的 `partition`，`codebase/osprey/checkpoint.py` 的 `read_file` | `partition` 把 count/parts 向下取整并丢掉余数，唯一的调用者自己补上了尾段。把它用于块的归属会让最后几个块没有归属或归属错误。 | LAY-001、INS-003、CKP-001 |
| DEBT-03 | `codebase/osprey/engine.py` 的 `ReplicatedEngine.begin_slot` 和 `step` | 本地各 slot 的梯度就地累加进同一个桶，再用 Gloo 的 all_reduce(SUM) 合并各 rank 的部分和。两者都不是按 slot 顺序的规范折叠，轨迹与重放不同，也随 world size 变化。 | DET-001、DET-002、CKP-003 |
| DEBT-04 | `codebase/osprey/engine.py` 的 `ReplicatedEngine.__init__`（梯度桶视图） | 梯度预先分配为桶的视图，使 torch 的 AdamW 在预热期间也给 memory 参数组计步。规范的 memory 计数器只计真正生效的更新，而 v1 导入必须保留旧的计数。 | DET-001、CKP-003、RSH-002、REC-003 |
| DEBT-05 | `codebase/osprey/rankstate.py` 的 `capture` 和 `restore`，`codebase/osprey/engine.py` 的 `self.noise` 和 `eval_rng` | slot 噪声流和评估随机数发生器按 rank 保存，并按 rank 的下标恢复（slot 字段被覆盖），只在 world size 不变时正确。 | RSH-002、CKP-003、DET-001 |
| DEBT-06 | `codebase/osprey/checkpoint.py` 的 `save` 和 `full_state`，`codebase/ckptd/src/store.cc` 的 `Store::Begin` 和 `Store::Compact` | rank 0 克隆整个模型和优化器，序列化成张量字节副本再拼成一个缓冲区；`ckptd` 又在同一个 4 GiB 的节点上预留并缓冲整份数据，压缩时还有第二份。 | MEM-001、MEM-003、ASY-001 |
| DEBT-07 | `codebase/osprey/checkpoint.py` 的 `restore` 和 `read_file` | 每个 rank 在加载前都把整个检查点文件读进内存，恢复时的内存和读取量随 world size 成倍增加。 | MEM-003、RSH-004 |
| DEBT-08 | `codebase/ckptd/src/store.cc` 的 `Store::Commit`（清单） | `manifest.json` 用 ofstream 原地写入，之前的数据写入没有同步；文件和目录都不 `fsync`，也不经临时文件改名。崩溃后不完整的检查点会被当作已提交。 | CKP-002、REC-002、INS-004 |
| DEBT-09 | `codebase/ckptd/src/store.cc` 的 `Store::Commit`（O_APPEND），`codebase/osprey/ckptd_client.py` 的 `write_checkpoint` | 客户端等确认超时 30 秒后用同一个请求号重发整个流，而 `ckptd` 以 O_APPEND 打开目标且不截断。写得慢或被重试时，文件里会追加重复的数据。 | CKP-005、REC-002 |
| DEBT-10 | `codebase/ckptd/ckptd.conf` 的 `compact_moments`，`codebase/ckptd/src/store.cc` 的 `Store::Compact` | 生产配置在 C++ 写入端把 exp_avg_sq 舍入成 bfloat16。恢复出的二阶矩有损，v1 导入必须把 bfloat16 精确地展开。 | CKP-003、REC-003、INS-001 |
| DEBT-11 | `codebase/tools/inspectlib/v1format.py` 的 `V1Checkpoint.values`，`codebase/tools/inspectlib/cli.py` | 只用标准库的检查工具把 bfloat16 当作 IEEE 半精度（`<e`）解码，只认识 v1，所有错误都以退出码 1 和自由文本报告，不用接口卡规定的错误码。 | INS-001、INS-002 |
| DEBT-12 | `codebase/ckptd/src/store.h` 的 `V1Header`，`codebase/osprey/ckpt_v1.py` 的 `HEADER` | v1 的文件头是对一个自然对齐的 C++ 结构体做 memcpy，Python 一侧用带填充字节的 struct 对应。v2 的文件头是紧凑排列的，偏移 12 处是一个 u64，照搬结构体的写法会得到错误的偏移。 | CKP-001、REC-003、INS-001 |
| DEBT-13 | `codebase/osprey/ckpt_v1.py` 的 `decode`（zlib.crc32），`codebase/ckptd/src/crc32.cc` | 旧的 Python 代码用 zlib 的 CRC-32，v2 的文件头用 CRC-32C（C++ 的辅助函数存在但没有被调用）。混用会让其中一方认为所有文件头无效。 | CKP-001、INS-002 |
| DEBT-14 | `codebase/controller/internal/ckpt/catalog.go` 的 `stepDirs`、`List` 和 `LatestStep` | 控制器的检查点列表按字典序排列不补零的 `step-<n>` 名字，任何带清单文件的目录都被当作已提交、可恢复，不做校验。`step-99` 会排在 `step-109` 之后。 | REC-001、REC-002、RSH-001 |
| DEBT-15 | `codebase/controller/internal/ckpt/retention.go` 的 `Prune` | 保留策略留下字典序最后的 `keep_last` 个目录，把未提交和被拒绝的目录也计入，删除时不管是否有恢复正在读取。 | CKP-004 |
| DEBT-16 | `codebase/controller/internal/launch/launcher.go` 的 `fail` 和 `launch` | 失败的一组 rank 被异步杀掉，替代的一组立刻在同一个固定的会合端口上启动；旧的写入者没有被隔开，仍然可以提交。 | REC-002、RSH-001 |
| DEBT-17 | `codebase/controller/internal/api/server.go` 的 `resize`，`codebase/controller/internal/api/validate.go` | resize 返回 501；作业校验接受不能整除 12 的 world size，忽略未知字段和 `init_from`，返回自由文本而不是接口卡规定的错误码。 | API-001、RSH-001 |
| DEBT-18 | `codebase/osprey/control.py` 的 `stop_requested`，`codebase/osprey/engine.py` 的 `should_stop` | 每个 rank 各自轮询本节点的停止文件，各 rank 可能在不同的步停下，随后在下一次集合通信里死锁，而不是在同一个检查点之后一起停止。 | RSH-001、RSH-003 |
| DEBT-19 | `codebase/osprey/engine.py` 的 `finish` 和 `checkpoint` | 保存是同步的，`finish()` 只做一次 barrier。改成异步后，必须把允许的暂停分给快照和交接两段，限制同时进行的保存数，并在退出前等最后一个或停止时的检查点落盘。 | DET-003、ASY-002、ASY-001 |
| DEBT-20 | `codebase/controller/internal/metrics/registry.go` 的 `Render`，`codebase/osprey/engine.py` 的 `log` | 旧的指标用别的名字，loss 用 `%.4f` 输出，保存时间以毫秒计，token 数按 attempt 统计，每次重启都清零。 | OBS-001、OBS-002 |
| DEBT-21 | `codebase/ckptd/src/store.cc` 的 `Store::StepDir`，`codebase/controller/internal/agent/agent.go` 的 `environment` | `ckptd` 用未经校验的作业号和不补零的步名拼路径；节点代理导出 OSPREY_CKPT_DIR，而 Python 运行时读 OSPREY_CKPT_ROOT，两者只在默认值下相等。 | CKP-001、INS-002 |
| DEBT-22 | `codebase/controller/internal/agent/agent.go`，`codebase/deploy/node.py` | 没有任何进程看管 `ckptd`：写入守护进程被杀后不再启动，正在进行的和之后的保存都失败。 | REC-002、CKP-005 |
| DEBT-23 | `codebase/controller/internal/launch/launcher.go` 的 `attemptJob` | `init_from` 被接受，但从不传给 rank，导入悄悄变成从头开始。 | REC-003 |

另有一条不是缺陷的登记（DEBT-24）：`codebase/` 里混杂的命名和维护注释是有意写出的旧代码背景，不是评分对风格的要求，没有对应的检查项。
