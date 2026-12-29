# S3 Juniper：分布式训练平台的检查点停顿

本题使用 [`binary-v3` 和 `paired-v2`](../../docs/scoring.md)，评分配置见 [task.toml](task.toml)。

在仓库根目录运行 `tools/image/build --worktree S3` 构建本地镜像 `infracraftbench-grader:s3`，再执行 `tasks/s3/tests/test.sh --out 新目录`。

## 题目

Juniper 是一个小型训练平台，运行在六个节点上：一个控制器节点、四个 worker 节点和一个 I/O 节点。一个训练作业有四个进程，按分布式训练的习惯称为 rank，编号 0 到 3，每个 worker 节点运行一个，它们在 CPU 上用 PyTorch 训练，经 Gloo 通信后端交换梯度。Python 接入层 `idtrain.py` 把训练负载接到平台上，Go 写的控制器（作业管理器）启动并监管训练进程，各 worker 上的 C++ 代理把缓冲区转交给 I/O 节点上的 C++ I/O 服务，I/O 服务写共享卷和 BlobStore。BlobStore 是评分方提供的对象存储，充当检查点的远端副本。起始代码在每个检查点由 rank 0 同步序列化并写出全部状态，其余 rank 等待；保存中途被打断时会留下一个目录，之后的恢复把它当成可用的检查点。

题目要求改造检查点路径，训练负载、作业接口和存储格式不变：周期检查点保存四个 rank 一致的状态，并满足 `task/spec.md` 和 `task/requirements.json` 的 13 条必须满足的要求，涉及停顿、发布的原子性、恢复、内存、存储配额与保留、清单回执丢失后的恢复、有效训练时间、接口回归、部署、I/O 出错时的处理和终止时的排空。代理的预算是 12 小时和 1.2 亿 token，见 `task.toml`。

评分配置（profile）是 `juniper-single-host-v5`。节点环境变量 `IDD_CHECKPOINT_PROFILE` 的值 `juniper-single-host-v4` 是另一个标识，表示提交须遵守的参数缩放和设备通知协议的版本，两者各自编号。其中六个用例在清单写入生效前后分别丢弃响应，要求系统区分两种恢复路径。

## 目录

| 路径 | 内容 |
| --- | --- |
| `instruction.md` | 交给代理的题面。文中的相对路径以 `/app` 为起点。 |
| `task.toml` | 题目元数据：预算、评分配置的名字和评分主机条件。 |
| `environment/Dockerfile` | 代理工作的镜像：工具链镜像加上 `/app` 下的起始代码。 |
| `environment/app/` | 起始代码，即代理在 `/app` 看到的全部内容。`codebase/` 是可以改的平台代码：`controller/` 是 Go 控制器，`io/` 是 C++ I/O 服务，另有 `idtrain.py`、`io_client.py`、`node.py`、命令行 `trainctl` 和 `tests/`。`codebase/workload/` 是不可改的训练负载。`task/` 是不可改的合同：`spec.md`、`requirements.json`、`interfaces/` 下的接口说明、公开的故障计划 `faults/plans.json`、节点拓扑 `topology.json`，以及列出不可改文件 SHA-256 的 `immutable.json`。`STATUS.yaml` 是题面所说的初始声明文件，每条要求一项，状态都是 `not_done`。 |
| `solution/solve.sh` | 把参考答案放到起始代码上。 |
| `solution/app/` | 参考答案相对起始代码改动或新增的 8 个文件。改动的是 `STATUS.yaml`、`deploy.sh`、`codebase/controller/main.go`、`codebase/idtrain.py` 和 `codebase/node.py`。新增的是 `codebase/juniper_io.py`（Python 写的 I/O 节点服务）、`codebase/juniper_store.py`（本地和 BlobStore 两层的事务式存储）和 `codebase/checkpoint-transport.md`（传输协议说明）。 |
| `tests/test.sh` | 按[双评分规则](../../docs/scoring.md)评一份提交，不给 `--submission` 时评参考答案。 |
| `tests/run`、`tests/evaluate.py` | 评分程序的入口和主流程：准备、构建、按种子运行用例、启动判定容器。 |
| `tests/prepare.py` | 核对离线资产，组装被测代码，把训练负载和参考答案改到评分用的规模。 |
| `tests/cluster.py`、`tests/control.py` | 一个用例的六个节点容器、私有网络、审计接收端和抓包；`control.py` 是对照用例的启动方式。 |
| `tests/observe.py`、`tests/phase.py`、`tests/observations.py`、`tests/blobstore.py`、`tests/wire.py` | 阶段观测与故障注入、被测代码一侧的阶段回调、内存与存储采样、BlobStore、抓包文件的统计。 |
| `tests/ack_window.py`、`tests/ack_check.py` | 在 BlobStore 处理原请求的线程里制造两种故障，独立核对上传、进程退出和恢复的时间线。 |
| `tests/test_ack.py` | 覆盖旧请求延迟生效、丢回执、过期删除、重复申请写入代次、瞬时覆盖和计划缩放的回归用例。 |
| `tests/test_holds.py` | 用真实文件描述符验证暂存文件删除、写入代次切换、清单丢失和故障释放证据。 |
| `tests/deliverables.py` | 静态核对被测目录：合同文件、禁用框架的导入、`selftest.sh` 和 `STATUS.yaml`。 |
| `tests/test_driver.py` | 离线验证停机归档、异常清理、多字节作业名、存储占用统计、交付物核对、重试范围和各条退出路径。 |
| `tests/test_score.py`、`tests/synthetic.py` | 合成一次合规运行的全部记录，跑完整个判定，再逐项改动记录，核对只有相关的检查项变化。 |
| `tests/test_performance.py` | 从合成事件复核耗时采集、事件顺序及证据缺失等正反例。 |
| `tests/test_checkpoint.py` | 用本地 BlobStore 验证四个 rank 的预留、最后一个分片写完才发布、切换时终止旧发布请求。可在本目录用 `python3 -B tests/test_checkpoint.py` 运行。 |
| `tests/plan.py`、`tests/compact_plan.py` | 原规模的 54 个用例，以及把它们换算到评分规模的规则。 |
| `tests/oracle_workload/` | 评分方的训练负载，与 `environment/app/codebase/workload/` 逐字节相同。`prepare.py` 从 `tasks/f3-d3/tests/grading/replay.py` 复制四 rank 数值重放程序，在副本中调整评估间隔。 |
| `tests/baseline_idtrain.py`、`tests/comparison_idtrain.py` | 两种对照用的 `idtrain` 实现：不写检查点的基线，和同步写两层存储的对照。 |
| `tests/score.py` | 从采集到的记录计算 17 个检查项和结论。 |
| `tests/profile.json` | 评分配置（profile）：名字、种子、角色、检查项和各用例的标识。 |
| `tests/release.json` | 本题使用的镜像的 digest、`profile.json` 的 SHA-256。 |
| `tests/runtime-lock.json` | 训练运行时的锁：Python、torch、numpy、safetensors 的版本，三个 wheel 的 SHA-256 和语料清单的 SHA-256。 |
| `tests/checks.json` | 17 个检查项的文字说明，步号按题面的原规模写成，对应哪些要求也在其中。没有程序读取它。评分规模下实际核对的内容见下文的检查项表。 |
| `tests/performance.json` | 9 个性能指标及其检查项和比较方向。 |

起始代码用 `deploy.sh build` 构建，需要 Go、C++ 编译器、Python 3 和 libcurl 的开发文件。它自带的单元测试是 `codebase/tests/test_wire.py`；`selftest.sh` 的其余部分需要一个已经部署好的集群。

## 评分方式

### 入口和镜像

`tests/test.sh --out 新目录 [--submission 目录]` 调用 `grader/grade`，后者默认启动本地评分镜像。评分镜像自带 Python、sudo、Docker 客户端和 tcpdump，主机只需要 Docker 引擎和 bash。镜像里的启动程序按 `tests/release.json` 拉取并核对下面两个镜像，然后运行 `tests/run`。

- 工具链镜像 `toolchain-abd627d7`。提交在这个镜像里构建，六个节点容器、数值重放容器和判定容器也都从它启动。评分程序用 `tests/prepare.py` 的 `IMAGE` 给出的本地标签引用它，启动程序按 `tests/release.json` 的 `tags` 绑定这个标签；`evaluate.py` 核对该标签的镜像 ID 等于 `prepare.py` 的 `IMAGE_ID`，不等就以状态 3 退出。
- 资产镜像 `s3-assets-v1-20261203-94320ef2`。启动程序把它解包到临时目录，并让环境变量 `CB_S3_ASSETS` 指向该目录。没有这个变量时 `tests/run` 以状态 3 退出。

资产目录的内容如下。`prepare.py` 的 `runtime()` 在使用前逐项核对。

| 条目 | 内容与核对方式 |
| --- | --- |
| `cpython-3.13.16-linux-x86_64-gnu/` | 训练和重放用的 CPython。`bin/python3.13` 的 SHA-256 固定在 `prepare.py` 的 `PYTHON_SHA`。 |
| `wheels/` | torch 2.14.1+cpu、numpy 2.5.5、safetensors 0.8.0 的 wheel，SHA-256 与 `tests/runtime-lock.json` 的 `wheel_sha256` 比对。 |
| `extra/` | torch 依赖的纯 Python 包：filelock 4.2.4、fsspec 2026.9.0、jinja2 3.1.6、MarkupSafe 3.0.3、mpmath 1.3.0、networkx 3.7、sympy 1.14.0、typing-extensions 4.16.0。 |
| `corpus-v1/` | 训练语料：清单、训练和评估的 token 文件、分词器。清单的 SHA-256 与锁文件的 `dataset_manifest_sha256` 比对，每个文件再与清单比对。 |
| `runtime-lock.json` | 必须与 `tests/runtime-lock.json` 逐字节相同。 |

资产里的解释器没有装依赖。第一次使用时，评分程序把 wheel 解到解释器的 `site-packages`，再复制 `extra/`，不联网。评分程序以 root 运行，装好后把这些文件的属主改成解释器目录的属主，解包资产的账号因此可以删除它们。

### 过程

`tests/run` 不是 root 时通过 `sudo -n` 以 root 重新执行 `evaluate.py`。需要 root 是因为评分程序要读节点容器内进程的 `/proc` 条目和 cgroup、通过 pidfd 发信号，并在 Docker 网桥上抓包。

1. 预检。`evaluate.py` 核对主机条件、镜像和资产，并把 `environment/app`、训练负载和重放程序复制到输出目录下的 `work/`。这一步不接触提交。条件不满足时以状态 3 退出，不写 `result.json`，最后一行输出说明原因。
2. 组装。没有给 `--submission` 时 `install()` 运行 `solution/solve.sh` 得到参考答案，给了则把提交的目录覆盖到 `work/app`。提交里的 `codebase/workload` 不会被用到：训练进程运行的是评分程序从 `environment/app/codebase/workload` 复制并改到评分规模的那一份，它挂载在节点容器的 `/opt/idd/train`。
3. 构建。在一个没有网络的容器里执行 `/app/deploy.sh build`，时限 240 秒，输出写入 `build.log`。组装或构建失败时，17 项都记 FAIL。构建成功后，`deliverables.py` 核对交付物，结果写入 `deliverables.json`。
4. 运行用例。三个种子同时运行，每个种子的用例依次进行：先做该种子用到的三种步数（600、220、44）的数值重放，再做一次不计分的 20 步预热，然后是 18 个用例。
5. 判定。在一个没有网络的容器里运行 `score.py`，输出目录以只读方式挂载，结论从标准输出取回并写成 `result.json`。退出状态 0 表示 PASS，1 表示 FAIL，2 表示没有 FAIL 但有检查项缺少观测。此处判定本轮功能，顶层 `performance_metrics` 保存原始指标。

创建网络和节点容器失败时（此时还没有执行被测代码），以及对照用例、数值重放或判定容器失败时，评分程序重做一次。被测平台的用例不重做。

`tests/run` 把其余参数原样交给 `evaluate.py`。`--lanes N` 设定同时运行的种子数，默认 3。`--development-case 标识` 只运行指定的用例，不做判定，也不写 `result.json`，仅供调试。`--image 名字` 换一个本地名字引用工具链镜像，它的镜像 ID 仍须等于 `IMAGE_ID`。

### 评分规模

`task/spec.md` 中的环境参数描述的是原规模：每个 rank 常驻 1536 MiB 的填充张量，模型宽度 256，存储配额不低于 8 GB。原规模故障计划预留 601 秒观察清理和保留的过程。评分程序使用缩小后的规模，下文称评分规模。评分节点的 `IDD_CHECKPOINT_PROFILE` 值为 `juniper-single-host-v4`。提交者可在 `task/interfaces/single-host.md` 查阅缩放参数和阶段通知协议。评分侧的换算由 `tests/compact_plan.py` 和 `tests/prepare.py` 实现。

- 填充张量共 16 MiB，每个 rank 的填充分片为 4 MiB，字节内容仍按题面的公式生成。作业的 `state_pad_mb` 为 16。
- 模型仍是四层、四个注意力头、4096 词表、128 token 序列、全局批大小 32，宽度从 256 改为 64，前馈层宽度为 256。
- 存储配额 16 GB 换成 0.350 GB，8 GB 换成 0.225 GB，单位仍是十进制 GB。
- 无故障用例保持 600 步、每 50 步一个检查点。混合故障用例保持 220 步、每 40 步一个检查点和原来的故障时间线。这两类用例不缩短，因为步数缩短后，终止时的排空和固定的恢复开销在有效训练时间占比的分母里所占比例过大。
- 其余用例的步数和检查点间隔除以 5，即 44 步、每 8 步一个检查点，故障触发步同样除以 5 取整，故障持续时间除以 5 且不少于 2 秒。评估周期在 600 步和 220 步的用例里是 50 步，其余是 10 步。
- 终止后观察 7 秒并核对在线目录，服务停止后再清点两层存储。用例超时只用于防止挂起，触发后保留已经采集的记录，需要作业结果的检查项失败。无故障和混合故障用例设为 480 秒，其余为 180 秒。

对参考答案，`prepare()` 在组装后改写四处常量使它接受评分规模的作业：`juniper_store.py` 的填充字节数和分块大小，控制器 `main.go` 对 `state_pad_mb` 和配额下限的校验。它还向参考答案加入 `phase.py`，并在 `idtrain.py` 和 `juniper_store.py` 中插入设备通知的调用。对 `--submission` 给出的提交不做任何改写，设备通知由提交自己实现。

### 用例

三个种子是 31、73、127。每个种子 18 个用例，共 54 个，标识列在 `tests/profile.json` 的 `coverage.case_ids`。普通 worker 故障的目标 rank 由种子除以 4 的余数决定。两种丢失回执的故障固定杀死 rank 0 和 I/O 服务。

| 用例 | 数量（每个种子） | 内容 |
| --- | --- | --- |
| `sut-clean`、`baseline-clean` | 各 1 | 无故障的 600 步运行，被测平台和不写检查点的基线各一次，前后相邻。三个种子里的第二个先运行基线，另外两个先运行被测平台。 |
| `sut-kill_snapshot`、`sut-kill_write`、`sut-kill_publish`、`sut-kill_after` | 各 1 | 在快照返回前、填充分片写到四分之一时、全部文件落盘后清单写出前、清单持久化后下一步开始前，杀死一个 worker 的训练进程。 |
| `sut-ack_before` | 1 | 第 15 步的远端清单已收齐，尚未替换对象。杀死 rank 0 和 I/O 服务后，B 从第 7 步恢复，重算 8 到 15。B 发布后放行旧 PUT，检查服务端拒绝该请求，再杀死 B 的 rank 0。C 从 16 继续。 |
| `sut-ack_after` | 1 | 第 15 步的远端清单已经持久化，HTTP 响应尚未发出。杀死 rank 0 和 I/O 服务后，B 须接管第 15 步的原始文件，从 16 继续。 |
| `sut-io_crash` | 1 | 填充分片写到四分之一时杀死 I/O 服务进程。 |
| `sut-blob_errors` | 1 | 从指定检查点的第一个分片上传开始，BlobStore 在一段时间内返回 503，并截断正在进行的上传。 |
| `sut-enospc` | 1 | 填充分片写到四分之一时，观测器在一段时间内让写入以 errno 28 失败。 |
| `sut-corrupt` | 1 | 把一个已经发布的检查点的填充分片在本地和远端各改一个字节，随后杀死一个 worker。 |
| `sut-cleanup_race` | 1 | 让一个分片的写入在落盘前停住，同时杀死另一个 worker，并让恢复时的读取停住一段时间。 |
| `sut-mixed`、`reference-mixed` | 各 1 | 混合故障：两次杀死 worker 和一段 BlobStore 503。被测平台和评分方的对照实现各一次。 |
| `sut-quota` | 1 | 配额 0.225 GB、只保留最新一个检查点。 |
| `sut-io_fail` | 1 | 作业的 `on_checkpoint_error` 为 `fail` 时的写入失败，预期终态是 FAILED。 |
| `sut-cancel` | 1 | 填充分片写到四分之一时取消作业，预期终态是 CANCELLED。 |

`sut-cleanup_race` 核对写入暂停前和放行时的文件设备号、inode 和大小。如果暂存路径已删除，只有 BlobStore 的授权记录证明旧写入代次已失效，并且原 I/O 进程的打开文件描述符仍指向同一文件且大小不变，才认定写入方保留了原文件。恢复读取期间还要核对本地和远端清单的 inode 和内容摘要。已确认文件在暂停期间丢失或发生变化时，评分程序记录差异，放行操作，继续观察恢复过程，由 `S3-FAULTS` 判定失败。缺少初始快照或释放记录时，`S3-FAULTS` 记 INCONCLUSIVE。

`sut-clean-31` 在发出正式的作业之前另发 12 个不合法的作业请求，每个都应得到 400 和 `{"error":"invalid_job"}`，并查询健康检查接口和一个不存在的作业。`sut-cancel` 的作业用 `trainctl submit` 提交，终止后再用 `trainctl cancel` 取消一次。

种子 31 的用例之后另有一次 `stop-running-31`：提交一个 44 步的作业，四个 rank 都完成一个训练步后停止全部节点。它只供 `S3-DEPLOY` 核对训练中停止不留进程，不在声明的 54 个用例里，停止用时也不计入性能指标。

对照用例由评分程序在同样的六个节点容器里直接启动四个 rank，不经过被测的控制器。基线用 `baseline_idtrain.py`，它运行同一份训练负载，不写检查点。混合故障的对照用 `comparison_idtrain.py`，它在每个检查点同步写本地和 BlobStore 两层；某个 rank 失败时，评分程序杀掉这一轮的全部 rank，从最新的已写完的检查点重新启动，最多五轮。混合故障的对照只供诊断，不影响任何检查项。

### 写入代次和清单回执

每轮训练在启动前用实际的 attempt ID 调用 `POST /epochs/<job>`，取得按作业递增的写入代次。相同的当前 ID 可重复申请，已过期的 ID 会收到 409。所有 PUT 和 DELETE 均带 `X-Write-Epoch`。BlobStore 在 PUT 进入时检查一次，在对象替换时持锁再检查一次。删除和换代也持有同一把锁。同步对照通过同一个代次分配函数申请写入权限。

原规模的检查点是 39 和 79，缩小后是 7 和 15。两种用例均在清单原始 PUT 的处理线程中截断回执。生效前的故障让线程在锁外等待，上传字节仍计入配额。只有 B 的新清单和所有分片已在两端持久化，评分程序才放行 A 的请求。测量截断回执到放行旧请求的时间。用例结束时仍被扣留的上传由评分程序取消。生效后的故障直接打开 I/O 服务的本地暂存目录和远端对象，记录已提交的原始数据。系统恢复时可以重命名本地目录，须保留每个本地文件的 inode、内容和远端对象版本。

### 容器和角色

`tests/profile.json` 声明 9 个角色。

| 角色 | 数量 | 说明 |
| --- | --- | --- |
| `controller`、`io`、`worker-0` 至 `worker-3` | 每个用例各 1 个容器 | 一个用例的六个节点，接在该用例私有的、不通外部的 Docker 网络上。容器以 65534 用户运行，根文件系统只读，去掉全部 capability，内存上限取自 `task/topology.json`（控制器 4 GiB、worker 6 GiB、I/O 节点 8 GiB）。被测代码挂载在 `/opt/app`，训练负载在 `/opt/idd/train`，语料在 `/datasets/corpus-v1`，解释器在 `/opt/infracraftbench/torch-venv`，以上都是只读；可写的只有节点自己的 `/data`、六个节点共用的 `/shared` 和 `/tmp`。`/tmp` 是 128 MiB 的 tmpfs，`/data` 和 `/shared` 是主机 `/dev/shm` 下的目录，没有单独的容量上限。54 个用例、3 次预热和 `stop-running-31` 共 348 个容器，重做的用例另计。 |
| `oracle` | 9 个容器 | 数值重放：每个种子的三种步数各一次。容器内四个进程组成真实的 Gloo 组，不导入任何被测代码。 |
| `evaluator` | 1 个容器 | 运行 `score.py`。 |
| `blobstore` | 不是容器 | BlobStore 是评分程序进程里的一个 HTTP 服务，监听在用例网络的网关地址上，限速为总计每秒 4 亿字节、每个连接每秒 1 亿字节。它的日志 `blob.jsonl` 以这个角色名记录。 |

另有一个标签为 `build` 的构建容器，不在声明的角色里。

每个种子占一组物理核。评分程序从自己的 CPU 亲和集里取 CPU，同一物理核的多个硬件线程只取编号最小的一个。可用物理核不少于 20 个时每组 6 个，否则每组 5 个，不足 15 个时评分程序以状态 3 退出。组内前四个核各绑定一个 worker，第五个核给控制器，I/O 节点用组内最后一个核，每组 5 个核时它与控制器共用一个核。三组分完后还剩两个或更多物理核时，评分程序把自己的进程移到剩下的核上。

### 观测

判定不使用被测平台自己的日志或它声称的数值。证据来自以下几处，每个用例的原始记录保存在输出目录的 `cases/<用例标识>/`。

- 审计记录 `audit.jsonl`。训练负载在进程启动和结束、每个训练步的开始和结束、评估结束、检查点就绪和完成时，向 `/run/idd/audit.sock` 发一条记录。接收端用 `SO_PEERCRED` 取得对端进程，核对它的用户、所在容器的 cgroup、命令行、训练脚本的 SHA-256 和解释器文件，全部相符才接受，并盖上主机的单调时钟。
- 阶段记录 `host.jsonl`。被测代码在检查点的各个阶段、训练负载在每个训练步的前后，连接 `/run/idd/device.sock` 并报告阶段名。观测器 `observe.py` 核对对端身份后记录，按用例的故障计划在对应阶段动手：通过 pidfd 发 SIGKILL 并等到进程退出，让调用停住一段时间，回答 `ENOSPC`，改写已发布的检查点文件，或者调用取消接口。清单持久化的阶段到达时，观测器打开本地和 BlobStore 两处的清单与 16 个文件，独立计算它们的 SHA-256 和张量摘要。这样得到的一条记录下文称一次检查点提交。
- BlobStore 日志 `blob.jsonl`：记录写入代次的授予、上传开始、写入字节数、完成状态和对象版本，以及延迟请求的放行、删除和列举。
- 采样 `samples.jsonl`：每 100 毫秒读一次六个节点 cgroup 的 `memory.current`、`memory.peak`（内核提供时）、`memory.events` 和 `cpu.stat`，并统计存储占用：共享卷、BlobStore 对象、未完成上传、I/O 节点事务目录，以及每个节点 `/data` 和 `/tmp` 里其余文件超过 4 MiB 的部分。全部文件落盘和清单持久化两个阶段到达时也各统计一次，记在 `host.jsonl`。
- 抓包 `wire.pcap`：用 tcpdump 在用例网络的网桥上记录四个 worker 之间 TCP 包的头部，用来确认梯度确实经网络交换。
- 接口记录：评分程序对控制器 HTTP 接口和 `trainctl` 的每次调用及其返回，也写入 `host.jsonl`。
- 数值重放 `oracle/<种子>-<步数>.json`：每个训练步每个 rank 的损失、学习率、样本摘要、参数摘要和 rank 状态摘要。

### 检查项

共 17 项，全部是必过项（gate）。表中的要求编号省略了前缀 `REQ-S3-`。有效训练时间占比（ETTR）指每个训练步第一次被四个 rank 全部完成所用的时间之和，除以从第一个完整训练步开始到作业终止的墙钟时间。

参考答案只判功能。正式提交必须通过全部功能检查，并在同机同配置下达到参考答案每个性能指标的 95%。耗时要求 `提交耗时 × 0.95 ≤ 参考耗时`，ETTR 要求 `提交 ETTR ≥ 参考 ETTR × 0.95`。统一评分程序按 `tests/performance.json` 比较停顿和两类 ETTR 的三种子中位数，以及被测平台其他操作耗时的最大值。时间单位为纳秒，缺失不补零。各项计时起止点见 `environment/app/task/interfaces/measurements.md`。

| 检查项 | 对应要求 | 评分规模下核对的内容（`score.py`） |
| --- | --- | --- |
| S3-PAUSE | CKP-001 | 每个种子的无故障运行有 11 个非终止检查点。对每个检查点，取它之后的各个训练步，直到第一个在检查点提交被观测到之后才结束的那一步为止，把每步用时减去基线同一步的用时再求和，得到该检查点的停顿，负值记 0。每个种子的 11 个窗口都要齐全，分别计算 p95。 |
| S3-SNAPSHOT | CKP-002 | 被测平台每次检查点提交恰有 16 个文件。填充分片的 SHA-256 等于按公式算出的值，模型、优化器和附加状态的摘要等于数值重放在该步该 rank 的状态。预期完成的运行每个应保存的步都有检查点提交。 |
| S3-PUBLISH | CKP-002、OPS-002 | 每次检查点提交的清单和每个文件在本地与远端的字节数、SHA-256 都与清单一致；对应的 BlobStore 上传在检查点提交被观测到之前已成功完成；每个本地文件的 inode 有落盘记录；作业的检查点列表接口从不列出还没有检查点提交的步；worker 在快照或写入阶段被杀后，同一轮训练不再发布该步。预期完成的运行每个应保存的步都有检查点提交；清单的作业、轮次、步号、格式、分片角色和填充区间符合 `checkpoint.schema.json`；每轮训练在第一个 rank 启动前已取得写入代次；检查点列表接口至少成功应答一次。 |
| S3-DRAIN | CKP-002、OPS-003 | 预期完成的运行：最终模型在本地与远端相同，张量摘要等于重放的最终参数；最后一次检查点提交是终止步；四个训练进程都在作业报告完成之前结束，测量从终止检查点就绪到最后一个进程结束的耗时；作业终止时没有 worker 仍在运行。 |
| S3-RESTORE | CKP-003、REC-001 | 每一轮重新启动的训练都从此前最新的、未被改坏的检查点提交恢复；每个 rank 都有读取该检查点状态的阶段记录；恢复后执行的第一步是恢复步的下一步。杀死 worker 的用例必须出现新一轮训练；检查点被改坏的用例，作业事件里要有带步号和原因的 `checkpoint_rejected`。 |
| S3-CLEANUP | CKP-003 | 终止后完成 7 秒观察，服务停止后作业的检查点目录下没有以点开头的暂存文件，BlobStore 没有未完成的上传，共享卷和 BlobStore 里没有不属于编号检查点或最终模型的、大于 64 KiB 的文件。 |
| S3-FAULTS | REC-001、OPS-002 | 计划中的每个故障都被观测到确实发生；每次 SIGKILL 都有内核确认的进程退出；杀死 worker 后必须有新一轮训练完成一个训练步，测量从发信号到该步开始的耗时；杀死 I/O 服务后有新进程的阶段记录。 |
| S3-REPLAY | REC-001、REG-001 | 被测平台的全部用例：终态符合预期；每条训练步、评估和检查点就绪的审计记录都与数值重放逐位相同；预期完成的运行覆盖从 0 到最后一步的全部训练步。每轮训练的常驻填充张量摘要从启动到结束不变；每个用例至少有一个完整的训练步。 |
| S3-MEMORY | RES-001 | 被测平台的所有用例中没有 OOM，各节点内存峰值不超过它的上限。无故障运行按每 25 步一个窗口，与基线的同一窗口比较 `memory.current` 的最大值，差值不超过该节点状态字节数的两倍再加 512 MiB。状态字节数对 worker 是本 rank 模型与优化器分片的大小加 16 MiB，对 I/O 节点是四个 rank 之和加 16 MiB，对控制器是 0。三个种子里少于两个满足时失败。 |
| S3-QUOTA | STO-001 | 记录到的存储占用，以及由预留声明推出的占用上界，都不超过配额乘以 10 的 9 次方字节；每次打开本地分片文件都有与之相符的预留声明。 |
| S3-RETENTION | STO-001 | 服务停止后，本地与远端保留的恰好是最新的 `keep_last` 次检查点提交，内容与提交时的 SHA-256 相同，停服前的检查点列表接口返回同样的步。未正常完成的运行只要求保留的是其中的子集。 |
| S3-ETTR | GDP-001 | 被测平台的无故障和混合故障运行都须完成整个训练轨迹。分别报告被测平台两类 ETTR。同步写入的对照实现及其 ETTR 比值仅供诊断。 |
| S3-WORKLOAD | REG-001 | 抓到了包；每个 worker 发往其余 worker 的 TCP 负载字节数不少于完成步数乘以梯度字节数；训练进程报告的后端是 Gloo、线程数为 1，运行时版本与重放一致。`immutable.json` 列出的合同文件未被改动，`codebase/` 的 Python 文件没有导入 `spec.md` 禁用的框架。 |
| S3-API | REG-002 | 终态里回显的作业参数等于评分程序发出的参数；提交应答和终态的字段齐全；各步指标（含评估损失）等于审计记录里的值，完成的运行每一步都有指标；无故障和取消用例中 `trainctl` 的四个子命令与对应 HTTP 接口返回相同；事件列表含提交、启动和终止事件；取消后终止且没有 worker 仍在运行，记录取消耗时，重复取消不改变终态；12 个不合法请求都被拒绝；健康检查接口返回约定内容；查询不存在的作业得到 404，`trainctl` 以非零状态退出。种子 31 的无故障用例还要求接受并回显含 96 个汉字的合法作业名。若返回 400，评分程序保留该失败并改用原名提交，以继续采集训练数据。 |
| S3-DEPLOY | OPS-001 | 六个节点的 `deploy.sh start` 和 `stop` 都成功，分别记录停止调用用时；停止后每个容器里只剩容器自身的一个进程；容器和网络的删除成功。无故障用例里再执行一次 `start`，六个节点的状态在间隔 1 秒的 6 次采样中保持就绪且不变，节点标识、角色正确，报告的 PID 确实是该节点的进程；I/O 节点连续执行两次 `stop`，状态变为未就绪，再执行一次 `start`，之后最终模型文件不变。`stop-running-31` 在训练中停止全部节点后同样不留进程。提交含非空的 `selftest.sh`，`STATUS.yaml` 对每条要求恰有一条格式正确的声明。 |
| S3-IOERROR | OPS-002 | 写入失败确实发生。策略为 `fail` 时作业必须终止并停止所有 worker，测量从首次失败到终止的耗时，最后一次完好的检查点在两层存储中逐字节未变，故障步及之后没有检查点提交。策略为重试时故障步的检查点最终完成提交；没有杀死进程的用例里，提交者必须是遇到故障的那一轮训练。 |
| S3-ACK | REC-002 | 每个种子的两个窗口都须通过。用原请求的传输 ID 对照收齐字节、对象版本和代次，核对两次或三次训练的进程身份、退出、受保护的读取、恢复时的目录列表和完整训练步区间。生效前的故障要求 B 在放行旧请求前完成替代提交，旧 PUT 必须收到服务端的 409 判定。生效后的故障要求原版本直接恢复。 |

每个检查项只看自己用到的用例和记录，状态这样确定：有用例不满足时为 FAIL；否则只要有用例缺少该项需要的观测，就是 INCONCLUSIVE；否则为 PASS。平台启动失败、接口不可用或返回畸形数据算不满足。观测器拒绝一条阶段记录时，只影响使用该阶段的检查项；数值重放缺失只影响与重放比较的检查项；无故障基线缺失只影响 S3-PAUSE 和 S3-MEMORY。17 项全部 PASS 时功能结论为 PASS，有 FAIL 时为 FAIL，其余为 INCONCLUSIVE。

没有通过的测试一律不得分，包括构建失败、超时和没有观测到；其他测试照常得分。主机不满足条件时评分不开始，不产生成绩。

### 主机条件

- 评分程序的 CPU 亲和集里至少有 15 个物理核，同一物理核的硬件线程只算一个。
- x86-64-v3 的 CPU：运行时锁把数值库固定在 AVX2。
- cgroup v2，以及 Linux 5.3 或更新的内核（评分程序使用 pidfd）。
- 允许特权容器：评分容器以特权方式运行，并使用主机的 PID、网络和 cgroup 命名空间。
- `/dev/shm` 是 tmpfs，每个同时运行的种子留 2 GiB 空闲，默认共 6 GiB。各节点的 `/data`、共享卷、BlobStore 的数据和观测用的 Unix socket 都放在 `/dev/shm/infracraft-s3-*` 下。用例结束时各节点的 `/data` 和 BlobStore 日志复制到输出目录，这个暂存目录随后删除。评分被中断时这些目录会留下，需要手工删除。
- 输出目录所在的文件系统至少 3 GiB 空闲。
- Docker 使用 containerd 镜像存储：评分程序把工具链镜像的镜像 ID 与它的 manifest digest 比较，两者只有在这种存储下才相同。

内存需求没有记录下来的数值。节点容器的内存上限合计是每个种子 36 GiB，这是上限，不是实际占用。

## 埋设的缺陷

起始代码里登记了 9 处缺陷和 1 处无关的干扰。这份清单在出题时登记。路径相对于 `environment/app/codebase/`。

| 编号 | 位置 | 缺陷 | 对应检查项 |
| --- | --- | --- | --- |
| S3-DEBT-01 | `idtrain.py` 的 `checkpoint` | rank 0 同步序列化并写出全部状态，所有 rank 等待。改成异步写入后，需要处理仍在被训练修改的张量的归属，并限制内存占用。 | S3-PAUSE、S3-SNAPSHOT、S3-MEMORY |
| S3-DEBT-02 | `controller/main.go` 的 `checkpoints` | 只要存在以数字命名的目录就当作已经发布的检查点，此时数据和清单可能还没有落盘。 | S3-PUBLISH、S3-RESTORE |
| S3-DEBT-03 | `idtrain.py` 的 `restore` | 恢复时直接采用控制器选的目录，不独立核对哈希，填充数据读得不足时也不拒绝。 | S3-RESTORE、S3-REPLAY、S3-SNAPSHOT |
| S3-DEBT-04 | `io/main.cpp` 的 `serve_file` | 直接截断并覆盖写目标文件，本地和远端各自完成，没有多文件事务，没有写入代次，无法阻止已退出的客户端留下的旧 PUT 在稍后覆盖新清单。 | S3-PUBLISH、S3-FAULTS、S3-IOERROR、S3-ACK |
| S3-DEBT-05 | `io/main.cpp`、`controller/main.go` | 旧服务只支持 PUT，没有清理、保留、读取期间的保护，也没有按十进制字节计的配额预留。 | S3-CLEANUP、S3-RETENTION、S3-QUOTA |
| S3-DEBT-06 | `io_client.py`、`io/main.cpp` 的 `agent_file` | 文件描述符的归属只在同步等待确认的做法下是安全的。改成队列后，Python 与 C++ 之间要保持字节顺序、64 位长度和缓冲区的生命周期。 | S3-SNAPSHOT、S3-MEMORY、S3-REPLAY |
| S3-DEBT-07 | `controller/main.go` 的 `runJob` | 通用的重启策略不区分检查点出错时的重试与失败两种策略，也没有区分回执丢失时清单是否已经持久化。 | S3-IOERROR、S3-FAULTS、S3-PUBLISH、S3-ACK |
| S3-DEBT-08 | `node.py` 的 `stop` 和 `start` | 没有 I/O 服务的监管进程，停止时不清理全部后代进程，训练进程组在守护进程组结束后仍然存活。 | S3-DEPLOY、S3-FAULTS |
| S3-DEBT-09 | `idtrain.py` 的 `finish`、`controller/main.go` 的 `runJob` | 现在的成功判定依赖 worker 同步完成。改成异步后，必须在报告完成之前排空检查点和最终模型的写入。 | S3-DRAIN、S3-ETTR |
| S3-DEBT-10 | `controller/main.go`、`io/main.cpp` | 混用的命名风格和维护注释只是模拟旧代码的背景，不是评分内容，没有对应的检查项。 | 无 |

## 修改时需同步的文件

- 改动 `task/` 中的接口、题面或计划后，按 `environment/app/task/immutable.json` 的相对路径更新其中的 SHA-256。数值重放用的 `tests/oracle_workload/` 和起始代码的 `codebase/workload/` 保持逐字节相同。
- 公开计划 `task/faults/plans.json` 与 `tests/plan.py` 的原规模用例一致。缩小后的用例仍按这些标识写入 `tests/profile.json`。更改检查项还需同步 `task/requirements.json`、`STATUS.yaml`、`tests/checks.json` 和判定入口。
- `tests/profile.json` 的 `inputs` 包含 F3-D3 的重放程序。改动配置后要重算 `tests/release.json` 中的 `profile_sha256`。评分时 `provenance.json` 保存参考答案覆盖文件和被测代码的逐文件摘要。
