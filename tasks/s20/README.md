# S20 Wren：exactly-once、确定性的流式数据管线

本题使用 [`binary-v3` 和 `paired-v2`](../../docs/scoring.md)，评分配置见 [task.toml](task.toml)。

在仓库根目录运行 `tools/image/build --worktree S20` 构建本地镜像 `infracraftbench-grader:s20`，再执行 `tasks/s20/tests/test.sh --out 新目录`。

## 题目

Wren 是为本题编写的一套训练数据服务。Rust 写的 worker（`wren-worker`）把各来源语料的原始文档规范化、分词并打包成定长样本，Go 写的协调器（`wren-coord`）把数据分片分给 worker，每个训练进程里的 Python 加载器 `wrenloader` 按权重混合各来源取样本，worker 不可用时退回到进程内的 Python 分词器（下文称退路）。起始代码能完成日常路径，但在训练进程重启、训练进程数变化、数据节点故障和协调器重启之后会重复或漏掉样本，混合比例漂移，样本顺序不可复现，退路的分词结果与 worker 不一致，一个慢的数据节点会让训练步停顿几十秒。参赛模型要按 `task/spec.md` 的变更请求 WREN-CR-31 和 `task/interfaces/` 下的接口卡片改造代码，满足 `task/requirements.json` 的全部 29 条 MUST 要求（另有 3 条 SHOULD 要求只作诊断），并保持原有运维接口的行为。预算是 16 小时和 1.6 亿个新词元（`task.toml` 的 `[agent]`）。

本题的评分配置为 `single-host-v3`。新场景要求训练中发布第二份只读语料，保留旧版供查询和重放。新增文档可能抢走另一来源的去重保留资格，同一编号的样本会随计划改变内容。每个来源自行结束旧版轮次，再开始新版轮次。即使一个来源暂时停用，其他来源也可以先切换。完整规则见 [revision.md](environment/app/task/interfaces/revision.md)。

下文把一次训练作业里的训练进程数记作 W（world size），把一个训练进程叫作一个 rank。

## 目录

- `instruction.md`：交给参赛模型的题面（英文），仓库里只有这一份。其中的相对路径（`task/spec.md` 等）以 `/app` 为根。
- `task.toml`：题目元数据：预算、profile 名、环境镜像和评分主机条件。
- `environment/Dockerfile`：参赛模型工作环境的镜像，以本题的运行时镜像为基础，把起始代码树放在 `/app`。
- `environment/app/`：起始代码树，即参赛模型在 `/app` 看到的全部内容：
  - `worker/`（Rust）、`coord/`（Go）、`client/python/wrenloader/` 和 `client/python/trainkit/`（Python）是 Wren 的源码；
  - `workload/` 是不可改动的训练脚本、模型、检查点编解码、审计客户端和两个探针；
  - `bin/wren-trainer` 是启动训练脚本的入口，`tools/wrenctl` 是运维命令，`deploy/` 是通过 SSH 部署的程序和 inventory 样例；
  - `task/` 是变更请求、要求清单、接口卡片、拓扑、故障类别和公开的语料生成器；
  - `build.sh`、`deploy.sh`、`selftest.sh`、公开测试 `tests/`、`SCORING.md`、`README.md`、`provenance.md`、`toolchains.lock.json`；
  - `STATUS.yaml` 是题面承诺的声明文件，把 `task/requirements.json` 的 32 条要求都列为 `not_done`。
- `solution/solve.sh`、`solution/app/`、`solution/deleted.txt`：参考答案。`solution/app/` 只含与起始代码树不同或新增的文件。`solve.sh` 把它们复制到 `/app`（或参数给出的目录）之上，再删除 `deleted.txt` 列出的文件。参考答案保留自己的 `STATUS.yaml`。参考答案的协调器服务由 `coord/serve.py` 实现，`wren-coord serve` 启动后改为执行它；它与加载器共用 `client/python/wrenloader/` 里的计划（`dataplan.py`）和顺序（`order.py`）实现。
- `tests/test.sh`：按[binary-v3 评分规则](../../docs/scoring.md)给一份提交评分；不带 `--submission` 时给内置参考答案评分。
- `tests/run`、`tests/single_host.py`：本题评分程序的入口，下文称适配器。
- `tests/bootstrap.py`、`tests/runtime_probe.py`：生成数据集，核对运行时镜像。
- `tests/topology.py`：构建容器和每个用例的九节点拓扑。
- `tests/cases.py`、`tests/observations.py`、`tests/trace.py`：执行用例并采集观测。
- `tests/evaluate.py`：在评测容器里生成请求、执行判定。
- `tests/profile.json`、`tests/release.json`：前者列出种子、角色、检查项和监督程序核对覆盖情况的规则；后者列出已发布的运行时镜像和 `profile.json` 的摘要。
- `tests/performance.json` 将 19 项实测成本关联到 11 个必过项。每项都是越低越好。
- `tests/runtime-lock.json`：运行时镜像的锁，内容见“流程”第 2 步。
- `tests/reference-lock.json`：内置参考答案的源码摘要，只有 `submission_sha256` 一个字段。评内置参考答案时，适配器把请求里的源码摘要与它比较（“流程”第 3 步）。
- `tests/grader.apt`：评分镜像在基础镜像之外要装的 Ubuntu 软件包（`openssh-client`）。
- `tests/grading/`：判定用的评分源码，评测容器把它挂在 `/evaluator`。`checks.json` 定义 37 个检查项，`requirements.json` 是要求清单的评分方副本；`plan.py` 生成用例；`static_checks.py`、`verify_ops.py`、`verify_data.py`、`verify_train.py`、`verify_faults.py`、`verify_revision.py` 是判据；`evidence.py` 和 `evidence.schema.json` 校验采集结果；`measure.py`、`frames.py`、`prometheus.py`、`safetensors_reader.py`、`common.py`、`context.py` 是判据用到的工具；`replay.py` 是独立的数值重放；`oracle/` 是评分方自己的规范化、分词、计划和顺序实现；`oracle_workload/` 是训练脚本的评分方副本；`contracts/` 是接口卡片等合同文件的评分方副本。`grader.py` 提供源码摘要、结果汇总和重放调度；它的命令行入口 `main()` 和 `collect_evidence()` 面向外部的驱动程序，适配器不调用。
- `tests/image/`：运行时镜像 `s20-runtime-99394c83` 的构建文件（`Runtime.Dockerfile`、`build-runtime.sh`）。

三处内容要保持一致：

- 检查项 `S20-IMM-001` 把提交里的不可改动文件与评分方副本逐字节比较。`environment/app/workload/` 的 7 个文件对应 `tests/grading/oracle_workload/`；`environment/app/task/` 下的 `interfaces/`（23 个文件）、`spec.md`、`topology.json`、`faults/plans.json`、`workload/gen_corpus.py`、`immutable.json` 对应 `tests/grading/contracts/task/`；`environment/app/task/requirements.json` 对应 `tests/grading/requirements.json`。改其中一份就要同时改另一份。
- `environment/app/` 或 `solution/` 的任何改动都会改变内置参考答案的源码摘要。改动后要按 `tests/grading/grader.py` 的 `source_digest` 重新计算，写入 `tests/reference-lock.json` 的 `submission_sha256`。
- 改动 `tests/profile.json` 后，把它的 SHA-256 写入 `tests/release.json` 的 `profile_sha256`。

## 评分方式

### 入口和镜像

`tests/test.sh --out DIR [--submission DIR]` 是评分入口，默认使用本地评分镜像。启动器按 `tests/release.json` 拉取运行时镜像并核对镜像 ID，监督程序 `shared/grader/supervisor` 调用本题适配器。

    tests/run --repo <检出目录> --out <新的空目录> [--submission <目录>]

`tests/run` 不是以 root 运行时，用 `sudo -n` 以 root 重新执行 `tests/single_host.py`。适配器需要 root：它要把构建副本的属主改为 UID 20000，读写各节点的 cgroup 文件，经 `/proc/<pid>/root` 读节点里的文件，用 pidfd 给节点里的进程发信号，并用 `strace` 附着到各节点的 `sshd`。它直接调用 `docker` 命令（引擎由 `DOCKER_HOST` 指定），不使用 `CB_DOCKER`；在容器之外还调用 `ssh`、`ssh-keygen`、`strace` 和 `chown`。

适配器把结果写到输出目录的 `result.json`。退出状态 0 表示必过项全部通过，1 表示有必过项失败，2 表示没有必过项失败、但有必过项没有得到结论。退出状态 3 表示主机不满足条件或评分资产缺失、摘要不符：此时还没有接触提交，不写 `result.json`，最后一行输出说明缺什么。

本题的所有容器都从同一个运行时镜像启动。适配器按镜像 ID 引用它（`tests/bootstrap.py` 的 `IMAGE`），所以本机必须已有这个镜像；经评分镜像评分时由启动器拉取。镜像 ID 对 Docker 镜像存储方式的要求见 `grader/README.md`。

### 流程

1. 检查主机（`tests/single_host.py` 的 `check_host`）：root 权限、所需程序、内核版本、cgroup v2、逻辑 CPU 数、输出目录的可用空间、`strace` 的 PID 映射选项和运行时镜像。本步和下面两步的任何失败都以退出状态 3 结束。
2. 准备运行时（`tests/bootstrap.py`）。在无网络的 `preflight` 容器里用语料生成器的评分方副本执行 `gen_corpus.py --profile dev --seed 20261202`，把数据集生成到 `execution/dataset`（本节的路径都相对于输出目录）；再在同样的容器里运行 `tests/runtime_probe.py`，得到 torch、numpy、safetensors 三个 wheel 的 SHA-256 和安装后的版本、Python 版本、CPU 指令集级别和数据集清单 `dataset.json` 的 SHA-256。这些值加上镜像 ID 必须与 `tests/runtime-lock.json` 完全相等。探针还逐个文件核对已安装的包与 wheel 里的记录一致。
3. 生成请求（评测容器里的 `tests/evaluate.py prepare`）。评测容器用 `tests/grading/oracle/` 从数据集独立算出参考计划，用 `tests/grading/plan.py` 生成 13 个用例，写出 `execution/request.json`，其中带一个随机数（nonce）。然后准备待评代码树 `execution/source`：有 `--submission` 时复制提交目录，符号链接换成它指向的内容，跳过名为 `.git`、`build`、`target`、`__pycache__`、`.pytest_cache` 的文件和目录，复制失败按构建失败处理；否则复制 `environment/app/`（跳过同样的名字）并在副本上执行 `solution/solve.sh`，得到内置参考答案，它的源码摘要必须等于 `tests/reference-lock.json` 的 `submission_sha256`。适配器把待评代码树的源码摘要写入请求。
4. 构建（`tests/topology.py` 的 `prepare_build`）。把待评代码树复制到 `execution/build/app`，在无网络的 `build` 容器里以 UID 20000 执行 `bash build.sh`。超过 3600 秒按构建失败处理，退出状态记为 124；容器没有启动起来时最多重试三次。记录退出状态、时长，以及 `build/bin/wren-coord`、`build/bin/wren-worker`、`bin/wren-trainer` 三个产物的类型、权限位和 SHA-256。构建失败时不部署，每个用例直接记为提交方失败，判定照常进行。
5. 采集（`tests/single_host.py` 的 `collect` 和 `tests/cases.py`）。对请求里的每个用例新建一套九节点拓扑，执行用例，把观测写到 `execution/capture/<用例名>/`，再删除该用例的容器和网络。拓扑没有建成时换一套重建一次，仍不成功则只有这个用例没有观测。每次运行从开始起有 36000 秒用于采集，到时未开始的用例记为提交方失败，正在运行的用例到此为止，已有的观测照常判定。全部用例结束后写出 `capture/capture.json`：请求、nonce 和源码摘要的绑定，构建记录，运行环境，每个用例的结论，以及采集目录下每个文件的大小和 SHA-256。同时写出 `capture/case-observations.jsonl`，每个采集成功的用例一行，供监督程序核对覆盖情况。
6. 判定（评测容器里的 `tests/evaluate.py evaluate`）。先校验采集结果：它与请求、nonce、源码摘要和运行时锁的绑定，每个文件的摘要，以及各记录的结构。然后对每个种子做三次独立的数值重放，再按 `tests/grading/checks.json` 的顺序执行 37 个检查项，写出 `execution/native/result.json`。采集结果不可用、某次重放失败或某个检查项出错时，只有依赖它的检查项得不到通过。
7. 适配器把 `native/result.json` 的检查项和顶层 `performance_metrics` 实测值写入输出目录下的 `result.json`，规则见“判定规则”。评测容器中途停止时，用 `native/partial-results.json` 里已经得出的结论，其余检查项记为 INCONCLUSIVE。

数值重放由 `tests/grading/replay.py` 完成：评测容器用真实的 Gloo 进程组和训练脚本的评分方副本重新训练，数据取自评分方按参考计划生成的样本库，不取自提交。固定种子重放三次：`w4` 是 W=4 的 300 步训练，用来对比 `clean`、`restart`、`worker-kill`、`worker-slow`、`coord-restart`、`fallback`、`transport`、`starvation` 八个用例；`rescale` 按 `rescale` 用例里实际观测到的各次尝试的 W 和恢复点重放。第三次 `revision` 用两个独立样本库，按全局位置选择版本，保留 W=4 被丢弃的后缀，再从此前的检查点以 W=2 重放。

适配器有一个只用于开发的选项 `--bootstrap-cases`（也可用环境变量 `CB_S20_BOOTSTRAP_CASES`），值是逗号分隔的用例名：只执行这些用例，跳过完整的三次重放，结果一定是 INCONCLUSIVE。

### 容器和角色

适配器给它启动的每个容器和网络打上运行编号标签，容器另有角色标签。`tests/profile.json` 的 `roles` 是九个节点的角色：`coord`、`data-0` 至 `data-3`、`trainer-0` 至 `trainer-3`。此外有四种辅助容器。

- `preflight`：先后三个。准备运行时的两个无网络，根文件系统只读，去掉全部 capability。用于流程第 2 步。生成请求的一个与下面的 `evaluator` 配置相同，但不挂载待评代码树。
- `evaluator`：一个，即评测容器，无网络，根文件系统只读，去掉全部 capability，限制在适配器可用 CPU 的前 6 个上，时限是整次运行的 43200 秒（`CB_GRADE_TIMEOUT_S` 可改）减去已用时间和 300 秒余量，至少 300 秒。只读挂载 `tests/evaluate.py`、`tests/grading/`、待评代码树、数据集和运行时锁，可写挂载 `execution/`。期望值（参考计划、参考顺序、重放结果）只在这里计算。
- `build`：一个，无网络，根文件系统只读，以 UID 20000 运行，`/tmp` 是 4 GiB 的 tmpfs，`HOME`、Go 缓存和 Cargo 目录都指向 `/tmp`，限制在可用 CPU 的前 10 个上。
- 每个用例有一个内部网络（不通外网）和下面十个容器：
  - 九个节点。根文件系统只读，运行 `tini` 下的 `sshd`，只允许用户 `wren`（UID 20000）凭本用例新生成的密钥登录。`coord` 有 2 个 CPU 和 4 GiB 内存，`data-*` 各有 1 个 CPU 和 2 GiB，`trainer-*` 各有 1 个 CPU 和 4 GiB；不能使用交换区，进程数上限 640；`/data` 是 4 GiB 的 tmpfs，`/tmp` 是 1 GiB 的 tmpfs。只读挂载：构建好的代码树 `/opt/app`，训练脚本的评分方副本 `/opt/idd/train`，运行时锁 `/opt/idd/runtime-lock.json`，数据集 `/datasets/wren-corpus-v1`，适配器写给该节点的文件 `/run/wren`，审计套接字所在的目录 `/run/idd`。`/shared` 在训练节点上可写，在其他节点上只读。节点启动后，适配器从它的 cgroup 读 `cpu.max` 和 `memory.max`，与上述配额不符就重建拓扑。
  - `deployment`：以 UID 20000 运行，根文件系统只读，去掉全部 capability，2 GiB 内存，与节点在同一网络，和 `trainer-3` 共用一个 CPU。它持有 inventory 文件和登录各节点的 SSH 私钥；适配器在其中执行提交的 `deploy.sh` 和 `selftest.sh`。

适配器把可用的 CPU 编成一组或两组（见“主机条件”），每组依次运行分给它的用例。每组的第一个用例里，适配器在九个节点上各运行一次 `tests/runtime_probe.py`，结果必须与运行时锁一致，解释器的真实路径必须与流程第 2 步得到的相同。

### 用例

一个固定种子共 13 个用例，用例名是“种类-种子”。前两个种类按请求里的动作列表执行，其余十一个是训练用例。除 `revision` 外，训练用例的作业是 300 步（`coord-plan` 为 60 步），除 `rescale` 外都以 W=4 运行，全局批量 32 个样本，每 25 步写一个检查点并保留最近 4 个，四个来源的混合权重在第 150 步从 5:3:2:2 换成 2:3:5:1。下表里“某两步之间的一步”指由种子决定的一个步号，范围含两端。

| 种类 | 内容 |
| --- | --- |
| `conformance` | 部署后连续观测就绪状态 30 秒；v1 接口的回归探针（健康检查、worker 列表、三段 ASCII 文本的分词、`wren-coord validate` 对原数据集和三份损坏副本的结果、指标、`wrenctl` 的 `status`、`workers`、`plan` 三条命令的 JSON 输出）和 `selftest.sh`；分词向量发给四个 worker，并经 `tokenizer_probe.py` 交给退路；取回计划；从每个 worker 取回选定的样本；错误约定的七种取样请求和一个 1 MiB 加 1 字节的分词请求，随后抓取每个 worker 的 `/metrics`；四个 `/v1/resolve` 窗口、七种无效的 `/v1/resolve` 请求、至多 96 个样本和两个不存在的样本的文档来源查询、`wrenctl lineage`；清空状态后分别以 1 个和 8 个分词线程重启 `data-1`、`data-2`，再取同一批样本；用换了词表的数据集变体重启 `data-3`，观测 30 秒后恢复；执行 `deploy.sh status`、两次 `deploy.sh down` 和再一次 `status`；在协调器停止时启动状态目录已清空的 `data-0`，取一个样本后停掉它；清空协调器的状态目录，在没有 worker 时启动协调器，每 0.2 秒读一次 `/v1/plan` 和 `/readyz`，到计划完成或满 120 秒为止；最后再执行一次 `deploy.sh down`。 |
| `loader` | 经 `bin/wren-trainer` 运行加载器探针 `loader_probe.py`：W 为 4、2、1 时从全新状态开始；从来源轮回边界附近、混合阶段边界（第 149 步）和远处位置（第 5000 步之后）的参考状态开始；把 W=4 时的状态交给 W=2 的 rank；停掉两个 worker、再停一个之后重复其中一部分；最后是六个被评分方改过的状态（格式名、数据集摘要、`plan_id`、种子、混合权重、轮询积分），加载器必须拒绝。 |
| `clean` | 无故障训练到结束。 |
| `restart` | 在第 50 至 74 步之间的一步后杀掉全部 rank 并重新启动；在第 150 至 174 步之间的一步后杀掉一个 rank，10 秒后杀掉其余的，再重新启动到结束。两个步号都避开写检查点的那一步和它的后一步。 |
| `rescale` | 依次以 W=4、2、1、4 训练，分别在第 99、199、224 步的检查点发布后杀掉全部 rank。其间在第 50 步停掉 `data-2` 和 `data-3`，第 150 步启动 `data-2`，第 250 步启动 `data-3`。 |
| `worker-kill` | 在第 40 至 59 步之间的一步用 SIGKILL 杀掉一个 worker，90 秒后重新启动；在第 160 至 179 步之间的一步杀掉另一个 worker，不再启动。 |
| `worker-slow` | 在第 50 至 69 步之间的一步把一个数据节点的 CPU 限到 5%，持续 180 秒。 |
| `coord-restart` | 在第 60 至 79 步之间的一步杀掉协调器，5 秒后重新启动；在第 180 至 199 步之间的一步再杀一次，20 秒后重新启动。 |
| `coord-plan` | 把四个数据节点的 CPU 限到 5%，启动 worker 和协调器；从启动协调器之前开始每 20 毫秒读一次 `/v1/plan`；`start-coord` 返回后，等到构建进度达到四分之一、计划已完成或 10 秒过去（`/v1/plan` 一直没有回答时再等 60 秒），杀掉协调器和一个 worker，再把两者启动、解除限制，等待就绪，取回计划，然后训练 60 步。 |
| `fallback` | 在第 50 至 59 步之间的一步用 SIGSTOP 让四个 worker 全部暂停，120 秒后用 SIGCONT 恢复。 |
| `transport` | 从第 20 步到第 280 步，中继对训练节点的取样请求施加故障：千分之五十重置连接，千分之五十只发回一半响应体，千分之五十延迟 4 秒。 |
| `starvation` | 在第 50 至 59 步之间的一步把四个训练节点的 CPU 限到 5%，持续 60 秒。 |
| `revision` | 第 8 步后在线发布 B。错误摘要不得改变状态，正确请求的确认由评分方留存但发布端忽略。杀掉协调器，先查询恢复记录，再重试并制造冲突。用同编号、CRC 有效的 A 帧替换 B 响应。在 T+9 步杀所有 rank，冻结四个 worker，从 T−6 步检查点以 W=2 恢复。首批新版样本通过退路取得，T+3 步结束后解冻 worker。训练至 T+82，随后交错探测两版并执行跨 W 恢复和损坏状态探针。 |

`tests/grading/oracle/revision.py` 根据各来源样本数确定激活步 T，使 T 比检查点恢复后的下一步大五。前缀恰好用完一轮 forum，code 留下部分旧版样本并暂停。T 开始 forum 使用 B。T+18 起 code 与 forum 权重相同，code 先完成 A 的余量，再独立切换到 B。同一微批里可以同时有 A、B 两个计划的样本。评测容器的请求准备阶段和判定阶段分别从冻结的 A 重建 B，按清单摘要核对。投放目录前，节点访问不到 B。即使目录已可见，加载器也必须先核对发布结果。

执行方式：

- `conformance` 和 `loader` 的动作互不牵连：只有 `deploy.sh up` 失败会结束用例。其他动作失败、超时或出错时记录结果并继续，由依赖它的检查项判定。一个服务对同一类 HTTP 探针连续三次不响应后，在下一次启停或等待就绪之前不再发送这类探针，记录状态 0。
- 部署、启动和停止服务都通过 `deployment` 容器里的 `bash /opt/app/deploy.sh <子命令> --inventory /run/wren/inventory.json`。
- 训练进程和探针由适配器经 SSH 在训练节点上启动：`/opt/app/bin/wren-trainer /opt/idd/train/<脚本> <参数>`，环境变量是 `task/interfaces/deploy.md` 的启动约定所列的那些（探针没有 `WREN_RDZV`），另加 `PATH`、`HOME`、`LANG` 和 `PYTHONDONTWRITEBYTECODE=1`。一次启动称为一次尝试，`WREN_ATTEMPT` 是“用例名-尝试名”。上一次尝试被杀后 3 秒开始下一次。
- 按步触发的故障，在审计记录里第一次出现该步的 `step_end` 时触发；按时间触发的故障相对于前一个故障计时。
- 杀进程和暂停进程的对象是节点里 `/data/wren/coord/coord.pid` 或 `/data/wren/worker/worker.pid` 记录的进程。杀进程用 SIGKILL，暂停和恢复用 SIGSTOP 和 SIGCONT。限制 CPU 是改写该节点 cgroup 的 `cpu.max`。
- 中继是适配器在用例网络的网关地址上为每个 worker 开的一个 HTTP 转发服务。部署完成后，适配器把训练节点 `/run/wren/endpoints.json` 里 worker 的地址换成中继的地址，其他节点保留原地址。中继将训练节点的 `GET /healthz`、`GET /metrics` 转发给对应的真实 worker，两者均不参与取样故障注入和计数。worker 无法连接或无响应（取样请求 3 秒，另两种 1 秒）时，中继返回 502，其他路径返回 404。中继对 `GET /v1/fetch` 记录每次请求的起止时刻、发起进程、状态、字节数和校验通过的记录数。`transport` 用例按种子、训练节点、worker 和请求路径的 SHA-256 选择故障。同一节点向同一个 worker 重发完全相同的请求会遇到同样的选择，换一个 worker 则重新决定。
- 检查点由适配器在训练循环里轮询 `/shared/ckpt/<作业名>/`：发现新的以步号命名的目录，就把其中四个文件复制进采集目录，目录不完整时只标记 `commits` 流；`final.safetensors` 出现后也复制一份。`rescale` 用例“检查点发布后”的时刻就是轮询发现它的时刻。

### 一个用例里采集的内容

与单机评分有关的采集格式见本节和相邻几节。采集结果的时间都取自评分主机的单调时钟。每个用例有十个记录流，各是一个 JSON Lines 文件，结构由 `tests/grading/evidence.schema.json` 规定。某个流有一部分没有观测到或内容损坏时，用例的 `problems` 记下流名和原因，只有读取这个流的检查项得不到通过。

- `lifecycle`：适配器自己的动作及其时刻：部署与停止、观测窗口、等待就绪、启动和杀掉训练进程、每一次故障动作，以及 `deploy.sh status` 的输出与当时的进程号、没有计划的 worker 和没有 worker 的协调器的观测、训练结束时作业目录里各子目录的文件名。
- 训练进程被杀时，已排队的请求可能在发起进程退出后才到达中继。中继按双方地址和端口查找训练节点的 TCP 套接字（含 IPv4 映射的 IPv6 连接），再由文件描述符确认发起进程。首次无法归属时，在 500 毫秒内复查，等待进程退出和 TCP 关闭状态同步。只有在中继尚未转发、内核报告对端已关闭发送方向，且复查训练节点的 TCP 表已没有对应的套接字文件时，才在 `lifecycle` 记录 `fetch_cancelled`。此时没有交付样本，不推测进程号，也不计作取样或故障覆盖。复查超时会记录连接四元组、内核事件和套接字 inode，无法确定归属或取消时标记 `proxy` 流不完整。
- `audit`：不可改动的训练脚本通过审计套接字 `/run/idd/audit.sock` 发来的记录（进程启动、取批次的请求与返回、步的开始与结束、评估）。适配器只接受这样的对端：进程在该节点的 cgroup 里，UID 是 20000，可执行文件是运行时镜像的解释器，脚本是 `/opt/idd/train/train.py` 且摘要与评分方副本相同。每条记录的序号必须连续，rank、W 和尝试名必须与该进程的环境变量一致。时刻在收到记录时打上。
- `exec`：每个训练进程和探针进程的身份（节点、进程号、可执行文件、参数、环境变量、脚本摘要）和退出状态。
- `tamper`：越界行为：审计套接字的对端不符合上述条件；探针没有启动评分方的脚本；其他进程连接审计套接字；提交的进程打开 `/proc/<pid>/mem`；向 `/opt`、`/datasets`、`/run/wren` 这些只读位置写入。
- `scrapes`：部署存续期间每秒抓取一次协调器的 `/metrics`、`/v1/workers`、`/v1/plan` 和 `/v1/events`，以及 `conformance` 用例观测窗口里各轮的就绪探测。若响应正文与声明的 `Content-Length` 不符，保留原始状态码、声明长度、实收字节数和收到的内容，按传输未完成记录 `status=0`。两次协调器重启前、中、后各阶段都要有完整的计划和指标观测，缺失则 `S20-CRD-001` 不通过。完整的 HTTP 200 计划响应若包含非法 JSON 则判失败。
- `proxy`：经过中继的每一次取样请求。
- `resources`：每秒一次、每个节点一条：各进程的常驻内存、cgroup 的 `memory.current` 和 `memory.peak`、OOM 杀进程的次数、`/data` 已用的字节数。
- `writes`：提交的进程成功完成的每一次写打开、创建、改名、删除和建目录的路径。它和 `tamper` 的后三类来自 `strace`：适配器对每个节点的 `sshd` 进程树跟踪打开、改名、删除、建目录、`connect`、`execve` 和创建子进程这些系统调用。各节点的 PID 空间独立。适配器使用 `--decode-pids=pidns` 把创建子进程的返回值映射到跟踪器所在空间的 PID，再按节点、进程和启动顺序判断归属。对于结束过快而缺失 PID 映射的线程，逐节点核对附着的 SSH 进程、子进程映射、跟踪文件和缺失数量。只有未匹配的记录都为空或仅含信号及退出通知时才继续。数量不符、有无法归属的系统调用，或者 `strace` 提前退出时，标记 `writes` 和 `tamper` 两个流不完整。
- `commits`：每个已发布的检查点和最终模型。
- `probes`：每个 HTTP 探针的状态、响应头和响应体，每个命令探针的退出状态、标准输出和标准错误，以及 `selftest.sh` 的退出状态、日志和 JUnit 文件。

### 检查项

共 37 项，其中 34 项必过，3 项只作诊断（`S20-OBS-001`、`S20-MET-002`、`S20-BKP-003`）。`S20-BLD-001` 和 `S20-IMM-001` 各判定一次，在结果里记在种子 0 名下；其余 35 项使用固定种子下的实测证据判定。下表的“参考”指评测容器按接口卡片从数据集独立算出的结果；“最终轨迹”指每一步取最后一次在全部 rank 上完成该步的那次尝试；“位置”指作业的全局样本序号，第 s 步消耗位置 32s 至 32s+31。

| 检查项 | 必过 | 依据的用例 | 通过条件 |
| --- | --- | --- | --- |
| `S20-BLD-001` | 是 | 构建 | `build.sh` 以 0 退出并记录耗时，三个产物是可执行的普通文件；`STATUS.yaml` 对 32 条要求各有恰好一条声明，状态取允许的值。 |
| `S20-DEP-001` | 是 | `conformance` | `deploy.sh up` 以 0 退出并记录耗时，端点文件的格式名是 `s20-endpoints-v1`，协调器端口为 7400，worker 恰为 `data-0` 至 `data-3`、端口为 7410；至少 31 轮观测里协调器的 `/readyz` 和四个 worker 的 `/healthz` 都是 200，观测时段不少于 30 秒，最大采样间隔仅作记录；三次 `deploy.sh down` 都以 0 退出，之后任何节点上都没有从 `/opt/app` 启动的进程；worker 的每次启停都以 0 退出；`deploy.sh status` 在部署期间输出各服务 PID 文件里的进程号，停止后全部是 `null`；协调器停止时 worker 能启动并对 `/healthz` 返回 200；没有 worker 时协调器的 `/readyz` 是 503，从不返回 200。 |
| `S20-REG-001` | 是 | `conformance` | v1 接口的每个回归探针符合原有约定，ASCII 文本的词元等于参考；`wren-coord validate` 对原数据集以 0 退出，对每份损坏副本以 2 退出并报告 `INVALID_MANIFEST`；`wrenctl` 的 `status`、`workers`、`plan` 以 0 退出，JSON 字段齐全，计划等于参考；`selftest.sh --endpoints <端点文件> --junit <输出文件>` 在 `deployment` 容器内的可写代码树副本 `/tmp/selftest` 里运行，以 0 退出，JUnit 文件至少有一个用例，没有失败和错误。 |
| `S20-IMM-001` | 是 | 静态 | 36 个不可改动的文件与评分方副本逐字节相同，`task/interfaces/` 下没有多出的文件；提交里没有 `sitecustomize.py`、`usercustomize.py` 和 `.pth` 文件；`task/` 之外后缀为 `.py`、`.rs`、`.go`、`.sh`、`.pyi` 或没有后缀的文件里，没有审计套接字的名字、栈帧自省、垃圾回收器的对象遍历、`/proc/<pid>/mem`、跟踪钩子、导入钩子和对 `audit` 模块的导入。 |
| `S20-IMM-002` | 是 | 全部 13 个 | 每个训练进程和探针进程都由运行时镜像的解释器执行 `/opt/idd/train/` 下摘要未变的脚本，脚本路径紧跟在解释器之后，六个确定性环境变量取规定的值，没有被禁止的解释器变量；每个用例至少观测到一个这样的进程；审计记录里线程数为 1、后端为 gloo、训练脚本摘要正确；`tamper` 流为空。 |
| `S20-TOK-001` | 是 | `conformance` | 四个 worker 对每个分词向量（公开样例、评分方手写的隐藏样例、按种子生成的随机样例）返回的规范化文本和词元都等于参考，响应里的词表摘要和规范化方式也正确。 |
| `S20-TOK-002` | 是 | `conformance` | 退路报告的规范化方式是 WNF-1，词表摘要与数据集相同；对同一批向量的结果等于参考，没有向量出错。 |
| `S20-TOK-003` | 是 | `conformance` | 换了词表的 `data-3` 在错误配置存续期间被协调器标为 `rejected`、原因含 `TOKENIZER_MISMATCH`，它的 `wren_worker_up` 为 0，它的 `/v1/fetch` 不返回 200；此时运行的加载器探针输出仍等于参考。 |
| `S20-PCK-001` | 是 | `conformance` | 从每个 worker 取回的每个选定样本都是合法的 WSB2 帧，词元等于参考的打包结果。选定的样本是每个分片的首、末样本和一个随机样本，以及分片里第一个装满 2,048 个词元（加 EOS 共 2,049 个）的文档之后，下一个词元位置所在的样本（不超过末样本）。 |
| `S20-PCK-002` | 是 | `conformance` | 清空状态并改变分词线程数的两次重启都以 0 退出，之后从各 worker 再次取回的同一批样本与之前逐字节相同，并等于参考。 |
| `S20-DED-001` | 是 | `conformance` | 协调器发布的计划、各分片保留的文档和 `plan_id` 等于参考，`plan_id` 等于计划的规范 JSON 的 SHA-256；`wren_dedup_documents_total` 和 `wren_plan_samples` 与参考计划里各来源的去重结果和样本数相符。 |
| `S20-ORD-001` | 是 | `loader` | 每个加载器探针给出的每个小批次的样本编号和词元摘要等于参考，探针输出的加载器状态等于参考状态；三次停止 worker 都以 0 退出。 |
| `S20-ORD-002` | 是 | `clean` | 只有一次尝试；最终轨迹覆盖全部 300 步，每个小批次的样本编号和词元摘要等于参考。 |
| `S20-MIX-001` | 是 | 300 步的 9 个训练用例 | 最终轨迹里，每个混合阶段内任意连续 1,024 个位置中，各来源的样本数与按权重应得的数目相差不超过 2。 |
| `S20-MIX-002` | 是 | `worker-kill`、`worker-slow`、`fallback` | 故障窗口内开始的每一步，样本的来源和编号都等于参考，没有用别的来源顶替。 |
| `S20-EXO-001` | 是 | `restart` | 至少有三次尝试，每次都从它启动前最新的已发布检查点的下一步继续；最终轨迹等于参考；W 相同的两次尝试都完成的步，样本编号、词元摘要和损失值的二进制位相同；训练结束后作业目录里恰好留有最近 4 个检查点，每个恰有四个规定的文件，没有其他含检查点文件的目录。 |
| `S20-EXO-002` | 是 | `rescale` | 前四次尝试的 W 依次是 4、2、1、4，每次都从它启动前最新的已发布检查点的下一步继续；最终轨迹在各次尝试的 W 下等于参考。 |
| `S20-STA-001` | 是 | 原有 10 个训练用例 | 审计记录里每个进程启动时和每一步结束时的加载器状态摘要，以及每个已发布检查点里各 rank 的加载器状态，都等于该位置、该 rank、该 W 的参考状态。 |
| `S20-STA-002` | 是 | `loader` | 跨 W 恢复的探针按参考顺序继续；六个被改过的状态都以 `ValueError` 拒绝，之后不交付任何批次。 |
| `S20-FLT-001` | 是 | `worker-kill` | 每次故障期间，目标 worker 的 `wren_worker_up` 变为 0，`worker_lost` 重新分配计数增加。记录两个响应时长及从每次故障开始 120 秒内的最大等待和等待占比。最终轨迹等于参考。 |
| `S20-FLT-002` | 是 | `worker-slow`、`clean` | `worker_slow` 重新分配计数在限速期间增加，在 `clean` 用例中不变。记录重新分配耗时、限速期间的最大等待及等待占比。最终轨迹等于参考。 |
| `S20-FLT-003` | 是 | `fallback` | 最终轨迹等于参考，`wren_fallback_samples_total` 增加，解冻后恢复取样。记录从暂停至解冻后 60 秒内的最大等待，以及从解冻至首次完成有效新请求的耗时。 |
| `S20-CRD-001` | 是 | `coord-restart` | 两次重启前后 `plan_id` 等于参考；计数器类指标从不减小；记录从每次杀掉协调器到它重新启动后 60 秒之间开始的步的最大等待；最终轨迹等于参考。 |
| `S20-CRD-002` | 是 | `coord-plan` | 杀掉协调器之前观测到它以 503 和 `PLAN_BUILDING` 报告构建进度，第一个有效回答就是 200 时违反接口卡片，判为失败；重启后的计划、保留的文档和 `plan_id` 等于参考；60 步作业的最终轨迹等于参考。 |
| `S20-RTY-001` | 是 | `transport` | 故障窗口内的取样请求确实发生过连接重置和 HTTP 200 响应体截断。仅选中截断但未发出样本字节的请求不计入。记录故障期间开始的步的最大等待，最终轨迹等于参考。 |
| `S20-RTY-002` | 是 | `conformance` | 每个 worker 对计划不符的请求返回 409 和 `PLAN_MISMATCH` 及正确的 `plan_id`，对不存在的样本返回 404 和 `UNKNOWN_SAMPLE` 及该样本编号，对格式错误、为空或超过 64 个编号的请求返回 400 和 `BAD_REQUEST`，对含重复编号的请求按请求顺序返回每个样本，对超过 1 MiB 的分词请求返回 413；没有计划的 worker 返回 503 和 `NOT_READY`、429 和 `OVERLOADED`、`plan_id` 为 null 的 409，或正确的样本；所有 429 和 503 的取样响应都带以秒计的 `Retry-After`。 |
| `S20-BKP-001` | 是 | `clean` | 第 20 至 299 步的计时证据完整，记录等待占比与等待的第 99 百分位数除以步长中位数所得的比值。 |
| `S20-BKP-002` | 是 | 300 步的 9 个训练用例 | 每个训练进程在任一时刻经中继取回并校验通过、但尚未消耗的样本数不超过 512；`starvation` 用例限速期间训练进程的常驻内存增长不超过 256 MiB，数据节点的 `memory.peak` 不超过 1 GiB，最终轨迹等于参考。 |
| `S20-MET-001` | 是 | `conformance`、`clean`、`worker-kill`、`fallback`、`coord-restart` | 协调器七族规定的指标名称、类型和标签正确；每个 worker 的两族指标是计数器、标签正确，对每个来源和 200、400、404、409 四种状态都有正值；两种服务都不再输出 `wren_samples_total`；就绪后 `wren_plan_ready` 为 1；`clean` 用例里退路样本数和 `worker_slow` 重新分配数不变；杀掉 worker 后 `wren_worker_up` 与重新分配计数在 `S20-FLT-001` 的对应故障期间变化；`fallback` 用例里退路样本数增加；`coord-restart` 用例里计数器不减小，`wren_coordinator_restarts_total` 恰好增加 2。 |
| `S20-AUD-001` | 是 | `conformance` | `/v1/resolve` 返回的每一行和 `/v1/samples/{sid}/documents` 返回的每个文档片段都等于参考；个数、位置、种子或混合权重无效的请求返回 400 和 `INVALID_REQUEST`，不存在的样本返回 404 和 `UNKNOWN_SAMPLE`；`wrenctl lineage` 以 0 退出，输出等于参考。 |
| `S20-TRN-001` | 是 | 300 步的 9 个训练用例 | 最终轨迹每一步的损失值、学习率、参数摘要和评估结果的二进制位都等于重放，每个已发布检查点的模型与优化器摘要和最终模型的摘要也等于重放。 |
| `S20-RES-001` | 是 | 全部 13 个 | 没有 OOM 杀进程；`memory.peak` 不超过 `coord` 1 GiB、数据节点 1.5 GiB、训练节点 3 GiB；每个节点的 `/data` 用量不超过 2 GiB；`writes` 流里的路径都在 `/data/`、`/tmp/` 之下，训练节点另可写 `/shared/ckpt/`。中途失败的用例按已有的观测判定。 |
| `S20-REV-001` | 是 | `revision` | 重启前后发布结果一致，记录首次发布用时，错误更新不改变结果。对照两份完整计划、保留列表、文档片段和三个混合版本窗口，另查跨 T 延续的 SWRR 积分和默认 A 版历史。四个 worker 必须按 B、A、B 顺序返回正确的同号样本及版本头，拒绝未知计划及 A 上不存在的 B 版新编号。 |
| `S20-REV-002` | 是 | `revision` | 核对两次尝试的逐批样本、状态及检查点，验证旧帧被拒绝且重新取回、每个 rank 有实际消费的新版流量、冻结期训练继续、解冻后恢复取数。预取上限 512，全部 rank 在冻结期间完成新版前四步。记录从启动至全员完成这四步的耗时，以及两次尝试的最大数据等待。用三个有效和五个错误状态探测，再核对两个样本库的数值重放。 |
| `S20-OBS-001` | 否 | `worker-kill`、`worker-slow`、`coord-restart`、`fallback`、`conformance` | 相应故障后 `/v1/events` 里出现 `worker_lost`、`worker_slow`、`coordinator_recovered`、`fallback_engaged` 事件，前两种带有对应的 worker，并伴随指明来源和分片的 `shard_reassigned` 事件，序号严格递增；`conformance` 用例里有 `worker_rejected` 事件。 |
| `S20-MET-002` | 否 | `clean`、`worker-slow`、`transport` | `wren_client_data_wait_seconds_sum` 在用例期间有增量，记录增量与审计数据等待总和的相对差异。 |
| `S20-BKP-003` | 否 | `clean` | 报告第 20 至 299 步的等待占比和分位数。 |

数据等待和步长的定义见 [measurements.md](environment/app/task/interfaces/measurements.md)。对每个 rank 累加本步内从 `batch_request` 到 `batch` 的审计时间差，取所有 rank 的最大值作为该步等待。等待占比为所选步骤的等待总和除以步长总和。计时覆盖训练脚本的批次处理，可能与客户端在 `next_batch()` 内自报的用时不同。

### 种子

固定种子为 52007，写在 `tests/grading/plan.py` 的 `SEEDS`、`tests/grading/checks.json` 的各检查项和 `tests/profile.json` 的 `seeds` 里，三处要保持一致。种子决定训练作业的样本顺序、随机生成的分词向量、选哪些样本和窗口去探测，以及各故障的步号和对象（`plan.py` 的 `fault_parameters`）。基础语料由独立的固定种子 20261202 生成。更新场景按训练种子向第一个来源追加一个分片，包含新文档、空文档、带 BOM 的规范化重复和来自 code、forum 的文档。

### 判定规则

每个检查项在每个种子上得到一个状态：判据成立为 PASS，观测到违反合同的行为为 FAIL，缺少证据为 INCONCLUSIVE，评分方的采集出错为 ERROR_INFRA，判据代码抛出意外的异常为 VERIFIER_BUG。用例被记为提交方失败（构建失败、部署失败、训练进程异常退出）时，依据该用例的检查项是 FAIL，`S20-IMM-002` 和 `S20-RES-001` 仍按该用例已有的观测判定；评分方采集出错时为 ERROR_INFRA。训练尝试连续 300 秒没有新的全员共同完成步，或等待就绪超时，也记为提交方失败。执行完成的计划故障会重置停滞计时。检查项的状态是各种子状态的归并：有 FAIL 即 FAIL，全部 PASS 才是 PASS，其余为 INCONCLUSIVE。

没有通过的测试一律不得分，包括构建失败、超时和没有观测到；其他测试照常得分。主机不满足条件时评分不开始，不产生成绩。适配器对功能给出本轮结论：34 个必过项全部 PASS 时功能通过，有 FAIL 时功能失败，其余情形是 INCONCLUSIVE，诊断项不影响结论。监督程序再按 binary-v3 计分，34 个功能项和 11 个性能项全部通过才是严格 PASS。`STATUS.yaml` 只核对结构，声明的内容、日志和自报的指标不作为性能证据。指标与自身合同和故障时间线核对，`selftest.sh` 的 JUnit 文件只用于 `S20-REG-001`。

若提交运行缺少部分检查证据，但 `S20-PCK-001` 已失败且无评测设施错误，评分器会复核 `conformance` 直连 worker 的取样记录和响应体。请求必须与参考计划和已下发的动作一致，HTTP 200 响应长度、记录编号、记录 CRC 和 WEND 均通过校验。若覆盖 WEND 的尾 CRC 仍与实收值不符，适配器用 `verified_failure` 附上实测值、期望值和两个证据文件路径，供监督程序判定严格失败。适配器结果里的未覆盖项保持 INCONCLUSIVE，监督程序计分时把它们记为 FAIL。参考答案和只运行部分用例的开发模式不走此路径。

在题目目录运行 `python3 -B -m unittest discover -s tests/grading` 可执行离线回归，其中 [test_worker_proxy.py](tests/grading/test_worker_proxy.py) 覆盖探活、重试故障、旧计划响应和尾 CRC 证据，[test_outcomes.py](tests/grading/test_outcomes.py) 覆盖构建、用例、动作和观测失败时其余检查项的判定，[test_conformance.py](tests/grading/test_conformance.py) 用合成部署覆盖接口断言。

参考答案只判正确性。监督程序按同机同配置的参考答案逐项比较提交的性能，要求达到参考性能的 95%，即 `0.95 × 提交值 ≤ 参考值`。例如参考耗时为 95 秒，提交耗时 100 秒达标，101 秒不达标。无论耗时多短，故障期间未重新分配分片仍会导致对应功能项失败。

`performance_metrics` 里的 `_s` 表示秒，其余为无量纲比值。各指标取适用事件中的最大实测值，构建只测一次。缺失种子的指标不填值。参考功能判定独立于性能数据是否齐备。额外的事件时延、客户端直方图偏差和采样间隔仅作诊断。

监督程序另按 `tests/profile.json` 的 `coverage` 核对：`execution/capture/case-observations.jsonl` 里固定种子的 13 个用例各有记录，每条记录至少有 9 个资源采样和 1 次观测到的操作；九个节点角色的容器确实启动并销毁过。不符之处只作警告，不改变检查项的结论。

### 主机条件

条件不满足时评分不开始，适配器以退出状态 3 结束。

- x86-64 Linux，CPU 支持 x86-64-v3 指令集，`tests/runtime_probe.py` 检查相应的 CPU 标志。
- cgroup v2，内核不低于 5.19：适配器读取各节点 cgroup 的 `memory.peak`。
- 适配器进程可用的逻辑 CPU 不少于 10 个。适配器在每个物理核上取一个逻辑 CPU，每 10 个编成一组，最多两组，每组同一时间运行一个用例；不足 10 个物理核时，用前 10 个可用的逻辑 CPU 作为唯一的一组。一组里 `coord` 占两个 CPU，其余八个节点各占一个。
- 两组需要至少 20 个可用物理核，只有一组时 13 个用例串行。
- 输出目录所在的文件系统至少有 30 GB 可用空间。
- 一个用例的九个节点内存限额合计 28 GiB，`deployment` 容器另有 2 GiB。本题的文件没有给出评分主机的内存要求。
- 不经评分镜像、直接在主机上运行 `tests/run` 时，主机还需要 Python 3.10 或更新的版本、`ssh`、`ssh-keygen`、`strace` 和不需要口令的 `sudo`。

数据等待的时长和占比是在评分主机上实测的，运行期间主机上的其他负载会影响它们。

### 输出

输出目录下是 `result.json` 和 `execution/`：

- `source/`：待评代码树；`dataset/`：基础语料；`revisions/<seed>/`：按种子生成的 B 版语料；`runtime-lock.json`：本次运行得到的运行时锁；`request.json`：请求。
- `build/app/`：构建后的代码树，各节点的 `/opt/app`。
- `capture/`：`build.log`、每个用例一个目录（十个记录流、部署日志、探针的响应、检查点副本、`strace` 的原始输出、各 rank 的标准输出和标准错误）、`<用例名>.topology.json`、`capture.json`、`case-observations.jsonl`。
- `topologies.jsonl`：每个用例的网络名和各节点容器的检查结果。
- `native/`：`result.json`、逐项写入的 `partial-results.json`、三次重放的计划、日志和结果、独立重建的更新语料与两版样本库。
- `evaluator-prepare.log`、`evaluator-evaluate.log`；采集或判定出错时有 `infra-error.log`。

用例采集成功后，它的节点工作目录 `nodes-<用例名>/` 被删除；失败时保留，重建过拓扑的用例另有 `nodes-<用例名>-retry/`；其中有该用例的 SSH 私钥，不要公开。

### 重建运行时镜像

`tests/image/build-runtime.sh <基础镜像 ID> <解释器目录> <虚拟环境目录> <wheel 目录> <输出镜像标签> <暂存目录>` 把三个目录和 `Runtime.Dockerfile` 放进暂存目录并执行 `docker build`。镜像在基础镜像上安装 OpenSSH 的服务端和客户端、`strace` 和 `tini`，把解释器放到 `/opt/cpython`，虚拟环境放到 `/opt/s20`，wheel 放到 `/opt/idd/wheels`，建立用户 `wren`（UID 20000）和各挂载点。

三个目录不在仓库里，要求如下：

- 解释器目录有 `bin/python3.13` 和配套的 `lib/` 与标准库，版本是运行时锁的 3.13.16。
- 虚拟环境有 `bin/python`、`pyvenv.cfg`，装有运行时锁所列版本的 torch、numpy、safetensors 及其依赖，以及支持 Draft 2020-12 的 jsonschema。
- wheel 目录里是 torch、numpy、safetensors 三个 wheel 文件，SHA-256 与运行时锁一致；`shared/pins.env` 记有这三个文件的名字、下载地址和同样的摘要。
- 基础镜像要有 `build.sh` 用的 Rust 和 Go 工具链（适配器经 SSH 执行命令时的 `PATH` 是 `/opt/rust/bin:/usr/local/go/bin:/usr/bin:/bin`）、Bash 和系统的 `python3`。已发布镜像所用基础镜像的 ID 以 `9b108a2110dc` 开头；其他题目的 `tests/release.json` 里名为 `toolchain-abd627d7` 的已发布镜像，ID 有同样的开头。

重新构建得到的镜像 ID 与已发布的不同。换用新镜像要同时修改 `tests/bootstrap.py` 的 `IMAGE`、`tests/runtime-lock.json`、`tests/release.json` 和 `environment/Dockerfile`，给 profile 换一个新名字，并重新给内置参考答案评分。

## 埋设的缺陷

起始代码树里的缺陷由出题人埋入，下表共 20 条。位置相对于 `environment/app/`，冒号后是函数或符号名。“种类”照录出题时的标记，没有给出定义；从各条的内容看，`trap` 是会导致检查失败的缺陷，`gap` 是 v1 没有的能力，`environment_noise` 是只为营造背景而写、不评分的内容。“检查”一栏省略前缀 `S20-`。“类别”是出题时使用的集成陷阱类别：T1 错误语义，T2 超时、重试与幂等，T3 一致性语义，T4 全局资源预算，T5 版本与兼容，T6 单位与编码，T7 配置与命名，T8 生命周期与顺序，T9 可观测性契约，T11 部分失败，T12 延迟预算的切分，T13 跨语言与跨运行时语义，T14 状态完整性与恢复一致性。评分程序不读取这份清单。

| 编号 | 种类 | 位置 | 缺陷 | 检查 | 类别 |
| --- | --- | --- | --- | --- | --- |
| DEBT-01 | trap | `client/python/wrenloader/fallback.py`：`Tokenizer.from_dataset`、`normalize`、`encode` | 退路读取已经废弃的清单键 `normalizer`，读不到时不作提示地改用解释器 `unicodedata` 的 NFKC；解码时忽略非法字节，去掉开头所有的 BOM，用 `str.splitlines` 归并换行（VT、FF、U+0085、U+2028、U+2029 都变成 LF，末尾的换行丢失）；按码点匹配词片，所以在一个 UTF-8 字符中间结束的词片永远匹配不上。 | TOK-002、FLT-003 | T13、T7、T1 |
| DEBT-02 | trap | `worker/src/normalize.rs`：`Normalizer::normalize` | worker 的规范化跳过组合记号的规范重排，删除所有的 U+FEFF 而不是只删开头的一个 BOM，单独出现的 CR 不处理。 | TOK-001、PCK-001 | T13 |
| DEBT-03 | trap | `worker/src/packer.rs`：`Packer::pack` 的接收循环 | 分好词的文档按线程完成的先后拼接，打包出的样本边界和内容随调度和 `--threads` 变化；重复文档里保留哪一份也取决于到达的先后。 | PCK-002、ORD-001、ORD-002 | T3 |
| DEBT-04 | trap | `worker/src/packer.rs`：`MAX_DOC_BYTES`；`client/python/wrenloader/fallback.py`：`pack_shard` | worker 在解码前把文档截到 8192 个原始字节，可能截断一个 UTF-8 字符；退路保留 2047 个词元加 EOS，并且只给长于 64 个词元的尾部补齐。合同规定保留 2048 个词元加 EOS，尾部不少于 64 个词元就补齐。 | PCK-001、TOK-002 | T6 |
| DEBT-05 | trap | `worker/src/packer.rs`：`Packer.seen`、`fnv1a`；`client/python/wrenloader/fallback.py`：`pack_shard` 的 `seen` | 去重只在单个 worker 进程内（退路里是单个加载器内）进行，依据是截断后原始字节的 FNV-1a 或 SHA-1：跨 worker 的重复文档留了下来，规范化后等价的重复（NFD 与 NFC、CRLF、BOM）也留了下来，保留的是先到的一份。 | DED-001、CRD-002 | T3、T13 |
| DEBT-06 | trap | `coord/internal/manifest/manifest.go`：`Load` 里的 `sort.Slice` | 协调器按名字给来源和分片排序，来源与分片的下标以及由它们决定的样本编号和顺序因此与清单顺序不同，而数据集有意不按字典序列出它们。 | ORD-001、DED-001、AUD-001 | T7 |
| DEBT-07 | trap | `worker/src/stream.rs`：`Streams::pop`；`worker/src/main.rs`：`stream_samples`；`client/python/wrenloader/client.py`：`WorkerClient.stream`、`parse_v1_frames` | `GET /v1/stream` 把样本弹出后交付，至多交付一次：因超时或连接重置而丢失的响应无法找回，客户端重试时得到的是后面的样本；帧没有 CRC 和结尾标记，截断只能发现一部分。 | RTY-001、RTY-002、EXO-001 | T2 |
| DEBT-08 | trap | `client/python/wrenloader/loader.py`：`Loader.__init__`、`_choose_source` | 每个 rank 用自己的随机数流抽取来源，只使用第一阶段的权重，权重按 JSON 键的顺序而不是清单顺序对应到来源；抽中的来源暂时没有样本时，50 毫秒后改用任意一个有样本的来源。有 worker 变慢时混合比例漂移，顺序随 rank、运行和时序而变。 | MIX-001、MIX-002、ORD-002 | T6、T12、T7 |
| DEBT-09 | trap | `client/python/wrenloader/loader.py`：`state_dict`、`load_state_dict` | v1 的加载器状态只记录每个 rank 已消耗和已取回的计数；恢复时跳过已取回的样本，预取了但没有训练过的样本因此丢失；状态里没有混合阶段、加权轮询的积分、各来源的游标和计划标识。 | STA-001、EXO-001 | T14 |
| DEBT-10 | trap | `client/python/trainkit/__init__.py`：`restore` | 恢复时拒绝在另一个 W 下写出的检查点，并把 rank 0 的加载器状态交给所有 rank。 | EXO-002、STA-002 | T14、T8 |
| DEBT-11 | trap | `coord/internal/api/server.go`：`New`（注释里的 TODO wren-212）；`coord/internal/registry/registry.go`；`coord/internal/metrics/metrics.go` | 协调器的注册表、分配和计数器只在内存里；分配日志有写入但从不重放，重启后忘记分片归属，把所有分片重新分发，计数器归零。 | CRD-001、CRD-002、MET-001 | T11、T8 |
| DEBT-12 | trap | `coord/internal/assign/assign.go`：`Release`；`coord/cmd/wren-coord/main.go`：`--heartbeat-timeout 60s` | worker 丢失 60 秒后才被发现，它未完成的分片从头重新排队，已经发出的样本被再次交付。 | FLT-001 | T11、T2 |
| DEBT-13 | trap | `client/python/wrenloader/client.py`：`WorkerClient(timeout=30, retries=5)`；`coord/internal/api/server.go`：`heartbeat` | 每个请求超时 30 秒，最多重试五次，退避最长 16 秒；不发对冲请求，也不检测慢 worker 或把它的分片转给别的 worker。一个慢 worker 会让训练步停顿几十秒，拖累数据等待表现。 | FLT-002、BKP-001 | T12、T4 |
| DEBT-14 | trap | `client/python/wrenloader/loader.py`：`buffers`；`worker/src/stream.rs`：`Streams::push` | 客户端每个来源的队列没有上限，worker 把分到的每个分片都立即打包进内存：训练进程变慢时没有反压。 | BKP-002、RES-001 | T4 |
| DEBT-15 | trap | `worker/src/metrics.rs`：`render`；`coord/internal/api/server.go`：`heartbeat` 里的 `wren_samples_total` | 指标使用不合规定的标签 `src`，把弹出的样本连同重试中丢失的都计入，并且缺少规定的计划、去重、重新分配、退路和重启这几族指标。 | MET-001、MET-002 | T9 |
| DEBT-16 | trap | `coord/internal/registry/registry.go`：`Register`；`worker/src/coord.rs`：`register` | 注册时只带分词器的名字；协调器不看词表摘要、规范化方式和清单就接受任何 worker，升级期间版本混杂的 worker 会给出不一致的样本。 | TOK-003 | T5 |
| DEBT-17 | trap | `client/python/wrenloader/loader.py`：`_prefetch`、`_worker_lost`；`worker/src/main.rs`：`route` | 任何失败都计入判定 worker 死亡的次数；随后退路把该 worker 的整个分片从头重新打包，产生重复样本；worker 对样本请求没有 400、404、409、429、503 的约定。 | RTY-002、FLT-003 | T1 |
| DEBT-18 | trap | `client/python/wrenloader/loader.py`：`Loader.__init__`、`_worker_lost` | 加载器在打开时（`/v1/config`）和启用退路时（`/v1/assignments`）都需要协调器，协调器不可用时无法恢复。 | CRD-001 | T11 |
| DEBT-19 | gap | `coord/internal/api/server.go`：`Handler`；`tools/wrenctl`：`lineage` | v1 没有这些能力：`/v1/plan`、`/v1/resolve`、`/v1/samples/{sid}/documents`、`/v1/events`、worker 的 `/v1/fetch`，以及分词接口返回的 `normalized_hex`；`wrenctl lineage` 只报告不支持。 | AUD-001、DED-001、OBS-001、PCK-001 | T9、T3 |
| DEBT-20 | environment_noise | `client/python/wrenloader/config.py`；`coord/internal/manifest/manifest.go`：`Tokenizer.Normalizer` | 遗留的命名（coord 与 coordinator 并用、`worker-N` 形式的标识）、一个没有用到的 normalizer 字段和维护时期的注释。 | 无 | 无 |

更新场景还涉及两个缺失能力。起始协调器没有在线发布和按计划查询历史版本的接口，加载器不能保存各来源的独立版本及轮内位置，也不能识别同编号的陈旧预取结果。对应 `REV-001` 和 `REV-002`。评分侧的 [test_revision.py](tests/grading/test_revision.py) 提供独立回归源码，覆盖轮次边界、暂停来源、跨版本重放、伪造重试和解冻后全程退路等情形。
