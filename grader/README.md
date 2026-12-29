# 评分入口

本目录提供 25 道题的主机端工具。[`grade`](grade) 按本地标签或显式提供的 `--image` 启动评分镜像。[`summarize`](summarize) 从成绩和收据汇总排名分、原始得分率和严格通过率。[`rubric-v1.csv`](rubric-v1.csv) 列出原始检查项的配分。[排名配分表](weights-v1.csv)列出各题各能力组的单项总分和整组通过分。

仓库已包含[构建依赖](../tools/README.md#共用源码)，浅克隆即可构建。运行镜像和汇总成绩无需 Git 历史。评分时保留题目的 `task.toml`、`tests/test.sh` 以及 F1/F2 和 S/X 的 `tests/performance.json`。汇总时请保留 `grader/` 下的 `paired_scoring.py`、`binary_scoring.py`、`verified_failure.py` 和 `rubric-v1.csv`，使用分项加权排名时还需要 `weighted_scoring.py` 和 `weights-v1.csv`。汇总还会读取对应的 `tests/profile.json`，X3 会用到矩阵配置和检查清单。建议保留各题的 `tests/` 目录。

题号在数据里一律大写（`S14`、`F1-D2`），只有目录名小写（`tasks/s14`、`tasks/f1-d2`）。命令行上的 `--task` 两种写法都接受。

## 一次评分由哪些部分组成

一次评分在一台主机上完成。镜像内的路径以 `/opt/infracraftbench/repo/` 为根目录。已发布镜像的摘要登记在各题 `task.toml` 的 `[grader]` 表里。

| 部分 | 位置 | 做什么 |
| --- | --- | --- |
| `grade` | `grader/grade`，在主机上运行 | 核对本地评分镜像，按评分所需的挂载和权限启动评分容器，把退出码归并成 0、1、2 |
| 评分镜像 | 配方见 [tools/image](../tools/image/) | 固定评分程序的运行环境：Ubuntu 22.04、CPython 3.10.12、Docker 客户端和常用系统工具，外加一份仓库检出（在镜像的 `/opt/infracraftbench/repo`）。入口脚本把检出复制到输出目录旁边，再以调用者的用户身份运行 `launch` |
| `launch`（启动器） | 镜像内的 `shared/grader/launch` | 读 `tasks/<题号小写>/tests/release.json`，按 digest 拉取该题的镜像并核对镜像 ID，绑定适配器要用的本地标签，把资产镜像解包到输出目录旁边，然后启动监督程序 |
| 监督程序 | 镜像内的 `shared/grader/supervisor/`，`python3 -m supervisor` | 对评分所用的源文件做摘要，启动适配器，全程记录本次运行的容器事件和镜像 ID，核对适配器的结论与实际观测是否一致，写出 `result.json` 和收据 |
| 适配器 | `tasks/<题号小写>/tests/run` | 这道题自己的评分程序：构建提交，启动题目的容器，运行检查，写出自己的结论和证据 |
| 题目的容器 | 由适配器通过主机的 Docker 启动 | 被测系统的各个角色（副本、训练进程、模拟设备、负载等） |

题目的容器和评分容器由同一个主机 Docker 引擎启动。评分容器以特权方式运行，共享主机的 PID、网络、IPC、UTS 和 cgroup 命名空间。它能访问 Docker 引擎、`/dev`、`/sys` 和 `/run`，并双向共享 `/tmp`、`/var/tmp`、输出目录的上级目录及额外挂载目录。仅在可信、独占且可重置的主机上运行经审阅的评分镜像。各题如何执行提交见[环境隔离检查](../docs/isolation.md)。

`grade` 为内核模块与头文件、Docker 根目录、`/etc/machine-id` 和提交目录请求只读挂载。若某条路径已在上述共享目录内，`grade` 会跳过该路径的单独挂载。请把提交放在共享目录之外，例如 `/srv/cb-inputs/<提交编号>`，单独为每次评分准备输出父目录。此处描述的是外层评分容器的挂载，各适配器会另外准备被测容器的文件系统。

监督程序这样启动适配器：

```text
<检出>/tasks/<题号小写>/tests/run --repo <检出> --out <新建的空目录> [--submission <提交>]
```

工作目录是检出的根目录。环境变量沿用调用者的，去掉模型凭据类变量，另外设置 `DOCKER_HOST`（本机 Docker 的 Unix socket）、`CB_DOCKER`（访问该 socket 的完整命令）和 `CB_SINGLE_HOST_RUN`（本次运行的 ID）。适配器启动的每个容器和网络都要带标签 `org.infracraftbench.run=<运行 ID>`，监督程序靠这个标签识别本次运行的事件，并在适配器结束后删除遗留的容器和网络。监督程序不为适配器设置 `PYTHONPATH`，适配器需要的导入路径由它自己设置。

配对时，监督程序清除外部传入的 `ICB_PAIR_*` 变量，向可信适配器提供本对专用的 `ICB_PAIR_SEED`、`ICB_PAIR_DIR` 及本侧 `ICB_PAIR_SIDE`（`submission` 或 `reference`）。同一对内的对应负载共用私有随机条件，F2-D3 还共用可信时钟校准。适配器不得将这些变量、私有种子或目录传给提交。收据只记录随机条件的摘要。

### 镜像清单

`tests/release.json` 由 `launch` 读取。`repository`、`platform`、`images` 和 `profile_sha256` 必填。启动器先核对 `tests/profile.json` 的摘要，再按 `images` 里每个镜像的 `manifest` 拉取并核对本地镜像 ID。

- 普通镜像默认用 `manifest` 作为预期镜像 ID。只有两者不同时才单独写 `image_id`。`tags` 指定的本地标签也要指向这个 ID。
- `archives` 指定需要执行 `docker image load` 的归档。归档里的镜像有自己的 `image_id`，与承载归档的资产镜像分别核对。
- `assets` 将解包后的路径传给适配器。`image_environment` 传递镜像引用，`environment` 直接设置环境变量。

F1-D2、F1-D3、F2-D2、F2-D3 的适配器会核对工具包根目录的 `manifest.sha256` 并保存清单作为证据。启动器解包这四题的工具包时省去重复校验。其他资产解包后如有该清单，仍由启动器核对。

### F1 负载发生器

构建 F1-D2、F1-D3 或 F1-D4 评分镜像时，[build-idload](../tools/image/build-idload) 在构建主机上用 **Go 1.27.3** 编译 `linux/amd64` 版 `idload`。可用 `GO` 指定该版本的可执行文件。已有本版二进制时，构建前把 `ICB_IDLOAD_BINARY` 设为它的绝对路径，可免去本地编译。两条路径都必须通过装配目录 `shared/f1-tools/idload.sha256` 固定的 SHA-256 校验，清单见[负载发生器补丁](../tools/image/patches/paired-idload.patch)。

运行时，适配器自动在独立工具目录中用新版 `idload` 替换旧工具包内的同名程序并核对摘要。原资产保留不变。F1-D2/D3 在输出目录的 `paired-tools.sha256` 保存实际工具摘要，F1-D4 写入 `tools.sha256`。直接运行已经构建好的评分镜像无需在主机安装 Go。F1-D5 另用本题的负载驱动。

### 本地检查的进程隔离

X2、S9、S8、S5、S13 和 X5 使用 [cb_sandbox.py](../tools/inputs/shared/grader/cb_sandbox.py) 启动独立的被测容器。适配器分别指定两侧挂载。启动器在被测容器内通过仅 root 可用的 Unix 套接字接收请求，以非特权 UID 启动程序，并在该容器的 PID 命名空间中处理信号。评分端保管判据、签名材料和结果目录。回环协议和共享工作区的范围见[逐题清单](../docs/isolation.md)。控制卷按次创建，容器退出时一并移除。

S18 由评分端编译并运行 FUSE 3 文件系统。主机需提供 `/dev/fuse`、支持 `openat2` 和 pidfd，并允许评分目录的挂载传播到 Docker 引擎。节点启动时核对挂载，挂载异常时依赖它的检查不通过。

## 二元评分与汇总

`binary-v3` 给每个计分项一个 PASS 或 FAIL，通过才得该项全部权重。`tests` 中所有项目都通过才算整题通过。每份作答每题保留一个完整输出目录，含隐藏的 `.bench/` 目录。汇总时只传提交结果，排除独立参考和待补测目录。

```bash
grader/summarize --ranking weighted-v2 /var/tmp/cb/results/*
```

汇总器先核对原始分表、题目配置、收据和配对证据，重算比较与原始分，再交给 [weighted_scoring.py](weighted_scoring.py) 按[排名配分表](weights-v1.csv)计算 `ranking_score`。每题的 `ranking_tests` 可用于复核单项、整组、独立性能和严格通过四部分。25 题齐全才有整套排名，缺题时请查看 `provisional.ranking_score`。省略 `--ranking` 可只汇总原始得分率 `mean_partial_score` 和严格通过率 `strict_pass_rate`。历史 `binary-v2` 成绩请使用原版汇总器复核。

## 同机参考与证据

- **独立参考。** 省略 `--submission` 时只验证参考答案及其证据，保留可用测量。单独运行成功不代表一次配对已完成。缺必要参考测量会使对应配对无效。
- **F1/F2。** 21 个 SLO 各自按硬性要求和用例证据取得比较资格。只要有一项合格，就运行一份完整参考。`checks` 保留硬性判定，`tests` 给出联合结论。一个 ID 的全部适用指标都达标才获得原有权重。F1-D5 的 W 负载按同序窗口联合判定，详见[评分规则](../docs/scoring.md)。
- **S/X。** 全部必过功能检查通过后才运行参考，性能作为 `perf:<ID>` 独立计分。未取得资格时性能状态为 `NOT_RUN`，性能分为零。F3 不使用正式性能配对。
- **比较。** 提交和参考在同一台独占主机和同一评分环境中先后运行。`tests/performance.json` 将每个指标映射到检查 ID（`check`）和方向（`direction`）。设提交值 C、参考值 R，`higher` 要求 `100 × C ≥ 95 × R`，`lower` 要求 `95 × C ≤ 100 × R`。提交缺必要值或数值无效，判该项 FAIL。`optional: true` 只有在参考侧提供事件未发生的明确证据时才免比。
- **补测。** 参考未通过硬性检查、必要测量缺失、配对条件或工作量不一致时重试参考一次。仍无效则保留收据，退出码为 2，该题待补测。每侧各有适配器超时预算，外部调度需为提交、参考及可能的一次参考重试预留时间。排查后应在新输出目录重新运行完整配对。
- **复核。** 运行结果和收据保留原始测量、适用性和运行身份。汇总器重新读取两侧的原生记录、选定参考的结果及其收据，核对摘要、主机、引擎、配对环境和运行顺序，再用 [paired_scoring.py](paired_scoring.py) 重算判定。仅调用适配器或仅保留外层分数无法复现配对。

## 怎样评分

各题用 `tests/test.sh` 调用 `grade`。入口默认使用本机标签 `infracraftbench-grader:<题号小写>`，需先[本地构建](../tools/README.md#构建和登记评分镜像)。若 `task.toml` 已登记本版镜像，可把 `[grader].image` 传给 `--image`。

```bash
export CB_DOCKER='sudo -n docker'
tools/image/build --worktree S14
tasks/s14/tests/test.sh --out /var/tmp/cb/s14-out
tasks/s14/tests/test.sh --out /var/tmp/cb/s14-mine --submission /srv/cb-inputs/my-s14
```

直接调用 `grade` 的写法是：

```text
grader/grade --task 题号 --out 目录 [--submission 目录] [--image 镜像] [--full] [--mount 目录]...
grader/grade --task 题号 --pull-only [--image 镜像] [--full]
```

| 参数或变量 | 含义 |
| --- | --- |
| `--out 目录` | 输出目录，必须尚不存在，且不能直接位于 `/` 下。结果是其中的 `result.json` |
| `--submission 目录` | 要评分的提交。省略时评题内的参考答案（由题目的起始代码加上 `solution/` 组成） |
| `--image 镜像` | 指定评分镜像。所有题目都会核对镜像的 `org.infracraftbench.grader.profile` 标签。镜像必须匹配题号并带有 `org.infracraftbench.grader.rubric=binary-v3`。F1/F2 和 S/X 题还须带有 `org.infracraftbench.grader.scoring=paired-v2`。核验后按镜像 ID 启动 |
| `--full` | 仅 X3 可用。默认 4 个场景使用种子 29。此选项用种子 13、29、71 各运行这 4 个场景，共 12 次，不恢复旧版已移除的场景 |
| `--mount 目录` | 额外按原路径挂载一个目录，可重复 |
| `--pull-only` | 准备评分镜像和题目镜像并核对镜像 ID，跳过评分 |
| `CB_DOCKER` | 访问本机 Docker 的命令，默认 `docker`，需要提权时写 `sudo -n docker` |
| 其他 `CB_*` 变量 | 原样传给评分程序；值是已存在的目录时，该目录按原路径挂载（须写解析后的真实路径）。模型凭据类变量（`CB_API_KEY`、`CB_BASE_URL`、`CB_MODEL` 等）不传，评分用不到 |
| `CB_GRADE_TIMEOUT_S` | 监督程序给每次适配器调用的时限，默认 43200 秒（12 小时）。到时限时适配器收到 SIGTERM，120 秒内写出的已有结论照常计分。F1-D4 和 X3 在 `tests/release.json` 的 `environment` 中设为 72000 秒。调用者显式设置的值优先 |
| `CB_PYTHON` | 评分镜像里，启动器和监督程序总是用镜像的 `python3` 运行，不读这个变量；它和其他 `CB_*` 变量一样传给适配器，目前只有 S19 的适配器读取它。 |

提交评分退出码 **0** 为 PASS，**1** 为 FAIL，两者都有 `result.json` 和分数。**2** 表示没有有效提交成绩，可能是参数错误、Docker 出错、主机条件不足、评分中断或配对参考重试后仍无效。监督程序已写入收据时可从 `.bench/receipt.json` 查看原因。独立参考不计提交分，若自身验证无法完成也可返回 2。`--pull-only` 只返回 0 或 2。

每题用到的其他变量、评分时长和并发设置见该题的 `tasks/<题号小写>/README.md`。

## 主机需要提供什么

- Linux x86-64，bash、awk 和 coreutils。主机上不需要 Python、sudo 规则或其他工具，评分程序的依赖都在评分镜像里。
- 本机的 Docker Engine（rootful），监督程序只接受本机的 Unix socket，socket 须在 `/run` 下可见（`/var/run/docker.sock`）。调用者要能用 `CB_DOCKER` 给出的命令启动特权容器。
- 发布记录使用 Docker Engine 29 的 containerd 镜像存储。引擎报告的镜像 ID 与预期值不一致时，启动器以 2 退出。
- 能访问 `docker.io`。镜像仓库是 `docker.io/congraaa/infracraftbench`，可以匿名拉取。
- 限制外网访问时请先核对题目的构建依赖。S9 每次评分都要通过 [build-idfs](../tasks/s9/tests/build-idfs) 访问 `proxy.golang.org` 获取 Go 模块，即使已拉取发布镜像也如此。从源码构建 S2、S18、S20 评分镜像时还需要访问 Ubuntu 软件包源。
- 输出目录的上级目录要有足够空间：评分期间那里除了输出目录，还有检出的副本（`.cb-grader.*`）和解包的资产（`cb-assets-*`），正常结束时后两者会被删除。
- 各题对 CPU、内存、磁盘和内核的要求不同，写在该题 `task.toml` 的 `[verifier.host]` 表和 README 里。

配对参考运行时会在本次输出目录内创建临时子目录。适配器使用 Unix 套接字时，绝对路径长度限制也适用于该目录，请为两侧都预留空间，例如选择 `/var/tmp/cb/f2d2-run` 这样的短输出路径。

一次评分独占一台主机，主机上不要同时有别的评分或其他负载。监督程序会把运行期间主机上其他容器的变化记进收据，下文的手工清理命令也不区分是哪一次评分留下的容器。

## 中断一次评分

向 `grade` 发 SIGTERM，或者执行 `docker stop cb-grader-<题号小写>-<grade 的进程号>`（评分容器也可以用 `docker ps --filter label=org.infracraftbench.grader=<题号大写>` 找到）。在前台运行的 `grade` 也响应 SIGINT 和 SIGHUP；由脚本用 `&` 放到后台的 `grade` 忽略 SIGINT，用 nohup 启动的忽略 SIGHUP，因为 shell 不能捕获启动时已被忽略的信号。停止请求沿着入口脚本、启动器、监督程序一路传到适配器：监督程序先让适配器自己清理，逾时则终止它的整个进程组，然后删除本次运行遗留的容器和网络；启动器删除解包的资产；入口脚本卸载输出目录下遗留的挂载并删除检出的副本。整个过程可能需要几分钟，`grade` 以 2 结束。

强制终止进程或主机异常中断时，容器、网络、挂载和暂存目录可能残留。先确认主机上所有评分都已停止，再核对以下清理命令中的路径和标签。

```bash
docker ps -aq --filter label=org.infracraftbench.run | xargs -r docker rm -f
docker ps -aq --filter label=org.infracraftbench.role=release-asset-import | xargs -r docker rm -f
docker network ls -q --filter label=org.infracraftbench.run | xargs -r docker network rm
# 卸载输出目录和检出的副本下面遗留的挂载，层级深的在前
awk -v out=输出目录 -v stage=输出目录的上级目录/.cb-grader. \
    'index($5, out "/") == 1 || index($5, stage) == 1 { print $5 }' /proc/self/mountinfo \
    | sort -r | xargs -r -n 1 sudo umount
rm -rf --one-file-system 输出目录的上级目录/.cb-grader.* 输出目录的上级目录/cb-assets-* 输出目录的上级目录/.*.bench-*
```

前三条命令会删除本机所有带这些标签的容器和网络，同一台主机上有另一次评分在运行时不要执行。`rm` 带 `--one-file-system`：下面还挂着别的文件系统的目录会被跳过并报错，挂载里的内容不会被删掉。个别适配器在别处另建暂存目录，中断后同样要手工删除，位置见该题的 README。

## 结果和收据

有效提交的输出目录通常包含以下文件。

| 文件 | 内容 |
| --- | --- |
| `result.json` | 本次评分的结论，由监督程序写出 |
| `.bench/receipt.json` | 收据：监督程序自己观测到的事实 |
| `.bench/native-result.json` | 适配器写出的原始结论和测量 |
| `.bench/reference/` | 已执行配对的参考证据，包含 `result.json` 和内层 `.bench/receipt.json`、`.bench/native-result.json` 等 |
| `.bench/reference-first/` | 发生重试时保留的首次参考记录，早期失败可能没有结果文件 |
| `.bench/source-inputs.json` | 评分所用源文件的清单，逐个文件给出 SHA-256 和可执行位 |
| `.bench/driver.log` | 适配器的标准输出和标准错误 |
| `.bench/docker-events.*.jsonl`、`.bench/docker-image-observations.json` | 本次运行的容器事件，以及各容器镜像 ID 的确认过程 |
| 其余文件 | 适配器写的证据，各题不同 |

`result.json` 的主要字段如下。

| 字段 | 含义 |
| --- | --- |
| `task`、`profile`、`seeds` | 题号、配置版本和种子，取自 `profile.json` |
| `status` | `PASS` 或 `FAIL`。只评参考答案时还可能是 `INCONCLUSIVE`，表示评分程序发现自身问题 |
| `success` | `true`、`false`，或在 `INCONCLUSIVE` 时为 `null` |
| `tests`、`score` | 逐项 ID、权重和最终 PASS/FAIL，以及 0 到 100 的原始总分。F1/F2 的 SLO 已包含同机判定 |
| `partial_score`、`base_points`、`group_scores` | 提交部分得分（0 到 1）、百分制基础分和各能力组通过数、分值、失败 ID |
| `performance_score`、`performance_score_status`、`performance_points`、`performance_by_check` | 独立性能通过比例、计分状态、独立贡献及每个适用检查的 0 或 1。F1/F2 有合格项时为 `INLINE`，分值已计入 `base_points`，独立比例为 `null`、贡献为 0 |
| `performance` | 配对策略 `strategy`、资格清单 `eligible`、总体状态 `status`、逐指标 `metrics` 和逐 ID 结论 `owners`。发生配对时记录 `attempts` 和选定参考的路径、运行 ID 与摘要 |
| `performance_metrics`、`performance_workloads` | 适配器原始测量及 F1/F2 按完整检查 ID 保存的工作量 SHA-256 |
| `performance_windows` | F1-D5 三个 W 窗口，逐窗包含 `w_put_ops_s`、`w_put_p99_ms`、`errors`。`performance.windows` 给出同序配对判定 |
| `performance_exemptions` | 可选事件未发生时，由参考侧可信适配器填写指标名到非空原因字符串的映射。该指标同时不得有测量值 |
| `rubric_version`、`rubric_sha256`、`performance_policy_sha256` | 配分版本、配分表摘要和同机性能规则摘要（F3 为 `null`） |
| `complete`、`score_valid` | 是否完成全部计分项判定、分数是否有效，提交的结果里恒为 `true`。实际采集覆盖另见 `coverage_attested` |
| `verified_failure` | 可选的独立失败证据，保留原因及路径 |
| `checks` | 逐项检查：`id`、`gate`（是否必过）、`status`，以及适配器给出的观测 |
| `errors` | 有效提交结果中的全局错误会使所有测试记 FAIL。配对参考失效进入补测流程 |
| `warnings` | 其他异常，例如残留容器、覆盖缺口和适配器自己报告的错误。本身不影响分数 |
| `run_id` | 本次运行的 ID，形如 `single-host-<题号小写>-<32 位十六进制>` |
| `profile_sha256`、`source_inputs_sha256` | `profile.json` 的摘要，和源文件清单的摘要 |
| `image_ids` | 本次运行实际启动过的容器所用镜像的 ID |
| `coverage_attested` | 适配器的证据是否证明了配置声明的全部角色、种子和用例确实执行过 |
| `evidence`、`receipt`、`receipt_sha256` | 证据文件列表，收据的路径和摘要 |

`.bench/receipt.json` 还记录以下信息。

| 字段 | 含义 |
| --- | --- |
| `run_id`、`started`、`finished`、`source` | 运行 ID，起止时间（秒，带纳秒），评的是 `bundled-reference` 还是 `submission` |
| `strict_status` 及二元评分字段 | 最终严格结论，以及与 `result.json` 一致的部分得分、分组、性能明细、配分版本和摘要 |
| `host`、`engine` | 主机名、架构、内核，machine-id 和 boot_id 的摘要；Docker 的端点、版本和系统信息 |
| `pair_environment` | 配对私有随机条件和主机资源的摘要 `seed_sha256`、`resources_sha256` |
| `performance` | 配对结论与重试记录。补测时可查看 `attempts` 的失败原因 |
| `profile_sha256`、`source_inputs_sha256` | 同上 |
| `driver_exit` | 适配器的退出码；超时或被中断时为 `null` |
| `containers` | 本次运行的每个容器：角色标签、名称、镜像、各事件的时间、镜像 ID 及其确认方式 |
| `declared_roles`、`observed_roles` | 配置声明的角色，和实际启动过的容器的角色 |
| `coverage` | 角色、种子和用例的覆盖情况：哪些得到了证明，用的是哪些证据文件，还缺什么 |
| `adapter_leftovers`、`remaining` | 适配器结束时遗留的容器和网络，以及监督程序清理后仍然存在的 |
| `foreign_before`、`foreign_after`、`foreign_lifecycle_changes`、`foreign_inventory_changed` | 运行前后主机上不属于本次运行的容器和网络，及其间的变化 |
| `raw_evidence_sha256`、`supervisor_artifacts_sha256`、`native_result_sha256` | 证据文件、监督程序自己的文件和适配器原始结论的摘要 |
| `errors`、`warnings` | 与 `result.json` 相同 |

源文件清单覆盖四部分：整个 `tasks/<题号小写>/` 目录，监督程序自己的源文件，`profile.json` 的 `inputs` 列出的路径（题目目录之外、评分要读的文件），以及提交。评分前后核对清单。提交阶段输入变化会使整份提交失去有效证据，配对过程中输入发生变化时需重新评分。因此输出目录不能放在这些路径之内，题目目录里也不能有指向目录之外的符号链接。

源文件清单以评分镜像中实际装配的目录为准。当前[构建脚本](../tools/image/build)在 Docker 构建上下文中排除各题的 `task.toml` 和顶层 `README.md`，保留 `instruction.md`。任务配置和镜像登记在主机侧维护。复核运行输入时请对照输出目录的 `.bench/source-inputs.json` 和实际使用的镜像 ID。

监督程序怎样由适配器的观测得出每项测试的结果，见[计分规则](../docs/scoring.md#没有通过的测试)。适配器在接触提交之前发现主机不满足条件时，以退出码 3 结束且不写 `result.json`，监督程序核实没有启动过题目容器后停止评分。

## 维护

只修改主机端排名规则或排名配分时，运行离线检查，用原始成绩和收据重新汇总即可。修改镜像内的评分代码或原始配分表后，先运行[离线检查](../tools/README.md#单元测试)，再[构建并验证新镜像](../tools/README.md#构建和登记评分镜像)。已发布镜像中的评分逻辑和分值由镜像摘要固定。
