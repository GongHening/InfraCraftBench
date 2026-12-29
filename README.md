# InfraCraftBench

**面向基础设施工程的 AI Agent 基准：评测递归分解、系统实现与跨模块集成能力。**

InfraCraftBench 覆盖分布式存储、AI 推理和分布式训练。每道题给出任务说明、接口合同和起始代码，agent 要实现或修复一个系统，交出可以部署的代码。评分程序在一台主机上用容器搭出题目要求的多节点环境，施加负载、注入故障，再按功能、性能、故障恢复和集成要求检查提交。

仓库按 [terminal-bench-2-1](https://github.com/harbor-framework/terminal-bench-2-1) 的方式组织：每题在 `tasks/` 下有独立目录。[`grader/`](grader/README.md) 提供统一评分入口和成绩汇总工具。

## 二元评分与同机性能比较

当前工作树使用 [binary-v3](docs/scoring.md) 计原始分，`weighted-v2` 计排名分。每个计分项只有 PASS 和 FAIL 两种结果，只有通过才获得该项的全部权重。所有计分项都通过才算整题通过。

F1、F2 的 21 项 SLO 按 `paired-v2` 与本题参考实现做同机比较。原有绝对速度目标保留作诊断，负载规模、正确性、协议期限及故障恢复要求继续生效。S/X 保留独立的 20 分同机性能分。F3 的训练吞吐只作诊断。

请使用同一版本的题面、解题环境、评分镜像和汇总程序。25 道题的 `task.toml` 均在 `[grader]` 表中列出 [Docker Hub](https://hub.docker.com/r/congraaa/infracraftbench/tags) 镜像摘要与构建信息。历史结果请用原版本汇总，旧回执无法补出新版配对证据。[上一版修复记录](docs/grader-fixes.md) · [历史版本](docs/releases/v1.0.0-rc.1.md)

### 用已发布的评分镜像试跑 S14

从仓库根目录执行以下命令。S14 需要独占的 Linux 主机，支持 x86-64-v3，至少有 12 个可用逻辑 CPU、12 GiB 空闲内存和 5 GiB 可写空间。主机需要 root 模式的 Docker，当前用户能直接运行 `docker` 时可省略第一行。

下面的命令从 `task.toml` 读取评分镜像的固定摘要，用 `--pull-only` 核对依赖，再运行参考答案。每次评分都需要一个尚不存在的输出目录。

```bash
export CB_DOCKER='sudo -n docker'
image=$(awk -F'"' '/^image[[:space:]]*=/ {print $2; exit}' tasks/s14/task.toml)
tasks/s14/tests/test.sh --image "$image" --pull-only
tasks/s14/tests/test.sh --image "$image" --out /var/tmp/cb/s14-reference
```

查看 `/var/tmp/cb/s14-reference/result.json` 中的 `status`。单独运行参考答案时，`partial_score` 为 `null`。评分自己的代码时，另传 `--submission` 指向提交目录。如需测试本地改动，先运行 `tools/image/build --worktree S14`，再省略 `--image "$image"`，脚本会使用本机的 `infracraftbench-grader:s14`。

## 题目

点击评分镜像一栏可查看该题的 `task.toml`。

共 25 道，分三种形式：阶梯题（F1–F3）按难度递进，要求按接口合同实现系统；场景题（S 系列）要求改造带缺陷的存量代码；综合题（X 系列）要求完成跨系统的集成。

| 题号 | 题目 | 方向 | 类型 | 智能体预算 | 评分配置 | 评分镜像 |
| --- | --- | --- | --- | --- | --- | --- |
| [F1-D2](tasks/f1-d2/) | KV-1 | 存储 | 阶梯题（难度 2） | 2 小时 | `single-host-v2-paired` | [`grader-f1-d2-d91eaeed`](tasks/f1-d2/task.toml) |
| [F1-D3](tasks/f1-d3/) | KV-2 | 存储 | 阶梯题（难度 3） | 4 小时 | `single-host-v3-paired` | [`grader-f1-d3-bc75410e`](tasks/f1-d3/task.toml) |
| [F1-D4](tasks/f1-d4/) | KV-3 | 存储 | 阶梯题（难度 4） | 8 小时 | `single-host-v3-paired` | [`grader-f1-d4-c1fc4635`](tasks/f1-d4/task.toml) |
| [F1-D5](tasks/f1-d5/) | KV-4: sharded durable storage and client SDKs | 存储 | 阶梯题（难度 5） | 16 小时 | `single-host-v7-split-history-paired` | [`grader-f1-d5-b7ae7281`](tasks/f1-d5/task.toml) |
| [F2-D2](tasks/f2-d2/) | INF-1 | 推理服务 | 阶梯题（难度 2） | 2 小时 | `single-host-v2-paired` | [`grader-f2-d2-13030c9c`](tasks/f2-d2/task.toml) |
| [F2-D3](tasks/f2-d3/) | INF-2 | 推理服务 | 阶梯题（难度 3） | 4 小时 | `single-host-v3-paired` | [`grader-f2-d3-c560d44d`](tasks/f2-d3/task.toml) |
| [F2-D4](tasks/f2-d4/) | INF-3 | 推理服务 | 阶梯题（难度 4） | 8 小时 | `single-host-v1.2-paired` | [`grader-f2-d4-81b28d5d`](tasks/f2-d4/task.toml) |
| [F3-D2](tasks/f3-d2/) | Single-node training runner | 训练 | 阶梯题（难度 2） | 2 小时 | `single-host-v3` | [`grader-f3-d2-c667cba4`](tasks/f3-d2/task.toml) |
| [F3-D3](tasks/f3-d3/) | Multi-node data-parallel training | 训练 | 阶梯题（难度 3） | 4 小时 | `single-host-v3.2` | [`grader-f3-d3-61f92487`](tasks/f3-d3/task.toml) |
| [S1](tasks/s1/) | Harborstone: slow disks without failed heartbeats | 存储 | 场景题（难度 5） | 16 小时 | `single-host-v4` | [`grader-s1-9f0e1b3b`](tasks/s1/task.toml) |
| [S5](tasks/s5/) | Tidewater: online migration from triple replication to erasure coding | 存储 | 场景题（难度 6） | 20 小时 | `single-host-v6` | [`grader-s5-6c83cfa1`](tasks/s5/task.toml) |
| [S8](tasks/s8/) | Lattice FS: incremental checkpoint publication and cross-shard rename | 存储 | 场景题（难度 6） | 20 小时 | `single-host-v1.3` | [`grader-s8-93e97908`](tasks/s8/task.toml) |
| [S9](tasks/s9/) | Bramble: model-weight distribution without a thundering herd | 存储 | 场景题（难度 5） | 16 小时 | `single-host-v4` | [`grader-s9-b6f8f4e9`](tasks/s9/task.toml) |
| [S2](tasks/s2/) | Cinder: retries outlive the traffic spike | 推理服务 | 场景题（难度 6） | 20 小时 | `single-host-v5` | [`grader-s2-d95bb300`](tasks/s2/task.toml) |
| [S11](tasks/s11/) | Fennel: retrofit prefill/decode disaggregation into a monolithic server | 推理服务 | 场景题（难度 6） | 20 小时 | `single-host-v3` | [`grader-s11-ed19c44b`](tasks/s11/task.toml) |
| [S12](tasks/s12/) | Juniper: hot-loading hundreds of LoRA adapters | 推理服务 | 场景题（难度 5） | 16 小时 | `single-host-v7` | [`grader-s12-acf03812`](tasks/s12/task.toml) |
| [S13](tasks/s13/) | Halyard: version skew during a rolling model upgrade | 推理服务 | 场景题（难度 5） | 16 小时 | `single-host-v4` | [`grader-s13-aac35eae`](tasks/s13/task.toml) |
| [S14](tasks/s14/) | Lanternfish: cross-tenant isolation of the prefix cache | 推理服务 | 场景题（难度 5） | 16 小时 | `single-host-v1.3` | [`grader-s14-7a284830`](tasks/s14/task.toml) |
| [S3](tasks/s3/) | Checkpoint pauses in a distributed training platform | 训练 | 场景题（难度 5） | 12 小时 | `juniper-single-host-v5` | [`grader-s3-4ad92ff9`](tasks/s3/task.toml) |
| [S18](tasks/s18/) | Osprey: sharded optimizer state and resharding checkpoints | 训练 | 场景题（难度 6） | 20 小时 | `single-host-v2.2` | [`grader-s18-7b1aff77`](tasks/s18/task.toml) |
| [S19](tasks/s19/) | Heron: pipeline-parallel hangs and activation memory | 训练 | 场景题（难度 6） | 20 小时 | `single-host-v6` | [`grader-s19-16231654`](tasks/s19/task.toml) |
| [S20](tasks/s20/) | Wren: an exactly-once, deterministic streaming data pipeline | 训练 | 场景题（难度 5） | 16 小时 | `single-host-v3` | [`grader-s20-ee34fe73`](tasks/s20/task.toml) |
| [X2](tasks/x2/) | Multi-tenant retrieval-augmented generation with verifiable freshness and deletion | 跨方向 | 综合题 | 48 小时 | `single-host-v3` | [`grader-x2-1246e229`](tasks/x2/task.toml) |
| [X3](tasks/x3/) | Online RL post-training loop with a rollout fleet and weight synchronization | 跨方向 | 综合题 | 48 小时 | `single-host-v7` | [`grader-x3-967ff298`](tasks/x3/task.toml) |
| [X5](tasks/x5/) | Two-region disaster recovery for an AI platform | 跨方向 | 综合题 | 48 小时 | `single-host-v1.8` | [`grader-x5-01a438d9`](tasks/x5/task.toml) |

“智能体预算”取自 `task.toml` 的 `[agent].timeout_sec`。同一文件还列出 token 预算和评分主机条件。

## 评分环境与验收范围

- [环境隔离检查](docs/isolation.md)逐题列出解题材料、提交执行位置和评分权限。正式评分请使用独占主机，解题端只接收题面和解题环境。
- 25 题都要求评分镜像支持 `binary-v3`。7 道 F1/F2、13 道 S 和 3 道 X 题另需 `paired-v2`。启动前会核对题号和评分版本。
- 本地构建 F1-D2、F1-D3、F1-D4 评分镜像需要 Go 1.27.3，或用 `ICB_IDLOAD_BINARY` 指向已有且 SHA-256 匹配的 `idload`。详情见[负载发生器](grader/README.md#f1-负载发生器)。
- [离线检查](tools/README.md#单元测试)覆盖材料一致性、评分逻辑和汇总。
- 评分镜像包含评分程序和参考答案。请将它保留在评分端。解题端的材料范围见[环境隔离检查](docs/isolation.md)。构建和登记方法见[评分指南](tools/README.md#构建和登记评分镜像)。

## 目录

| 路径 | 内容 |
| --- | --- |
| `tasks/<题号>/instruction.md` | 给 agent 的任务说明（英文）。其中的相对路径以 agent 的工作目录为起点 |
| `tasks/<题号>/task.toml` | 元数据：预算、当前评分配置、评分主机条件 |
| `tasks/<题号>/environment/` | agent 的工作环境：`Dockerfile`，以及起始代码 `app/`（镜像里是 `/app`）。按模板生成的阶梯题没有起始代码，这里放的是任务文档 `task/`（镜像里是 `/task`），agent 在 `/workspace` 里工作：F1-D2、F1-D3、F1-D4 的 `/workspace` 是空的，F2-D2、F2-D3、F2-D4 的里面预先放了 Go 模块目录 `vendor/`（取自资产镜像 `f2-vendor-30596c1c`） |
| `tasks/<题号>/solution/` | 参考答案：`app/` 是参考答案相对起始代码新增和改动的文件，`solve.sh` 把它们放到位 |
| `tasks/<题号>/tests/` | 评分：`test.sh` 是入口，其余是这道题的评分程序、评分配置 `profile.json` 和所用镜像的清单 `release.json` |
| `tasks/<题号>/README.md` | 维护者说明：评分方式、埋设的缺陷和参考实现 |
| [`grader/`](grader/README.md) | 主机端评分入口、成绩汇总和配分表 |
| [`tools/`](tools/README.md) | 镜像构建脚本、离线检查和回归测试 |
| [`LICENSE`](LICENSE) | 许可：默认 Apache-2.0，文档与任务文本 CC-BY-4.0，第三方材料保留各自的条款，范围见其中的 Part A |
| [`PROVENANCE.yaml`](PROVENANCE.yaml) | 第三方材料与数据的来源、版本、哈希和修改记录 |

评分所需的启动器、监督程序、共用库和模拟加速器随镜像提供。题目文档与来源记录中的 `shared/` 路径指向[共用源码](tools/inputs/shared/)。构建时还会应用[公共代码补丁](tools/image/patches/)。运行已有镜像和汇总不需要取回这些源码。

题号在目录名里用小写（`tasks/f1-d2`、`tasks/s14`），在评分配置、结果和收据里用大写（`F1-D2`、`S14`）。

## 评分

提交的 `result.json` 中，`tests` 列出计分项、权重和二元结果。`score` 是通过权重占总权重的百分比，`partial_score` 保留 0 到 1 的比例，`success` 表示是否全部通过。详见[评分规则](docs/scoring.md)和[原始配分表](grader/rubric-v1.csv)。

| 题型 | 何时运行同机参考实现 | 原始配分 |
| --- | --- | --- |
| F1、F2 | 至少一个 SLO 检查通过自身的硬性要求。只比较满足条件的检查 | 100 分按能力组分配。速度与正确性共同决定原检查是否得分 |
| F3 | 无需配对 | 100 分按能力组分配 |
| S、X | 全部必过功能项通过 | 功能 80 分，另按适用的 `perf:<ID>` 平分 20 分 |

每次配对先运行提交，再在同一主机上按相同配置运行一份完整参考。吞吐等越大越好的指标要求提交值 ≥ 0.95 × 参考值，耗时等越小越好的指标要求 0.95 × 提交值 ≤ 参考值。每个检查所含指标及方向见本题 `tests/performance.json`。参考无效时重试一次，仍无效则该题待补测。

每份提交每题保留一个完整输出目录，包括 `.bench/` 下的收据和配对证据。用 `grader/summarize --ranking weighted-v2 /var/tmp/cb/results/*` 复核并汇总整套和 F、S、X 分组成绩。`ranking_score` 按[排名配分表](grader/weights-v1.csv)累计单项、整组通过、独立性能和严格通过分，再对 25 题取等权平均。省略 `--ranking` 只汇总原始得分率和严格通过率。该命令需要 Python 3.10 或更新版本。只有 25 题都有有效成绩时才进入整套排名。

在仓库根目录使用 S14 登记的评分镜像评测参考答案或自己的提交。

```bash
image=$(awk -F'"' '/^image[[:space:]]*=/ {print $2; exit}' tasks/s14/task.toml)
# 评题内的参考答案
CB_DOCKER='sudo -n docker' tasks/s14/tests/test.sh --image "$image" --out /var/tmp/cb/s14-reference-run
# 评一份提交：agent 结束工作后其工作目录的内容
CB_DOCKER='sudo -n docker' tasks/s14/tests/test.sh --image "$image" --out /var/tmp/cb/s14-mine --submission /srv/cb-inputs/my-s14
```

提交评分正常结束后，输出目录里的 `result.json` 给出判定和分数。退出码 0 表示 PASS，1 表示 FAIL。退出码 2 表示没有有效成绩，例如主机条件不足、评分中断或配对参考重试后仍无效。单独运行参考答案只验证参考实现。

参数与环境变量、主机需要提供什么、怎样中断和事后清理、结果与收据的字段、怎样构建和登记评分镜像，见 [grader/README.md](grader/README.md)。每道题另外需要的主机条件、变量和资源限制见该题的 README 与 `task.toml`。

## 开放材料与污染

参考答案、评分程序、评测参数和固定种子随源码一起提供，供维护者和复现者审阅。正式评测时只向 agent 提供本题的 `instruction.md` 和 `environment/` 构建的解题环境。请勿向 agent 提供完整检出、评分材料或参考答案。**解释成绩时应披露被测方是否接触过题面、评分代码或参考答案。** 已接触这些材料的成绩不能作为独立解题能力的证据。

- 每道题的 `instruction.md` 以及起始代码和任务文档里的大多数文件带公开 canary（前缀 `INFRACRAFTBENCH-CANARY`，见[示例](tasks/s14/instruction.md)），便于构建训练语料的人按文件排除；不带的有多数 JSON 文件、多数题的 `STATUS.yaml`，以及 F1、F2 模板题 `task/public_tests/` 和 `task/workload/` 下的一部分文件等。**请勿把任务文本、测试和参考答案用于模型训练**；这是非约束性请求，不改变许可条件。
- 公开的评分配置列出固定用例种子。部分题目还为每对运行生成独立的私有随机条件，同一对内的对应负载共用。题目中所说的隐藏测试指解题时不提供给 agent 的测试。不得读取评分材料或针对特定种子、请求、故障时刻写特殊逻辑。

## 贡献

欢迎通过 [Issues](https://github.com/GongHening/InfraCraftBench/issues) 报告问题，或提交 Pull Request。修改题目材料时要遵守的规则见 [CONTRIBUTING.md](CONTRIBUTING.md)。
