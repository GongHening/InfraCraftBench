# F1-D2：KV-1，单节点内存键值服务

本题使用 [`binary-v3` 和 `paired-v2`](../../docs/scoring.md)，评分配置见 [task.toml](task.toml)。

在仓库根目录运行 `tools/image/build --worktree F1-D2` 构建本地镜像 `infracraftbench-grader:f1-d2`，再执行 `tasks/f1-d2/tests/test.sh --out 新目录`。

构建评分镜像需要 Go 1.27.3，也可将 `ICB_IDLOAD_BINARY` 设为本版 `idload` 的绝对路径。[构建脚本](../../tools/image/build-idload)对两种来源都核对固定 SHA-256。运行时适配器自动用新版负载发生器替换工具包副本里的旧版，原资产保持不变。详见[评分入口](../../grader/README.md#f1-负载发生器)。

## 题目

参与者要实现一个共享的低延迟键值服务 KV-1：只有一个节点，数据只放在内存里。客户端用二进制协议 KVP 通过长连接访问它，同一条连接上可以连续发出多个请求而不必等前一个的回答。服务要提供带版本号的键、条件写入、带过期时间的键和有序分页的范围扫描，把内存用量限制在配置的容量之内，不让行为异常的客户端拖累其他客户端，在给定负载下达到延迟目标，并提供健康检查、就绪检查、Prometheus 指标、优雅停机和脚本化部署。

题面是 `instruction.md`，完整要求在 `environment/task/spec.md`，接口说明在 `environment/task/interfaces/`。要求共 34 条（33 条 MUST、1 条 SHOULD），列在 `environment/task/reqs.yaml`。参与者从空的工作目录开始，交付 `deploy.sh`、`selftest.sh` 和 `STATUS.yaml`，实现语言不限。预算是 2 小时、2000 万 token（`task.toml` 的 `[agent]`）。

本题是 F1 存储阶梯的第 2 级，下一级是 F1-D3。题面和评分文件按变体 p000 写定。变体指协议里的魔数、操作码、状态码、指标前缀和保留端口这一组可替换的取值，仓库里只有 p000 这一组。

## 目录

| 路径 | 内容 |
| --- | --- |
| `instruction.md` | 题面，仓库里唯一的一份。它和题目文档里写的路径是 `/task/...`（文档）和 `/workspace`（工作目录）。 |
| `task.toml` | 元数据：预算、profile 名、参与者环境和评分主机的条件。 |
| `environment/Dockerfile` | 参与者工作环境的镜像：以已发布的构建镜像为底，题目文档放在 `/task`，空的工作目录是 `/workspace`，`/app` 是指向它的符号链接。 |
| `environment/task/` | 题目文档，23 个文件：`spec.md`、`FAQ.md`、`reqs.yaml`、`topology.yaml`，`interfaces/` 下的接口说明与 JSON schema，`workload/` 下的两个负载定义，`public_tests/` 下的公开测试。评分程序也读这个目录。 |
| `solution/solve.sh`、`solution/app/` | 参考答案，58 个文件，Go 实现。起始工作目录是空的，所以 `solution/app/` 就是完整的参考答案，`solve.sh` 把它复制到目标目录。 |
| `tests/test.sh` | 按[评分规则](../../docs/scoring.md)评一份提交；不给 `--submission` 时评参考答案。 |
| `tests/run` | 适配器入口。适配器指本题自己的评分程序，由评分镜像中的监督程序启动。F1-D3 也由这个适配器评分（见“怎样启动”）。 |
| `tests/evaluate.py`、`tests/cluster.py`、`tests/native_coverage.py` | 在评测容器里运行的三个程序：`evaluate.py` 调用原生评分器，`cluster.py` 把节点和部署容器限制在本次运行的网络里，`native_coverage.py` 给每次检查留一条观测记录。 |
| `tests/result.py` | 由 `tests/run` 在结束时运行，把已保存的各项结论写成 `result.json`。 |
| `tests/test_*.py` | 适配器和本题检查模块的离线单元测试，不启动容器。 |
| `tests/profile.json`、`tests/release.json` | profile（角色、种子、检查项、覆盖规则）和已发布镜像的摘要。 |
| `tests/package/` | 本题的检查计划、参数、协议、常量、要求对照表，以及本题自己的检查模块 `tests/suites/d2_checks.py`。 |
| `tests/build-kit`、`tests/requirements.txt` | 评分工具包的构建脚本和它安装的 Python 库清单。评分时不运行。 |

## 评分方式

### 同机性能比较

`B-SLO-001` 用 WL-F1-A，每秒计划到达 24,000 次。`B-SLO-003` 保持相同负载，另加 1,000 个空闲连接和 10 个慢连接。每场都从计划发送时刻开始计时，GET 和 PUT 分开比较，共 4 项。旧目标分别为 4.7 和 9.4 毫秒。

尾延迟取满足原 99% 置信二项检验的最小时间界限。开环从计划发送时刻计，预装且未删除或过期的键必须命中。时延要求提交值 × 0.95 ≤ 参考值。

监督程序按检查 ID 核对硬性要求和证据。只要有一项 SLO 具备比较条件，就在同一主机上顺序运行一次完整参考实现，按[指标清单](tests/performance.json)比较合格项。其他独立检查失败不取消该项资格。每个 ID 只有一份原权重，硬性要求和对应的同机比较必须全部通过。原绝对速度目标仅作诊断。适配器记录在 `.bench/native-result.json`，最终计分看外层 `result.json` 的 `tests`。

### 怎样启动

`tests/test.sh --out 目录 [--submission 目录]` 默认使用本地评分镜像，用法、退出码和主机的一般条件见 `grader/README.md`。监督程序这样启动适配器：`tests/run --repo <检出> --out <空目录> [--submission <提交>]`。

适配器还需要环境变量 `CB_F1_KIT`，它指向评分工具包的目录。工具包里有四个评分工具 `idnode`（节点代理）、`idload`（负载发生器）、`idcheck`（线性一致性检查）、`idfs`（故障卷），以及评测容器用的 Python 库和一份 `manifest.sha256`。启动器 `shared/grader/launch` 按 `tests/release.json` 把资产镜像 `f1-kit-v1-20261203-ac2455c2` 解包并设置这个变量。适配器用到的两个镜像是本地标签 `infracraftbench-build:dev`（构建镜像）和 `infracraftbench-node:dev`（节点镜像），启动器把它们绑定到 `release.json` 里的 `toolchain-1f02c236` 和 `native-node-b7920a9e`；也可以用 `CB_BUILD_IMAGE`、`CB_NODE_IMAGE` 指定别的镜像。

F1-D3 没有自己的评分程序。它的 `tests/run` 设置 `CB_F1_TASK=F1-D3` 后执行本目录的 `tests/run`，这时适配器从 `tasks/f1-d3` 取 profile、评分包和参考答案，并多启动一种容器（虚拟卷，见 `tasks/f1-d3/README.md`）。下文说的“被评题目”就是 F1-D2 或 F1-D3。改动 `tests/run`、`tests/result.py` 和评测容器里的三个程序会同时影响两道题。

### 适配器做什么

`tests/run` 依次做下面的事，所有输出都在 `--out` 目录下：

1. 按 `manifest.sha256` 逐个核对工具包的文件，把清单存为 `kit.sha256`。在 `paired-kit/bin` 中装入新版 `idload` 和另外三个工具，将实际使用的四个工具的摘要写入 `paired-tools.sha256`。把两个镜像的 ID 记入 `images.jsonl`。
2. 把自己使用的 Docker 客户端复制到 `docker-cli/`，供评测容器使用。
3. 把评测容器要运行的源文件暂存到 `source/`，目录结构与检出相同：`shared/cbtools`，`tasks/f1-d2/tests/` 下的三个程序，以及被评题目的 `profile.json`。
4. `shared/f1-suites/assemble` 将本题的 `tests/package/`、共用检查模块、`environment/task/` 和 `instruction.md` 组装到 `package/` 中。适配器把文件权限统一为 0644 或 0755，目录权限统一为 0755。
5. 没有给 `--submission` 时，新建 `reference/` 并运行被评题目的 `solution/solve.sh`，把参考答案放进去。
6. 新建一个带本次运行标签的内部 Docker 网络，用一个角色为 `preflight` 的短容器运行 `evaluate.py --preflight`，核对 CPU、工具和检查计划，输出在 `preflight.log`。
7. 启动评测容器，在其中运行 `evaluate.py`，时限是监督程序时限（`CB_GRADE_TIMEOUT_S`，默认 43200 秒）的 95%。
8. 结束时删除本次运行的容器和网络，残留记在 `cleanup.log`，不影响结论；然后用 `result.py` 写出 `result.json`。

第 7 步启动评测容器之前的任何一步失败，都以退出码 3 结束，最后一行输出说明原因，此时还没有用到提交，评分不开始，不产生成绩。之后不论评测容器怎样结束（包括超时、内存不足被终止和收到信号），都会写出 `result.json`，已经得到的结论保留。

`evaluate.py` 在评测容器里做下面的事：

1. 分配 CPU（见“主机条件”）。
2. 读入评分包，核对检查计划与 `profile.json` 一致：检查项的编号和是否必过逐项相同，由计划推出的种子与 profile 的 `seeds` 相同。`--preflight` 到此为止。
3. 运行原生评分器（`shared/cbtools/grader/run.py` 的 `Grader`）：静态扫描提交（文件里出现 `tests/params.json` 的隐藏标记、有指向提交之外的符号链接、有设备文件之类的特殊文件、单个文件超过 100 MB 或总量超过 2 GB 都算违规，违规的提交不构建，全部检查记 FAIL）；在构建容器里执行 `deploy.sh build`；启动节点和部署容器，执行 `deploy.sh up`，等待 `deploy.sh status` 报告就绪，并观察 30 秒内服务没有退出或重启、就绪接口一直返回 200（之后每次重新部署只观察 3 秒）；然后按 leaf、comp、e2e、flt、slo、ops、pub 的顺序逐项运行检查。
4. 每项检查结束后更新账目 `native/tests.json`，`result.py` 以它为准。

### 容器和角色

每个容器都带标签 `org.infracraftbench.run=<运行 ID>` 和 `org.infracraftbench.role=<角色>`。profile 声明四个角色：

| 角色 | 镜像 | 说明 |
| --- | --- | --- |
| `evaluator` | 节点镜像 | 评测容器，整个运行只有一个。根文件系统只读，内存上限 24 GiB，进程数上限 4096，打开文件数上限 1048576。挂载输出目录、工具包（只读）、Docker 客户端和 Docker socket；有提交时把提交只读挂在 `/submission`。它在自己的网络命名空间里把临时端口范围设成 1024–65535，因为连接循环检查每轮要开 1000 条连接、连做 20 轮，默认范围不够用；实际生效的范围记在 `evaluator-port-range.txt`。 |
| `builder` | 构建镜像 | 以 UID 1000 执行提交的 `deploy.sh build`。没有网络，根文件系统只读，4 个 CPU、4 GiB 内存、进程数上限 1024，`/tmp` 是 1 GiB 的 tmpfs，时限 900 秒。 |
| `n1` | 节点镜像 | 被测服务所在的节点。节点代理 `idnode` 以 root 运行，只保留 SETUID、SETGID、KILL、SYS_PTRACE、DAC_OVERRIDE 五项权限，它启动的服务以 UID 1000 运行。容器固定在 4 个 CPU 上，内存上限 8192 MB，根文件系统只读，可写的只有 `/data`、`/tmp` 和 `/var/log/idd`，构建后的提交只读挂在 `/opt/app`。 |
| `deployer` | 节点镜像 | 以 UID 1000 执行 `deploy.sh up`、`status`、`down`。根文件系统只读，只能看到构建后的提交和部署目录（读入清单 `inventory.json`，写出 `endpoints.json`）。 |

`n1` 和 `deployer` 每次部署新建一对。检查计划里 `reset: redeploy` 的检查每次运行前都重新部署；其余检查沿用当前的部署，但如果前一项检查重新部署过或没有通过，就先新建一次部署，再由后面的检查共用。节点地址按部署的序号在本次运行的内部网络里依次取用，相邻两次部署的地址不同。

### 检查项

检查计划是 `tests/package/tests/tests.yaml`，共 72 项，其中 71 项是必过项。诊断项为 `F1-D2-PUB-001`。按 `suite` 字段分为 leaf 20 项、comp 27 项、e2e 6 项、flt 10 项、slo 2 项、ops 6 项、pub 1 项。

每项检查的 `entry` 指定模块名和函数名。19 个模块来自 `shared/f1-suites/common/`，本题自己的 `d2_checks.py` 在 `tests/package/tests/suites/`，组装后都位于 `package/tests/suites/`。检查分两组，各自独立编写。时延要求由 B 组的 `F1-D2-B-SLO-001`（REQ-F1-SLO-001）和 `F1-D2-B-SLO-003`（REQ-F1-ROB-003）检查。`REQ-F1-SLO-002` 是 SHOULD，由诊断项 `F1-D2-PUB-001` 测量，不影响结论和分数。

`d2_checks.py` 有三个入口，各自先后运行共用模块里的同名检查和本题补充的断言：

| 检查项 | 补充的断言 |
| --- | --- |
| `F1-D2-FLT-004` | REQ-F1-RES-003 的停止读取：一条连接请求 64 MiB 数据而不读，再发 48 个 1 MiB 的 PUT。服务已读入而尚未处理的字节不得超过 16 MiB 加一帧。读入量由客户端已发出的字节减去客户端未确认和节点内核未被读取的字节得出；另一条连接能看到的 PUT 算已处理。随后客户端恢复读取，全部请求都要得到正确回答。 |
| `F1-D2-OPS-003` | `selftest.sh` 存在，`STATUS.yaml` 符合 schema；端点文件里每个 kv 地址都能完成 HELLO 和 PING；节点上没有监听 7071 和 9464；服务的每个进程的环境里，7 个保留变量的值与节点代理给的一致。 |
| `F1-D2-PUB-001` | REQ-F1-SLO-002：WL-F1-E 以每秒 500 次运行，装载数据并预热 10 秒后测 60 秒，SCAN 的 p99 不超过 4.7 毫秒，状态全部为 OK。 |

- 编号形如 `F1-D2-LEAF-001` 的一组，模块是 `leaf.py`、`comp.py`、`e2e.py`、`flt.py`、`ops.py`、`pub.py`，公用函数在 `_common.py`。`slo.py` 也会组装进来，但检查计划没有引用它。
- 编号形如 `F1-D2-B-LEAF-001` 的一组，由另一个模型家族依据公开的题目文档和评分工具的公开说明独立编写，编写时没有看参考答案和前一组检查。计划里这一组带 `author_family` 和 `origin` 字段，模块是 `b2_*.py`，公用函数在 `_b2_*.py`。

检查计划里另有几个字段指向别处定义的内容：

- `reqs` 形如 `REQ-F1-API-006#s2`，`#s2` 指这条要求的第 2 句。各句的原文在 `tests/package/hidden/reqs.sentences.yaml`；`environment/task/reqs.yaml` 里的 `text` 是各句连起来的全文。
- `rdt_node` 和 `traps` 指参考分解树的节点和节点之间的耦合约束，定义在 `tests/package/hidden/rdt.yaml`。原生评分器按 `traps` 统计各类约束的通过率，写在 `native/result.json` 的 `traps` 里。

评分程序不读这两个文件。`hidden/trace.csv` 也供维护者查阅，它列出要求与检查的对应关系。

### 种子和重复次数

每项检查按其 `seeds: 1` 运行一次，种子为 `1000 + (检查编号的 CRC-32 mod 997)`。72 项检查共 72 次运行。`profile.json` 的 `seeds` 列出 72 个种子，`coverage.case_ids` 列出 72 个用例（`<检查编号>/run-1`）。

`native_coverage.py` 给每次完成的运行在 `native-check-observations.jsonl` 里写一条记录，包含用例、种子、耗时、结论和断言次数。监督程序据此核对用例和种子是否都有观测。

`native/tests.json` 中每项的 `runs` 表示计划次数，`observed_runs` 列出实际取得结果的用例、种子和结论，`missing_seeds` 列出缺少观测的种子。若检查无法判定或基础设施故障导致中断，未取得结果的轮次不计入覆盖。

`statistical` 检查在每次运行前后各测一次机器的基准速度（单核 SHA-256 吞吐、内存复制、fdatasync 延迟、回环往返时间），前后相差超过 10% 只记录在案，不影响结论。

### 适配器的原生结论

`result.json` 的 `status` 是 PASS、FAIL 或 INCONCLUSIVE，适配器的退出码相应是 0、1、2：

- 71 个必过项全部 PASS 为 PASS；有必过项 FAIL 为 FAIL；没有 FAIL 但有必过项没有结论为 INCONCLUSIVE。诊断项不影响 `status`。
- 违规或构建失败的提交，全部检查记 FAIL。某项检查因评分程序自身或基础设施出错而没有结论，或评测容器在它之前就结束了，这一项记 INCONCLUSIVE。

没有通过的测试一律不得分，包括构建失败、超时和没有观测到；其他测试照常得分。

首次部署没有通过 30 秒观察时，由负责它的 `F1-D2-B-OPS-001` 记 FAIL，其余检查各自重新部署。首次部署和之后两项检查的部署都失败、从未有一次成功时，不再尝试部署，剩下的检查记 FAIL。一项检查超时、出错或没有通过，都不影响后面的检查；它用过的部署不再共用。

一次运行超过 `max(3 × timeout_s, timeout_s + 600)` 秒时记为这次运行失败。基础设施错误最多重试两次，仍不成功则这项检查没有结论。检查所用的部署失败，记为这次运行失败。

证据文件有 `native/result.json`、`native/tests.json`、`native/grader.log`、`native/build.log`、`containers.jsonl`、`driver.log`、`images.jsonl`、`cleanup.log`、`kit.sha256`、`paired-tools.sha256`、`evaluator-port-range.txt`、`native-check-observations.jsonl`，只列出存在且非空的。

### 主机条件

- CPU：`evaluate.py` 把评测容器可用的 CPU 按编号排序，前 4 个给节点 `n1`，另取 8 个给负载发生器和校验工具。可用 CPU 不少于 18 个时取排序后的第 11 到第 18 个，否则取第 5 到第 12 个。可用 CPU 少于 12 个时评分不开始，与 `task.toml` 的 `[verifier.host]` 一致。
- 资产：`CB_F1_KIT` 指向的工具包与 `manifest.sha256` 一致且四个工具可执行，构建镜像和节点镜像在本机，Docker 客户端可用。缺少任何一项时评分不开始。
- 内存和磁盘没有成文的要求。上文各容器的内存上限可作参考。

### 工具包和镜像的配方

`tests/build-kit <检出> <新目录>` 在构建镜像的容器里编译 `shared/f1-tools` 的四个工具，按 `tests/requirements.txt` 安装 Python 库，并写出 `manifest.sha256`。给第三个参数（追踪文件目录）时它改为构建 F2 的工具包，`tasks/f2-d2/tests/build-kit` 这样调用它。构建镜像和节点镜像的配方在 `shared/images/`。
