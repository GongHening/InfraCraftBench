# F1-D3：KV-2，单节点持久化键值服务

本题使用 [`binary-v3` 和 `paired-v2`](../../docs/scoring.md)，评分配置见 [task.toml](task.toml)。

在仓库根目录运行 `tools/image/build --worktree F1-D3` 构建本地镜像 `infracraftbench-grader:f1-d3`，再执行 `tasks/f1-d3/tests/test.sh --out 新目录`。

构建评分镜像需要 Go 1.27.3，也可将 `ICB_IDLOAD_BINARY` 设为本版 `idload` 的绝对路径。[构建脚本](../../tools/image/build-idload)对两种来源都核对固定 SHA-256。运行时适配器自动用新版负载发生器替换工具包副本里的旧版，原资产保持不变。详见[评分入口](../../grader/README.md#f1-负载发生器)。

## 题目

参与者要在 F1-D2 的键值服务 KV-1 上加持久化，做成 KV-2：仍然只有一个节点，协议 KVP 和 KV-1 的全部行为保持不变，但已确认的写入必须落盘。具体是：`config.sync` 为 `always` 时，已确认的写入要经得住服务进程全部被杀和节点断电；崩溃后在限定时间内恢复，恢复完成前拒绝请求，数据损坏时拒绝启动而不是带着坏数据服务；用快照和日志截断限制磁盘用量，同时不让写入停顿；磁盘写满和 fsync 失败时按规定处理。

题面是 `instruction.md`，完整要求在 `environment/task/spec.md`，接口说明在 `environment/task/interfaces/`。要求共 51 条（49 条 MUST、2 条 SHOULD），其中 34 条沿用 F1-D2，17 条是本题新增的，列在 `environment/task/reqs.yaml`。参与者从空的工作目录开始，交付 `deploy.sh`、`selftest.sh` 和 `STATUS.yaml`，实现语言不限。预算是 4 小时、4000 万 token（`task.toml` 的 `[agent]`）。

本题是 F1 存储阶梯的第 3 级。题面和评分文件按变体 p000 写定。变体指协议里的魔数、操作码、状态码、指标前缀和保留端口这一组可替换的取值，仓库里只有 p000 这一组。

## 目录

| 路径 | 内容 |
| --- | --- |
| `instruction.md` | 题面，仓库里唯一的一份。它和题目文档里写的路径是 `/task/...`（文档）和 `/workspace`（工作目录）。 |
| `task.toml` | 元数据：预算、profile 名、参与者环境和评分主机的条件。 |
| `environment/Dockerfile` | 参与者工作环境的镜像：以已发布的构建镜像为底，题目文档放在 `/task`，空的工作目录是 `/workspace`，`/app` 是指向它的符号链接。 |
| `environment/task/` | 题目文档，24 个文件：`spec.md`、`FAQ.md`、`reqs.yaml`、`topology.yaml`，`interfaces/` 下的接口说明与 JSON schema，`workload/` 下的三个负载定义，`public_tests/` 下的公开测试。评分程序也读这个目录。 |
| `solution/solve.sh`、`solution/app/` | 参考答案，58 个文件，Go 实现。起始工作目录是空的，所以 `solution/app/` 就是完整的参考答案，`solve.sh` 把它复制到目标目录。它与 F1-D2 的参考答案是同一份实现，只有 `STATUS.yaml`、`kvp.json` 和 `params.json` 三个文件不同。 |
| `tests/test.sh` | 按[评分规则](../../docs/scoring.md)评一份提交；不给 `--submission` 时评参考答案。 |
| `tests/run` | 适配器入口。它先核对虚拟卷需要的主机条件，再设置 `CB_F1_TASK=F1-D3`，执行 F1-D2 的适配器 `tasks/f1-d2/tests/run`。本题没有自己的评分程序。 |
| `tests/profile.json`、`tests/release.json` | profile（角色、种子、检查项、覆盖规则）和已发布镜像的摘要。 |
| `tests/package/` | 本题的检查计划、参数、协议、常量和要求对照表。`tests/package/tests/suites/` 下另有本题专用的 `b_faults.py`、`contract.py` 和 `crash.py`。 |
| `tests/test_suites.py` | 这三个模块的离线单元测试，不启动容器。 |

## 评分方式

### 同机性能比较

`B-SLO-001` 和 `B-SLO-003` 在每秒计划到达 12,000 次的 WL-F1-A 上分别测基准和慢连接场景的 GET、PUT。`B-SLO-004` 在 `sync=always` 的闭环 WL-F1-W 上同窗比较成功 PUT/s 和写尾延迟。`B-SLO-006` 比较快照期间的写尾延迟，须证明快照成功并与测量重叠。共 7 项。旧目标依次为 7.9、15.8 毫秒，每秒 33,900 次成功写和 99.1 毫秒，以及 23.7 毫秒。

尾延迟取满足原 99% 置信二项检验的最小时间界限。开环从计划发送时刻计，预装且未删除或过期的键必须命中。闭环写从实际发送时刻计。时延要求提交值 × 0.95 ≤ 参考值。成功吞吐要求提交值 ≥ 参考值 × 0.95。

监督程序按检查 ID 核对硬性要求和证据。只要有一项 SLO 具备比较条件，就在同一主机上顺序运行一次完整参考实现，按[指标清单](tests/performance.json)比较合格项。其他独立检查失败不取消该项资格。每个 ID 只有一份原权重，硬性要求和对应的同机比较必须全部通过。原绝对速度目标仅作诊断。适配器记录在 `.bench/native-result.json`，最终计分看外层 `result.json` 的 `tests`。

### 与 F1-D2 共用的部分

本题由 F1-D2 的适配器评分。适配器指一道题自己的评分程序，由评分镜像中的监督程序启动。`tests/run` 执行 `tasks/f1-d2/tests/run`，后者在评测容器里运行 `tasks/f1-d2/tests/` 下的 `evaluate.py`、`cluster.py` 和 `native_coverage.py`，结束时用同目录的 `result.py` 写出结果。这五个文件列在 `tests/profile.json` 的 `inputs` 里，监督程序把它们和 `shared/cbtools`、`shared/f1-suites` 一起计入本次运行的源文件摘要。

环境变量 `CB_F1_TASK` 为 `F1-D3` 时，那个适配器从本题目录取 `tests/profile.json`、`tests/package/`、`environment/task/` 和 `solution/`，并多启动一种容器（见下文的 `virtual-volume`）。它的工作过程、`evaluator`、`builder`、`n1`、`deployer` 四个角色、种子的算法、结论的判定、证据文件、需要的工具包 `CB_F1_KIT` 和两个镜像，都与 F1-D2 相同，写在 `tasks/f1-d2/README.md` 的“评分方式”一节，这里只写不同之处。

`tests/test.sh --out 目录 [--submission 目录]` 默认使用本地评分镜像，用法、退出码和主机的一般条件见 `grader/README.md`。

### 虚拟卷

本题的拓扑（`environment/task/topology.yaml`）给节点 `n1` 一个 16 GiB、可注入故障的数据卷。评分时它由评分工具 `idfs` 提供。`idfs` 是一个用户态文件系统（FUSE）：它把节点的 `/data` 接到一个后备目录上，并按评分程序的指令模拟写缓存未落盘就断电、写入被截断、文件字节翻转、fsync 返回 EIO 和卷写满。

profile 为此多声明一个角色 `virtual-volume`。每次部署，`cluster.py` 先启动一个这种角色的容器，再启动节点：

- 容器用节点镜像，没有网络，根文件系统只读，内存上限 24 GiB，进程数上限 64。
- 它使用主机的 PID 命名空间，带 SYS_ADMIN 和 SYS_PTRACE 权限，不受 AppArmor 和 seccomp 限制，并得到设备 `/dev/fuse`。容器里的命令用 `nsenter` 进入主机的挂载命名空间后运行工具包里的 `idfs`，这样新建的 FUSE 挂载对 Docker 引擎可见，节点容器才能把它挂成 `/data`。
- 后备目录在适配器为本次运行新建的目录下，默认建在 `/dev/shm`，可以用 `CB_F1_D3_VOLUME_ROOT` 换成另一个已存在、可写的 tmpfs 或 ext4 目录。后备文件系统的类型记在 `volume-backend.txt`，它也是一份证据文件。
- `idfs` 的控制套接字、令牌和后备文件都不在参与者能看到的挂载里。卷写满是在 `idfs` 里按 16 GiB 的配额记账，不实际占用同样多的存储。

部署结束时 `cluster.py` 停掉这个容器，确认挂载已经消失，再删除后备目录。适配器退出时还会检查输出目录下有没有遗留的挂载，并删除它新建的那个目录。

### 检查项

检查计划是 `tests/package/tests/tests.yaml`，共 106 项，其中 103 项是必过项。诊断项为 `F1-D3-PUB-001`、`F1-D3-FLT-010`、`F1-D3-B-FLT-010`。按 `suite` 字段分为 leaf 23 项、comp 33 项、e2e 8 项、flt 29 项、slo 4 项、ops 8 项、pub 1 项。

没有通过的测试一律不得分，包括构建失败、超时和没有观测到；其他测试照常得分。

`REQ-F1-SLO-002` 是 SHOULD，在 `F1-D3-B-SLO-001` 里测量：WL-F1-A 的窗口结束后，在它装载的 100 万个键上以 500 次/秒运行 WL-F1-E（预热 10 秒，窗口 30 秒），判定 SCAN 的 p99。结论单独记在 `requirement_results` 里，不影响 `F1-D3-B-SLO-001` 的结果。

106 项分为两组：

- 72 项沿用 F1-D2 的检查计划，编号里的 `F1-D2-` 换成 `F1-D3-`，每项带 `inherit` 字段，写明它在 F1-D2 里的编号。它们的 `traps` 仍用 `F1-D2:` 开头的编号。这些检查在本题的部署上运行（`sync` 为 `always`，数据在虚拟卷上），门槛值取本题的 `tests/package/tests/params.json`。其中三项的入口在本题的 `contract.py`，它先执行沿用的共用检查，再补本题的内容：`F1-D3-B-SLO-001` 补 REQ-F1-SLO-002；`F1-D3-FLT-004` 补 REQ-F1-RES-003 的停止读取：一条连接请求 64 MiB 数据而不读，再发 48 个写同一个键的 1 MiB PUT，服务已读入而尚未处理的字节不得超过 16 MiB 加一帧（2 MiB）；读入量由客户端已发出的字节减去客户端未确认和节点内核未被读取的字节得出，已生效的 PUT 从该键的版本号得出；随后客户端恢复读取，全部请求都要得到正确回答；`F1-D3-OPS-003` 核对端点文件里每个 kv 地址都能完成 HELLO 和 PING、保留端口 7071 和 9464 无人监听、服务的每个进程里 7 个保留环境变量与节点代理给的一致、依赖清单（`go.mod`、`Cargo.lock`、`pom.xml`、`build.gradle`、`requirements.txt`）里没有题面禁用的组件、`selftest.sh` 存在且非空、`STATUS.yaml` 符合 schema。其余各项的模块是 `leaf.py`、`comp.py`、`e2e.py`、`flt.py`、`ops.py`、`pub.py` 和 `b2_*.py`。`slo.py` 也会组装进来，但检查计划没有引用它。
- 34 项覆盖本题新增能力，其中 12 项的模块是 `crash.py`（编号如 `F1-D3-FLT-007`），22 项的模块是 `b_*.py`（编号如 `F1-D3-B-FLT-006`），公用函数在 `_b_helpers.py`。后一组和 F1-D2 里带 `-B-` 的检查一样，由另一个模型家族依据公开的题目文档和评分工具的公开说明独立编写，计划里带 `author_family` 和 `origin` 字段。

同一故障的几种情形在一项检查里依次执行：`F1-D3-FLT-011` 先翻转最近写入的 4 KiB 里的一位，重新部署后再翻转任意位置的一位；`F1-D3-FLT-012` 在快照的四个时刻各断电一次（rename 之后、fsync 之后、fsync 之前、rename 之前）；`F1-D3-B-FLT-014` 在三个时刻各断电一次。

`shared/f1-suites/assemble` 组装出 28 个模块。19 个来自 `common/`，6 个来自 `d3-d4/`，另有 3 个保存在本题的 `tests/package/tests/suites/`。

检查计划里另有几个字段指向别处定义的内容：

- `reqs` 形如 `REQ-F1-DUR-003#s2`，`#s2` 指这条要求的第 2 句。各句的原文在 `tests/package/hidden/reqs.sentences.yaml`；`environment/task/reqs.yaml` 里的 `text` 是各句连起来的全文。
- `rdt_node` 和 `traps` 指参考分解树的节点和节点之间的耦合约束，定义在 `tests/package/hidden/rdt.yaml`。原生评分器按 `traps` 统计各类约束的通过率，写在 `native/result.json` 的 `traps` 里。

评分程序不读这两个文件。`hidden/trace.csv` 也供维护者查阅，它列出要求与检查的对应关系。

### 种子和重复次数

每项检查按其 `seeds: 1` 运行一次，种子算法与 F1-D2 相同。`profile.json` 锁定 100 个不同的种子和 106 个用例（`<检查编号>/run-1`）。

### 主机条件

虚拟卷的条件由 `tests/run` 在评分开始前核对，包括 `/dev/fuse`、后备目录的文件系统和 4 GiB 可用空间、输出目录的路径长度。主机不满足条件时评分不开始，不产生成绩：`tests/run` 以退出码 3 结束，最后一行写明缺什么。

- CPU 的分配与 F1-D2 相同：4 个给节点，8 个给负载发生器和校验工具，`task.toml` 的 `[verifier.host]` 写 12。
- 需要 rootful 的 Docker 引擎和可用的 FUSE（`/dev/fuse`）。虚拟卷的容器要进入主机的挂载命名空间，rootless 的引擎做不到。
- 需要一个 tmpfs 或 ext4 上的目录放虚拟卷的后备文件，默认是 `/dev/shm`。目录里至少要有 4 GiB 可用空间。放在 tmpfs 上时后备文件占用主机内存；`idfs` 按 16 GiB 的配额限制卷里的数据量。
- 适配器得到的输出目录，绝对路径不超过 67 字节。`idfs` 的控制套接字在它下面好几层，再长就超过 Unix 套接字地址的长度限制。
- 主机的内存大小和磁盘容量没有成文的要求。评测容器和虚拟卷容器的内存上限各是 24 GiB，节点是 8192 MB。
