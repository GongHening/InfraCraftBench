# F2-D2：INF-1，单台加速器上的 OpenAI 兼容推理服务

本题使用 [`binary-v3` 和 `paired-v2`](../../docs/scoring.md)，评分配置见 [task.toml](task.toml)。

## 题目

参与者要实现推理服务 INF-1：公司内部团队用 OpenAI Chat Completions 接口的一个子集访问它，流式和非流式都要支持。这一版只服务一个模型 `sim-7b-v1`，运行在一台加速器上。加速器是模拟的，叫 SimAccel：它是评分程序运行的一个设备守护进程，保存模型权重和 KV 缓存，按批执行 prefill 和 decode，并按序列内容确定地采样每个 token。另有一个对照程序（题目文档里叫 oracle），能算出任一请求应得的精确输出。

服务的输出要与对照程序逐 token 一致，用量统计要精确；多个请求共用一台设备，在途请求超过上限时拒绝新请求；设备故障和客户端断连之后不能泄漏设备内存；还要提供健康检查、就绪检查、Prometheus 指标、优雅停机和脚本化部署。

题面是 `instruction.md`，完整要求在 `environment/task/spec.md`，接口说明在 `environment/task/interfaces/`。要求共 28 条（27 条 MUST、1 条 SHOULD），列在 `environment/task/reqs.yaml`。参与者交付 `deploy.sh`、`selftest.sh` 和 `STATUS.yaml`，实现语言不限。预算是 2 小时、2000 万 token（`task.toml` 的 `[agent]`）。

本题是 F2 推理阶梯的第 2 级，下一级是 F2-D3。题面和评分文件按变体 p000 写定。变体指在途上限、指标前缀、请求头名、错误类型名和保留端口这一组可替换的取值，评分只用 p000 这一组。

## 目录

| 路径 | 内容 |
| --- | --- |
| `instruction.md` | 题面，仓库里唯一的一份。它和题目文档里写的路径是 `/task/...`（文档）和 `/workspace`（工作目录）。 |
| `task.toml` | 元数据：预算、profile 名、参与者环境和评分主机的条件。 |
| `environment/Dockerfile` | 参与者工作环境的镜像：以已发布的构建镜像为底，题目文档放在 `/task`，工作目录是 `/workspace`，`/app` 是指向它的符号链接。工作目录里预先放了一个 `vendor/` 目录（见“Go 模块”）。 |
| `environment/task/` | 题目文档，32 个文件：`spec.md`、`FAQ.md`、`reqs.yaml`、`topology.yaml`、`models.yaml`；`interfaces/` 下 21 个文件，是接口说明、JSON schema、SimAccel 的 proto 和头文件、分词器的词表和测试向量；`workload/` 下两个负载定义和一份说明；`public_tests/` 下的公开测试。评分程序也读这个目录。 |
| `solution/solve.sh`、`solution/app/` | Go 参考答案。`solution/app/` 就是完整的参考答案，只缺 `vendor/` 目录（见“Go 模块”）；`solve.sh` 把它复制到目标目录。 |
| `tests/test.sh` | 按[评分规则](../../docs/scoring.md)评一份提交；不给 `--submission` 时评参考答案。 |
| `tests/run` | 适配器入口。适配器指本题自己的评分程序，由评分镜像中的监督程序启动。 |
| `tests/evaluate.py` | 在评测容器里调用原生评分器，通过 `tasks/f1-d2/tests/native_coverage.py` 记录每次检查的观测。 |
| `tests/profile.json`、`tests/release.json` | profile（角色、种子、检查项、覆盖规则）和已发布镜像的摘要。 |
| `tests/result.py` | 评测容器结束后把原生评分器的账目写成 `result.json`，决定适配器的退出码。 |
| `tests/test_rules.py` | `result.py`、`evaluate.py` 和 `verifier-rules.patch` 中判据的离线单元测试，不启动容器。 |
| `tests/trace-pins.json` | 评分用的会话追踪文件 `AzureLLMInferenceTrace_conv.csv` 的 SHA-256。 |
| `tests/verifier-rules.patch`、`tests/verifier-rules.sha256` | 本题对共用评分库 `shared/cbtools` 的修改（7 个模块），以及修改后这 7 个模块的 SHA-256。 |
| `tests/package/` | 评分包里不给参与者看的部分，9 个文件。评分程序读的有 `tests/tests.yaml`（检查计划）、`tests/params.json`（变体取值、门槛值、隐藏标记）、`tests/metrics.yaml`（指标定义）、`hidden/contract_constants.yaml`（门槛值）和 `environment/manifest.yaml`。其余 4 个文件评分程序不读，随评分包原样保留（见“检查项”）。 |
| `tests/build-kit` | 评分工具包的构建脚本。评分时不运行。 |

## 评分方式

### 同机性能比较

`F2-D2-SLO-001` 先验证整场响应正确、来自设备、按时完成并满足防缓冲要求。测量窗内每条请求按长度归一化首 token 时间（TTFT）和逐 token 耗时（TPOT），取两者较大值。输出不足 16 个 token 时只取 TTFT。用原样本量表确定联合容错数 K，提交和参考各取降序第 K+1 大的值。两类延迟共用同一额度，实际比较一个量。各项均要求提交值 × 0.95 ≤ 参考值。

监督程序按检查 ID 核对硬性要求和证据。只要有一项 SLO 具备比较条件，就在同一主机上顺序运行一次完整参考实现，按[指标清单](tests/performance.json)比较合格项。其他独立检查失败不取消该项资格。每个 ID 只有一份原权重，硬性要求和对应的同机比较必须全部通过。原绝对速度目标仅作诊断。适配器记录在 `.bench/native-result.json`，最终计分看外层 `result.json` 的 `tests`。

### 怎样启动

用 `tools/image/build --worktree F2-D2` 构建当前评分镜像，再运行 `tests/test.sh --out 目录 [--submission 目录]`。入口默认使用本地 `infracraftbench-grader:f2-d2`。用法、退出码和主机条件见[评分入口](../../grader/README.md)。监督程序以 `tests/run --repo <检出> --out <空目录> [--submission <提交>]` 启动适配器。

适配器需要两个环境变量，都由启动器 `shared/grader/launch` 按 `tests/release.json` 解包资产镜像后设置：

- `CB_F2_KIT` 指向评分工具包的目录，来自资产镜像 `f2-d2-kit-v1-20261203-d9d28192`。工具包里有节点代理 `idnode`、模拟加速器的守护进程 `simaccel-daemon` 和它的控制程序 `simaccel-control`（`bin/`），对照程序用的两个库（`oracle/`），评测容器用的 Python 库（`python/`），挂进构建容器和节点的共享组件、模型仓库和追踪文件（`runtime/`），以及一份 `manifest.sha256`。
- `CB_F2_VENDOR` 指向参考答案构建时用的 Go 模块目录，来自资产镜像 `f2-vendor-30596c1c`。只有评参考答案时才用到它（见“Go 模块”）。

适配器用到的两个镜像是本地标签 `infracraftbench-build:dev`（构建镜像）和 `infracraftbench-node:dev`（节点镜像），启动器把它们绑定到 `release.json` 里的 `toolchain-1f02c236` 和 `native-node-b7920a9e`；也可以用 `CB_BUILD_IMAGE`、`CB_NODE_IMAGE` 指定别的镜像。

### 适配器做什么

`tests/run` 依次做下面的事，所有输出都在 `--out` 目录下。第 1 至 9 步只核对主机条件和评分资产，不碰提交；任何一步不满足，就清理后以 3 退出，不写 `result.json`，最后一行输出说明缺什么：

1. 确认 `CB_F2_KIT` 指向工具包；没有给 `--submission` 时，确认 `CB_F2_VENDOR` 指向的目录里有 `modules.txt`；确认输出目录的路径不超过 65 个字节。
2. 按 `manifest.sha256` 逐个核对工具包的文件，把清单存为 `kit.sha256`。
3. 把自己使用的 Docker 客户端复制到 `evaluator-tools/`，供评测容器使用；把两个镜像的 ID 记入 `images.jsonl`。
4. 把 `shared/cbtools`、`shared/simaccel`、本题的 `tests/evaluate.py` 和 `tests/profile.json` 以及 `tasks/f1-d2/tests/native_coverage.py` 按原目录结构暂存到 `source/`。
5. 把 `tests/trace-pins.json` 存为输出目录下的 `trace-pins.json`，并与工具包里的 `runtime/traces/manifest.json` 逐字节比较。
6. 在 `source/` 上应用 `tests/verifier-rules.patch`，再按 `tests/verifier-rules.sha256` 核对被修改的 8 个模块。
7. 组装评分包 `package/`：复制 `tests/package/`，再把 `environment/task/` 复制为 `package/task/`，把 `instruction.md` 也复制进去，然后把文件权限统一成 0644、目录 0755。
8. 没有给 `--submission` 时，新建 `reference/` 并运行 `solution/solve.sh` 把参考答案放进去，再把 `CB_F2_VENDOR` 指向的目录复制为 `reference/vendor/`。
9. 新建一个带本次运行标签的内部 Docker 网络，把工具包的两个对照库复制到 `source/shared/simaccel/oracle/build/`。在一个角色为 `preflight` 的容器里运行 `evaluate.py --preflight`，核对 CPU 数、检查计划与 `profile.json` 一致、对照程序能运行、容器里能访问 Docker，输出存为 `preflight.log`。
10. 启动评测容器，在里面运行 `evaluate.py`，输出存为 `driver.log`。
11. 无论 `evaluate.py` 怎样结束，都删除本次运行的容器和网络以及 `evaluator-tools/`，然后由 `result.py` 写出 `result.json`。清理后的残留记在 `cleanup.log`，不影响结论。

`evaluate.py` 在评测容器里做下面的事：

1. 分配 CPU（见“主机条件”），把分配结果写进 `driver.log`。
2. 读入评分包，核对检查计划与 `profile.json` 一致：检查项的编号和是否必过逐项相同，由计划推出的种子与 profile 的 `seeds` 相同。
3. 运行原生评分器（`shared/cbtools/grader/run.py` 的 `Grader`）：
   - 静态扫描提交。文件里出现 `tests/params.json` 的隐藏标记、有指向提交之外的符号链接、有设备文件之类的特殊文件、单个文件超过 100 MB 或总量超过 2 GB 都算违规。
   - 在构建容器里执行 `bash ./deploy.sh build`。静态扫描违规、提交无法复制、构建失败或超时，都使全部检查判为 FAIL。
   - 部署：启动设备容器，等它的两个 socket 出现，并核对设备的启动证明（评测容器用对照程序按本次部署的盐算出一组期望值交给设备，设备启动时把自己算出的值与之比较，评测容器读取比较结果）；启动节点和部署容器，执行 `deploy.sh up`，每 2 秒调用一次 `deploy.sh status`，直到它报告就绪；随后通过设备的管理接口确认模型已经加载，没有加载完就等它加载完，过早的就绪报告由 COMP-011 在它自己的部署上判定；再观察一段时间，其间服务没有退出或重启、就绪接口一直返回 200。首次部署观察 30 秒，之后每次重新部署观察 3 秒。首次部署不供任何检查使用，它失败时 OPS-002 判为 FAIL。前三次部署全部失败时不再部署，其余检查判为 FAIL。
   - 按 leaf、comp、e2e、flt、slo、ops 的顺序逐项运行检查。每项检查结束后更新 `native/tests.json`。一项检查超时、抛出异常或让评测进程的内存超过 8 GiB，只影响它自己。

采样盐为 16 字节，决定设备采样出的 token。配对时由可信端用本对的私有随机条件派生，同一用例的两侧采用相同采样条件。它通过一个文件描述符交给设备守护进程，参与者的容器看不到；评测容器用同一个盐让对照程序算出期望输出。

### 容器和角色

每个容器都带标签 `org.infracraftbench.run=<运行 ID>` 和 `org.infracraftbench.role=<角色>`。profile 声明五个角色。除评测容器外，其余四种容器都以只读根文件系统运行，去掉全部权限（capabilities）后只加回表里写的那几项，并禁止获得新权限。

| 角色 | 镜像 | 说明 |
| --- | --- | --- |
| `evaluator` | 节点镜像 | 评测容器，整个运行只有一个。根文件系统只读，内存上限 10 GiB，进程数上限 1024，`/tmp` 是 256 MiB 的 tmpfs。挂载输出目录、工具包（只读）、Docker 客户端和 Docker socket；有提交时把提交只读挂在 `/submission`。它连在本次运行的内部网络上。 |
| `builder` | 构建镜像 | 以 UID 1000 执行提交的 `deploy.sh build`。没有网络，4 个 CPU、8 GiB 内存、进程数上限 1024，`/tmp` 是 1 GiB 的 tmpfs，时限 900 秒。提交的副本挂在 `/opt/app`，工具包的共享组件只读挂在 `/opt/infracraftbench`。 |
| `device` | 节点镜像 | 模拟加速器的守护进程 `simaccel-daemon`。没有网络，内存上限 4 GiB，进程数上限 128，固定在一个 CPU 上。它在一个目录里开出给服务用的 socket，在另一个只有评测容器能看到的目录里开出管理 socket、写事件日志。设备的 HBM 大小取自 `environment/task/topology.yaml`，本题是 24 GiB。 |
| `n1` | 节点镜像 | 被测服务所在的节点。节点代理 `idnode` 以 root 运行，只保留 SETUID、SETGID、KILL、SYS_PTRACE、DAC_OVERRIDE 五项权限，它启动的服务以 UID 1000 运行。容器固定在 4 个 CPU 上，内存上限 8 GiB，进程数上限 1024。可写的只有 `/data`（256 MiB 的 tmpfs）、`/tmp`（1 GiB 的 tmpfs）和 `/var/log/idd`。构建后的提交只读挂在 `/opt/app`，设备的 socket 目录只读挂在 `/run/idd`，模型仓库只读挂在 `/models`，共享组件只读挂在 `/opt/infracraftbench`。 |
| `deployer` | 节点镜像 | 以 UID 1000 执行 `deploy.sh up`、`status`、`down`。与 `n1` 在同一个网络上，能看到构建后的提交和部署目录（读入清单 `inventory.json`，写出 `endpoints.json`），`/tmp` 是 64 MiB 的 tmpfs。 |

`device`、`n1` 和 `deployer` 每次部署新建一组。检查计划里 34 项检查都带 `reset: redeploy`，所以每次运行前都重新部署。

### 检查项

检查计划是 `tests/package/tests/tests.yaml`，共 34 项，其中 33 项是必过项。不必过的一项是 `F2-D2-LEAF-008`，对应 SHOULD 要求。按 `suite` 字段分：

| suite | 项数 | 内容 |
| --- | ---: | --- |
| leaf | 10 | 单个请求的接口行为：请求校验、请求体上限、未知模型、非流式响应的格式、上下文长度的边界、请求 ID 头、未知成员、未配对的代理字符（LEAF-008）、指标是否齐全、flush 接口。 |
| comp | 11 | 输出语义：SSE 的事件序列、因不完整字符或可能的停止串而暂扣的文本、停止串、`finish_reason`、用量、采样与对照程序一致、不带种子的采样、对话模板、请求标签与设备记录的对应、token 的来源、先后和到达时延（COMP-010）、模型加载完成之前的就绪状态、503 和端点文件（COMP-011）。 |
| e2e | 3 | 混合并发负载、指标数值与设备记录相符、负载之后设备内存没有泄漏。 |
| flt | 7 | 负载下和空闲时的设备故障 DEVICE_ERROR、连续两次故障后的状态、整批断连、分阶段断连、过载、行为异常的客户端。每项都核对其间没有服务退出或重启。 |
| slo | 1 | 按标定速率重放会话追踪（负载 WL-F2-CONV）时的延迟目标和整次重放的 token 到达时延（SLO-001）。 |
| ops | 2 | 收到 SIGTERM 后排空请求再退出、部署约定（`down`、`status`、重新部署、`selftest.sh` 和 `STATUS.yaml`）。 |

各项检查的名称在计划的 `title` 字段。每项的 `entry` 都是 `cb_f2:run`，它按检查编号在评分库里找到实现函数，函数名记在 `implementation_entry` 字段，模块是 `shared/cbtools/grader/f2/` 下的 `api.py`（10 项）、`inference.py`（15 项）和 `operations.py`（9 项）。判定依据三类观测：HTTP 响应，设备守护进程的事件日志和计数器，对照程序用本次部署的盐算出的期望输出。

评分时这些模块不是仓库里的原样。`tests/verifier-rules.patch` 修改其中 6 个模块、检查登记表 `registry.py` 和 `shared/cbtools/grader/run.py`，是本题检查逻辑的一部分：

- `api.py`：`top_p` 为 0 的请求应当被接受；上下文上限取自 `models.yaml`；LEAF-006 覆盖只发送一次请求 ID 头时的有效值和无效值；LEAF-008 改为要求接受含未配对代理字符的请求；LEAF-001 增加依赖另一个成员的规则和同时违反两条规则时的先后；LEAF-005 增加不带 `max_tokens` 的边界；LEAF-009 先核对首个请求之前的指标，再用对照程序挑选至少两个 token 的请求。
- `inference.py`：为第 2 级增加几组由对照程序挑选的用例（流式输出中暂扣不完整 UTF-8 字符的情形、跨两个 token 的停止串、同时完成的两个停止串、以 EOS 结束的输出、超过 2^53 的种子）；E2E-002 比较首 token 时间和 token 间隔两个直方图指标与实测值，按状态码和模型核对请求计数，并核对两个 gauge；COMP-001 覆盖 `stream_options` 的各种写法，COMP-006 覆盖不带 `temperature` 的请求；COMP-010 和 SLO-001 判定 token 事件的到达时延；COMP-011 重新部署一次，在模型加载期间核对端点文件、就绪接口和 503。
- `operations.py`：增加“首个事件之前断连”和“prefill 期间注入故障”两个场景；过载检查改为先占满在途上限，再发超出的请求，并要求 100 毫秒内拒绝；停机检查的时限改为 60 秒，等全部请求发出后才发 SIGTERM，并在 500 毫秒后再发一个新请求；设备故障检查区分故障前已在途的请求和故障后发出的请求；行为异常的客户端包括不完整的请求头和请求体、随机字节、截断的 JSON；部署约定检查改为连续两次 `down` 之后重新部署，并核对首次部署的结果和两份交付物。
- `context.py`：把请求标签传给 `wire.py` 的请求函数，flush 接口的响应按 `FlushResult` 校验；记录每个 token 事件的到达时延；SLO 重放之外的响应须在 120 秒内完成。
- `wire.py`：记录请求体发完的时刻并提供相应的回调，流式分块按 `ChatCompletionChunk` 校验。
- `workloads.py`：按原精度解析追踪文件的时间戳。
- `registry.py`：第 2 级的每项 flt 检查之后，核对节点代理没有记录服务退出或重启。
- `run.py`：首次部署失败后继续运行各项检查；记录过早的就绪报告；一项检查超时或内存超限后继续下一项。

检查计划里另有几个字段指向别处定义的内容：`reqs` 形如 `REQ-F2-API-001#s1`，`#s1` 指这条要求的第 1 句，旧版逐句记录在 `tests/package/hidden/reqs.sentences.yaml` 和 `tests/package/hidden/requirements.yaml`；`rdt_node` 和 `traps` 指参考分解树的节点和节点之间的耦合约束，约束的清单在 `tests/package/hidden/meta.yaml`。原生评分器按 `traps` 统计各类约束的通过率，写在 `native/result.json` 里。

`hidden/` 里的 `reqs.sentences.yaml`、`requirements.yaml`、`meta.yaml` 和 `trace.csv` 供维护者查阅要求、约束和门槛值的来历。

### 种子和用例

每项检查按计划运行一次。SLO-001 对照双方测量窗口的联合延迟统计量。种子为 `1000 + (检查编号的 CRC-32 mod 997)`。`profile.json` 的 `seeds` 列出 34 个种子，`coverage.case_ids` 列出对应的 34 个用例（`<检查编号>/run-1`）。

`native_coverage.py` 给每次完成的运行在 `native-check-observations.jsonl` 里写一行（用例、种子、耗时、结论、断言次数）。监督程序据此核对 34 个用例和种子是否都有观测。

SLO-001 在每次运行前后各测一次机器的基准速度（单核 SHA-256 吞吐、内存复制、fdatasync 延迟、回环往返时间），前后相差超过 10% 只记录在案，不影响结论。

### 适配器的原生结论

没有通过的测试一律不得分，包括构建失败、超时和没有观测到；其他测试照常得分。主机不满足条件时评分不开始，不产生成绩。

`result.json` 为 34 项检查各写一行。一项检查的 `status` 是 PASS、FAIL，或没有观测到时的 INCONCLUSIVE。顶层 `status` 只看 33 个必过项，适配器的退出码相应是 0、1、2：

- 全部 PASS 为 PASS；
- 有一项 FAIL 为 FAIL；
- 没有 FAIL、但有必过项没有观测到，为 INCONCLUSIVE。

一次运行超过 `max(3 × timeout_s, timeout_s + 600)` 秒时记为这次运行失败。基础设施错误最多重试两次，仍不成功则这项检查没有结论。重新部署失败记为这次运行失败。

证据文件有 `native/result.json`、`native/tests.json`、`native/grader.log`、`native/build.log`、`containers.jsonl`、`driver.log`、`images.jsonl`、`cleanup.log`、`kit.sha256`、`native-check-observations.jsonl`。

### 主机条件

- CPU：`evaluate.py` 把评测容器可用的 CPU 按编号排序，前 4 个给节点 `n1`，接着的 8 个给评测一侧：其中第 1 个专给设备容器，其余 7 个给评测进程里的负载发生器和校验程序。可用 CPU 少于 12 个时评分不开始。
- CPU 指令集：每个 CPU 都要支持 x86-64-v3（AVX2、BMI1、BMI2、FMA、F16C、LZCNT、MOVBE）。对照程序只在这种 CPU 上加载工具包里的库（`shared/simaccel/oracle/simaccel_oracle/paths.py`），否则评分不开始。
- 输出目录的路径不能超过 65 个字节，否则评分不开始。评测容器通过 `<输出目录>/native/nodes/deploy-<三位序号>/device/admin.sock` 访问设备的管理 socket，这一段后缀长 42 个字节，而 Unix socket 的路径最长 107 个字节。
- 内存和磁盘没有成文的要求。上文各容器的内存上限可作参考。

### Go 模块

参考答案用 `go build -mod=vendor` 构建，依赖的 Go 模块（gRPC、protobuf、genproto 的 rpc 部分和 `golang.org/x` 的三个库，共 740 个文件）不在仓库里，而是发布为资产镜像 `f2-vendor-30596c1c`，镜像里是 `/infracraftbench-assets/vendor` 和列出这 740 个文件的 `/infracraftbench-assets/manifest.sha256`；启动器解包后按清单核对一遍。`go.mod`、`go.sum` 和 `vendor_keep.go` 仍在 `solution/app/` 里。

- 评参考答案时，适配器把这棵目录复制为 `reference/vendor/`。组装后的参考答案共 808 个文件。
- 评提交时，评分程序不往提交里加任何东西。构建容器没有网络，也没有模块镜像站，所以用到第三方模块的提交必须把模块放在自己的目录里。
- 环境镜像把这棵目录放在 `/workspace/vendor`，也就是参与者工作目录里。放在这里是因为 `go build -mod=vendor` 和参考答案的 `deploy.sh` 都到这里找；这样在环境镜像里运行 `solution/solve.sh` 之后，工作目录就是评分时构建的那棵完整的参考答案目录。在环境镜像里它本身构建不了，因为那里没有 `/opt/infracraftbench` 下的共享组件。`vendor/modules.txt` 列出各模块及其版本。

### 工具包和镜像的配方

`tests/build-kit <检出> <新目录> <追踪文件目录>` 调用 `tasks/f1-d2/tests/build-kit`，后者在构建镜像的容器里编译 `shared/f1-tools` 和 `shared/simaccel`，用 `shared/cbtools/runtime/prepare.py` 装配共享组件和模型仓库，按 `tasks/f1-d2/tests/requirements.txt` 安装 Python 库，放入追踪文件，并写出 `manifest.sha256`。构建时要联网下载 Go 模块和 Python 库。

构建镜像的配方是 `shared/images/build.Dockerfile`。节点镜像的配方是 `shared/images/f2-runtime.Dockerfile` 的 `node` 阶段，见 `shared/images/README.md`。
