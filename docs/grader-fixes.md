# 旧版 dual-v1 评分器的变更与复核方法

本文记录历史镜像的验收与单独判负机制。当前分支使用 [binary-v3](scoring.md)。

本次更新涉及 18 道题的适配器及两道使用同一观测器的题。配分表、必过项、性能门槛和种子不变。这一版镜像已从 Docker Hub 删除。20 份题内参考答案共通过 940 个必过项。历史成绩保留原配置和原始证据，使用新配置时重新评分。

## 逐题检查

最后一列仅列出在覆盖不足时允许独立判负的必过项。空白表示需要走原有的完整评分流程。编号对应各题 `tests/profile.json` 中的 `verified_failure_roles`，任何一个编号都需要[独立证据和监督程序核验](scoring.md)。

| 题目与回归测试 | 评分器现在核对的内容 | 可独立判负的检查 |
| --- | --- | --- |
| [F1-D3](../tasks/f1-d2/tests/test_native_coverage.py) | 首次失败后继续其余种子，保留真实完成次数，按原阈值判定 | |
| [F1-D4](../tasks/f1-d4/tests/test_grading.py) | 杀进程时若目标已退出，复核退出或重启记录。逐用例核对实际种子和样本数 | |
| [F1-D5](../tasks/f1-d5/tests/test_grading.py) | 观测副本实际端口和分区前提。会话重放按合同字段比较。独立复核写入确认后过期读 | `F1-D5-SEM-002` |
| [F2-D3](../tasks/f2-d3/tests/test_deployment.py) | 首次部署的就绪时限、模型加载及稳定窗口。首次部署失败由部署契约检查判定，过早报告就绪由 COMP-011 判定，其余检查照常运行 | |
| [F2-D4](../tasks/f2-d4/tests/test_operations.py) | 按击杀时刻计算 15 秒恢复期，核对[跨入口重试](../tasks/f2-d4/tests/test_delivery.py)、断连和设备故障是否真正发生 | |
| [F3-D2](../tasks/f3-d2/tests/test_admission.py) | 首次查询已到 RUNNING 时仍核对回执、持久事件和重启记录，另用排队作业实测 PENDING 和取消。只在[评分方的快照副本](../tasks/f3-d2/tests/test_snapshot_capture.py)上调整读取权限，按 inode 追踪临时文件刷盘后的改名 | |
| [F3-D3](../tasks/f3-d3/tests/test_worker_contract.py) | 把就绪检查核实的控制器地址通过 `TRAIN_API_URL` 传给 `trainctl`，通过 `submit` 启动加载器探针。CLI 查询阻塞时继续[采集检查点](../tasks/f3-d3/tests/test_checkpoint_survey.py)。作业提交前若有短命线程退出，重新[核对完整线程集合及内核过滤器](../tasks/f3-d3/tests/test_audit_filter.py)。[核对写入线程所属的训练进程](../tasks/f3-d3/tests/test_thread_writers.py)。[临时分片](../tasks/f3-d3/tests/test_staged_writes.py)按文件身份、模型结构和当前阶段可见的字节验证。[模拟磁盘写满和损坏检查点](../tasks/f3-d3/tests/test_capacity_corruption.py)时，按原始时间戳和打开的目录核对结果。控制器重启后按就绪状态确认新进程。节点容器关闭内核转储文件，避免写入事件挤满监测队列。用[内核时间证据](../tasks/f3-d3/tests/test_native_separation.py)排除轮询造成的进程重叠误报。[网络分区重启计数](../tasks/f3-d3/tests/test_restart_contract.py)涵盖未完成集合通信初始化的尝试，恢复时限仍按成功恢复的同一个进程组核对。[留存阶段](../tasks/f3-d3/tests/test_retention_scans.py)确认控制器或 worker-0 在发布、刷盘后读到目标目录项，排除评分器查询触发的扫描。[进程被杀时](../tasks/f3-d3/tests/test_interrupted_output.py)核对目标进程和其他训练进程的管道写入。用系统调用入口、内核返回值和退出记录区分部分写入与尚未执行的调用。独立加载器探测等同组各 rank 输出完指定位置后，短暂暂停该控制器，采集自然退出和完整输出，避免未执行训练结束协议的探针触发整组重启。分片校验仍要求同一次启动的全部 rank 正常退出并逐项匹配独立重放 | |
| [S2](../tasks/s2/tests/grading/test_rejections.py) | 在注入故障前核对两种 SDK 的请求、身份、截止时间和真实回复。区分整组 404 与单纯等不到流前缀。等最后一条请求写完再[封存两份日志并计数](../tasks/s2/tests/grading/test_wire.py) | `S2-RES-001` |
| [S3](../tasks/s3/tests/test_driver.py) | 归档时记录并跳过特殊文件，异常后继续清理。覆盖合法多字节名称。暂存路径被删除时，交叉核对[写入代次、打开的文件描述符和 inode](../tasks/s3/tests/test_holds.py) | |
| [S5](../tasks/s5/tests/fixture/test_observations.py) | 按片段和落点复核慢盘写入，扫描前后比对布局。旧版复制握手期间若创建请求超时，核实任期、备机身份和迁移阻塞后才用同一令牌重试一次 | |
| [S9](../tasks/s9/tests/grading/test_rollout_evidence.py) | 修复预热顺序，区分元数据与块请求。用发布清单、转发字节和独立计量核对回源预算 | `S9-EGR-001` |
| [S12](../tasks/s12/tests/grading/test_topology.py) | 同节点服务共享网络，按实际进程识别端口。SDK 独立检查非法引用是否发出请求，包括末尾换行 | `S12-SDK-003` |
| [S18](../tasks/s18/tests/test_driver.py) | 按实际 UID 核验挂载权限，记录早期启动失败。追踪临时分片的刷盘和改名，按合同核对[事件序号与恢复位置](../tasks/s18/tests/test_observations.py)。先保存快照，现场采集后再校验原始字节 | `S18-PRF-001` |
| [S19](../tasks/s19/tests/test_link_partition.py) | 自测使用部署地址，按节点双向阻断并核实内核计数及持续时间。已归档的清单在读取前被清理时[重新扫描目录](../tasks/s19/tests/test_checkpoint_inventory.py)，首次出现的清单缺失仍报错 | |
| [S20](../tasks/s20/tests/grading/test_worker_proxy.py) | 透传健康检查、指标和重试提示。用套接字状态核实训练进程退出后的取消请求。区分传输截断与完整响应中的非法 JSON，另对直连原始帧重算包含 WEND 的 CRC。按[节点和跟踪器 PID](../tasks/s20/tests/grading/test_trace_pids.py)查证写入进程，避免把 SSH 服务的写入记到提交名下。短命线程缺少映射时，核对无系统调用的跟踪文件数 | `S20-PCK-001` |
| [X2](../tasks/x2/tests/test_observations.py) | 修复凭据、配置命令、就绪采集、遥测快照和计费计时。对照原始写入、删除和后续检索，核对删除时限 | `X2-DEL-001` |
| [X3](../tasks/x3/tests/grading/test_deploy_health.py) | 补齐 StatefulSet 权限，验证[审计目录只读策略](../tasks/x3/tests/grading/test_audit_mount.py)。部署前对 Kubernetes 准入探针限时重试，记录脱敏状态，要求同轮确认只读和拒绝违规挂载。处理[采样时已消失的 cgroup](../tasks/x3/tests/grading/test_cgroup_sampling.py)，分别核验构建与部署失败。[在线 SDK 和 CLI](../tasks/x3/tests/grading/test_sdk_live.py) 使用 `build.sh sdk` 产物。[恢复作业](../tasks/x3/tests/grading/test_resume.py)按 ID、租户和状态事件核实是否经过 PENDING。修复参考实现中[训练收尾](../tasks/x3/tests/grading/test_reference_shutdown.py)与[探针退出状态](../tasks/x3/tests/grading/test_reference_readiness.py)的两处时序问题 | `X3-BLD-001`、`X3-DEP-001` |
| [X5](../tasks/x5/tests/test_regional_capture.py) | 分轮归档。按计划发布 768 MiB 权重，独立轮询复制标记和告警。切换时按请求发出时间确定观测窗口，计入窗口内发出、窗口外返回的读取。用同一区域的对照请求核实跨租户访问 | `X5-SEC-002` |

F1-D2、F1-D3 和 F2-D2 共用 [native_coverage.py](../tasks/f1-d2/tests/native_coverage.py)。F1-D2 与 F2-D2 也更新了配置和摘要，防止因单项失败提前结束导致监督程序找不到其余种子的观测。

## X3 参考实现

参考实现的控制器在确认最后一次更新、版本和检查点后会释放训练槽位。这可能发生在训练器收到 `finish` 应答之前。现在控制器记录成功的训练尝试，监督进程只给这次尝试最多 2 秒正常退出。取消和过期尝试仍立即终止。评分器仍核验 `trainer_end` 和原来的收尾时限。见[退出顺序回归测试](../tasks/x3/tests/grading/test_reference_shutdown.py)。

## 复核范围

- 运行 `bash tools/check-offline` 核对源码摘要、补丁、覆盖声明、回归用例和汇总。用[监督程序测试](../tools/tests/test_verified_failure.py)复核缺失角色、错误绑定、生命周期异常、文件摘要冲突以及严格通过率与部分得分各自的分母。
- 完整验收需要在满足各题主机条件的独占环境里执行参考答案与提交。测试中模拟的容器事件、缩短的网络故障窗口和单独的权限探针都不产生正式成绩。
- F3 的崩溃窗口以实际故障记录为准。S5 的 1.5 节点可以使用自定义的元数据复制传输。编码崩溃的注入依赖 [chunk-api.md](../tasks/s5/environment/app/task/interfaces/chunk-api.md) 规定的 `POST /internal/v1/encode`，慢盘注入依赖同一卡片规定的 `peer_url` 分片写入形式。缺少必要观测且没有独立判负证据时，适配器记录未决，[计分](scoring.md#没有通过的测试)时按未通过处理。
