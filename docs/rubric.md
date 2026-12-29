# Rubric

This page lists the capability groups of every task and what they are worth. Programs read them from two places:

| File | Content |
| --- | --- |
| `tasks/<task>/tests/rubric.json` | The task's groups: `name`, raw `points` and the required `checks` that share them. Grader images contain it |
| [`grader/ranking.json`](../grader/ranking.json) | Ranking points of each group. Only `grader/summarize` reads it |

Everything else follows from the files next to the rubric: `profile.json` says which checks are required or diagnostic, and
`performance.json` which metrics belong to a check.

The registered grader images were built before `rubric.json` existed. They award the same points, but print the group names in
Chinese in `result.json`. The second column of the tables below has these names. `summarize` accepts results from both kinds of
images.

## Capability groups

*Raw points* count toward the [raw score](scoring.md#raw-score-and-strict-pass). *Ranking points* are the budget for individual
checks plus the bonus for a complete group. In S and X tasks, another 20 points of either score come from performance. In the F
tasks, "Inherited" groups cover requirements carried over from easier levels and "New" groups cover what the level adds.
Diagnostics are recorded but not scored.

### F1-D2: KV-1

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Protocol and input validation | `协议与输入校验` | 20 | 15 | 3 + 3 |
| Key-value semantics and resources | `键值语义与资源` | 27 | 25 | 9 + 9 |
| Concurrency and linearizability | `并发与线性一致性` | 6 | 25 | 12 + 12 |
| Faults and isolation | `异常与隔离` | 10 | 15 | 9 + 9 |
| Original performance thresholds | `原有性能门槛` | 2 | 10 | 4 + 4 |
| Deployment and draining | `部署与排空` | 6 | 10 | 3 + 3 |
| Diagnostics | `诊断项` | 0 (1 diagnostic) | 0 | 0 |

### F1-D3: KV-2

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Inherited: interfaces | `继承·接口` | 20 | 4 | 1 + 1 |
| New: durability and snapshot semantics | `新增·落盘与快照语义` | 9 | 15 | 6 + 6 |
| Inherited: component semantics | `继承·组件语义` | 27 | 9 | 2 + 2 |
| Inherited: end to end | `继承·端到端` | 6 | 7 | 2 + 2 |
| New: consistency across crashes | `新增·崩溃历史一致性` | 2 | 10 | 7 + 7 |
| Inherited: faults | `继承·故障` | 10 | 9 | 3 + 3 |
| New: power loss, corruption and disk faults | `新增·掉电、损坏与磁盘故障` | 17 | 25 | 10 + 10 |
| Inherited: performance | `继承·性能` | 2 | 3 | 1 + 1 |
| New: write and snapshot performance | `新增·写入与快照性能` | 2 | 10 | 3 + 3 |
| Inherited: operations | `继承·运维` | 6 | 3 | 1 + 1 |
| New: recovery and capacity | `新增·恢复与容量` | 2 | 5 | 4 + 4 |
| Diagnostics | `诊断项` | 0 (3 diagnostic) | 0 | 0 |

### F1-D4: KV-3

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Inherited: interfaces | `继承·接口` | 23 | 4 | 1 + 1 |
| Inherited: component semantics | `继承·组件语义` | 32 | 9 | 2 + 2 |
| Inherited: end to end | `继承·端到端` | 4 | 7 | 2 + 2 |
| Inherited: operations | `继承·运维` | 6 | 3 | 1 + 1 |
| Inherited: faults | `继承·故障` | 17 | 9 | 3 + 3 |
| Inherited: performance | `继承·性能` | 4 | 3 | 1 + 1 |
| New: leader election, membership and sessions | `新增·选主、成员与会话` | 12 | 20 | 8 + 8 |
| New: quorum safety and compound faults | `新增·多数派安全与复合故障` | 14 | 30 | 13 + 13 |
| New: membership changes and catch-up | `新增·成员切换与追赶` | 5 | 10 | 6 + 6 |
| New: leader latency | `新增·主节点时延` | 1 | 5 | 3 + 3 |
| Diagnostics | `诊断项` | 0 (3 diagnostic) | 0 | 0 |

### F1-D5: KV-4: sharded durable storage and client SDKs

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Deployment and read/write semantics | `部署与读写语义` | 6 | 20 | 6 + 6 |
| Replication, sharding, membership and SDKs | `复制、分片、成员与 SDK` | 5 | 25 | 10 + 10 |
| Operations, resources and observability | `运维、资源与观测` | 7 | 15 | 4 + 4 |
| Recovery from durability faults | `持久化故障恢复` | 4 | 15 | 8 + 8 |
| Replication and migration faults | `复制和迁移故障` | 3 | 20 | 9 + 9 |
| Original performance thresholds | `原有性能门槛` | 1 | 5 | 3 + 3 |
| Diagnostics | `诊断项` | 0 (2 diagnostic) | 0 | 0 |

### F2-D2: INF-1

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Requests and interfaces | `请求与接口` | 9 | 15 | 4 + 4 |
| Sampling, output and device evidence | `采样、输出与设备证据` | 11 | 30 | 10 + 10 |
| Concurrent end-to-end behavior | `并发端到端行为` | 3 | 20 | 9 + 9 |
| Faults and overload | `故障与过载` | 7 | 20 | 11 + 11 |
| Original performance thresholds | `原有性能门槛` | 1 | 5 | 3 + 3 |
| Deployment and draining | `部署与排空` | 2 | 10 | 3 + 3 |
| Diagnostics | `诊断项` | 0 (1 diagnostic) | 0 | 0 |

### F2-D3: INF-2

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Inherited: interfaces | `继承·接口` | 9 | 4 | 1 + 1 |
| Inherited: component semantics | `继承·组件语义` | 11 | 9 | 2 + 2 |
| Inherited: end to end | `继承·端到端` | 3 | 7 | 2 + 2 |
| Inherited: faults | `继承·故障` | 7 | 9 | 3 + 3 |
| Inherited: performance | `继承·性能` | 1 | 3 | 1 + 1 |
| Inherited: operations | `继承·运维` | 2 | 3 | 1 + 1 |
| New: output consistency after preemption | `新增·抢占后输出一致性` | 2 | 15 | 7 + 7 |
| New: preemption and long-context concurrency | `新增·抢占与长上下文并发` | 4 | 15 | 6 + 6 |
| New: disconnects, cancellation and device errors | `新增·断连、取消与设备错误` | 6 | 20 | 8 + 8 |
| New: batching performance | `新增·批处理性能` | 2 | 7 | 4 + 4 |
| New: overload recovery and long runs | `新增·过载恢复与长期运行` | 2 | 8 | 5 + 5 |
| Diagnostics | `诊断项` | 0 (1 diagnostic) | 0 | 0 |

### F2-D4: INF-3

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Inherited: component semantics | `继承·组件语义` | 13 | 9 | 2 + 2 |
| New: prefix sharing and accounting | `新增·前缀共享与核算` | 5 | 15 | 6 + 6 |
| Inherited: end to end | `继承·端到端` | 7 | 7 | 2 + 2 |
| New: load balancing across addresses | `新增·多地址负载均衡` | 2 | 12 | 5 + 5 |
| Inherited: faults | `继承·故障` | 13 | 9 | 3 + 3 |
| New: cluster fault recovery | `新增·集群故障恢复` | 6 | 15 | 8 + 8 |
| Inherited: interfaces | `继承·接口` | 9 | 4 | 1 + 1 |
| New: authentication and check order | `新增·鉴权与检查顺序` | 2 | 8 | 5 + 5 |
| Inherited: operations | `继承·运维` | 3 | 3 | 1 + 1 |
| New: cluster operations and caching | `新增·集群运维与缓存` | 4 | 8 | 3 + 3 |
| Inherited: performance | `继承·性能` | 3 | 3 | 1 + 1 |
| New: shared-prefix performance | `新增·共享前缀性能` | 2 | 7 | 3 + 3 |
| Diagnostics | `诊断项` | 0 (1 diagnostic) | 0 | 0 |

### F3-D2: Single-node training runner

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Workload integrity and deployment | `工作负载完整性与部署` | 2 | 10 | 3 + 3 |
| Job lifecycle and control | `作业生命周期与控制` | 4 | 15 | 6 + 6 |
| Checkpoint publication | `检查点发布` | 1 | 15 | 7 + 7 |
| Training trajectory | `训练轨迹` | 1 | 20 | 8 + 8 |
| Termination, corruption and disk exhaustion | `终止、损坏与磁盘耗尽` | 4 | 30 | 13 + 13 |
| Metrics and observability | `指标与可观测性` | 2 | 10 | 3 + 3 |

### F3-D3: Multi-node data-parallel training

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Integrity and job management | `完整性与作业管理` | 6 | 10 | 3 + 3 |
| Training trajectory and checkpoints | `训练轨迹与检查点` | 2 | 20 | 7 + 7 |
| Single-node fault semantics | `单机故障语义` | 4 | 15 | 5 + 5 |
| Basic observability | `基础观测` | 2 | 5 | 2 + 2 |
| Collective startup and rank assignment | `集体启动与进程编号` | 2 | 15 | 6 + 6 |
| Data sharding | `数据分片` | 1 | 10 | 5 + 5 |
| Cross-process commit and whole-group recovery | `跨进程提交与整组恢复` | 2 | 20 | 10 + 10 |
| Distributed metrics | `分布式指标` | 1 | 5 | 2 + 2 |

### S1: Harborstone: slow disks without failed heartbeats

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Build, regression and SDKs | `构建、回归与 SDK` | 3 | 8 | 2 + 2 |
| Observability and alerting | `观测与告警` | 2 | 8 | 3 + 3 |
| Detection and isolation | `检测与隔离` | 3 | 18 | 7 + 7 |
| Goodput of reads during faults | `故障期间有效读取` | 2 | 12 | 5 + 5 |
| Replica repair and takeover | `副本修复与接替` | 2 | 18 | 6 + 6 |
| Read and write safety | `读写安全性` | 1 | 16 | 7 + 7 |
| Diagnostics | `诊断项` | 0 (2 diagnostic) | 0 | 0 |

### S2: Cinder: retries outlive the traffic spike

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Build and regression | `构建和回归` | 2 | 8 | 2 + 2 |
| SDK retries and request identity | `SDK 重试与请求身份` | 5 | 12 | 4 + 4 |
| Overload rejection and slow-replica routing | `过载拒绝与慢副本路由` | 3 | 14 | 5 + 5 |
| Deadlines, recovery and useful work | `期限、恢复与有效工作` | 3 | 14 | 5 + 5 |
| Billing consistency | `计费一致性` | 1 | 12 | 6 + 6 |
| Stream resumption across faults and isolation | `跨故障续流与隔离` | 2 | 20 | 8 + 8 |
| Diagnostics | `诊断项` | 0 (1 diagnostic) | 0 | 0 |

### S3: Checkpoint pauses in a distributed training platform

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Asynchronous saves and final drain | `异步保存与最终排空` | 2 | 10 | 3 + 3 |
| Snapshots, atomic publication and acknowledgment | `快照、原子发布与确认` | 3 | 22 | 8 + 8 |
| Recovery, faults and numerical replay | `恢复、故障与数值回放` | 4 | 22 | 10 + 10 |
| Cleanup and retention | `清理与保留` | 2 | 8 | 3 + 3 |
| Memory, quotas and paired runs | `内存、配额与配对运行` | 3 | 10 | 4 + 4 |
| Execution authenticity and interfaces | `执行真实性与接口` | 3 | 8 | 2 + 2 |

### S5: Tidewater: online migration from triple replication to erasure coding

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Build, regression and clients | `构建、回归和客户端` | 6 | 8 | 2 + 2 |
| Encoding, placement and degraded reads | `编码、放置与降级读取` | 4 | 14 | 5 + 5 |
| Scrubbing, repair and resources | `巡检、修复与资源` | 7 | 10 | 4 + 4 |
| Metadata faults and rollback | `元数据故障与回滚` | 6 | 14 | 6 + 6 |
| Observability and alerting | `观测与告警` | 2 | 4 | 2 + 2 |
| Durability and visibility | `持久性与可见性` | 2 | 16 | 6 + 6 |
| Migration and foreground service | `迁移与前台服务` | 6 | 14 | 5 + 5 |
| Diagnostics | `诊断项` | 0 (3 diagnostic) | 0 | 0 |

### S8: Lattice FS: incremental checkpoint publication and cross-shard rename

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Deployment, clients and observability | `部署、客户端与观测` | 7 | 8 | 2 + 2 |
| Restarts, node faults and topology | `重启、节点故障与拓扑` | 3 | 10 | 5 + 5 |
| Namespace and cross-shard transactions | `命名空间与跨分片事务` | 8 | 18 | 7 + 7 |
| Reads, writes, leases and reclamation | `读写、租约与回收` | 6 | 14 | 5 + 5 |
| Atomic publication and incremental cloning | `原子发布与增量克隆` | 6 | 22 | 8 + 8 |
| Consistency scrubbing and workload verification | `一致性巡检与负载验证` | 4 | 8 | 3 + 3 |
| Diagnostics | `诊断项` | 0 (1 diagnostic) | 0 | 0 |

### S9: Bramble: model-weight distribution without a thundering herd

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Build, deployment and control plane | `构建、部署与控制面` | 3 | 8 | 2 + 2 |
| Manifest pinning, publication and loading | `清单锁定、发布与加载` | 7 | 16 | 6 + 6 |
| Eviction, observability and notifications | `淘汰、观测与通知` | 4 | 10 | 3 + 3 |
| Distribution, egress budget and congestion avoidance | `分发、出口预算与防拥塞` | 5 | 14 | 5 + 5 |
| Corruption detection, retries and resumed transfers | `损坏检测、重试与续传` | 6 | 14 | 6 + 6 |
| Canary releases, authorization and rollback | `金丝雀发布、授权与回滚` | 4 | 18 | 8 + 8 |
| Diagnostics | `诊断项` | 0 (3 diagnostic) | 0 | 0 |

### S11: Fennel: retrofit prefill/decode disaggregation into a monolithic server

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Deployment, original API and SDKs | `部署、原 API 与 SDK` | 6 | 8 | 2 + 2 |
| Output equivalence and device attribution | `输出等价与设备归因` | 4 | 16 | 6 + 6 |
| Role pairing and KV transfer | `角色配对与 KV 传输` | 6 | 16 | 6 + 6 |
| Stream resumption after faults, cancellation and migration | `故障续流、取消与迁移` | 7 | 20 | 8 + 8 |
| Billing, observability and performance load | `计费、观测与性能负载` | 5 | 10 | 4 + 4 |
| Online configuration switching | `在线配置切换` | 4 | 10 | 4 + 4 |
| Diagnostics | `诊断项` | 0 (3 diagnostic) | 0 | 0 |

### S12: Juniper: hot-loading hundreds of LoRA adapters

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Deployment and SDKs | `部署与 SDK` | 7 | 8 | 2 + 2 |
| Catalog, versions and aliases | `目录、版本及别名` | 5 | 14 | 5 + 5 |
| On-demand loading and preemption | `按需加载与抢占` | 7 | 18 | 6 + 6 |
| Batching and routing | `批处理与路由` | 4 | 10 | 3 + 3 |
| Recovery and weight integrity | `恢复与权重完整性` | 7 | 14 | 7 + 7 |
| Metering and device metrics | `计量与设备指标` | 2 | 6 | 2 + 2 |
| Tenant isolation | `租户隔离` | 1 | 10 | 5 + 5 |
| Diagnostics | `诊断项` | 0 (2 diagnostic) | 0 | 0 |

### S13: Halyard: version skew during a rolling model upgrade

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Build, regression and SDKs | `构建、回归和 SDK` | 7 | 8 | 2 + 2 |
| Control plane, billing and metrics | `控制面、计费与指标` | 4 | 12 | 4 + 4 |
| Version, template and output correctness | `版本、模板与输出正确性` | 7 | 18 | 7 + 7 |
| Traffic splitting, stickiness and affinity | `流量切分、黏性与亲和性` | 4 | 12 | 5 + 5 |
| Rollback, restarts and durable replay | `回滚、重启与持久重放` | 3 | 20 | 8 + 8 |
| Draining, unloading and resource budgets | `排空、卸载和资源预算` | 3 | 10 | 4 + 4 |
| Diagnostics | `诊断项` | 0 (3 diagnostic) | 0 | 0 |

### S14: Lanternfish: cross-tenant isolation of the prefix cache

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Deployment, regression and SDKs | `部署、回归与 SDK` | 8 | 8 | 2 + 2 |
| Output and device-cache authenticity | `输出与设备缓存真实性` | 3 | 12 | 5 + 5 |
| Authorized sharing and tenant isolation | `授权共享与租户隔离` | 6 | 20 | 8 + 8 |
| Configuration snapshots and revocation | `配置快照与撤销` | 4 | 16 | 7 + 7 |
| Genuine hits and quota eviction | `真实命中与配额淘汰` | 4 | 10 | 4 + 4 |
| Billing, auditing and observability | `计费、审计和观测` | 5 | 14 | 4 + 4 |
| Diagnostics | `诊断项` | 0 (3 diagnostic) | 0 | 0 |

### S18: Osprey: sharded optimizer state and resharding checkpoints

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Workload, runs and API | `工作负载、运行与 API` | 4 | 8 | 2 + 2 |
| Layout and training determinism | `布局与训练确定性` | 4 | 14 | 5 + 5 |
| Durable commits and asynchronous saves | `持久提交和异步保存` | 7 | 16 | 6 + 6 |
| Memory and training load | `内存与训练负载` | 4 | 8 | 3 + 3 |
| Recovery and resharding | `恢复与重分片` | 6 | 16 | 7 + 7 |
| Inspection tools and observability | `检查工具与观测` | 7 | 6 | 2 + 2 |
| Parity stripes and fault tolerance | `校验条带与容错` | 4 | 12 | 5 + 5 |
| Diagnostics | `诊断项` | 0 (3 diagnostic) | 0 | 0 |

### S19: Heron: pipeline-parallel hangs and activation memory

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Integrity, deployment and API | `完整性、部署与 API` | 5 | 8 | 2 + 2 |
| Pipeline scheduling and activation memory | `流水线调度与激活内存` | 6 | 16 | 6 + 6 |
| Numerical and trajectory equivalence | `数值与轨迹等价` | 5 | 16 | 7 + 7 |
| Checkpoint commit and retention | `检查点提交与保留` | 4 | 10 | 4 + 4 |
| Hang detection and recovery | `挂起检测与恢复` | 11 | 22 | 8 + 8 |
| Observability and paired runs | `观测与配对运行` | 4 | 8 | 3 + 3 |
| Diagnostics | `诊断项` | 0 (3 diagnostic) | 0 | 0 |

### S20: Wren: an exactly-once, deterministic streaming data pipeline

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Build, deployment and immutable boundaries | `构建、部署与不可变边界` | 5 | 8 | 2 + 2 |
| Tokenization, packing and deduplication | `分词、装箱与去重` | 6 | 12 | 4 + 4 |
| Ordering, mixing and numerical replay | `次序、混合与数值重放` | 5 | 14 | 5 + 5 |
| Exactly-once delivery and state recovery | `恰好一次与状态恢复` | 4 | 18 | 7 + 7 |
| Fault handling, coordination and retries | `故障处理、协调与重试` | 7 | 12 | 5 + 5 |
| Backpressure, resources, metrics and auditing | `背压、资源、指标与审计` | 5 | 6 | 2 + 2 |
| Version switches and cold recovery | `版本切换与冷恢复` | 2 | 10 | 5 + 5 |
| Diagnostics | `诊断项` | 0 (3 diagnostic) | 0 | 0 |

### X2: Multi-tenant retrieval-augmented generation with verifiable freshness and deletion

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Deployment, configuration and SDKs | `部署、配置与 SDK` | 9 | 6 | 2 + 2 |
| Interfaces and write durability | `接口与写入持久性` | 6 | 8 | 3 + 3 |
| Retrieval, generation and goodput | `检索、生成与有效负载` | 11 | 14 | 5 + 5 |
| Freshness, deletion and historical views | `新鲜度、删除与历史视图` | 7 | 16 | 6 + 6 |
| Tenant isolation and authentication | `租户隔离与认证` | 3 | 10 | 4 + 4 |
| Rebuilds, fault tolerance and upgrades | `重建、容错和升级` | 10 | 14 | 5 + 5 |
| Billing and quotas | `计费与配额` | 5 | 8 | 3 + 3 |
| Monitoring and alerting | `监控与告警` | 3 | 4 | 2 + 2 |
| Diagnostics | `诊断项` | 0 (2 diagnostic) | 0 | 0 |

### X3: Online RL post-training loop with a rollout fleet and weight synchronization

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Deployment, isolation and execution authenticity | `部署、隔离与执行真实性` | 5 | 6 | 2 + 2 |
| Job control and clients | `作业控制与客户端` | 5 | 8 | 3 + 3 |
| Versions, staleness and weight publication | `版本、陈旧度与权重发布` | 8 | 16 | 6 + 6 |
| Lineage, exactly-once delivery and replay | `谱系、恰好一次与重放` | 3 | 18 | 7 + 7 |
| Rewards and billing | `奖励与计费` | 1 | 8 | 3 + 3 |
| Checkpoints and fault recovery | `检查点与故障恢复` | 1 | 10 | 4 + 4 |
| Resources, observability and scale verification | `资源、观测与规模验证` | 5 | 6 | 2 + 2 |
| Tenants, permissions and quotas | `租户、权限与配额` | 5 | 8 | 3 + 3 |
| Diagnostics | `诊断项` | 0 (3 diagnostic) | 0 | 0 |

### X5: Two-region disaster recovery for an AI platform

| Group | Name in registered images | Required checks | Raw points | Ranking points |
| --- | --- | ---: | ---: | ---: |
| Deployment, clients and operations drills | `部署、客户端与运维演练` | 12 | 8 | 2 + 2 |
| Object durability and cross-region replication | `对象持久性与跨区复制` | 6 | 12 | 5 + 5 |
| Write fencing and ownership transfer | `写入隔离与主权切换` | 4 | 12 | 5 + 5 |
| Planned switchover, takeover and failback | `计划切换、接管与回切` | 9 | 16 | 6 + 6 |
| Training continuity | `训练连续性` | 3 | 8 | 3 + 3 |
| Registry, routing and inference | `注册、路由与推理` | 6 | 10 | 3 + 3 |
| Billing, quotas and security | `计费、配额与安全` | 6 | 10 | 4 + 4 |
| Observability and format upgrades | `观测与格式升级` | 6 | 4 | 2 + 2 |
| Diagnostics | `诊断项` | 0 (4 diagnostic) | 0 | 0 |
