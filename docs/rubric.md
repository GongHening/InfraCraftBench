# Rubric

This page lists the capability groups of every task and what they are worth. Programs read them from two places:

| File | Content |
| --- | --- |
| `tasks/<task>/tests/rubric.json` | The task's groups: `name`, raw `points` and the required `checks` that share them. The supervisor reads it from the private copy |
| [`src/infracraftbench/reporting/ranking.json`](../src/infracraftbench/reporting/ranking.json) | Ranking points of each group. Only `./icb summarize` reads it |

Everything else follows from the files next to the rubric: `profile.json` says which checks are required or diagnostic, and
`performance.json` which metrics belong to a check.

## Capability groups

*Raw points* count toward the [raw score](scoring.md#raw-score-and-strict-pass). *Ranking points* are the budget for individual
checks plus the bonus for a complete group. In S and X tasks, another 20 points of either score come from performance. In the F
tasks, "Inherited" groups cover requirements carried over from easier levels and "New" groups cover what the level adds.
Diagnostics are recorded but not scored.

The group ID `Original performance thresholds` in F1-D2, F1-D5 and F2-D2 uses the same
[paired comparison](scoring.md) as other scored F1 and F2 performance checks. Absolute
speed diagnostics do not decide these groups.

### F1-D2: KV-1

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Protocol and input validation | 20 | 15 | 3 + 3 |
| Key-value semantics and resources | 27 | 15 | 4 + 4 |
| Concurrency and linearizability | 6 | 20 | 12 + 12 |
| Faults and isolation | 10 | 10 | 5 + 5 |
| Expiry, capacity and shutdown under load | 5 | 25 | 9 + 9 |
| Original performance thresholds | 2 | 10 | 4 + 4 |
| Deployment and draining | 6 | 5 | 3 + 3 |
| Diagnostics | 0 (1 diagnostic) | 0 | 0 |

### F1-D3: KV-2

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Inherited: interfaces | 20 | 3 | 1 + 1 |
| New: durability and snapshot semantics | 9 | 10 | 4 + 4 |
| Inherited: component semantics | 27 | 5 | 1 + 1 |
| Inherited: end to end | 6 | 5 | 1 + 1 |
| Inherited: expiry, capacity and shutdown under load | 5 | 10 | 4 + 4 |
| New: consistency across crashes | 2 | 9 | 6 + 6 |
| Inherited: faults | 10 | 4 | 2 + 2 |
| New: power loss, corruption and disk faults | 16 | 18 | 7 + 7 |
| New: visibility, interrupted recovery and snapshot limits | 5 | 20 | 8 + 8 |
| Inherited: performance | 2 | 2 | 1 + 1 |
| New: write and snapshot performance | 2 | 9 | 3 + 3 |
| Inherited: operations | 6 | 2 | 1 + 1 |
| New: recovery and capacity | 2 | 3 | 1 + 1 |
| Diagnostics | 0 (3 diagnostic) | 0 | 0 |

### F1-D4: KV-3

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Inherited: interfaces | 23 | 4 | 1 + 1 |
| Inherited: component semantics | 32 | 9 | 2 + 2 |
| Inherited: end to end | 4 | 7 | 2 + 2 |
| Inherited: operations | 6 | 3 | 1 + 1 |
| Inherited: faults | 17 | 9 | 3 + 3 |
| Inherited: performance | 4 | 3 | 1 + 1 |
| New: leader election, membership and sessions | 12 | 20 | 8 + 8 |
| New: quorum safety and compound faults | 14 | 30 | 13 + 13 |
| New: membership changes and catch-up | 5 | 10 | 6 + 6 |
| New: leader latency | 1 | 5 | 3 + 3 |
| Diagnostics | 0 (3 diagnostic) | 0 | 0 |

### F1-D5: KV-4: sharded durable storage and client SDKs

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Deployment and read/write semantics | 6 | 20 | 6 + 6 |
| Replication, sharding, membership and SDKs | 5 | 25 | 10 + 10 |
| Operations, resources and observability | 7 | 15 | 4 + 4 |
| Recovery from durability faults | 4 | 15 | 8 + 8 |
| Replication and migration faults | 3 | 20 | 9 + 9 |
| Original performance thresholds | 1 | 5 | 3 + 3 |
| Diagnostics | 0 (2 diagnostic) | 0 | 0 |

### F2-D2: INF-1

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Requests and interfaces | 9 | 10 | 3 + 3 |
| Sampling, output and device evidence | 11 | 25 | 8 + 8 |
| Concurrent end-to-end behavior | 3 | 15 | 8 + 8 |
| Faults and overload | 9 | 35 | 15 + 15 |
| Original performance thresholds | 1 | 5 | 3 + 3 |
| Deployment and draining | 2 | 10 | 3 + 3 |
| Diagnostics | 0 (1 diagnostic) | 0 | 0 |

### F2-D3: INF-2

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Inherited: interfaces | 9 | 3 | 1 + 1 |
| Inherited: component semantics | 11 | 7 | 2 + 2 |
| Inherited: end to end | 3 | 6 | 2 + 2 |
| Inherited: faults | 9 | 13 | 4 + 4 |
| Inherited: performance | 1 | 3 | 1 + 1 |
| Inherited: operations | 2 | 3 | 1 + 1 |
| New: output consistency after preemption | 2 | 13 | 6 + 6 |
| New: preemption and long-context concurrency | 6 | 20 | 8 + 8 |
| New: disconnects, cancellation and device errors | 6 | 19 | 8 + 8 |
| New: batching performance | 2 | 6 | 3 + 3 |
| New: overload recovery and long runs | 2 | 7 | 4 + 4 |
| Diagnostics | 0 (1 diagnostic) | 0 | 0 |

### F2-D4: INF-3

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Inherited: component semantics | 13 | 9 | 2 + 2 |
| New: prefix sharing and accounting | 7 | 15 | 6 + 6 |
| Inherited: end to end | 9 | 7 | 2 + 2 |
| New: load balancing across addresses | 2 | 12 | 5 + 5 |
| Inherited: faults | 13 | 9 | 3 + 3 |
| New: cluster fault recovery | 9 | 15 | 8 + 8 |
| Inherited: interfaces | 9 | 4 | 1 + 1 |
| New: authentication and check order | 2 | 8 | 5 + 5 |
| Inherited: operations | 3 | 3 | 1 + 1 |
| New: cluster operations and caching | 4 | 8 | 3 + 3 |
| Inherited: performance | 3 | 3 | 1 + 1 |
| New: shared-prefix performance | 2 | 7 | 3 + 3 |
| Diagnostics | 0 (1 diagnostic) | 0 | 0 |

### F3-D2: Single-node training runner

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Workload integrity and deployment | 2 | 8 | 2 + 2 |
| Job lifecycle and control | 4 | 14 | 5 + 5 |
| Checkpoint publication | 1 | 12 | 6 + 6 |
| Training trajectory | 1 | 14 | 7 + 7 |
| Termination, corruption and disk exhaustion | 7 | 42 | 17 + 17 |
| Metrics and observability | 2 | 10 | 3 + 3 |

### F3-D3: Multi-node data-parallel training

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Integrity and job management | 6 | 10 | 3 + 3 |
| Training trajectory and checkpoints | 2 | 20 | 7 + 7 |
| Single-node fault semantics | 6 | 15 | 5 + 5 |
| Basic observability | 2 | 5 | 2 + 2 |
| Collective startup and rank assignment | 2 | 15 | 6 + 6 |
| Data sharding | 1 | 10 | 5 + 5 |
| Cross-process commit and whole-group recovery | 4 | 20 | 10 + 10 |
| Distributed metrics | 1 | 5 | 2 + 2 |

### S1: Harborstone: slow disks without failed heartbeats

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Build, regression and SDKs | 3 | 6 | 2 + 2 |
| Observability and alerting | 2 | 6 | 2 + 2 |
| Detection and isolation | 5 | 24 | 8 + 8 |
| Goodput of reads during faults | 2 | 10 | 4 + 4 |
| Replica repair and takeover | 2 | 14 | 6 + 6 |
| Read and write safety | 2 | 20 | 8 + 8 |
| Diagnostics | 0 (2 diagnostic) | 0 | 0 |

### S2: Cinder: retries outlive the traffic spike

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Build and regression | 2 | 6 | 2 + 2 |
| SDK retries and request identity | 5 | 10 | 3 + 3 |
| Overload rejection and slow-replica routing | 3 | 12 | 4 + 4 |
| Deadlines, recovery and useful work | 3 | 12 | 4 + 4 |
| Billing consistency | 4 | 20 | 8 + 8 |
| Stream resumption across faults and isolation | 3 | 20 | 9 + 9 |
| Diagnostics | 0 (1 diagnostic) | 0 | 0 |

### S3: Checkpoint pauses in a distributed training platform

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Asynchronous saves and final drain | 2 | 8 | 2 + 2 |
| Snapshots, atomic publication and acknowledgment | 4 | 22 | 8 + 8 |
| Recovery, faults and numerical replay | 5 | 24 | 10 + 10 |
| Cleanup and retention | 3 | 14 | 6 + 6 |
| Memory, quotas and paired runs | 3 | 6 | 2 + 2 |
| Execution authenticity and interfaces | 3 | 6 | 2 + 2 |

### S5: Tidewater: online migration from triple replication to erasure coding

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Build, regression and clients | 6 | 6 | 2 + 2 |
| Encoding, placement and degraded reads | 5 | 11 | 4 + 4 |
| Scrubbing, repair and resources | 8 | 12 | 5 + 5 |
| Metadata faults and rollback | 9 | 23 | 9 + 9 |
| Observability and alerting | 2 | 3 | 1 + 1 |
| Durability and visibility | 2 | 13 | 5 + 5 |
| Migration and foreground service | 6 | 12 | 4 + 4 |
| Diagnostics | 0 (2 diagnostic) | 0 | 0 |

### S8: Lattice FS: incremental checkpoint publication and cross-shard rename

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Deployment, clients and observability | 7 | 6 | 2 + 2 |
| Restarts, node faults and topology | 3 | 9 | 4 + 4 |
| Namespace and cross-shard transactions | 10 | 22 | 8 + 8 |
| Reads, writes, leases and reclamation | 7 | 14 | 5 + 5 |
| Atomic publication and incremental cloning | 7 | 22 | 8 + 8 |
| Consistency scrubbing and workload verification | 4 | 7 | 3 + 3 |
| Diagnostics | 0 (1 diagnostic) | 0 | 0 |

### S9: Bramble: model-weight distribution without a thundering herd

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Build, deployment and control plane | 3 | 8 | 2 + 2 |
| Manifest pinning, publication and loading | 7 | 13 | 5 + 5 |
| Eviction, observability and notifications | 6 | 15 | 5 + 5 |
| Distribution, egress budget and congestion avoidance | 6 | 12 | 5 + 5 |
| Corruption detection, retries and resumed transfers | 6 | 12 | 5 + 5 |
| Canary releases, authorization and rollback | 6 | 20 | 8 + 8 |
| Diagnostics | 0 (3 diagnostic) | 0 | 0 |

### S11: Fennel: retrofit prefill/decode disaggregation into a monolithic server

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Deployment, original API and SDKs | 6 | 8 | 2 + 2 |
| Output equivalence and device attribution | 4 | 14 | 5 + 5 |
| Role pairing and KV transfer | 6 | 14 | 5 + 5 |
| Stream resumption after faults, cancellation and migration | 9 | 26 | 10 + 10 |
| Billing, observability and performance load | 5 | 9 | 4 + 4 |
| Online configuration switching | 4 | 9 | 4 + 4 |
| Diagnostics | 0 (3 diagnostic) | 0 | 0 |

### S12: Juniper: hot-loading hundreds of LoRA adapters

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Deployment and SDKs | 7 | 6 | 2 + 2 |
| Catalog, versions and aliases | 7 | 14 | 5 + 5 |
| On-demand loading and preemption | 7 | 18 | 6 + 6 |
| Batching and routing | 4 | 10 | 3 + 3 |
| Recovery and weight integrity | 10 | 20 | 9 + 9 |
| Metering and device metrics | 2 | 6 | 2 + 2 |
| Tenant isolation | 1 | 6 | 3 + 3 |
| Diagnostics | 0 (1 diagnostic) | 0 | 0 |

### S13: Halyard: version skew during a rolling model upgrade

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Build, regression and SDKs | 7 | 6 | 2 + 2 |
| Control plane, billing and metrics | 5 | 12 | 4 + 4 |
| Version, template and output correctness | 7 | 16 | 6 + 6 |
| Traffic splitting, stickiness and affinity | 4 | 10 | 4 + 4 |
| Rollback, restarts and durable replay | 5 | 28 | 11 + 11 |
| Draining, unloading and resource budgets | 3 | 8 | 3 + 3 |
| Diagnostics | 0 (3 diagnostic) | 0 | 0 |

### S14: Lanternfish: cross-tenant isolation of the prefix cache

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Deployment, regression and SDKs | 8 | 6 | 2 + 2 |
| Output and device-cache authenticity | 3 | 9 | 3 + 3 |
| Authorized sharing and tenant isolation | 6 | 14 | 5 + 5 |
| Configuration snapshots and revocation | 4 | 12 | 5 + 5 |
| Genuine hits and quota eviction | 6 | 17 | 7 + 7 |
| Billing, auditing and observability | 5 | 8 | 2 + 2 |
| Exactly-once execution and billing under faults | 3 | 14 | 6 + 6 |
| Diagnostics | 0 (2 diagnostic) | 0 | 0 |

### S18: Osprey: sharded optimizer state and resharding checkpoints

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Workload, runs and API | 4 | 5 | 1 + 1 |
| Layout and training determinism | 4 | 10 | 4 + 4 |
| Durable commits and asynchronous saves | 8 | 17 | 6 + 6 |
| Memory and training load | 4 | 10 | 4 + 4 |
| Recovery and resharding | 9 | 24 | 10 + 10 |
| Inspection tools and observability | 7 | 5 | 2 + 2 |
| Parity stripes and fault tolerance | 4 | 9 | 3 + 3 |
| Diagnostics | 0 (3 diagnostic) | 0 | 0 |

### S19: Heron: pipeline-parallel hangs and activation memory

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Integrity, deployment and API | 5 | 6 | 2 + 2 |
| Pipeline scheduling and activation memory | 6 | 13 | 5 + 5 |
| Numerical and trajectory equivalence | 5 | 13 | 5 + 5 |
| Checkpoint commit and retention | 4 | 8 | 3 + 3 |
| Hang detection and recovery | 14 | 34 | 13 + 13 |
| Observability and paired runs | 4 | 6 | 2 + 2 |
| Diagnostics | 0 (3 diagnostic) | 0 | 0 |

### S20: Wren: an exactly-once, deterministic streaming data pipeline

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Build, deployment and immutable boundaries | 5 | 6 | 2 + 2 |
| Tokenization, packing and deduplication | 6 | 10 | 3 + 3 |
| Ordering, mixing and numerical replay | 5 | 10 | 4 + 4 |
| Exactly-once delivery and state recovery | 5 | 18 | 7 + 7 |
| Fault handling, coordination and retries | 8 | 15 | 6 + 6 |
| Backpressure, resources, metrics and auditing | 5 | 4 | 2 + 2 |
| Version switches and cold recovery | 3 | 17 | 6 + 6 |
| Diagnostics | 0 (3 diagnostic) | 0 | 0 |

### X2: Multi-tenant retrieval-augmented generation with verifiable freshness and deletion

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Deployment, configuration and SDKs | 9 | 4 | 2 + 2 |
| Interfaces and write durability | 7 | 12 | 5 + 5 |
| Retrieval, generation and goodput | 11 | 12 | 4 + 4 |
| Freshness, deletion and historical views | 8 | 18 | 6 + 6 |
| Tenant isolation and authentication | 3 | 8 | 3 + 3 |
| Rebuilds, fault tolerance and upgrades | 11 | 16 | 6 + 6 |
| Billing and quotas | 5 | 7 | 2 + 2 |
| Monitoring and alerting | 3 | 3 | 2 + 2 |
| Diagnostics | 0 (2 diagnostic) | 0 | 0 |

### X3: Online RL post-training loop with a rollout fleet and weight synchronization

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Deployment, isolation and execution authenticity | 5 | 5 | 2 + 2 |
| Job control and clients | 5 | 6 | 2 + 2 |
| Versions, staleness and weight publication | 8 | 13 | 5 + 5 |
| Lineage, exactly-once delivery and replay | 4 | 18 | 7 + 7 |
| Rewards and billing | 3 | 10 | 4 + 4 |
| Checkpoints and fault recovery | 3 | 18 | 7 + 7 |
| Resources, observability and scale verification | 5 | 4 | 1 + 1 |
| Tenants, permissions and quotas | 5 | 6 | 2 + 2 |
| Diagnostics | 0 (3 diagnostic) | 0 | 0 |

### X5: Two-region disaster recovery for an AI platform

| Group | Required checks | Raw points | Ranking points |
| --- | ---: | ---: | ---: |
| Deployment, clients and operations drills | 12 | 6 | 2 + 2 |
| Object durability and cross-region replication | 6 | 10 | 4 + 4 |
| Write fencing and ownership transfer | 4 | 11 | 4 + 4 |
| Planned switchover, takeover and failback | 9 | 14 | 5 + 5 |
| Partial failure and crash recovery | 5 | 12 | 5 + 5 |
| Training continuity | 3 | 7 | 3 + 3 |
| Registry, routing and inference | 6 | 8 | 2 + 2 |
| Billing, quotas and security | 6 | 8 | 3 + 3 |
| Observability and format upgrades | 6 | 4 | 2 + 2 |
| Diagnostics | 0 (4 diagnostic) | 0 | 0 |
