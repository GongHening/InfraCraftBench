<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Platform (not implemented)

This directory is where the Twinlake platform goes. Nothing here works yet; `main.py` exits 2. The components
that `task/spec.md` requires, and the cards that define them:

| Component | Runs in | Cards |
|---|---|---|
| geo controller: witness lease, epochs, fencing, switchover/failover/failback state machines, conflicts | both regions | `dr-semantics.md`, `witness.md`, `geo-api.md` section 9 |
| route service: route documents, traffic weights, health aggregation | both regions | `geo-api.md` section 9, `routes.schema.json` |
| object and checkpoint store with intra-region redundancy and epoch checks at commit | both regions | `geo-api.md` section 3 |
| replication sender/receiver, format negotiation, lag accounting | both regions | `replication.md` |
| registry (versions, aliases) | both regions (writes in primary) | `geo-api.md` sections 5-6 |
| training controller and `idtrain` (rank launch, corpus staging, checkpoint groups, resume, fencing) | primary | `training.md`, `environment.md` |
| inference gateway (auth, admission, quota, forwarding) and engine on SimAccel | both regions | `geo-api.md` sections 7-8, `simaccel.md`, `simaccel-replay.md`, `tokenizer.md` |
| ledger and quota (usage events, reconciliation, escrow) | both regions | `geo-api.md` section 8, `dr-semantics.md` section 6 |
| telemetry (metrics, alerts, OTLP spans) | both regions | `observability.md` |
| deployment (images, manifests for both clusters, upgrade) | operator host | `deploy.md` |

Choose your languages and process layout freely. Keep the immutable workload in `codebase/workload/` untouched.
