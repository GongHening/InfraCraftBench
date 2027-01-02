<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Provenance and realism limits

Twinlake is an original, synthetic scenario written for InfraCraftBench. The name is fictional; the task has no
affiliation with any company, product or cloud provider, and no organisation's incident, architecture, code,
traffic or measurements are reproduced.

General, public engineering ideas inform the design: lease-based leadership with fencing tokens, a third-site
witness to break ties between two sites, asynchronous log shipping with declared recovery point and recovery time
objectives, pointer-after-data ordering for metadata that references blobs, consistent-prefix replication,
escrow-style allocation of a global quota, idempotency keys for exactly-once billing, and W3C Trace Context. These
are textbook and industry-wide notions; no specific system's implementation was used.

Reused InfraCraftBench material: the SimAccel 0.3 device and tokenizer cards (`task/interfaces/simaccel.*`,
`simaccel_core.h`, `sac_pow.c`, `simtok.h`, `tokenizer.md`) are copied unchanged from the repository's F2 family;
the immutable training workload (`codebase/workload/`) is copied from the repository's F3 family with only the
benchmark canary comment line added, and the runtime lock schema is copied unchanged from it. The result service
contract (`task/interfaces/simaccel-replay.md`) comes from the shared SimAccel infrastructure. Everything else
(interface cards, SDK and CLI starters, development tools, generator, tests) was written for this task.

Realism limits, stated plainly:

- The workload is generated (`task/workload/`); it is not a production trace and its rates and sizes are
  workload parameters.
- Performance is compared with a separate reference platform that the benchmark maintains.
- The deployment design uses two kind clusters. Single-host grading emulates regions with
  containers, a WAN proxy, an evaluator witness and per-region clock offsets.
  Real regions fail in more varied ways.
- Model weights are evaluator-generated SimAccel files, not trained models; inference quality is irrelevant,
  only exactness of device outputs is checked.
