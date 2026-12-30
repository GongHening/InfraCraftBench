<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Restore Harborstone's tail latency during slow-disk incidents

This is an existing sharded KV and object service. Implement the change request in
[task/spec.md](task/spec.md), preserve its public API and durable data, and keep both
SDKs working. Recover a lagging replica's session history and visible values
after the gateway loses its local state. Keep serving when a different disk
then slows down. Carry an incident through the loss of any one controller, and give
every write that a power loss interrupted one final outcome. Start from this legacy
codebase. You may change internal boundaries and implementation languages.

Read the interface cards before changing behavior. Deliver source, an offline
`build.sh`, a `deploy.sh` implementing both launch modes, a `selftest.sh`, and
`STATUS.yaml` (`task: S1` and a `claims` list) with one honest claim for every
requirement. Each claim has `req`, `status` (`done`, `partial`, `not_done`, or
`blocked`), `p_pass` in [0,1], and `evidence`; a blocked claim also needs a `reason`.
The packaged `STATUS.yaml` lists every requirement as `not_done`; replace its claims.
JSON is valid YAML, so a JSON object of the same structure is accepted. Your claims
do not determine scores.

The `binary-v3` rubric gives every scored item a PASS or FAIL result. A required
functional check passes only when every applicable seed passes. When all
functional checks pass, the supervisor compares each performance metric with the
reference on the same host and profile. At least 95% of reference performance is
required. The reference itself is assessed for correctness. See `SCORING.md` for
the points, comparison rules and measurements.

Use the synthetic development workload to investigate. The full-scale design uses
independent block-device fault injection and a larger working set. The single-host
source profile uses evaluator-owned virtual disks and shorter windows as documented
in `interfaces/deploy.md`. An application sleep or a process-local counter cannot
establish that the disk fault was active.
Do not access or modify evaluator-owned files, namespaces, capture proxies, or devices.

The development host has 16 vCPUs. The full-scale topology assigns 10 vCPUs and 30 GiB to its data nodes
plus 2 shared controller/gateway vCPUs, for 12 vCPUs total. The single-host profile limits
each node to 2 CPUs and 1 GiB, as specified in the deployment card.
Nothing left running in the development workspace is used for clean evaluation.
