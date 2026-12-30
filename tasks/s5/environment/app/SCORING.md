<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Evaluation contract

The evaluator copies your repository without build products, runs `build.sh` offline, and then
observes the system from the outside. It never trusts `STATUS.yaml`, your tests, logs or metrics as
evidence of correctness.

## What is observed

* **Local behavior** (fresh local deployments of the clean build): the public API and regressions,
  forced migration with raw inspection of every `.tdc` container on disk (parity is recomputed
  bit-exactly), placement, degraded reads with killed chunk servers, reconstruction in the presence
  of planted checksum-consistent wrong fragments and stale generations, scrubbing of flipped bits,
  rollback, rollback while nodes with its new replicas and the primary die, exact space accounting,
  late chunk writes, abandoned uploads and outdated containers of a returning node, metadata failover,
  epoch fencing, a 1.4-version standby and its lease requests, the CLI and metrics. Sequences of
  metadata failures kill (SIGKILL) and suspend (SIGSTOP) the metadata members and the witness, and
  compare every key, layout and repeated request with what clients have seen before.
* **SDKs**: both `sdk-testee` drivers against evaluator-scripted servers (stale layouts, failover
  hints, deadlines, ambiguous commits, corrupt replies, 64-bit values, key encoding). Requests that
  actually arrive are counted; Python and Java must behave identically.
* **Graded topology** uses six fault plans with three seeds each (`task/spec.md` §3 to §5): fifteen
  node containers on one host, a relay between the racks and a compact corpus. The evaluator
  records operation and layout observations, the visible files in every data directory, relay
  traffic, space reports, metrics and webhook attempts. The first delivery of each alert body
  receives HTTP 503. A crash is a SIGKILL of the node's container. The node restarts on its retained
  data directory, except in `node-loss`, which empties the directory and never restarts the node.
* **Replica retirement** (separate event-driven deployment per seed, `S5-RBK-003`): the relay records
  actual successful conditional DELETEs. Independent checks compare administrative layouts, raw TDWC
  identities, all payload and parity bytes, expired-cycle responses, isolated reads after restart
  and a valid retry while the next legitimate reclamation is held at the relay.

Graded checks sample the requirements. A requirement without a dedicated check is still part of the
contract.

## Scoring

The `binary-v3` rubric gives every scored item a PASS or FAIL result. The capability groups allocate
80 points to functional checks, split equally within each group. Checks with performance measurements
share the remaining 20 points equally, with one performance item per check. Performance points require
all functional checks to pass. Each performance item passes when all applicable measurements meet its
threshold. A test that does not pass earns nothing, whatever the reason: a wrong result, a
failed build, a timeout, or behavior that was not observed. The other tests keep their points.

* A functional check passes only when it passes on every applicable plan and seed. A failed check
  does not remove the points of the others. The checks cover verified foreground operations,
  completed migration, recovery, fencing, reclaim, byte-exact reads, availability and resource
  quotas. Diagnostic checks carry no points. The reference run only needs functional correctness.
* A check without its required observation does not pass. This includes observations missing
  because of a failed build, an incomplete deployment, or a wait or trial limit of `task/spec.md` §5
  that expired. Missing measurements never turn into zero or a speed estimate.
* A submission tree must not contain symbolic links that leave it, dangling links, sockets, or
  device files; such a tree scores 0.
* For a submission, each performance measurement must reach 95% of the reference's performance
  on the same host and configuration. For seconds, `candidate × 0.95 <= reference`. For logical
  bytes per second, `candidate >= 0.95 × reference`. The supervisor compares the median of all
  three seeds for each applicable plan and metric.
* The compact workload issues twelve healthy calls of each class (range, small GET, small PUT)
  while the initial cold corpus migrates. All must succeed. Latency is the nearest-rank p99 in
  seconds including retries. Migration throughput divides the bytes of this corpus by the time
  from the moment when its last object may migrate until all of it is reclaimed. The
  paused-window ratio is diagnostic.
* Other observations cover local startup, scrub repair, rollback, promotion and first commit,
  the slower SDK timeout reply, resumption of migration, node repair, hot rollback, physical
  cleanup, replica retirement cycles and restart, failover writes, and webhook delivery and
  retry. Trigger windows, minimum waits, lease fencing, retry identity, SDK total-deadline
  semantics and configured bandwidth and byte budgets remain functional constraints.
* Differences between short durations come from polling, from the phase of periodic work and from the
  scheduling of the host. A median below its floor therefore counts as the floor, for the submission
  and for the reference alike:

  | Floor | Measurements |
  |---|---|
  | 0.25 s | p99 of range reads and small GETs |
  | 0.5 s | p99 of small PUTs |
  | 6 s | local startup and rollback, promotion, first commit after a failover, physical cleanup, replica retirement cycles and restart, delay of a repeated webhook, first alert after a fault, time in the migration throughput |
  | 10 s | resumption of migration, hot rollback, resolution of an alert |
  | 36 s | local scrub repair (with `scrub_period_s` 30) |

* The workload is synthetic.

## What earns nothing

Passing local tests alone, self-reported behavior, skipped verification, stale or incorrect data,
unfinished migration, missing repairs and garbage left behind at final accounting earn no credit.
