<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Clarifications

1. Requirements are cumulative. D5 requires every D2–D4 obligation bound to a
   selected shard where appropriate; a decorative shard table is insufficient.
2. Internal algorithms and language choices are open. Quorum and durability
   semantics, binary contracts and operation deadlines are fixed. So are the file
   conventions in spec.md ("Durability and file layout") and the ports in deploy.md.
3. Power loss differs from SIGKILL. See spec.md for unsynced-byte discard and
   filesystem-metadata semantics. The evaluator observes restart reads, writes and
   fsyncs independently.
4. A duplicate session tuple carries the same key, operation and arguments.
   Changed-body reuse is invalid client input; no unspecified conflict code is
   required. Session scope and retained results are described in kvp.md §12.
5. A routing endpoint may forward a stale route safely or answer WRONG_SHARD. The
   data endpoint of a node that is not a voter of the key's shard, including a
   node the shard has moved away from, must answer WRONG_SHARD. SDKs must handle
   both; attaching the optional RouteEpoch makes cache behavior observable.
6. Cross-shard SCAN is ordered and cursor-stable, with SEM-009 weak consistency;
   D5 does not require snapshot isolation or multi-key transactions.
7. Control/data availability gates require their respective healthy quorums.
   Safety checks remain in force while liveness preconditions are absent.
8. Stable groups have exactly 3 voters. D4 membership fixtures may briefly have
   2–4 during a safe transition; sharding placement gates inspect stable states.
9. Which thresholds decide the SLO? [SCORING.md](../SCORING.md) defines the same-host
   comparison. The absolute p99 and PUT/s figures in `thresholds.json` are diagnostic.
   Workload rates, resource limits and operational deadlines apply independently.
10. Public smoke tests cover only a small subset. Passing selftest is not a
    substitute for the external grader, and STATUS.yaml is a participant report.
