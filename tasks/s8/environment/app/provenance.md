<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Provenance and limitations

Lattice FS, its incident and every number in `task/spec.md` and
`task/workload/incident.csv` are synthetic and were written for this benchmark task.
There was no Lattice FS deployment, no real incident report, no contributed
first-hand account and no imported trace. The code was written from scratch for this
scenario; it is not derived from the benchmark's ladder tasks, their reference
solutions or any open-source project, and no third-party source code is included.

The design uses these public distributed-systems concepts. The references
provide background and no text is reproduced from them.

* Raft-style leader election and log replication (Ongaro and Ousterhout, "In Search
  of an Understandable Consensus Algorithm", USENIX ATC 2014) for the shard KV.
* Chain replication (van Renesse and Schneider, OSDI 2004) for chunk servers.
* Write intents with a transaction record for cross-shard commit, as popularized by
  Percolator (Peng and Dabek, OSDI 2010) and two-phase commit generally.
* POSIX `rename`, `link`, `unlink` and `rmdir` semantics (IEEE Std 1003.1); the task's
  namespace card fixes its own error precedence where POSIX leaves a choice.
* Linearizability (Herlihy and Wing, 1990) and the Wing-Gong search with Lowe's
  memoization, used by the evaluator's checker.

The failure modes in the incident (non-atomic directory promotion during leader
failover, garbage collection racing open files, leaked orphan chunks, listings
showing half-written checkpoints, wrong bytes from a failing disk, a process that
hangs and continues, unit and errno mismatches across language boundaries) are
generic patterns of disaggregated storage systems; their particular combination,
timeline and magnitudes are invented.

The compact filesystem spans five languages. Its synthetic fault, power-loss
and clock-skew scenarios have no independent realism or calibration data.
The repository license applies to the task material.
