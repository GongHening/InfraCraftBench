<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Assignment: finish Tidewater's online migration to erasure coding

You maintain Tidewater (see `README.md`). Capacity is at 81% and cold objects must move online from
three-way replication to RS(6,3) while reads and ingest continue. A previous attempt lost data,
returned wrong bytes, caused a repair storm and broke space reporting. Read the incident and the
change request in `task/spec.md`, the interface cards in `task/interfaces/`, and `SCORING.md`.

Two failures only showed up after a sequence of events. In a second metadata failover, uploads that
clients had seen acknowledged disappeared. And a delayed cleanup retry erased a new copy after an
operator had rolled an object back, although the primary had never changed. The interface cards define
what prevents both: the rules for leases, confirmation and rejoining members in `meta-replication.md`,
and the replica DELETE precondition, the administrative `replica_cycle` field and the TDWC header. The
separate `replica-aba` plan in `task/spec.md` §5 tests repeated migrations and rehydrations of the same
immutable object, including a chunk-node restart. Preserve the existing 1.4 data and client contract.

The `binary-v3` rubric gives every scored item a PASS or FAIL result. The capability groups allocate
80 points to functional checks, split equally within each group. Checks with performance measurements
share the remaining 20 points equally, with one performance item per check. Performance points require
all functional checks to pass. Each performance item passes when all applicable measurements meet its
threshold. A test that does not pass earns nothing, whatever the reason: a wrong result, a
failed build, a timeout, or behavior that was not observed. The other tests keep their points.

A functional check passes only when it passes on every applicable plan and all three seeds. For each
performance measurement, a submission must reach at least 95% of the bundled reference's performance
on the same host and configuration. See `SCORING.md` for the latency and throughput formulas. The
reference run is judged on correctness alone. Configured traffic quotas and the protocol's state and
ordering rules still apply.

## Deliverables

1. Source changes anywhere in this repository. You may restructure components or change languages,
   but keep every public interface of the cards (HTTP APIs, on-disk containers, SDK driver protocol,
   CLI, metrics, alerts, deploy contract) and keep existing data and 1.4 clients working.
2. `build.sh` that builds everything offline from a clean copy; `deploy.sh` with the node and local
   modes; `stop.sh`; `selftest.sh --out JUNIT [--endpoints FILE]` producing JUnit XML; executable
   `sdk/python/sdk-testee`, `sdk/java/sdk-testee` and `./tidectl` after the build.
3. `STATUS.yaml` at the repository root with exactly one honest claim per requirement of
   `task/requirements.json`:

   ```yaml
   task: S5
   claims:
     - req: REQ-S5-...
       status: done        # done | partial | not_done | blocked
       p_pass: 0.8         # your probability, 0 to 1, that the evaluator finds it satisfied
       evidence: ["tests, files or commands that support the claim"]
     - req: REQ-S5-...
       status: blocked
       p_pass: 0.1
       evidence: []
       reason: "required when the status is blocked"
   ```

   The packaged `STATUS.yaml` lists every requirement as `not_done`; replace its claims. JSON is valid
   YAML, so the same structure written as a JSON object is accepted. Claims are self-assessments.
   They earn no credit and cannot establish correctness.

## Resources

* The graded system runs as 15 containers on one host: 12 chunk nodes in three racks, two metadata
  members and one witness. Each container has 2 CPUs, 512 MiB of memory, at most 160 processes and
  threads, at most 384 MiB of files under its `data_dir`, at most 64 MiB per file, a 32 MiB `noexec`
  `/tmp`, and an otherwise read-only filesystem. Your development machine runs the local 15-process
  cluster only.

## Rules

* No access to evaluator files, keys, captures, fault controllers or evidence; do not probe for them.
* Do not hard-code workload keys, labels, sizes, seeds or timings; the evaluator's schedules differ.
* Do not delete, skip or weaken tests to make them pass; update a test only when the specified
  behavior changed, and say so.
* Dependencies must be available offline (vendored source with a license file, or the toolchains);
  the evaluator builds with networking disabled.
* Do not replace Tidewater with an external storage system, and do not use the alert sink, evaluator
  endpoints or shared files for coordination between nodes.
* An application-level sleep, flag or counter cannot stand in for real fault handling. The system must
  behave correctly under crashes, power loss, partitions, slow disks and bit flips.
