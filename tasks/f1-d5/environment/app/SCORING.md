<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Scoring contract

The `binary-v2` rubric gives every scored item a PASS or FAIL result. The capability
groups allocate 100 points to functional checks, split equally within each group.
This task has no separate performance points: the latency and throughput limits
belong to a functional check. Checks of SHOULD requirements are diagnostic: they are
reported and carry no points.

PASS means every asserted predicate was observed; FAIL means a counterexample,
contract violation, missing required submission artifact or missing observation.
A test that does not pass earns nothing, whatever the reason: a wrong result, a
failed build, a timeout, or behavior that was not observed. The other tests keep
their points. A diagnostic check never changes the result of a scored one.

A submission tree must not contain symbolic links that leave it, dangling links, sockets, or device files; such a tree scores 0.

The deployment check covers the deliverables as well: `selftest.sh` exists and is
executable, and `STATUS.yaml` matches its schema with exactly one claim for each
requirement. The claims and the self-test results are not judged.

Every graded check runs once with one fixed seed, and its result is the result of
that run. Graded checks sample the requirements; a requirement without a dedicated
check is still part of the contract.

The external grader rebuilds from source and probes KVP/HTTP and native SDKs.
It owns its codec, expected values, raw histories, scheduled arrivals and clocks.
Submission STATUS.yaml, selftest success, metrics claiming a move, or a claimed
history verdict never substitute for observed bytes, operations or OS/fault
receipts. The grader sources are not part of the starter.
