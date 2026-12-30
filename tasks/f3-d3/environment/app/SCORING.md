<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Scoring

The `binary-v3` rubric gives every scored item a PASS or FAIL result. The capability
groups allocate 100 points to functional checks, split equally within each group.
A test that does not pass earns nothing, whatever the reason: a wrong result, a failed
build, a timeout, or behavior that was not observed. The other tests keep their points.

A submission tree must not contain symbolic links that leave it, dangling links, sockets, or device files; such a tree scores 0.
This task accepts no symbolic link at all; see `task/interfaces/deploy.md`.

Every graded check runs once with one fixed seed, and its result is the result of
that run.

Strict success requires every check to pass, with a clean build, stable readiness,
no prohibited workload modification, and complete evaluator observations. No token of
stdout, STATUS claim, or platform-reported loss can substitute for them. The content of
the STATUS claims earns nothing, but the file must have the required form.

The grader compares every completed training attempt against independent
deterministic replay, inspects committed tensor and JSON files, reconstructs the
last successful record for each step, and verifies the final model and evaluation
loss using real multi-process Gloo replay. It samples process kills during compute,
during a checkpoint write, during and after publication, during completion and while a
cohort is being replaced, a rank that stops responding, ranks that lose each other,
losses of power on all nodes, corruption fallback with and without an intact
checkpoint, checkpoint publication and retention, both disk-full policies, metric
replacement, cancellation and explicit resume. Further checks cover gang startup
deadlines, rank uniqueness, normative sharding across epoch boundaries, all-rank
checkpoint commit, complete worker-group restart, and per-rank/job throughput metrics.
Checkpoint and process observations come from a privileged evaluator outside the
submission's namespace. See the interface cards for all thresholds and time
definitions.

Graded checks sample the requirements in `task/spec.md`. A requirement without a
dedicated check is still part of the contract.
