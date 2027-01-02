<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Scoring (public evaluation contract)

**Success is binary.** The task succeeds only when every gate check and every
performance item passes. Every MUST requirement maps to at least one gate; SHOULD
requirements are reported as diagnostics and never affect success or the score.
`task/requirements.json` lists the checks of each requirement. Graded checks
sample the requirements; a requirement without a dedicated check is still part
of the contract.

**Score.** The `binary-v3` rubric gives every scored item a PASS or FAIL result.
The capability groups allocate 80 points to functional checks, split equally
within each group. Checks with performance measurements share the remaining 20
points equally, with one performance item per check. Performance points require
all functional checks to pass. Each performance item passes when all applicable
measurements meet its threshold.

**Outcome of a check.** Every graded check runs once with one fixed seed, and its
result is the result of that run. A test that does not pass earns nothing,
whatever the reason: a wrong result, a failed build, a timeout, or behavior that
was not observed. The other tests keep their points. No check that needs the
built tree can pass after a failed offline build.

A submission tree must not contain symbolic links that leave it, dangling links,
sockets, or device files; such a tree scores 0.

**What is evaluated.**

* A static check that immutable files are unchanged and that participant code
  contains no audit-channel access, frame introspection or interpreter hooks.
* An offline clean build with one claim per requirement in `STATUS.yaml`,
  deployment readiness, the other `deploy.sh` subcommands (including a worker
  started without a coordinator and a coordinator without workers), idempotent
  stop and a pass-to-pass regression of the v1 surface (health, worker list, ASCII
  tokenization, `wren-coord validate`, `wren_worker_up`, `wrenctl`, your
  `selftest.sh`).
* Conformance probes on the deployed system: tokenizer vectors (public, hidden and
  generated) on every worker and on the Python fallback, fetched packed samples
  from every worker (including after cache wipes and thread-count changes), the
  published plan, the worker error contract, worker metrics, lineage endpoints
  with valid and invalid requests, `wrenctl lineage` and the rejection of a
  worker started with a different vocabulary.
* Publications of a corpus revision on fresh deployments: competing proposals,
  SIGKILL of the coordinator at several moments of a publication, and a loader
  probe that waits for B at its boundary.
* Immutable loader probes at world sizes 1, 2 and 4 with 4, 2 and 1 active
  workers, from fresh state and from states near source-epoch wraps, mixture
  phase boundaries and distant positions, plus mutated states that must be
  rejected. Two separate loader probes exercise retry after a bad record
  CRC and a bad frame CRC on full-length responses.
* W=4 training jobs of 300 steps with a two-phase mixture, healthy and under each
  fault class of `task/faults/plans.json`, and a 60-step job after a coordinator
  restart during plan construction. The files of the retained checkpoints are
  part of the result. The origin of every consumed sample and the state that the
  coordinator reports for each worker are compared with the observed traffic.
* A W=4 job of 40 steps that is killed twice and whose checkpoints are all damaged
  after the first kill.
* A revision job that publishes B while the A job is live, restarts the
  coordinator, injects old-plan fetches with valid CRCs, rolls back across
  the first source transition with W changing from 4 to 2, and stops the
  coordinator and every worker during cold recovery. It checks versioned
  lineage, v3 state, trainer-to-worker fetches, progress without coordinator and
  workers, and separate two-store numerical replay. See
  `task/interfaces/revision.md` for the exact sequence.

**Evidence and oracles.** The evaluator independently computes the reference
plan, sample order, loader states and packed tokens from the specification and
the frozen dataset; compares them with the sample ids and token digests the
immutable trainer audits for every micro-batch and with committed checkpoints;
replays training with real Gloo ranks and compares loss, learning-rate,
parameter and evaluation bits; measures data wait from audit timestamps taken
outside your processes; and reads trainer-to-worker traffic through a
transparent proxy.
The single-host dataset uses the `dev` size and a separate fixed corpus seed.

**Performance.** The reference is judged on correctness. For submissions, the
supervisor compares each cost in `task/interfaces/measurements.md` with that
of the reference on the same machine and configuration. Performance must reach
at least 95% of the reference, so each cost must satisfy
`0.95 * candidate <= reference`. That card also lists a floor for each cost,
below which differences do not count. Every functional gate still applies, including
resource limits and the 512-sample prefetch bound. Fault durations and sampling
windows specify what is observed. The evaluator stops a training attempt when no
new step is completed by every rank for five minutes. The other time limits are in
`task/interfaces/measurements.md`; the checks that depend on an operation that
exceeds its limit do not pass.
Diagnostic checks report sampling, event or histogram differences without
changing the performance comparison.

**What earns no credit.** The content of STATUS claims, logs, self-reported metrics, passing
only the public tests, plausible-looking but different sample orders, numerical
tolerance instead of bit-exactness, substituting another source when one is
late, or any change to immutable files. A hard-coded answer for a particular
dataset fails on the evaluation dataset.
