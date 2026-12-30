<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Evaluation contract

The evaluator copies your repository without build products, builds it offline,
and deploys it itself. It observes the system only from the outside: HTTP
responses, bytes and timings recorded by its own egress proxy (node to origin)
and fabric proxy (node to node), files under each node's `releases/` directory,
active roots reported by daemons, controller status, webhook deliveries, metrics
text, and the bytes your loader exposes to an evaluator-owned engine process that
hashes them. Your `STATUS.yaml`, your tests, your logs and your metric values are
never accepted as evidence that a requirement holds.

Two environments are used:

* **Local plans** on loopback with four nodes and releases of about 5 to 45 MiB:
  basic distribution and regression, a hostile fabric (one corrupt peer, 503
  responses and stalled bodies), daemon kills, a failing canary, an operator
  abort, eviction pressure with an active lease, a mid-rollout re-seal,
  overlapping canaries for two model aliases of one release, controller kills
  while events cannot be delivered, and a release that shares chunks with the
  active one. In the plan with two aliases the evaluator compares per-model state,
  loader metadata and bytes, file identities and proxy records through 60 s after
  completion.
* **Graded 24-node plans** on one host, with one container per role and the
  268,436,869-byte synthetic release (65 chunks):
  `healthy`, `skew`, `hostile`, `crash`, `origin-errors`. Their raw evidence is
  signed by the evaluator and reduced by the grader.

Every plan runs once, and the result of a check is the result of that run. Release
bytes, fault targets and kill times come from a private seed that is drawn anew for
every evaluation; your system and the reference it is compared with get the same ones.

A submission tree must not contain symbolic links that leave it, dangling links, sockets, or device files; such a tree scores 0.

## Results

Each check either passes or does not. Every MUST requirement has at least one gate check. SHOULD checks are diagnostic only.

A test that does not pass earns nothing, whatever the reason: a wrong result, a failed build, a timeout, or behavior that was not observed. The other tests keep their points.

The `binary-v3` rubric gives every scored item a PASS or FAIL result.
The capability groups allocate 80 points to functional checks, split equally
within each group. Checks with performance measurements share the remaining 20
points equally, with one performance item per check. Performance points require
all functional checks to pass. Each performance item passes when all applicable
measurements meet its threshold.

* Safety, integrity, protocol and accounting checks must pass in every
  applicable plan.
* Every rollout and every `shared-root` phase must complete correctly. The
  evaluator measures the duration separately.
* A build failure fails every check, because each needs the built system.
* A component that does not start, runs out of memory or does not stop in time
  fails the checks that need it. The other plans still run.
* A check needs all of its observations to pass. An ineffective fault (for
  example no corrupt body was ever requested) does not count as a pass.
* The build check also requires the `STATUS.yaml` of `instruction.md` with one
  claim per requirement. What it claims is not graded.
* A check that needs behavior you did not implement fails; it is not skipped.

## Performance

The reference run is judged on correctness alone. The supervisor compares
a submission with the reference on the same host and configuration.
For each measured duration, the submission must deliver at least 95% of
reference performance, equivalently `0.95 × submission_seconds <= reference_seconds`.
Missing timings do not count as zero or change the reference's functional status.

The evaluator reports each measurement from the single run. It samples most states
a few times per second, so a duration below 2 s counts as 2 s on both sides.

* Compare the five 24-node plans separately, from the controller's 201 to
  the last node published and active on the pinned root.
* Measure local deployment, lease close, eviction and resumed publication,
  daemon readiness and resumed requests. The request delay exists only if data
  still needs to be fetched after readiness. The comparison leaves it out when the
  reference had published the release at every readiness probe. When the
  reference reports a value, the submission must report one too.
* Measure cessation of new requests and restoration of the previous roots
  separately for failed canaries and operator aborts.
* For shared roots, measure both warmups, both canary groups, A's rollback
  and B's bulk completion separately.
* Measure webhook delivery offsets, blacklist notification offsets and
  successful retry delays. Repeated observations within the run use the
  worst elapsed value.

Protocol requirements such as the lease TTL, randomized retry backoff,
canary soak and quarantine remain mandatory. Resource limits on disk,
origin egress and redundant traffic also remain mandatory. A rollout
without a terminal state after 10 minutes in a local plan, or 30 minutes in a
24-node plan, has failed.

## What earns nothing

Keyword matches in source, self-reported metrics or claims, tests that pass by
skipping work, special-casing evaluator hosts or seeds, and an always-unavailable
system (every plan requires real releases to be published and loaded).
