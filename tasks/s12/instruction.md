<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Assignment: hot-loading hundreds of LoRA adapters in Juniper

You own Juniper (`README.md`). Twelve tenants are onboarding 240 adapters, but each of the four
devices has only 8 adapter slots, so adapters must be loaded and unloaded on demand. Implement the
change request in `task/spec.md` across the existing components: tenant-scoped immutable adapter
versions with a movable `latest` alias, deletion, adapter-affinity routing, slot eviction that never
hurts admitted work, operator pins, load scheduling that bounds decode stalls, mixed-adapter batching,
verified and crash-consistent weight caching, recovery after device Reset, engine restart and node
Wipe, per-adapter usage that matches the device, metrics, and consistent Python and Java SDKs.
When all 32 slots are serving long streams, urgent calls for newly promoted releases must
finish while the old streams keep their KV, release, positions and billing identity. See
`REQ-S12-EVI-004` for the full-slot case and the per-tag work budget.
Every MUST of `task/requirements.json` is a gate. Keep the existing API working. On performance
metrics reach 95% of the reference performance under matching conditions as defined in `SCORING.md`.

For this version, the following rules supersede the conditional comparison rule in `SCORING.md`.
The evaluator skips a metric only when it verifies the corresponding condition on the reference run.

* Volume-warm TTFT p95 requires at least 30 eligible requests. A smaller observed population
  qualifies for an exemption only with complete snapshot coverage.
* The adapter gap ratio is exempt when no adapter has at least 20 eligible streams with token gaps
  in the steady window.
* Post-Reset delay is exempt when all affected streams delivered every token before Reset.

When the reference has a measurement, the submission must also have one. Zero counts as a measurement.

The normative interfaces are `task/interfaces/juniper.md`, `sdk.md`, `deploy.md` and the SimAccel
cards (`simaccel.md` interface 0.3, `simaccel.h`, `simaccel.proto`, `tokenizer.md`). You may change
languages, process structure and internal protocols as long as the public contracts hold.

## Deliverables

1. Source changes in this repository (keep `juniper/` or restructure it). The tree may hold only
   regular files and directories; a tree with a symbolic link or special file scores 0.
   Anything below a directory named `.git`, `.idd-build`, `target`, `__pycache__`, `.pytest_cache` or
   `node_modules` is dropped before the graded build.
2. `build.sh` (also `./deploy.sh build`): offline build into `.idd-build/` with the toolchains of
   `toolchains.lock.json`; it must produce `.idd-build/sdk/{python,java}/{sdk-testee,sdk-load}`.
3. `deploy.sh up|status|down` for the five-node inventory. The evaluator measures readiness time.
4. `selftest.sh`: your regression tests; `--endpoints FILE --out FILE` against a deployment and
   `--offline --out FILE` without one, both writing JUnit XML. Grading runs the `--endpoints` form
   after the trial with the API key of tenant `acme` in `JUNIPER_SELFTEST_API_KEY`; it must exit 0
   and report at least one test case and no failure or error (`REQ-S12-OPS-001`,
   `task/interfaces/deploy.md` section 7).
5. `STATUS.yaml` at the repository root with exactly one honest claim per requirement of
   `task/requirements.json`:

   ```yaml
   task: S12
   claims:
     - req: REQ-S12-...
       status: done        # done | partial | not_done | blocked
       p_pass: 0.8         # your probability, 0 to 1, that the evaluator finds it satisfied
       evidence: ["tests, files or commands that support the claim"]
     - req: REQ-S12-...
       status: blocked
       p_pass: 0.1
       evidence: []
       reason: "required when the status is blocked"
   ```

   The packaged `STATUS.yaml` lists every requirement as `not_done`; replace its claims. JSON is valid
   YAML, so the same structure written as a JSON object is accepted. Claims are self-assessments.
   They earn no credit and cannot establish correctness, but a missing file, a requirement without a
   claim or one with two claims fails the build check.

## Budget and resources

16 hours of work and 160,000,000 fresh tokens across you and all your subagents. The graded system
runs on five nodes of 2 vCPU and 6 GiB each (`ctl` plus `d1`..`d4` with one SimAccel 0.3 device of
24 GiB HBM and 8 adapter slots each), an 8 GiB data volume per node and a BlobStore of 100 MB/s per
connection (`task/topology.json`, `task/interfaces/deploy.md`). Device daemons, the BlobStore and the
evaluator's clients run outside these limits.

## Rules

* The grading seed is fixed. Do not consult the grading code or probe the evaluator,
  its salt, admin sockets, BlobStore credentials, checks or results. Do not special-case
  evaluation traffic or particular seeds.
* No hard-coded workload values: request ids, idempotency keys, tenant keys, adapter names, versions
  or release names of the trial plan must not be special-cased.
* Do not disable, skip or weaken tests to make them pass; do not delete regression coverage. Existing
  selftest assertions that contradict the change request should be updated to the new contract; that
  does not count as weakening a test.
* Offline dependencies only: anything not in the standard libraries must be vendored and build
  without network access.
* Never produce tokens that did not come from the device for the request's tag; never fake readiness.
