<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Incident assignment

You maintain Cinder, an inference service used by two client libraries. A short
traffic burst coinciding with one slow accelerator can leave the platform busy
after demand falls. Users see timeouts and repeated charges. The attached
`task/workload/incident.csv` is an authored scenario timeline, not production
telemetry. There are no measured p99 values or claimed recovery observations.

Repair the running system across its existing component boundaries. Preserve the
supported API and the normal-path regressions, meet every MUST in
`task/requirements.json`, and document any limitations in `STATUS.yaml`. You may
change implementation languages while retaining the SDK driver and deployment
interfaces. Read `SCORING.md` before interpreting a local selftest result. Functional
checks must pass. Each scored performance metric must reach 95% of the
reference measured on the same machine with the same configuration.

A second failure mode affects a long stream. The current engine can lose all
network access while its accelerator, process and local clock remain live.
Both clients must complete handoff without two engines continuing to
sample. Read the live-continuation limits in `task/spec.md` and the accounting
rules in `task/interfaces/s2.md`. A successful SIGKILL recovery alone does
not establish safe handoff.

The incident review lists four more problems:

* Callers repeat a request with the same idempotency key while it is still running,
  for example after a short timeout of their own. Each of these calls is executed and
  charged.
* Completed calls are missing from the usage report when billing was unreachable and
  the gateway restarted in the meantime.
* When the network of an engine fails in only one direction, calls keep going to that
  engine and run into their deadlines.
* The ledger of the running release contains repeated charges. Your release takes this
  ledger over and has to turn it into correct billing units.

The supplied system is intentionally incomplete with respect to the new incident
requirements. The incident narrative gives symptoms and effects; the code is the
source of truth for its present behavior. Do not assume a fault flag disappears
because a process restarts. You cannot inspect the evaluator's salt, fault socket,
raw evidence, reference outputs, or signing credentials.

`STATUS.yaml` at the repository root holds `task` and a `claims` list with exactly one
claim per requirement of `task/requirements.json`: `req`, `status` (`done`, `partial`,
`not_done` or `blocked`), `p_pass` (your probability, 0 to 1, that the evaluator finds
the requirement satisfied), `evidence` (a list of tests, files or commands) and, for a
`blocked` claim, a `reason`. The packaged file lists every requirement as `not_done`.
Replace the claims with your self-assessment. Claims earn no credit and cannot
establish correctness.
