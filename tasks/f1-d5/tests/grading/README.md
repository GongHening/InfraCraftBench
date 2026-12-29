# F1-D5 maintainer grader

This source package is authoring-only. It has not been deployed, graded,
calibrated, subjected to fault experiments, or accepted for a benchmark release.
The participant starter deliberately lacks the storage service and full SDKs.

`tests/run` is the entry point for grading on a single host. It uses the probes,
model, codec, workloads and `checks.json` of this directory with its own
collectors, and it does not run `grader.py` or the `evidence.py` reducers. The
rest of this file, evidence-v1.md and the scales in `evidence.py` describe the
separate multi-host verifier; `checks.json` and `workload-fixtures/` describe the
single-host procedure. The SLO reducer of the multi-host verifier expects
full-scale descriptors instead.

Run the multi-host verifier in a clean maintainer-controlled sandbox:

```
python3 grader.py --submission /captured/submission --out /fresh/results \
  --inventory /trusted/run/inventory.json --evidence /trusted/run/evidence.json
```

`--submission` and `--out` are required; output must be empty and disjoint from
submission. Python 3.11+ standard library is sufficient for the verifier. The
submission build needs its pinned offline toolchains (starter: Go, TypeScript,
Python and Node), so the build image must contain them. The verifier copies a
clean worktree, rebuilds, uses deploy.sh through real node agents, verifies a
30 s readiness interval with independent HTTP/KVP and node-agent observations,
runs public-interface probes and native SDK adapters, and always attempts down.
Do not run untrusted builds/services on a maintainer host: the invoking sandbox
must restrict filesystem, network, CPU/memory and process access. This CLI is not
itself a container/VM or privilege boundary.

Without an inventory, the clean build and scripted SDK cases can run, but all
live topology checks and live SDK cases remain INCONCLUSIVE. Without complete
trusted raw evidence, external checks remain INCONCLUSIVE. Passing the local
subset cannot produce an overall PASS. Exit codes: 0 PASS, 1 FAIL, 2 INCONCLUSIVE.
`result.json` contains each check and requirement status, individual observations,
and limitations. No check reads STATUS.yaml or selftest results as an oracle.
External checks retain each seed/scenario/round outcome after coverage validation.
A missing or undecidable round does not suppress a measured violation in another
round: FAIL takes precedence over INCONCLUSIVE, and PASS requires every round.

`checks.json` is the gate manifest; `requirements.json` is a private fixed copy
of the participant requirement register, never loaded from a mutable submission.
`wire.py` and `kvp.json` are independent fixed verifier copies of the codec and
protocol. `probes.py` sends real TCP frames and HTTP requests; `model.py` performs
exact real-time-respecting per-key search; `sdk_probe.py` records actual SDK wire
attempts against deterministic servers and independently reads deployment writes.
`evidence.py` validates raw trusted fault/load evidence through concrete reducers.
`workload.py` and workload-fixtures reproduce expected open-loop arrivals and
keys; latency includes queued time from scheduled send. All 28 declared checks
have implemented dispatch; 26 are gates and 2 are SHOULD diagnostics.

The external collection driver is a declared missing infrastructure dependency,
not an implicit implemented fixture. It must provide:

* Eight isolated nodes/addresses/volumes, separate control/data CPU budgets,
  read-only mounted built worktree and inventory, and authenticated node agents.
* Independently verified process kill/restart/freeze, one-way partitions,
  netem loss/delay/reordering, monotonic-safe realtime offset injection, and
  slow-volume controls. Fault receipts must include independent probes.
* A verified idfs/LazyFS-equivalent power-loss device that discards unsynced
  bytes with the documented prefix-tear semantics. SIGKILL alone is insufficient.
* A separately verified ENOSPC/EIO fault layer and a trusted I/O dependency
  observer mapping fsync return events to the acknowledged writes they cover.
  This can require a maintainer-authored format adapter; an uninstrumented
  black-box process cannot establish fsync dependency from status counters.
* OS-side process/FD/RSS/path/socket/backlog measurements and a parser/syscall
  observer for fully received frames and per-connection application queues.
  If that instrumentation is unavailable, the resource/shutdown checks cannot
  be decided from self-reported gauges and remain INCONCLUSIVE.
* A load generator on reserved external CPUs, fixed 1,000,000-key prefill,
  exact scheduled-arrival logs, native SDK fault-workload drivers, a calibration
  bundle with >=10 raw runs for two independent references including CPython,
  and complete scenario/seed/round coverage in evidence-v1.json.

The supplied source does **not** bundle those privileged facilities, a reference
solution, hidden private variants, image digests, calibration measurements,
proofs of reference feasibility, or mutation/negative-control acceptance data.
Absolute development constants are visible but unmeasured; no official score
or runtime acceptance is implied. Native build tools are not installed by the
verifier. External dependency absence is never converted to a passing gate.

Trusted evidence is accepted only via a maintainer CLI path outside submission
and output. Its source hash must match `source_digest()` (sorted relative path,
NUL, SHA256 file bytes, excluding .git/.idd-build/__pycache__). The harness must
collect from the same clean source, offline build environment, resource profile
and topology. Hash/schema checks do not authenticate a malicious evidence file:
account authorization, provenance, collector isolation and storage ownership
are the maintainer's trust boundary. Never accept contestant-provided evidence.
See [evidence-v1.md](evidence-v1.md) and [evidence-v1.schema.json](evidence-v1.schema.json).

Exact search returns INCONCLUSIVE on budget exhaustion, >100 operations per key
per block, ambiguous equal event timestamps, or unsupported model inputs. It
never treats a timeout/unknown search result as linearizable. Large histories
must use enough independent keys and anchored blocks. Session tokens are checked
across the whole block before per-key partitioning; retrying a tuple with changed
logical arguments is an invalid client fixture. Cross-range retained-session
replay and SCAN transitions are checked separately. TTL histories use explicit
time-bound observations. These are finite conformance tests, not a proof over
all possible executions.
