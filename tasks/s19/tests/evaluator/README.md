# S19 evaluator package

Evaluator-only material for the Heron pipeline-parallel training scenario. It
holds 38 checks (35 gates) for 38 requirements (35 MUST, 3 SHOULD), the grader,
the predicates, the single-process reference and the evidence contract. Nothing
here is shipped to participants.

## Invocation

```sh
python3 grading/grader.py --submission /srv/submissions/s19/base --out /srv/evidence/s19-run \
  --driver /srv/evaluator/s19-driver --runtime-lock /srv/frozen/f3-runtime.json \
  --dataset /srv/frozen/corpus-v1 --reference-platform /srv/reference/s19-heron \
  --python /opt/infracraftbench/torch-venv/bin/python
```

Environment fallbacks: `INFRACRAFTBENCH_S19_DRIVER`, `INFRACRAFTBENCH_F3_RUNTIME_LOCK`,
`INFRACRAFTBENCH_F3_DATASET`, `INFRACRAFTBENCH_S19_REFERENCE`, `INFRACRAFTBENCH_F3_PYTHON`.
The grader process needs Python 3.10+ and `jsonschema`; it does not import torch.
`--out` must be absent or empty and disjoint from the submission. Exit codes are
0 PASS, 1 FAIL, 2 INCONCLUSIVE.

Facilities required for a full evaluation:

| Facility | Kind | Purpose |
|---|---|---|
| driver | executable | s19-driver-v1 (DRIVER.md): topology, build, deploy, faults, raw evidence |
| runtime_lock | file | f3-runtime-v1 lock shared with the F3 tasks |
| dataset | directory | licensed corpus-v1 |
| reference_platform | directory | evaluator-owned 1F1B Heron reference source for the paired throughput gate |
| python | executable | frozen interpreter matching the lock, for `replay.py` |

## Stages

1. Integrity: if `evaluator-lock.json` exists every listed evaluator file must
   match before any checker module is imported; otherwise every row is
   ERROR_INFRA.
2. Source: the submission tree is hashed (`source_sha256`); symlinks or special
   files fail S19-SAF-001 and block everything else.
3. Local build: when `bash`, `go`, `g++` and `python3` exist, `build.sh` runs on a
   private copy in a new session with a scrubbed offline environment and a
   1800 s collection guard. A build error fails S19-DEP-001 and blocks dependent
   checks. An expired guard is inconclusive. Missing toolchains skip this stage.
4. Capture: the driver runs with a fresh 256-bit nonce; the capture is accepted
   only if it validates against `evidence.schema.json`, echoes the nonce and
   digests, carries the configured runtime lock and every inventoried file
   matches its size and hash. A failed driver build is treated like stage 3.
5. Reference: `replay.py` runs under `--python` with `-I -B` and the frozen
   determinism environment for every (seed, M, L, steps) of a collected case,
   at most four in parallel, 6 h each. It imports only `oracle_workload`.
6. Predicates: each check runs once per seed. Failure is FAIL, missing evidence
   or reference is INCONCLUSIVE, any other exception is VERIFIER_BUG (traceback
   in `verifier-bugs.log`). Rows carry per-seed results; row status is the
   seed reduction. `partial-results.json` is rewritten after every row.

`result.json` follows `infracraftbench-standalone-result-v1`; `release_eligible` is
always false. Overall status reduces the functional gate rows only.

## Performance observations

`performance_metrics` reports the median of observed durations in seconds for
each entry in `../performance.json`. Throughput first takes a median step per
seed. Only outage-event latency can be inapplicable. Missing or invalid timing
data is never filled with a constant. The supervisor requires
`0.95 * candidate_seconds <= reference_seconds` for comparable runs on the same
host and configuration. The paired control verifies numerical work and coverage.
Only correctness affects the reference verdict. Bubble ratio is diagnostic.

From this directory, `python3 -B -m unittest discover` covers delayed-but-correct and
invalid synthetic traces.

## Oracles

- `replay.py`: single-process execution of the four immutable stages in the
  canonical order, producing per-step parameter digests, norms, losses,
  learning rates, sample digests, per-micro-batch losses, evaluations and full
  per-stage state digests through the same codec the shards use.
- `schedule_model.py`: independent canonical 1F1B/gpipe sequences, micro-batch
  plan, in-flight bound, payload sizes and checkpoint/evaluation steps.
- `safetensors_lite.py`: torch-free safetensors parser reproducing
  `tensor_digest`, used on captured shard copies.
- `promtext.py`: Prometheus text parser for the metrics comparisons.
- `audit_collector.py`: the collector the driver runs on every worker.

Predicates live in `checks_core.py` (SAF, DEP, REG, API), `checks_pipeline.py`
(SCH, NUM, MEM), `checks_ckpt.py` (CKP), `checks_ft.py` (HNG, REC), `checks_local.py` (REC-008) and
`checks_obs.py` (OBS, PRF). `plan.py` defines the fixed grading request (seeds 1907, 3119,
4423; 22 cases and 26 API probes per seed). The task README maps the planted legacy
defects to checks and code locations.

## Trust boundary

The grader never imports or executes submission code in its own process; the
local build runs in a separate session with a scrubbed environment, timeout and
process-group kill, and the driver owns all execution of submitted services.
Facilities may not live inside the submission. The claims of `STATUS.yaml`, logs,
selftest claims and platform metrics are never evidence; metrics are compared against
evaluator observations, and S19-REG-001 only checks that `STATUS.yaml` is complete.
The submission's copy of the immutable library is only
compared; stage processes must load the evaluator copy mounted by the driver.

## Limitations

The standalone driver capabilities (import hook, Gloo pair-protocol decoding
and durability holds) are described in DRIVER.md. The single-host profile has
its own collection adapter. Timing observations include polling delays.
Same-process audit forgery remains a residual risk.
