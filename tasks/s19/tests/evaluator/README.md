# S19 evaluator package

This directory holds the predicates of the Heron scenario, the single-process reference and the evidence contract.
`../single_host.py` builds the submission, runs the planned cases and passes the sealed capture to these modules through
`../scoring.py`. Nothing here is shipped to participants.

## From the capture to a verdict

1. `plan.py` defines the grading request: the seeds 1907, 3119 and 4423, with 25 cases and 26 API probes each. Its
   comments define when a fault is due.
2. The capture is validated against `evidence.schema.json`. A field that does not validate becomes a gap, and only the
   checks that need it become inconclusive.
3. `replay.py` computes the reference of every distinct job in the isolated runtime image. It imports only
   `oracle_workload`.
4. Every check of `checks.json` runs once per seed. `Failure` is a violation by the submission. `Missing` is absent
   evidence and makes the check INCONCLUSIVE.

Each compound case (`COMPOUND_KINDS` in `plan.py`) introduces a second event during recovery.
One check in `checks_compound.py` judges that combination. S19-DEP-001 covers every planned deployment,
S19-SAF-001 includes collected compound cases, and the diagnostic S19-REC-007 examines the crash loop.
The other checks use the cases with one failure or none.

| Module | Checks |
|---|---|
| `checks_core.py` | SAF, DEP, API, REG |
| `checks_pipeline.py` | SCH, NUM, MEM |
| `checks_ckpt.py` | CKP |
| `checks_ft.py` | HNG, REC-001 to REC-003, REC-006, REC-007 |
| `checks_local.py` | REC-008 |
| `checks_compound.py` | REC-004, REC-005, REC-009 to REC-011 |
| `checks_obs.py` | OBS, PRF |

`evidence.py` gives them access to the capture. It binds every record to a process, an attempt and a stage.

## Oracles

- `replay.py`: single-process execution of the four immutable stages in the
  canonical order, producing per-step parameter digests, norms, losses,
  learning rates, sample digests, per-micro-batch losses, evaluations and full
  per-stage state digests through the same codec the shards use.
- `baseline_engine.py`: the evaluator's own 1F1B engine for the paired timing of the `perf` job.
- `schedule_model.py`: independent canonical 1F1B/gpipe sequences, micro-batch
  plan, in-flight bound, payload sizes and checkpoint/evaluation steps.
- `safetensors_lite.py`: torch-free safetensors parser reproducing
  `tensor_digest`, used on captured shard copies.
- `promtext.py`: Prometheus text parser for the metrics comparisons.
- `link_receipt.py`: drop counters of a partition, read back from the kernel rules.

`contracts/task` and `requirements.json` are copies of the participant's files.

## Performance observations

`performance_metrics` reports the median of the observed durations in seconds for
each entry in `../performance.json`. Throughput first takes a median step per
seed. Reactions that are faster than the polling can tell apart count as equally fast (`RESOLUTION_S` in
`evidence.py`). The compound cases contribute only their own two metrics and `budget_exhausted_s`, because their
latencies come from the fault plan. Only outage-event latency can be inapplicable. Missing or invalid timing
data is never filled with a constant. Bubble ratio is diagnostic.

From this directory, `python3 -B -m unittest discover` covers delayed-but-correct and
invalid synthetic traces. The tests of the collection are in `..`.

## Trust boundary

The evaluator process never imports or executes submission code. Submitted services run only in the containers of the
grading host. The claims of `STATUS.yaml`, logs, selftest claims and platform metrics are never evidence. Metrics are
compared against evaluator observations, and S19-REG-001 only checks that `STATUS.yaml` is complete. The submission's
copy of the immutable library is only compared. Stage processes must load the evaluator copy that is mounted over it.
Same-process audit forgery remains a residual risk.
