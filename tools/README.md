# Maintenance tools

Use [`./icb`](../icb) for ordinary grading and reporting. The [image guide](../images/README.md) covers builds.
The [asset guide](../assets/README.md) covers downloads and local packaging.

## Task diagnostics

Run diagnostics from the task that owns them. For example, the [F3-D2](../tasks/f3-d2/tests/throughput.py)
and [F3-D3](../tasks/f3-d3/tests/throughput.py) trials use the grading catalogs on a prepared Linux host.
Their reports have no effect on the official score.

```bash
python3 tasks/f3-d2/tests/throughput.py --submission /srv/cb-inputs/f3-d2 --out /var/tmp/cb/f3-d2-trial
python3 tasks/f3-d3/tests/throughput.py --submission /srv/cb-inputs/f3-d3 --out /var/tmp/cb/f3-d3-trial
```

## Unit tests

Run `bash tools/check-offline` in the root of a Linux checkout. The [offline checks](../.github/workflows/offline.yml) of pull requests use the same entry point. The full checks need Python 3.11 or later, PyYAML, jsonschema 4 with support for Draft 2020-12, Bash and a C compiler. They build no images and run no real submissions. If you already have verified simulator libraries, you can set `SIMACCEL_LIB` and `SIMTOK_LIB` before the run to the absolute paths of `libsimaccel.so` and `libsimtok.so` to also run the search tests of the F2-D2 reference implementation.

The script copies the checkout into a temporary directory, runs the [framework checks](../tests/) and the
[device replay tests](../infrastructure/simaccel/client/tests/),
assembles task-specific F2 and S11 sources and discovers each task's unit tests in its own Python process.
Each task can use its own module names and import paths.

| File | What it covers |
| --- | --- |
| `test_materials.py` | The task table, grading profiles, declared runtime paths, files that must not be changed, grader-side copies and the F2 concurrency parameters |
| `test_isolation.py` | The hidden marker in the agent's material, symbolic links, what is copied across image build stages, and the verification of external dependencies |
| `test_image_build.py` | Grader build context, per-run staging, rejection of cross-task inputs and file isolation |
| `test_grade.py`, `test_launch.py` | Local reuse, registry fallback, overrides and X3 full mode |
| `test_comparison.py` | Same-host comparison: boundaries, missing measurements, F1-D5 windows and pairing errors |
| `test_performance.py` | The 95% verdict, optional metrics, zero-value boundaries and the pairing procedure |
| `test_scoring.py` | The deduction for each required check, simulated results of the 25 tasks, receipts, summaries and the worked examples in the documentation |
| `test_verified_failure.py` | Independent evidence of proven failures, roles and coverage, receipt conflicts, and binary scoring with evidence gaps |
| `test_summarize.py` | One shared implementation for the supervisor and replay, rubric digest verification, standalone summaries, full-set and per-family statistics, provisional means and duplicate inputs |
