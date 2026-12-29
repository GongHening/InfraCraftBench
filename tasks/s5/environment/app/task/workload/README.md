<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# WL-S5 development workload (synthetic)

* `WL-S5.json` — populations, size classes, operation rates and the `tw-content-v1` content
  generator. Every number is an authored development value, not a production statistic.
* `generate.py --seed N --scale S --out FILE` — seeded JSONL schedule with the same structure.
  `--scale 0.02` gives a laptop-sized run against the local deployment; `1.0` is the full size of
  `WL-S5.json`. The graded trials use the compact corpus of `../spec.md` §4.
  `generate.content(label, size, offset, length)` returns object bytes for verification.
* `incident.csv` — the synthetic incident timeline summarized in `../spec.md` §1.

The evaluator has its own load client, key names and content generator. It derives contents from fixed
seeds published with the grader and verifies every byte it reads. Do not special-case keys, labels or
sizes from a locally generated schedule.

The separate `replica-aba` plan in `../faults/plans.json` is driven by observed transitions and
physical retirement, outside this generator's timed workload. It uses one immutable two-chunk
object throughout repeated forced migrations and operator rollbacks. See `../spec.md` §5.
