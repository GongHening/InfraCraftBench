<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Development workloads (synthetic)

Everything in this directory is synthetic and generated for this task. No production
trace, customer data or real incident record was used.

* `incident.csv` is the timeline behind `../spec.md` section 1. Its counters are
  illustrative symptoms, not measurements of this code.
* `generate.py` deterministically produces development workloads in the same
  vocabulary the evaluator uses: namespace *cells* (small independent subtrees
  touched by a few concurrent clients), checkpoint publication plans and the
  metadata performance mix of `../spec.md` section 5.4.

```sh
python3 task/workload/generate.py cells --seed 7 --out /tmp/cells.jsonl
python3 task/workload/generate.py checkpoints --seed 7 --out /tmp/ckpt.json
python3 task/workload/generate.py incremental --seed 7 --out /tmp/reflink.json
python3 task/workload/generate.py perf --seed 7 --seconds 30 --rate 200 --out /tmp/perf.jsonl
```

The evaluator uses its own seed and larger instances; tuning to these files does
not predict evaluator inputs. Each JSONL line of `cells` is
`{"cell": k, "client": c, "seq": i, "op": "...", "args": [...]}`, relative to a cell
root that the driver creates first.

The `incremental` trace gives the base content token, shared patch offset,
two independent byte-stream seeds and expected file and chunk counts for
the stable samples of §6.13. Use a fresh `random.Random(seed).randbytes(4096)`
for each branch's patch. The trace describes the fault order. Actual process
control belongs to the evaluator.
