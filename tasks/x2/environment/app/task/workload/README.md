<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Synthetic workload

`generate.py` (immutable, `task/immutable.json`) produces every document, label and query the
evaluator sends. It is **synthetic**: words are generated from syllables, topics are random word
sets, and a quarter of the documents mix in a fixed list of non-ASCII words (accented Latin in
NFC and NFD forms, Greek, Cyrillic, Hebrew, Devanagari, CJK, emoji with ZWJ sequences). No real
corpus, customer data or production trace is involved, and nothing here measures real RAG
quality.

```
python3 task/workload/generate.py stats --seed 1001 --tenant alpha
python3 task/workload/generate.py corpus --seed 1001 --tenant alpha --limit 50 > alpha.jsonl
python3 task/workload/generate.py queries --seed 1001 --tenant alpha --kind filtered --count 20
python3 task/workload/generate.py special --seed 1001
```

| Tenant | Documents | Approximate chunks (768/96) | Use |
| --- | --- | --- | --- |
| alpha, beta, gamma | 2400 each | 17 000 each | quality, churn, faults, upgrade |
| scale | 160 000 | 1.1 million | recall and latency at scale |
| delta | 300 | 2 100 | quota fixtures |

These are the sizes the platform is designed for. Single-host grading starts with 60 (`alpha`), 36
(`beta`), 36 (`gamma`) and 96 (`scale`) documents; the workloads add more.

Every document version has a unique marker `QX2-<24 hex digits>` in its first sentence; the
evaluator uses markers to check BlobStore writes and to scan telemetry and logs for leaks, and they
define purge (`../interfaces/deletion.md`). Revisions (overwrites) keep collection, doc_id and
labels and regenerate the text. Labels are `region` (`r0`..`r9`), `tier` (`gold` 10%, `silver` 30%,
`bronze` 60%), `year` (`2018`..`2026`) and `lang` (`en` or `mixed`); `FILTERS` lists the filter mix
with selectivities from about 0.001 to 0.4.

The ordinary answer sample pairs distinct generated question texts with a rotation of
eligible filters. The rotation uses the chunk counts on the single-host corpus. An
unfiltered sample of the same size is scored independently. See [index.md section 6](../interfaces/index.md#6-retrieval-quality-and-result-rules)
for the coverage and the separate small-set controls.

The evaluator sends exactly `ingest_body`, `retrieve_body` and `answer_body` bytes (sorted keys,
ASCII with JSON escapes, so astral characters arrive as surrogate-pair escapes). Freshness and
deletion probes use the exact text of a version's first chunk as the query; that requires your
chunking to be right as well. `profiles.json` lists sizes, rates and durations of the graded
workloads; `../faults/plans.json` lists the fault plans. Public development seeds are 1001, 1002 and
1003; the grading profile publishes a different fixed seed. Do not hard-code generated identifiers,
markers or texts in the platform.
