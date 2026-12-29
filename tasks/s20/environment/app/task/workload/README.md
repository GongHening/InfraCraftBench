<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Workload materials (synthetic)

`gen_corpus.py` deterministically generates a **synthetic** wren-corpus-v1 dataset
(`interfaces/dataset.md`): four sources (`web`, `books`, `code`, `forum`) of
pseudo-English, code-like and forum-like documents built from word lists by a
seeded PCG64 stream. It deliberately includes the properties the contract cares
about: decomposed and precomposed accents, misordered combining marks, singleton
and out-of-table characters, compatibility characters, CR LF / lone CR / other
separators, byte order marks, ill-formed UTF-8, empty documents, exact and
normalization-equivalent duplicates within and across sources, documents longer
than 2048 tokens, shards listed in non-lexicographic manifest order, and a small
source that wraps many epochs in a 300-step job. No real crawl, book or forum
text is used.

```sh
python3 task/workload/gen_corpus.py --profile dev --seed 7 --out /tmp/wren-dev   # ~3.6 MB, seconds
```

The public tokenization vectors in `interfaces/tokenizer-golden.jsonl` use the
vocabulary of exactly this command. The single-host evaluator freezes a dataset generated
with the `dev` profile and a different fixed seed. The larger `eval` profile is
available for local stress tests. The standard mixtures use two-phase weights over the four sources, switching at step
150 (example: `[{"from_step":0,"weights":{"web":5,"books":3,"code":2,"forum":2}},
{"from_step":150,"weights":{"web":2,"books":3,"code":5,"forum":1}}]`).

`incident.csv` is an authored illustrative timeline for the change request, not
measurement data.

Local development without the cluster: you can run your loader, fallback and
packing code directly against the development dataset (set `WREN_ENDPOINTS` to a
local deployment of your coordinator and workers). The immutable trainer needs the
evaluator runtime lock and audit socket, so full training runs happen only in the
evaluation environment.
