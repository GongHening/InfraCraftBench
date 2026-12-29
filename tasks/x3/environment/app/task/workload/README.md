<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Workload families (synthetic)

The default profile (`single-host-v7`) runs each of the four families with seed 29.
The full profile (`single-host-v7-full`) runs each family with seeds 13, 29 and 71
for 12 cases. Every family and seed combination uses a fresh kind cluster.
`gen_jobs.py FAMILY SEED` prints the job shapes. The evaluator submits them with one
change: the `clean` job has `total_updates` 16. The other family names the generator
accepts are shapes for your own testing. The job shapes are synthetic. The evaluator
supplies the prompt set and initial policy (environment.md). Rewards are rule-based and
synthetic.

R is `rollout_workers`, s is `max_staleness.versions` and p is
`weight_sync.publish_every_updates`.

| Family | Jobs | Purpose |
|---|---|---|
| clean | 16 updates, R=4, s=2, p=1, checkpoint every 4, buffer 256, initial_version above 2^53 | deployment, status, down/up, job validation, bitwise replay, staleness, lineage, checkpoints, Generate, metrics, traces, events, memory, throughput |
| tenancy | one 12-update R=2 job each for orchid (s=1, p=2) and basalt (s=2, p=3), a queued 4-update orchid job and small cobalt jobs | isolation, quotas, fleet allocation, secrets, control Pod kill after a quota update |
| adaptive_a | 10 updates, R=4, s=1, p=1, prefetch 2, checkpoint every 4, buffer 64 | one arm of the online decision and recovery pair |
| adaptive_b | identical job on a fresh cluster | opposite decision at the same update |

For each selected seed, the paired jobs have the same name, submission key and
initial specification. After two paid prefetch submissions, one run keeps lag 1
and the other tightens to 0. For seed 29 in both profiles, `adaptive_a` keeps
lag 1 and `adaptive_b` tightens to 0 at update t=6. The full profile also
covers t=5 and t=7. The evaluator withholds the last reward of update t−1
with retryable 503s while waiting for the prefetch. One prefetched reward loses
its reply after billing. The LATEST CAS at V+t also loses its reply, followed by
trainer and control Pod kills. Resume from checkpoint 4. With K=10, the two
ledger totals are 320 and 336. The checks compare individual keys, bodies,
audited records and bitwise replay in both runs.

Rollout efficiency (spec.md section 5.9) is measured on `clean` from audit receive
times over updates 4..K-1. `alpha` is the evaluator's measurement of the immutable
sampler cost per token position on a rollout node, taken with the same runtime image.

`gen_vectors.py` regenerates `reward-vectors.json`, `sampler-vectors.json` and
`stream-vectors.json` from the immutable pure-Python modules; they are reference vectors
for the reward function, the sample key derivation and the prompt stream.
