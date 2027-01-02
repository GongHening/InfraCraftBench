<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Workload families (synthetic)

The default profile (`single-host-v9`) runs each of the four families with seed 29.
The full profile (`single-host-v9-full`) runs each family with seeds 13, 29 and 71
for 12 cases. Every family and seed combination uses a fresh kind cluster.
`gen_jobs.py FAMILY SEED` prints the job shapes. The evaluator submits them with one
change: the `clean` job has `total_updates` 16. The `tenancy` case has three more jobs,
which are derived from the first one. The other family names the generator
accepts are shapes for your own testing. The job shapes are synthetic. The evaluator
supplies the prompt set and initial policy (environment.md). Rewards are rule-based and
synthetic.

R is `rollout_workers`, s is `max_staleness.versions` and p is
`weight_sync.publish_every_updates`.

| Family | Jobs | Purpose |
|---|---|---|
| clean | 16 updates, R=4, s=2, p=1, checkpoint every 4, buffer 256, initial_version above 2^53 | deployment, status, down/up, job validation, bitwise replay, staleness, lineage, checkpoints, Generate, metrics, traces, events, memory, throughput |
| tenancy | five jobs of the three tenants, see below | isolation, quotas, fleet allocation, secrets, cancel and resume, a reward that fails for good, kills of the control Pods and of all Pods, lineage, billing and bitwise replay of every job |
| adaptive_a | 10 updates, R=4, s=1, p=1, prefetch 2, checkpoint every 4, buffer 64 | one arm of the online decision and recovery pair |
| adaptive_b | identical job on a fresh cluster | opposite decision at the same update |

## Tenancy case

| Job | Tenant | Updates | R | s | p | Buffer |
|---|---|---|---|---|---|---|
| A | orchid | 12 | 2 | 2 | 2 | 128 |
| B | basalt | 12 | 2 | 2 | 1 | 128 |
| C | orchid | 5 | 2 | 2 | 2 | 128 |
| CO1 | cobalt | 6 | 1 | 2 | 3 | 64 |
| CO2 | cobalt | 4 | 1 | 2 | 2 | 64 |

All five have the same initial version, write a checkpoint every 4 updates and retain 2.
Each has its own seed: C, CO1 and CO2 use the seed of A plus 2, 3 and 4. One reward each of A
and B, in update 6 or 7, and one of CO1, in update 5, are withheld with retryable 503s. The
evaluator then

1. queues C while A and B run, sends requests of other tenants for A and a burst of
   Generate requests for B, and submits CO1;
2. sets the quota of cobalt, cancels A while A waits for its reward, and kills the control
   Pods right after the 200 response;
3. submits CO2, cancels it and resumes it while it waits in the queue;
4. kills every participant Pod at once when A is CANCELLED and B waits for its reward, in
   a group with at least four billed samples;
5. reads B and A when `/readyz` answers 200 again, waits 10 s, ends the 503s and resumes A;
6. refuses the withheld reward of CO1 with a non-retryable error, and resumes CO1 10 s after
   it has become FAILED.

Nothing but these requests helps a job to continue. All five have to reach SUCCEEDED.

## Adaptive pair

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

## Measurements and vectors

During clean training the evaluator requests the same Generate sample concurrently
from a published previous version inside the retention window and from `latest`.
Both responses must match their versions and the immutable sampler.

Rollout efficiency (spec.md section 5.9) is measured on `clean` from audit receive
times over updates 4..K-1. `alpha` is the evaluator's measurement of the immutable
sampler cost per token position on a rollout node, taken with the same runtime image.

`gen_vectors.py` regenerates `reward-vectors.json`, `sampler-vectors.json` and
`stream-vectors.json` from the immutable pure-Python modules; they are reference vectors
for the reward function, the sample key derivation and the prompt stream.
