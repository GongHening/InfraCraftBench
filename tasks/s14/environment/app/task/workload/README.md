<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Workloads

All workloads are **synthetic**. The prompts of `generate.py` are random sequences of common English
words; they model the shape of the traffic (long private system prompts reused by one tenant, short
questions, cold prompts that a tenant sends once) and nothing else. No production trace was used.

`generate.py` reproduces WL-REUSE and the latency pairs with the public development seeds 7, 11
and 13 so that you can load-test locally. The grader uses its own implementation with three fixed
seeds. See [`SCORING.md`](../../SCORING.md) and spec §5.12 for the single-host evaluation.
Use the same behavior for development and evaluation traffic.

The six-node development design has these workloads. The single-host grader does not run them:

| Workload | Spec | Shape |
|---|---|---|
| WL-REUSE | §5.1 | six tenants, two ~500-token private system prompts each, Poisson arrivals at 1/s per tenant for 300 s, questions of 15–150 words, `max_tokens` 16, streaming |
| Latency pairs | §5.2 | per tenant 20 pairs of (cold, hit) with fresh ~1000-token system prompts, `max_tokens` 1 |
| Probe protocols | §5.3–§5.5 | two-class timing trials between tenant pairs |
| Quota, pressure, collision, shared, republish, capacity | §5.6–§5.8 | six-node sizes |

The single-host grader runs:

| Workload | Spec | Shape |
|---|---|---|
| Regression, reuse, isolation, block-key collision, shared prompt, quota and pressure phases | §5.12 | three tenants, `max_tokens` 3; phase table in the spec |
| Live quotas | §5.13 | one lowered quota, one new tenant, eight sequential completions with private prompts of about 340 to 700 tokens |
| Burst | §5.13 | 48 concurrent requests of one tenant with `max_tokens` 128, then one request of another tenant per engine |
| Revocation trials | §5.9 | three trials, two rounds of single requests per trial |
| Tenant policy snapshot | §5.11 | two PATCHes, six completions including two paused dispatches, one private reuse pair and one neighbor control |
| Broken dispatches and billing faults | §5.14 | three broken and three refused connections to engines; single completions while billing answers are lost or billing is cut off; four clients of a gateway that is killed |
| Settlement | §5.10 | usage, audit, billing restart, ledger export, admin routes |

Token counts given in the spec ("about 500 tokens") are approximate; the evaluator computes exact
token sequences with simtok and the oracle, and every threshold is defined on those exact values.

`metadata.json` records the public parameters.
