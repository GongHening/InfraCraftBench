<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Provenance and limits

Lanternfish, its code, the security report LF-SEC-2026-031, the operations review LF-OPS-2026-044,
the tenants and every workload are original synthetic material written for InfraCraftBench task S14.
No organisation's incident, code, traffic, prompts or confidential experience is reproduced, and the
task has no affiliation with any vendor or provider.

Public facts that informed the scenario, not its code:

- Prefix (KV) caches shared across users of an inference service can leak information through
  time to first token; inference providers have described per-organisation cache isolation and
  published research has demonstrated prompt-probing attacks of this kind against shared caches.
- Prime-and-probe cache attacks and the use of partitioning or quotas against them are textbook
  side-channel material.
- Caching API-key lookups trades availability for revocation latency; fail-open behaviour under a
  control-plane partition is a well-known operational hazard.
- JSON numbers above 2^53 lose precision in JavaScript; this is standard language behaviour.
- Work that is repeated after an ambiguous failure, usage reports that are lost or counted twice, and
  queues in which one tenant starves the others are textbook problems of distributed services.

The device, tokenizer and oracle are the F2 SimAccel interface 0.3 files, copied unchanged from
the S2 task (`task/interfaces/upstream.json` lists their SHA-256). They define device semantics;
they are not an F2 solution.

The compact service spans five languages. Workload shapes, thresholds, tenant
counts and fault timings are synthetic. The random-word prompts have different
token statistics from natural text.
