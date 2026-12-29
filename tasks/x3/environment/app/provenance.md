<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Provenance and realism limits

X3 and everything in this repository were written for InfraCraftBench. `rlpost`, its API,
object layout, reward rules, record formats, SDK starters and fault plans are original
synthetic designs. The task has no affiliation with any company, product or research
group, and it reproduces no third-party code, text or results.

Repository-original material reused from earlier InfraCraftBench tasks: the tiny GPT
architecture and its parameter names, the PCG64 Fisher-Yates permutation, the tensor
digest algorithm, the tagged safe state packing, the frozen-runtime environment
variables and the audit-socket pattern come from the F3 training tasks; the sdk-testee
framing follows the F3-D6 convention. The policy here has no dropout, the trainer is a
single rank without Gloo (the rollout fleet is the distributed part), the prompt stream
replaces the corpus loader, and the update, sampler, reward, records and blob codec are
new.

Public concepts borrowed in general form only: group-normalized advantages and a clipped
importance ratio as used in published policy-gradient methods for language models;
asynchronous rollout generation bounded by policy staleness; verifiable rule-based
rewards; content-addressed, versioned weight publication with a pointer swap; W3C Trace
Context and OTLP/HTTP JSON; Prometheus text exposition. No specific system's design,
numbers or code is reproduced.

Realism limits, stated plainly:

* The model is tiny and CPU-only; sampling recomputes the full prefix without a KV cache
  so that generation dominates cost and every completion is bit-reproducible. Real
  systems batch generation on accelerators and face batch-invariance problems that this
  task avoids by construction.
* Rewards are synthetic token rules, not human preferences or task success; learning
  quality is not graded, only the correctness of the loop.
* Workloads and fault families are authored examples without production traces.
  The evaluator compares performance against its reference on the same host.
* The evaluator assets (runtime image, wheels, prompt set derived from F3 `corpus-v1`,
  initial policy) are provisioned outside this package and have no digests here.
* The benchmark maintains its reference platform separately from this starter.
  The maintainer README records the profiles tested to date.
