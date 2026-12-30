<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Workload (synthetic)

Everything in this directory is synthetic and generated: there is no production trace, recorded incident or
measured traffic behind it. `plan.json` gives the public shape of the evaluator's workload (rates, sizes,
tenants, patterns). `generate.py` is a deterministic generator for local development: it produces keys, payloads and
request bodies from a seed, for the tenants `alpha` and `gamma`. The evaluator has a byte-identical copy and uses it
for the plan's ranges and the chain keys; its other keys, prompts and payloads come from the graded seed and from
random values of the run. Do not hard-code keys, request IDs, prompts or payloads.

```sh
python3 task/workload/generate.py --kind chat --seed 1 --count 5
python3 task/workload/generate.py --kind probe --seed 1 --count 3 --case dev
```

Writers: the **routed writer** sends to the current primary; the **region-direct writers** keep sending mutations to
one fixed region whatever its role, which is how the evaluator observes fencing. **Markers** (objects of at most
1 KiB) measure replication delay and lag. **Chains** are five keys written strictly one after another and are used to
check consistent-prefix visibility. Inference requests follow route documents (`interfaces/sdk.md` section 4,
implemented by the evaluator itself); during a device fault, stale-route requests go directly to the faulted region's
gateway. Billing patterns repeat some requests in the same
region (replay) or in the other region (cross-region retry) with the same body and `Idempotency-Key` and a new
`X-IDD-Request-Id`. A client whose platform was killed repeats its unanswered request in the same region with the same
`X-IDD-Request-Id` as well.
