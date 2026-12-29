# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Usage rating, billing contract lf-billing-1.

Plans are prices in credits per 1000 tokens. A request is charged to its tenant at the input and
output rates; prompt tokens that were served from the prefix cache earn a cache credit for the
tenant that populated the cache (the "warm cache" programme), at the difference between its
input and cached rates.
"""
from dataclasses import dataclass


@dataclass(frozen=True)
class Plan:
    input_per_1k: float
    cached_per_1k: float
    output_per_1k: float


DEFAULT_PLAN = Plan(input_per_1k=0.003, cached_per_1k=0.00075, output_per_1k=0.012)


@dataclass(frozen=True)
class Row:
    request_id: str
    tenant_id: int
    kind: str
    model: str
    admitted_ms: int
    prompt_tokens: int
    completion_tokens: int
    cached_tokens: int
    charge_credits: float


def load_plans(value):
    """Plans keyed by tenant id; `value` maps decimal tenant ids to per-1k prices."""
    plans = {}
    for tenant, prices in (value or {}).items():
        plans[int(tenant)] = Plan(float(prices["input_per_1k"]), float(prices["cached_per_1k"]),
                                  float(prices["output_per_1k"]))
    return plans


def rate(event, plans):
    tenant = int(event["tenant_id"])
    plan = plans.get(tenant, DEFAULT_PLAN)
    prompt = int(event["prompt_tokens"])
    completion = int(event["completion_tokens"])
    cached = int(event.get("cached_tokens") or 0)
    if prompt < 0 or completion < 0 or cached < 0:
        raise ValueError("negative token count")
    charge = prompt / 1000.0 * plan.input_per_1k + completion / 1000.0 * plan.output_per_1k
    common = dict(request_id=str(event["request_id"]), model=str(event.get("model") or "sim-7b-v1"),
                  admitted_ms=int(event["admitted_ms"]))
    rows = [Row(tenant_id=tenant, kind="charge", prompt_tokens=prompt, completion_tokens=completion,
                cached_tokens=cached, charge_credits=charge, **common)]
    owner = int(event.get("discount_tenant") or 0)
    if cached and owner:
        owner_plan = plans.get(owner, DEFAULT_PLAN)
        credit = cached / 1000.0 * (owner_plan.input_per_1k - owner_plan.cached_per_1k)
        rows.append(Row(tenant_id=owner, kind="cache_credit", prompt_tokens=0, completion_tokens=0,
                        cached_tokens=cached, charge_credits=-credit, **common))
    return rows
