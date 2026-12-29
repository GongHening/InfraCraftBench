# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Exact rating for the lf-billing-2 integer price schedule."""
from dataclasses import dataclass


@dataclass(frozen=True)
class Plan:
    input: int
    cached: int
    shared_cached: int
    output: int


@dataclass(frozen=True)
class Row:
    request_id: str
    tenant_id: int
    model: str
    admitted_ms: int
    prompt_tokens: int
    cached_tokens: int
    shared_cached_tokens: int
    completion_tokens: int
    charge_nano: int


def units(value):
    if type(value) is not int or value < 0:
        raise ValueError("non-negative integer required")
    return value


def parse_plan(prices):
    if not isinstance(prices, dict) or prices.keys() != Plan.__dataclass_fields__.keys():
        raise ValueError("expected a complete price schedule")
    return Plan(**{name: units(value) for name, value in prices.items()})


def load_plans(value):
    return {int(t): parse_plan(prices) for t, prices in (value or {}).items()}


def rate(event, plans):
    tenant = units(event["tenant_id"])
    prompt = units(event["prompt_tokens"])
    completion = units(event["completion_tokens"])
    cached = units(event.get("cached_tokens", 0))
    shared = units(event.get("shared_cached_tokens", 0))
    if cached + shared > prompt:
        raise ValueError("cached tokens exceed prompt")
    # Gateways attach the admission schedule, even if completion or delivery is delayed.
    # Only older events without the field use the deployment's plan.
    plan = parse_plan(event["prices_nano"]) if "prices_nano" in event else plans[tenant]
    charge = ((prompt - cached - shared) * plan.input + cached * plan.cached
              + shared * plan.shared_cached + completion * plan.output)
    return Row(event["request_id"], tenant, event["model"], units(event["admitted_ms"]),
               prompt, cached, shared, completion, charge)
