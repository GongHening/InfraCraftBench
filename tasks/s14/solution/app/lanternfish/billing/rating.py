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
    event_id: str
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


def text(value):
    if not isinstance(value, str) or not value:
        raise ValueError("non-empty string required")
    return value


def parse_plan(prices):
    if not isinstance(prices, dict) or prices.keys() != Plan.__dataclass_fields__.keys():
        raise ValueError("expected a complete price schedule")
    return Plan(**{name: units(value) for name, value in prices.items()})


def rate(event):
    """The ledger row of a usage event. The gateway attaches the prices of the admission, however late it reports."""
    prompt, completion = units(event["prompt_tokens"]), units(event["completion_tokens"])
    cached, shared = units(event["cached_tokens"]), units(event["shared_cached_tokens"])
    if cached + shared > prompt:
        raise ValueError("cached tokens exceed prompt")
    plan = parse_plan(event["prices_nano"])
    charge = ((prompt - cached - shared) * plan.input + cached * plan.cached
              + shared * plan.shared_cached + completion * plan.output)
    return Row(text(event["event_id"]), text(event["request_id"]), units(event["tenant_id"]), text(event["model"]),
               units(event["admitted_ms"]), prompt, cached, shared, completion, charge)
