"""Shared verdict exceptions and helpers for the S8 evaluator.

A predicate raises Violation for a measured contract failure (FAIL), Incomplete
when the observation needed to decide is missing (INCONCLUSIVE), InfraError for an
evaluator-side fault (ERROR_INFRA) and Blocked when a prerequisite of the
submission failed (BLOCKED). Any other exception is a verifier bug.
"""
import hashlib
import json
import math

SEEDS = (8101,)
OFFERED_RATE = 2000
BASELINE_WARMUP_S = 30
BASELINE_END_S = 120
FAILOVER_AT_S = 45
FAILOVER_OBSERVE_S = 60
FAILOVER_TAIL_S = 15
GRADED_TOPOLOGY_SUBPLANS = ("kv-partition", "client-kill")
TOPOLOGY_QUIET_S = 180
FAULT_CELLS = 4  # namespace cells beside the clock-skew and power-loss plans
POWER_CUT_RANGE_S = (70, 90)
POWER_PERIODS = 16
MiB = 1 << 20
CHUNK = 4194304
# Watchdogs limit evaluator resource use. Their expiry leaves the observation incomplete.
RECLAIM_WATCHDOG_S = 300.0


class Violation(Exception):
    """A submitted behavior contradicts the contract."""


class RequiredApiMissing(Violation):
    """The testee definitively returned ENOSYS for a required operation."""

    def __init__(self, reply):
        super().__init__(f"{reply.op} is not provided (ENOSYS): the v2 staging, clone and publication API is required")
        self.probe = {"operation": reply.op, "outcome": reply.outcome, "errno": reply.errname,
                      "args": reply.args, "invoke": reply.invoke, "return": reply.ret}


class Incomplete(Exception):
    """The evidence needed for a decision is unavailable."""


class InfraError(Exception):
    """The evaluator's own environment failed."""


class Blocked(Exception):
    """A prerequisite of the submission failed earlier."""


def require(condition, message):
    if not condition:
        raise Violation(message)


def need(condition, message):
    if not condition:
        raise Incomplete(message)


def canonical(data):
    return json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def schema_error(instance, path):
    """Return one schema error, using only the schema's local references."""
    try:
        from jsonschema import Draft202012Validator
    except ImportError as exc:
        raise Incomplete(f"jsonschema is unavailable for {path.name}") from exc
    schema = json.loads(path.read_text())
    # Older jsonschema versions mishandle URN scopes on local JSON pointers.
    # This schema is already selected by the evaluator and has no external refs.
    schema.pop("$id", None)
    return next(Draft202012Validator(schema).iter_errors(instance), None)


def sha256_bytes(data):
    return hashlib.sha256(data).hexdigest()


def percentile_upper(values, q):
    """Nearest-rank percentile (q in (0,1]) of a non-empty list."""
    ordered = sorted(values)
    rank = max(1, math.ceil(q * len(ordered)))
    return ordered[rank - 1]
