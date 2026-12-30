"""Shared constants, verdict types and helpers for the S5 evaluator."""
from __future__ import annotations

SEEDS = (52711, 52727, 52733)
CHUNK = 4 * 1024 * 1024
CHUNK_NODES = tuple(f"c{i:02d}" for i in range(1, 13))
RACK_OF = {node: f"r{(i // 4) + 1}" for i, node in enumerate(CHUNK_NODES)}
STATES = ("REPLICATED", "ENCODING", "EC_DURABLE", "REPLICAS_RECLAIMED", "REHYDRATING")
CODEC = "rs-6-3-cauchy-11d"
BACKGROUND_CAPS = {"node": 40_000_000, "rack": 100_000_000}  # bytes per second, the defaults of deploy.md section 2


class Missing(Exception):
    """Evidence, facility or precondition absent: the check is INCONCLUSIVE."""


class Violation(AssertionError):
    """A measured behavior contradicts the requirement: the check FAILs."""


def require(condition, message):
    if not condition:
        raise Violation(message)


def reduce_states(states):
    states = list(states)
    if "FAIL" in states:
        return "FAIL"
    return "PASS" if states and all(s == "PASS" for s in states) else "INCONCLUSIVE"


def classify(exc):
    """Map an exception raised by a predicate to a three-state result."""
    if isinstance(exc, Violation):
        return "FAIL"
    if isinstance(exc, Missing):
        return "INCONCLUSIVE"
    return "VERIFIER_BUG"


def u64(text, field="value"):
    """Parse a canonical u64 decimal string (meta-api.md section 1)."""
    if not isinstance(text, str) or not text.isdigit() or (len(text) > 1 and text[0] == "0"):
        raise Violation(f"{field} is not a canonical u64 decimal string: {text!r}")
    value = int(text)
    if value >= 1 << 64:
        raise Violation(f"{field} exceeds u64: {text}")
    return value


def chunk_lengths(size):
    lengths = []
    offset = 0
    while offset < size:
        lengths.append(min(CHUNK, size - offset))
        offset += CHUNK
    return lengths


def stripes_of(size):
    """[(stripe_index, data_lengths)] for an object of `size` bytes (rs-codec.md section 2)."""
    lengths = chunk_lengths(size)
    return [(s, lengths[6 * s:6 * s + 6]) for s in range((len(lengths) + 5) // 6)]


def ec_footprint(size):
    return sum(sum(lengths) + 3 * lengths[0] for _, lengths in stripes_of(size))


def eligible_footprint(size):
    return size > 0 and ec_footprint(size) < 3 * size
