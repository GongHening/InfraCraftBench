"""Shared constants, verdict types and helpers for the S5 evaluator."""
from __future__ import annotations

import hashlib
import json

SEEDS = (52711, 52727, 52733)
# The optional external s5-evidence-v1 format only models the six timed
# plans. The event-driven replica-aba plan runs separately in fixture/trial.py.
PLANS = ("encode-crash", "meta-failover", "rack-partition", "node-loss", "bitflip", "slow-disk")
CHUNK = 4 * 1024 * 1024
BLOCK = 65536
CHUNK_NODES = tuple(f"c{i:02d}" for i in range(1, 13))
RACK_OF = {node: f"r{(i // 4) + 1}" for i, node in enumerate(CHUNK_NODES)}
META_MEMBERS = ("meta-a", "meta-b")
STATES = ("REPLICATED", "ENCODING", "EC_DURABLE", "REPLICAS_RECLAIMED", "REHYDRATING")
EC_STATES = ("EC_DURABLE", "REPLICAS_RECLAIMED", "REHYDRATING")
CODEC = "rs-6-3-cauchy-11d"
GRADED_CONFIG = {"cold_after_s": 300, "rollback_hold_s": 1800, "hot_reads_per_60s": 30, "repair_delay_s": 300,
                 "scrub_period_s": 900, "reclaim_deadline_s": 300, "garbage_deadline_s": 900, "encode_stall_s": 900,
                 "node_bg_bytes_per_s": 40_000_000, "rack_uplink_bg_bytes_per_s": 100_000_000}
SCHEDULE = {"migration_on": 1200, "healthy": [1260, 1800], "fault": [1800, 2400], "hot": [2400, 2520],
            "load_end": 3300, "quiescent": 3600, "end": 4200}


class Missing(Exception):
    """Evidence, facility or precondition absent: the check is INCONCLUSIVE."""


class Violation(AssertionError):
    """A measured behavior contradicts the requirement: the check FAILs."""


class InfraError(Exception):
    """The evaluator's own facility malfunctioned: ERROR_INFRA."""


def require(condition, message):
    if not condition:
        raise Violation(message)


def need(condition, message):
    if not condition:
        raise Missing(message)


def reduce_states(states):
    states = list(states)
    if "FAIL" in states:
        return "FAIL"
    return "PASS" if states and all(s == "PASS" for s in states) else "INCONCLUSIVE"


def classify(exc):
    """Map an exception raised by a predicate to a three-state result."""
    if isinstance(exc, Violation):
        return "FAIL"
    if isinstance(exc, InfraError):
        return "ERROR_INFRA"
    if isinstance(exc, Missing):
        return "INCONCLUSIVE"
    return "VERIFIER_BUG"


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def sha256_hex(data):
    return hashlib.sha256(data).hexdigest()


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
