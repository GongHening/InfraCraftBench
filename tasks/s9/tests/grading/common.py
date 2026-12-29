"""Shared evaluator vocabulary: outcomes, constants and small helpers.

Predicates raise AssertionError (or Violation) for an observed contract breach,
Missing when an observation needed for a decision is absent (INCONCLUSIVE), and
InfraError when evaluator-side machinery failed (ERROR_INFRA). Anything else
escaping a predicate is a verifier defect (VERIFIER_BUG).
"""
import hashlib
import json
import math
import time

SEEDS = (91019,)
CHUNK = 4 * 1024 * 1024
# Local observation watchdog. Expiration means incomplete evidence.
WATCHDOG_S = 600
MODEL_LOCAL = "sim-local"
STATES = ("PASS", "FAIL", "BLOCKED", "INCONCLUSIVE", "ERROR_INFRA", "VERIFIER_BUG")


class Missing(Exception):
    """A required observation is absent or not decidable."""


class InfraError(Exception):
    """Evaluator-owned machinery failed (proxy, port, filesystem, toolchain)."""


class Violation(AssertionError):
    """An observed contract breach by the submission."""


def need(condition, message):
    if not condition:
        raise Missing(message)


def check(condition, message):
    if not condition:
        raise Violation(message)


def corrupt_deliveries(fabric, target, digests):
    """First completed, corrupted release chunk observed per receiving daemon."""
    first = {}
    chunks = set(digests)
    requests = successful = flipped = 0
    for row in fabric:
        if row["src"] == "evaluator" or row["dst"] != target or row.get("digest") not in chunks:
            continue
        requests += 1
        if row["status"] != 200:
            continue
        successful += 1
        if not row.get("corrupted"):
            continue
        flipped += 1
        if row.get("complete") and row.get("body_sha256") and row["body_sha256"] != row["digest"]:
            node = row["src"]
            first[node] = min(first.get(node, row["t1"]), row["t1"])
    need(first, f"no complete corrupt release chunk witnessed from {target}: "
         f"chunk requests={requests}, HTTP 200={successful}, flipped={flipped}")
    return first


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()


def sha256_hex(data):
    return hashlib.sha256(data).hexdigest()


def reduce(states):
    """Gate reduction used everywhere: FAIL dominates, PASS needs all PASS."""
    if "FAIL" in states:
        return "FAIL"
    return "PASS" if states and all(s == "PASS" for s in states) else "INCONCLUSIVE"


def classify(exc):
    if isinstance(exc, AssertionError):
        return "FAIL"
    if isinstance(exc, Missing):
        return "INCONCLUSIVE"
    if isinstance(exc, InfraError):
        return "ERROR_INFRA"
    return "VERIFIER_BUG"


def run_predicate(function, *args):
    """Returns (status, detail) and never raises."""
    try:
        detail = function(*args)
        return "PASS", detail if detail is not None else {}
    except Exception as exc:  # noqa: BLE001 - classified explicitly
        return classify(exc), "{}: {}".format(type(exc).__name__, exc)


def sliding_max(bins, width):
    """Maximum sum over `width` consecutive integer bins of a {bin: value} map."""
    if not bins:
        return 0
    keys = sorted(bins)
    best = 0
    total = 0
    left = 0
    for right, key in enumerate(keys):
        total += bins[key]
        while keys[left] <= key - width:
            total -= bins[keys[left]]
            left += 1
        best = max(best, total)
    return best


def stdev(values):
    if len(values) < 2:
        return 0.0
    mean = sum(values) / len(values)
    return math.sqrt(sum((v - mean) ** 2 for v in values) / (len(values) - 1))


class Clock:
    """Monotonic clock with a per-run origin; every recorded time is relative to it."""

    def __init__(self):
        self.origin = time.monotonic()

    def now(self):
        return time.monotonic() - self.origin
