"""Shared evaluator helpers: outcome exceptions, hashing, statistics and Prometheus parsing."""
import hashlib
import json
import math
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SEEDS = (130021, 130027, 130043)
PLANS = ("canary-rollback", "full-rollout-slow")
LATENCY_FLOOR_MS = 5000
BILLING_RECOVERY_MS = 10000


class Missing(Exception):
    """The observations cannot decide the predicate (INCONCLUSIVE)."""


class Violation(Exception):
    """The observations decide that the predicate is false (FAIL)."""


class InfraError(Exception):
    """The evaluator's own facility failed (ERROR_INFRA)."""


def check(condition, message):
    if not condition:
        raise Violation(message)


def require(condition, message):
    if not condition:
        raise Missing(message)


def reduce_states(states):
    states = list(states)
    if "FAIL" in states:
        return "FAIL"
    return "PASS" if states and all(s == "PASS" for s in states) else "INCONCLUSIVE"


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def tree_digest(root, skip=("__pycache__",)):
    """Digest of a directory tree: relative path and content hash of every regular file."""
    digest = hashlib.sha256()
    root = Path(root)
    for file in sorted(root.rglob("*")):
        relative = file.relative_to(root)
        if any(part in skip for part in relative.parts) or not file.is_file():
            continue
        digest.update(relative.as_posix().encode() + b"\0" + bytes.fromhex(sha256_file(file)) + b"\n")
    return digest.hexdigest()


def evaluator_digest():
    """The evaluator inputs an evidence bundle must have been collected with."""
    digest = hashlib.sha256()
    for name in ("contracts", "oracle"):
        digest.update(name.encode() + b"\0" + tree_digest(ROOT / name).encode() + b"\n")
    for name in ("checks.json", "evidence.schema.json"):
        digest.update(name.encode() + b"\0" + sha256_file(ROOT / name).encode() + b"\n")
    return digest.hexdigest()


def finite(value):
    if isinstance(value, float) and not math.isfinite(value):
        raise Missing("non-finite number in evidence")
    if isinstance(value, dict):
        for item in value.values():
            finite(item)
    elif isinstance(value, list):
        for item in value:
            finite(item)


def split_tolerance(weight, n):
    """Four standard deviations, so that independent random assignment passes every window of a grading run."""
    return max(0.05, 4 * math.sqrt(weight * (1 - weight) / n)) if n else 0.0


def latency(ms):
    """A delay as it is scored. Polling and scheduling decide the differences below LATENCY_FLOOR_MS."""
    return None if ms is None else max(ms, LATENCY_FLOOR_MS)


SAMPLE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{(.*)\})?\s+(\S+)(\s+\S+)?$')
LABEL = re.compile(r'\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*"((?:[^"\\]|\\.)*)"\s*,?')


def parse_prometheus(text):
    """Returns [(name, {label: value}, float)] for every sample line; malformed lines raise Violation."""
    samples = []
    for line in text.splitlines():
        if not line.strip() or line.startswith("#"):
            continue
        match = SAMPLE.match(line.strip())
        check(match is not None, "malformed metrics line: " + line[:120])
        name, _, body, value = match.group(1), match.group(2), match.group(3), match.group(4)
        labels = {}
        if body:
            position = 0
            while position < len(body):
                item = LABEL.match(body, position)
                check(item is not None, "malformed metric labels: " + line[:120])
                labels[item.group(1)] = bytes(item.group(2), "utf-8").decode("unicode_escape") \
                    if "\\" in item.group(2) else item.group(2)
                position = item.end()
        try:
            number = float(value)
        except ValueError:
            raise Violation("malformed metric value: " + line[:120]) from None
        samples.append((name, labels, number))
    return samples
