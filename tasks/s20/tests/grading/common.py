"""Shared evaluator primitives: outcome exceptions, JSON helpers, safe paths."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path


class Failure(Exception):
    """A predicate observed SUT behavior that violates the contract (FAIL)."""


class Missing(Exception):
    """Required evidence is absent or unusable (INCONCLUSIVE)."""


class InfraError(Exception):
    """The evaluator side (driver, observers, replay) failed (ERROR_INFRA)."""


class Blocked(Exception):
    """A prerequisite of this check failed (BLOCKED)."""


def require(condition, message: str) -> None:
    if not condition:
        raise Failure(message)


def needed(condition, message: str) -> None:
    if not condition:
        raise Missing(message)


def canonical(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
                      allow_nan=False).encode("ascii")


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def strict_json(text: str):
    def reject(value):
        raise ValueError("non-finite JSON number: " + value)

    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError("duplicate JSON key: " + key)
            result[key] = value
        return result
    return json.loads(text, object_pairs_hook=pairs, parse_constant=reject)


def beneath(root: Path, relative: str) -> Path:
    """Resolve an evidence-relative path, refusing absolute paths, '..' and symlinks."""
    if not isinstance(relative, str) or not relative or relative.startswith("/") or "\\" in relative:
        raise Missing("invalid evidence path: " + repr(relative))
    parts = Path(relative).parts
    if any(part in ("..", "") for part in parts):
        raise Missing("evidence path escapes capture: " + relative)
    path = root.joinpath(*parts)
    current = root
    for part in parts:
        current = current / part
        if current.is_symlink():
            raise Missing("symlink inside evidence: " + relative)
    return path


def verdict(states: list[str]) -> str:
    if "FAIL" in states:
        return "FAIL"
    return "PASS" if states and all(state == "PASS" for state in states) else "INCONCLUSIVE"


def nearest_rank(values: list[float], percent: int) -> float:
    """Nearest-rank percentile: element ceil(percent * n / 100) - 1 of the sorted values."""
    ordered = sorted(values)
    if not ordered:
        raise Missing("percentile of an empty sample")
    index = max(0, -(-percent * len(ordered) // 100) - 1)
    return ordered[index]


def median(values: list[float]) -> float:
    ordered = sorted(values)
    middle = len(ordered) // 2
    return ordered[middle] if len(ordered) % 2 else (ordered[middle - 1] + ordered[middle]) / 2
