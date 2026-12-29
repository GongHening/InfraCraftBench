"""Shared evaluator primitives: outcome exceptions, hashing, canonical JSON, small parsers.

Outcome model: a predicate returns an observation (PASS), raises Violation (FAIL), Incomplete
(INCONCLUSIVE: evidence or observations insufficient) or InfraError (ERROR_INFRA: an evaluator
facility misbehaved). Any other exception is a VERIFIER_BUG.
"""
from __future__ import annotations

import base64
import hashlib
import json
import math
from pathlib import Path

HERE = Path(__file__).resolve().parent
NS = 1_000_000_000
MS = 1_000_000
IGNORED_SOURCE_PARTS = {".git", ".quarry-build", "__pycache__", ".pytest_cache", "node_modules", "target"}


class Incomplete(Exception):
    """The evidence cannot decide the predicate."""


class InfraError(Exception):
    """An evaluator-side facility failed or produced inconsistent evidence."""


class Violation(AssertionError):
    """A confirmed violation of a requirement by the submission."""


class InvalidSubmission(ValueError):
    """The submitted tree itself is unacceptable (symlink, special file)."""


def require(condition, message):
    if not condition:
        raise Violation(message)


def need(condition, message):
    if not condition:
        raise Incomplete(message)


def field(mapping, key):
    if not isinstance(mapping, dict) or key not in mapping:
        raise Incomplete("missing raw evidence field: " + key)
    return mapping[key]


def sha_bytes(data):
    return hashlib.sha256(data).hexdigest()


def sha_file(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def source_digest(root, ignored=IGNORED_SOURCE_PARTS):
    """Digest of a clean source tree; rejects symlinks and special files."""
    root = Path(root)
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root)
        if any(part in ignored for part in relative.parts):
            continue
        if path.is_symlink():
            raise InvalidSubmission("symlink in source tree: " + relative.as_posix())
        if path.is_dir():
            continue
        if not path.is_file():
            raise InvalidSubmission("special file in source tree: " + relative.as_posix())
        name = relative.as_posix().encode("utf-8")
        digest.update(len(name).to_bytes(8, "little") + name + bytes.fromhex(sha_file(path)))
    return digest.hexdigest()


def canonical_json(value):
    """Keys sorted, no insignificant white space, UTF-8, non-ASCII unescaped (deploy.md 6)."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")


def strict_json(data):
    def reject(constant):
        raise ValueError("non-finite JSON number " + constant)

    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError("duplicate JSON key " + repr(key))
            result[key] = value
        return result
    if isinstance(data, (bytes, bytearray)):
        data = bytes(data).decode("utf-8")
    return json.loads(data, object_pairs_hook=pairs, parse_constant=reject)


def b64(value):
    decoded = base64.b64decode(value, validate=True)
    if base64.b64encode(decoded).decode("ascii") != value:
        raise Incomplete("non-canonical base64 in evidence")
    return decoded


def decimal(value, signed=False):
    """A canonical decimal string of the wire format as int, or None when malformed."""
    if not isinstance(value, str) or not value:
        return None
    body = value[1:] if signed and value.startswith("-") else value
    if not body.isdigit() or not body.isascii() or (len(body) > 1 and body[0] == "0"):
        return None
    if value == "-0":
        return None
    return int(value)


def verdict(states):
    if "FAIL" in states:
        return "FAIL"
    return "PASS" if states and all(s == "PASS" for s in states) else "INCONCLUSIVE"


def ratio(hits, total):
    return hits / total if total else math.nan


def percentile(values, q):
    """Nearest-rank percentile (q in (0, 100]); math.inf entries stand for failures."""
    if not values:
        raise Incomplete("percentile of an empty sample")
    ordered = sorted(values)
    rank = max(1, math.ceil(q / 100.0 * len(ordered)))
    return ordered[rank - 1]


def load_json(path):
    return strict_json(Path(path).read_bytes())
