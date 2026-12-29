"""Verifier primitives: an unknown is never a violation, and a violation is never unknown."""
from __future__ import annotations

import json


class Incomplete(Exception):
    """Evidence or an evaluator facility needed to decide is missing: INCONCLUSIVE."""


class InfraError(Exception):
    """The evaluator side failed (driver, collector, replay environment): ERROR_INFRA."""


class Violation(AssertionError):
    """A confirmed contract violation by the submission: FAIL."""


class Blocked(Exception):
    """A prerequisite gate failed, so this check cannot run: BLOCKED."""


class Stopped(BaseException):
    """The time limit of the run expired. Not an Exception, so that no handler takes it for missing evidence."""


def require(condition, message):
    if not condition:
        raise Violation(message)


def need(mapping, key, what=None):
    if not isinstance(mapping, dict) or key not in mapping:
        raise Incomplete("missing evidence field: " + (what or key))
    return mapping[key]


def rows(mapping, key, minimum=1):
    value = need(mapping, key)
    if not isinstance(value, list) or len(value) < minimum:
        raise Incomplete("insufficient observations: %s (%d required)" % (key, minimum))
    return value


def strict_json(data):
    """Parse JSON bytes rejecting duplicate keys and non-finite numbers."""
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError("duplicate JSON key " + key)
            result[key] = value
        return result

    def constant(text):
        raise ValueError("non-finite JSON number " + text)
    if isinstance(data, (bytes, bytearray)):
        data = bytes(data).decode("utf-8")
    return json.loads(data, object_pairs_hook=pairs, parse_constant=constant)


def integer_literals_exact(data: bytes, field: str, expected: int) -> bool:
    """True when a JSON text contains `"field":<expected>` as an integer literal (no float, no quotes)."""
    text = bytes(data).decode("utf-8", "replace").replace(" ", "")
    return ('"%s":%d' % (field, expected)) in text
