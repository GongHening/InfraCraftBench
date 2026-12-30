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
