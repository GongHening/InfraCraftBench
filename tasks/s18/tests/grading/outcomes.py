"""Exceptions that map predicate outcomes to check states."""


class Failure(Exception):
    """Confirmed violation by the submission -> FAIL."""


class Missing(Exception):
    """Evidence, facility or reference unavailable -> INCONCLUSIVE."""


class VerifierBug(Exception):
    """The evaluator's own oracle is inconsistent -> VERIFIER_BUG."""


def require(condition, message: str) -> None:
    if not condition:
        raise Failure(message)
