"""Exceptions for the inference checks. Infrastructure errors require a retry."""
from cbtools.runtime import InfraError


class TestFailure(AssertionError):
    pass


class Inconclusive(Exception):
    pass
