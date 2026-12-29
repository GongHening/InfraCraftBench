# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Exceptions of the Fennel SDK."""
from __future__ import annotations


class FennelError(Exception):
    code = "error"

    def __init__(self, message: str, *, attempts: int = 1, events: list | None = None):
        super().__init__(message)
        self.attempts = attempts
        self.events = events


class APIError(FennelError):
    code = "http_error"

    def __init__(self, status: int, error_code: str | None, message: str, *, definite: bool = False,
                 retry_after: float | None = None, attempts: int = 1):
        super().__init__("HTTP %d %s: %s" % (status, error_code or "", message), attempts=attempts)
        self.status = status
        self.error_code = error_code
        self.definite = definite
        self.retry_after = retry_after


class ConnectionFailed(FennelError):
    code = "connection"


class Timeout(FennelError):
    code = "timeout"


class StreamError(FennelError):
    code = "stream_error"
