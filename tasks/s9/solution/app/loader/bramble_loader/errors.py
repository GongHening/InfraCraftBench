# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Loader exceptions."""


class BrambleError(Exception):
    """Any failure to resolve, pin or map a model version."""

    def __init__(self, message, *, status=None):
        super().__init__(message)
        self.status = status


class LoaderError(BrambleError):
    def __init__(self, code, message, retryable=None):
        super().__init__(message)
        self.code = code
        self.retryable = code in ('NOT_READY', 'DAEMON_UNAVAILABLE') if retryable is None else retryable
