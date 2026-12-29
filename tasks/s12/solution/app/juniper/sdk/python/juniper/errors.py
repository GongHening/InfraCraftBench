# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Errors raised by the Juniper client."""
import json

class JuniperError(Exception):
    """A failed call. ``code`` is stable; ``message`` is for humans."""

    def __init__(self, code, http_status=0, retryable=False, attempts=1, message=""):
        super().__init__("%s (HTTP %s): %s" % (code, http_status, message))
        self.code = code
        self.http_status = http_status
        self.retryable = retryable
        self.attempts = attempts
        self.message = message


def from_response(status, body, definite=False):
    """Map the server's status and typed error before deciding whether to retry."""
    try:
        error = json.loads(body)["error"]
        wire_code, message = error.get("code"), error.get("message", "")
    except (ValueError, TypeError, KeyError, AttributeError):
        wire_code, message = None, ""
    known = {400: ("invalid_adapter_ref",), 404: ("model_not_found", "adapter_not_found", "adapter_version_not_found"),
             409: ("adapter_version_deleted", "version_conflict", "alias_target", "pin_quota"), 503: ("adapter_capacity",)}
    defaults = {400: "invalid_request", 401: "unauthorized", 413: "payload_too_large", 429: "rate_limited", 503: "overloaded"}
    code = wire_code if wire_code in known.get(status, ()) else defaults.get(status, "internal")
    return JuniperError(code, status, definite and status in (429, 503), message=message)
