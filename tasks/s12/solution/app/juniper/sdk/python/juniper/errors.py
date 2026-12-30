# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Errors raised by the Juniper client."""
import json

STATUS_CODES = {
    400: "invalid_request",
    401: "unauthorized",
    413: "payload_too_large",
    429: "rate_limited",
    503: "overloaded",
}

# The codes that a response with this status can name.
SPECIFIC_CODES = {
    400: ("invalid_adapter_ref",),
    404: ("model_not_found", "adapter_not_found", "adapter_version_not_found"),
    409: ("adapter_version_deleted", "version_conflict", "alias_target", "pin_quota"),
    503: ("adapter_capacity",),
}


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
    """The error for a response that is not a success. A `definite` response had no effect on the server."""
    try:
        error = json.loads(body)["error"]
        code, message = error.get("code"), error.get("message", "")
    except (ValueError, TypeError, KeyError, AttributeError):
        code, message = None, ""
    if code not in SPECIFIC_CODES.get(status, ()):
        code = STATUS_CODES.get(status, "internal")
    return JuniperError(code, status, definite and status in (429, 503), message=message)
