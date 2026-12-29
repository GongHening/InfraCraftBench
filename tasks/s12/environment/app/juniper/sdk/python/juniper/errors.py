# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Errors raised by the Juniper client."""
import json

STATUS_CODES = {
    400: "invalid_request",
    401: "unauthorized",
    403: "forbidden",
    404: "not_found",
    409: "conflict",
    413: "payload_too_large",
    429: "rate_limited",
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


def from_response(status, body):
    """Error for a non-200 response."""
    message = ""
    try:
        message = json.loads(body).get("error", {}).get("message", "")
    except (ValueError, AttributeError):
        pass
    code = STATUS_CODES.get(status, "server_error" if status >= 500 else "http_error")
    return JuniperError(code, status, retryable=status == 429 or status >= 500, message=message)
