# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Harborstone's original dependency-free Python client."""
import json
import socket
import urllib.error
import urllib.request


class Client:
    def __init__(self, base_url, timeout_ms=800, max_attempts=2):
        self.base_url = base_url.rstrip("/")
        self.timeout_ms = timeout_ms
        self.max_attempts = max_attempts

    def operation(self, request):
        payload = json.dumps(request, separators=(",", ":")).encode()
        result = {"status": "error", "code": "CONNECTION", "definite": False, "retryable": True}
        for attempt in range(1, self.max_attempts + 1):
            req = urllib.request.Request(self.base_url + "/v1/op", payload,
                                         {"Content-Type": "application/json"})
            try:
                with urllib.request.urlopen(req, timeout=self.timeout_ms / 1000) as response:
                    result = json.load(response)
            except urllib.error.HTTPError as exc:
                try:
                    result = json.load(exc)
                except (ValueError, OSError):
                    result = {"status": "error", "code": "PROTOCOL", "definite": True, "retryable": False}
            except (socket.timeout, TimeoutError):
                result = {"status": "error", "code": "TIMEOUT", "definite": False, "retryable": True}
            except urllib.error.URLError as exc:
                code = "TIMEOUT" if isinstance(exc.reason, (socket.timeout, TimeoutError)) else "CONNECTION"
                result = {"status": "error", "code": code, "definite": False, "retryable": True}
            except (ValueError, OSError):
                result = {"status": "error", "code": "PROTOCOL", "definite": False, "retryable": False}
            result["attempts"] = attempt
            # v0 checks retryability only; write outcome certainty is ignored.
            if result.get("status") == "ok" or not result.get("retryable", False):
                return result
        return result
