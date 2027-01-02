# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Length-independent HTTP operations with a single cancellable caller deadline."""
import http.client
import json
import socket
import threading
import time
from urllib.parse import urlsplit

MAX_BODY = 24 * 1024 * 1024


def failure(code, retryable=True):
    return {"status": "error", "code": code, "definite": False, "retryable": retryable}


class Client:
    def __init__(self, base_url, timeout_ms=1000, max_attempts=2):
        if type(timeout_ms) is not int or timeout_ms <= 0:
            raise ValueError("timeout_ms must be a positive integer")
        if type(max_attempts) is not int or max_attempts not in (1, 2):
            raise ValueError("max_attempts must be one or two")
        self.endpoint = urlsplit(base_url)
        if self.endpoint.scheme not in ("http", "https") or not self.endpoint.hostname:
            raise ValueError("invalid base_url")
        self.timeout_ms = timeout_ms
        self.max_attempts = max_attempts

    def operation(self, request):
        deadline = time.monotonic() + self.timeout_ms / 1000
        body = json.dumps(request, separators=(",", ":")).encode()
        endpoint = self.endpoint
        connection = (http.client.HTTPSConnection if endpoint.scheme == "https"
                      else http.client.HTTPConnection)
        result = failure("TIMEOUT")
        attempts = 0
        for _ in range(self.max_attempts):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                result = failure("TIMEOUT")
                break
            peer = connection(endpoint.hostname, endpoint.port, timeout=remaining)
            timer = None
            received = None
            try:
                peer.connect()
                sock = peer.sock

                def expire():
                    # Wake an in-progress header/body read, even if the server
                    # sends one byte just before every socket read timeout.
                    try:
                        sock.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass

                timer = threading.Timer(max(0, deadline - time.monotonic()), expire)
                timer.daemon = True
                timer.start()
                peer.request("POST", endpoint.path.rstrip("/") + "/v1/op", body,
                             {"Content-Type": "application/json"})
                # Count a sent request, not a failed connection attempt.
                attempts += 1
                with peer.getresponse() as response:
                    expected = response.length
                    reply = response.read(MAX_BODY + 1)
                    received = time.monotonic()
                    if len(reply) > MAX_BODY:
                        raise ValueError("oversize response")
                    # Bounded reads can return a parseable prefix on premature EOF.
                    if expected is not None and len(reply) != expected:
                        raise http.client.IncompleteRead(reply, expected - len(reply))
                    result = json.loads(reply)
                if (not isinstance(result, dict) or result.get("status") not in ("ok", "error")
                        or type(result.get("definite")) is not bool
                        or type(result.get("retryable")) is not bool):
                    result = failure("PROTOCOL", False)
            except TimeoutError:
                result = failure("TIMEOUT")
            except (OSError, http.client.RemoteDisconnected, http.client.IncompleteRead):
                result = failure("CONNECTION")
            except (ValueError, http.client.HTTPException):
                result = failure("PROTOCOL", False)
            finally:
                if timer is not None:
                    timer.cancel()
                peer.close()
            if (received if received is not None else time.monotonic()) >= deadline:
                result = failure("TIMEOUT")
                break
            if result["status"] != "error" or not result["definite"] or not result["retryable"]:
                break
        return dict(result, attempts=attempts)
