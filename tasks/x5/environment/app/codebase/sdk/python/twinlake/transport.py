# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""One HTTP attempt with the transport classification of sdk.md section 4.

The classification matters for safety: "refused" means no request byte left this process, "lost" means the
request may have been processed, "partial" means a response had started. Retrying decisions live elsewhere.
"""
from __future__ import annotations

import http.client
import socket
import time
import urllib.parse
from dataclasses import dataclass, field


@dataclass
class Outcome:
    url: str
    status: int | None = None
    headers: dict = field(default_factory=dict)
    body: bytes = b""
    transport: str | None = None   # None, "refused", "lost", "partial", "timeout"
    started: float = 0.0
    ended: float = 0.0

    @property
    def complete(self) -> bool:
        return self.transport is None and self.status is not None


def request(method: str, url: str, headers: dict, body: bytes | None, timeout_s: float) -> Outcome:
    outcome = Outcome(url=url, started=time.monotonic())
    parts = urllib.parse.urlsplit(url)
    if parts.scheme != "http" or not parts.hostname:
        raise ValueError("only http:// base URLs are supported: " + url)
    path = parts.path or "/"
    if parts.query:
        path += "?" + parts.query
    timeout_s = max(0.001, timeout_s)
    connection = http.client.HTTPConnection(parts.hostname, parts.port or 80, timeout=timeout_s)
    try:
        try:
            connection.connect()
        except socket.timeout:
            outcome.transport = "timeout"
            return outcome
        except OSError:
            outcome.transport = "refused"
            return outcome
        try:
            connection.putrequest(method, path, skip_accept_encoding=True)
            for name, value in headers.items():
                connection.putheader(name, value)
            if body is not None:
                connection.putheader("Content-Length", str(len(body)))
            connection.endheaders(body if body is not None else None)
        except socket.timeout:
            outcome.transport = "timeout"
            return outcome
        except OSError:
            outcome.transport = "lost"
            return outcome
        try:
            response = connection.getresponse()
        except socket.timeout:
            outcome.transport = "timeout"
            return outcome
        except (OSError, http.client.HTTPException):
            outcome.transport = "lost"
            return outcome
        outcome.status = response.status
        outcome.headers = {name.lower(): value for name, value in response.getheaders()}
        try:
            outcome.body = response.read()
        except (http.client.IncompleteRead, OSError, http.client.HTTPException):
            outcome.transport = "partial"
        return outcome
    finally:
        outcome.ended = time.monotonic()
        connection.close()
