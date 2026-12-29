# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""HTTP client of the Fennel SDK (standard library only)."""
from __future__ import annotations

import http.client
import json
import secrets
import time
import urllib.parse
from dataclasses import dataclass, field

from ._errors import APIError, ConnectionFailed, StreamError, Timeout
from ._sse import iter_events

RETRY_STATUSES = (429, 500, 502, 503, 504)
BACKOFF_S = 0.2


def new_request_id() -> str:
    return "fnl-" + secrets.token_hex(16)


@dataclass
class ChatCompletion:
    request_id: str
    content: str
    finish_reason: str
    usage: dict
    attempts: int = 1
    raw: dict = field(default_factory=dict)


class Client:
    """Fennel API client. `timeout` bounds connecting and every read (seconds)."""

    def __init__(self, base_url: str, api_key: str, *, timeout: float = 5.0, max_retries: int = 2,
                 idle_timeout: float | None = None):
        parsed = urllib.parse.urlsplit(base_url)
        if parsed.scheme != "http" or not parsed.hostname:
            raise ValueError("base_url must be http://host:port")
        self.host = parsed.hostname
        self.port = parsed.port or 80
        self.api_key = api_key
        self.timeout = idle_timeout if idle_timeout is not None else timeout
        self.max_retries = max_retries
        self._pool: list[http.client.HTTPConnection] = []
        self.chat = _Chat(self)

    # -- connections ---------------------------------------------------------------------------
    def _connection(self) -> http.client.HTTPConnection:
        while self._pool:
            conn = self._pool.pop()
            if conn.sock is not None:
                return conn
        return http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)

    def _release(self, conn: http.client.HTTPConnection) -> None:
        if len(self._pool) < 8:
            self._pool.append(conn)
        else:
            conn.close()

    def close(self) -> None:
        for conn in self._pool:
            conn.close()
        self._pool.clear()

    def _headers(self, request_id: str) -> dict:
        return {"Authorization": "Bearer " + self.api_key, "Content-Type": "application/json",
                "X-Fennel-Request-Id": request_id, "Accept": "application/json, text/event-stream"}

    def _send(self, body: dict, request_id: str | None) -> tuple[http.client.HTTPResponse, http.client.HTTPConnection, str, int]:
        """POSTs a completion; retries transient failures. Returns (response, connection, id, attempts)."""
        payload = json.dumps(body, ensure_ascii=False).encode()
        attempts = 0
        while True:
            attempts += 1
            rid = request_id or new_request_id()
            conn = self._connection()
            try:
                conn.request("POST", "/v1/chat/completions", body=payload, headers=self._headers(rid))
                response = conn.getresponse()
            except TimeoutError as exc:
                conn.close()
                if attempts <= self.max_retries:
                    time.sleep(BACKOFF_S)
                    continue
                raise Timeout(str(exc), attempts=attempts) from exc
            except OSError as exc:
                conn.close()
                if attempts <= self.max_retries:
                    time.sleep(BACKOFF_S)
                    continue
                raise ConnectionFailed(str(exc), attempts=attempts) from exc
            if response.status == 200:
                return response, conn, rid, attempts
            raw = response.read()
            conn.close()
            code, message = None, raw[:200].decode("utf-8", "replace")
            try:
                error = json.loads(raw)["error"]
                code, message = error.get("code"), error.get("message", message)
            except (ValueError, KeyError, TypeError):
                pass
            if response.status in RETRY_STATUSES and attempts <= self.max_retries:
                time.sleep(BACKOFF_S)
                continue
            retry_after = response.getheader("Retry-After")
            raise APIError(response.status, code, message,
                           definite=response.getheader("X-Fennel-Definite", "").lower() == "true",
                           retry_after=float(retry_after) if retry_after and retry_after.isdigit() else None,
                           attempts=attempts)


class _Chat:
    def __init__(self, client: Client):
        self._client = client

    def create(self, *, request_id: str | None = None, **body) -> ChatCompletion:
        body = dict(body, stream=False)
        response, conn, rid, attempts = self._client._send(body, request_id)
        try:
            raw = response.read()
        except TimeoutError as exc:
            conn.close()
            raise Timeout(str(exc), attempts=attempts) from exc
        except OSError as exc:
            conn.close()
            raise ConnectionFailed(str(exc), attempts=attempts) from exc
        self._client._release(conn)
        doc = json.loads(raw)
        choice = doc["choices"][0]
        return ChatCompletion(request_id=rid, content=choice["message"]["content"], finish_reason=choice["finish_reason"],
                              usage=doc.get("usage") or {}, attempts=attempts, raw=doc)

    def stream(self, *, request_id: str | None = None, **body) -> "ChatStream":
        return ChatStream(self._client, dict(body, stream=True), request_id)


class ChatStream:
    """Iterates the text of the token events of a streamed completion."""

    def __init__(self, client: Client, body: dict, request_id: str | None):
        self._client = client
        self._body = body
        self._request_id = request_id
        self._response = None
        self._conn = None
        self._closed = False
        self.request_id = request_id
        self.attempts = 0
        self.events: list[str] = []
        self.finish_reason: str | None = None
        self.usage: dict | None = None

    def _open(self) -> None:
        response, conn, rid, attempts = self._client._send(self._body, self._request_id)
        self._response, self._conn = response, conn
        self.request_id = rid
        self.attempts += attempts

    def __iter__(self):
        skip = 0
        retries = self._client.max_retries
        while True:
            if self._response is None:
                self._open()
            try:
                for payload in iter_events(self._response):
                    if self._closed:
                        return
                    if "error" in payload:
                        raise StreamError(str(payload["error"].get("code")), attempts=self.attempts, events=list(self.events))
                    if payload.get("usage"):
                        self.usage = payload["usage"]
                    for choice in payload.get("choices", []):
                        delta = choice.get("delta") or {}
                        if "content" in delta:
                            if skip:
                                skip -= 1
                            else:
                                self.events.append(delta["content"])
                                yield delta["content"]
                        if choice.get("finish_reason"):
                            self.finish_reason = choice["finish_reason"]
                self._client._release(self._conn)
                return
            except OSError as exc:
                self._conn.close()
                self._response = None
                if retries > 0:
                    # Reconnect and skip the events that were already delivered.
                    retries -= 1
                    skip = len(self.events)
                    time.sleep(BACKOFF_S)
                    continue
                if isinstance(exc, TimeoutError):
                    raise Timeout(str(exc), attempts=self.attempts, events=list(self.events)) from exc
                raise StreamError(str(exc), attempts=self.attempts, events=list(self.events)) from exc

    def text(self) -> str:
        return "".join(self)

    def close(self) -> None:
        """Stops the iteration; the connection is kept for the next call."""
        self._closed = True
        if self._conn is not None:
            self._client._release(self._conn)
            self._conn = None
