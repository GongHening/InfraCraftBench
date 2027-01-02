# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Lanternfish Python SDK (lf-api-2).

    client = Client(["http://10.88.0.11:8080", "http://10.88.0.12:8080"], api_key="lf-...")
    reply = client.chat([{"role": "user", "content": "Hello"}], max_tokens=16)
    print(reply["text"], reply["usage"])

Only retry requests that the server definitely rejected or that could not connect.
"""
import http.client
import json
import secrets
import socket
import threading
import time
from urllib.parse import urlencode, urlsplit

__version__ = "2.0.0"


class LanternfishError(Exception):
    def __init__(self, code, message, status=0, retryable=False, attempts=0):
        super().__init__(message)
        self.code = code
        self.status = status
        self.retryable = retryable
        self.attempts = attempts


def classify(status, server_code=None):
    if (status, server_code) in ((401, "key_revoked"), (503, "auth_unavailable")):
        return server_code
    return {400: "invalid_request", 401: "authentication", 403: "permission", 404: "not_found",
            409: "conflict", 429: "rate_limited", 503: "overloaded"}.get(status, "internal")


def fingerprint(text):
    """FNV-1a 32 of a text. No request carries it, because it would tell what the prompt is."""
    h = 0x811C9DC5
    for byte in text.encode("utf-8"):
        h ^= byte
        h = (h * 0x01000193) & 0xFFFFFFFF
    return "%x" % h


class _Response:
    def __init__(self, status, headers, body, events):
        self.status = status
        self.headers = headers
        self.body = body
        self.events = events


class Client:
    def __init__(self, base_urls, api_key, timeout_ms=30000, max_retries=1, backoff_base_ms=200,
                 backoff_max_ms=2000):
        if isinstance(base_urls, str):
            base_urls = [base_urls]
        if not base_urls:
            raise ValueError("at least one base URL is required")
        self.base_urls = [url.rstrip("/") for url in base_urls]
        self.api_key = api_key
        self.timeout_ms = int(timeout_ms)
        self.max_retries = int(max_retries)
        self.backoff_base_ms = int(backoff_base_ms)
        self.backoff_max_ms = int(backoff_max_ms)

    # Transport -----------------------------------------------------------------------------------

    def _send(self, base, method, path, body, headers, deadline, stream):
        parts = urlsplit(base)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("call deadline")
        connection = http.client.HTTPConnection(parts.hostname, parts.port or 80, timeout=remaining)
        timer = None

        def expire(sock):
            # The response may own the socket after a Connection: close header.
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

        try:
            connection.connect()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("call deadline")
            # A socket timeout restarts on every read. Bound the entire exchange as well.
            timer = threading.Timer(remaining, expire, (connection.sock,))
            timer.daemon = True
            timer.start()
            connection.request(method, path, body=body, headers=headers)
            with connection.getresponse() as response:
                response_headers = {k.lower(): v for k, v in response.getheaders()}
                if not stream or response.status != 200:
                    result = _Response(response.status, response_headers, response.read(), None)
                else:
                    result = _Response(response.status, response_headers, b"", list(self._sse(response, deadline)))
        except (OSError, http.client.HTTPException, LanternfishError) as exc:
            if time.monotonic() >= deadline:
                raise TimeoutError("call deadline") from exc
            raise
        finally:
            if timer is not None:
                timer.cancel()
            connection.close()
        if time.monotonic() >= deadline:
            raise TimeoutError("call deadline")
        return result

    @staticmethod
    def _sse(response, deadline):
        buffer = b""
        while True:
            if time.monotonic() > deadline:
                raise TimeoutError("stream deadline")
            line = response.readline()
            if not line:
                if buffer.strip():
                    raise LanternfishError("protocol", "stream ended inside an event")
                return
            if line in (b"\n", b"\r\n"):
                data = b"\n".join(piece[5:].lstrip(b" ") for piece in buffer.splitlines() if piece.startswith(b"data:"))
                buffer = b""
                if not data:
                    continue
                if data == b"[DONE]":
                    yield None
                    return
                try:
                    yield json.loads(data)
                except (ValueError, UnicodeError) as exc:
                    raise LanternfishError("protocol", "malformed SSE data", 200) from exc
            else:
                buffer += line

    def _request(self, method, path, payload=None, stream=False, request_id=None):
        deadline = time.monotonic() + self.timeout_ms / 1000.0
        body = None if payload is None else json.dumps(payload).encode("utf-8")
        headers = {"Authorization": "Bearer " + self.api_key, "Accept": "application/json",
                   "User-Agent": "lanternfish-python/" + __version__,
                   "X-LF-Request-Id": request_id or "lf-" + secrets.token_hex(16)}
        if body is not None:
            headers["Content-Type"] = "application/json"
        index = 0
        for attempt in range(1, 3):
            try:
                response = self._send(self.base_urls[index], method, path, body, headers, deadline, stream)
            except TimeoutError as exc:
                raise LanternfishError("timeout", str(exc), 0, False, attempt) from exc
            except (OSError, http.client.HTTPException) as exc:
                refused = isinstance(exc, ConnectionRefusedError)
                if refused and attempt == 1 and self.max_retries > 0 and time.monotonic() < deadline:
                    index = (index + 1) % len(self.base_urls)
                    continue
                raise LanternfishError("connection", str(exc), 0, refused, attempt) from exc
            except LanternfishError as exc:
                exc.attempts = attempt
                raise
            if response.status < 400:
                return response, attempt
            try:
                error = json.loads(response.body).get("error") or {}
            except (ValueError, AttributeError):
                error = {}
            retryable = (response.status in (429, 503)
                         and response.headers.get("x-lf-definite", "").lower() == "true")
            result = LanternfishError(classify(response.status, error.get("code")), error.get("message", ""),
                                      response.status, retryable, attempt)
            if not retryable or attempt == 2 or self.max_retries <= 0:
                raise result
            try:
                hint = max(0, int(response.headers.get("retry-after", "0")))
            except ValueError:
                hint = 0
            wait = max(self.backoff_base_ms / 1000, hint)
            if time.monotonic() + wait >= deadline:
                raise result
            time.sleep(wait)
            if response.status == 503:
                index = (index + 1) % len(self.base_urls)

    @staticmethod
    def _json(response, attempts):
        try:
            return json.loads(response.body)
        except ValueError as exc:
            raise LanternfishError("protocol", "response is not JSON", response.status, False, attempts) from exc

    # API -----------------------------------------------------------------------------------------

    def chat(self, messages, model="sim-7b-v1", max_tokens=64, temperature=1.0, top_p=1.0, seed=0,
             stream=False, include_usage=True, prompt_ref=None, request_id=None):
        payload = {"model": model, "messages": messages, "max_tokens": int(max_tokens),
                   "temperature": temperature, "top_p": top_p, "seed": int(seed), "stream": bool(stream)}
        if stream:
            payload["stream_options"] = {"include_usage": bool(include_usage)}
        if prompt_ref:
            payload["lf_prompt_ref"] = prompt_ref
        response, attempts = self._request("POST", "/v1/chat/completions", payload, stream, request_id)
        result = {"request_id": response.headers.get("x-lf-request-id", ""), "attempts": attempts}
        if not stream:
            body = self._json(response, attempts)
            choice = body["choices"][0]
            result.update(text=choice["message"]["content"], finish_reason=choice["finish_reason"],
                          usage=body.get("usage") or {}, token_events=None)
            return result
        text, events, finish, usage = [], [], None, {}
        done = False
        for event in response.events:
            if event is None:
                done = True
                break
            if "error" in event:
                raise LanternfishError("internal", event["error"].get("message", "stream error"), 200, False, attempts)
            if event.get("usage"):
                usage = event["usage"]
            for choice in event.get("choices", []):
                delta = choice.get("delta", {})
                if "content" in delta:
                    events.append(delta["content"])
                    text.append(delta["content"])
                if choice.get("finish_reason"):
                    finish = choice["finish_reason"]
        if not done:
            raise LanternfishError("protocol", "stream ended without [DONE]", 200, False, attempts)
        result.update(text="".join(text), finish_reason=finish, usage=usage, token_events=events)
        return result

    def whoami(self):
        response, attempts = self._request("GET", "/v1/whoami")
        body = self._json(response, attempts)
        body["attempts"] = attempts
        return body

    def usage(self, start_s, end_s, tenant_id=None):
        query = {"from": int(start_s), "to": int(end_s)}
        if tenant_id is not None:
            query["tenant_id"] = str(tenant_id)
        response, attempts = self._request("GET", "/v1/usage?" + urlencode(query))
        body = self._json(response, attempts)
        body["attempts"] = attempts
        return body

    def shared_hits(self, from_ms, to_ms, tenant_id=None):
        query = {"from_ms": int(from_ms), "to_ms": int(to_ms)}
        if tenant_id is not None:
            query["tenant_id"] = str(tenant_id)
        response, attempts = self._request("GET", "/v1/audit/shared-hits?" + urlencode(query))
        return self._json(response, attempts)["data"], attempts
