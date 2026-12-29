# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Lanternfish Python SDK (lf-api-1).

    client = Client(["http://10.88.0.11:8080", "http://10.88.0.12:8080"], api_key="lf-...")
    reply = client.chat([{"role": "user", "content": "Hello"}], max_tokens=16)
    print(reply["text"], reply["usage"])

Requests fail over across the configured gateway replicas and are retried with exponential
backoff when a replica is busy or unreachable.
"""
import http.client
import json
import random
import secrets
import time
from urllib.parse import urlencode, urlsplit

__version__ = "0.9.3"

RETRY_STATUSES = {429, 500, 502, 503, 504}


class LanternfishError(Exception):
    def __init__(self, code, message, status=0, retryable=False, attempts=0):
        super().__init__(message)
        self.code = code
        self.status = status
        self.retryable = retryable
        self.attempts = attempts


def classify(status):
    return {400: "invalid_request", 401: "authentication", 403: "permission", 404: "not_found",
            409: "conflict", 429: "rate_limited", 503: "overloaded"}.get(status, "internal")


def fingerprint(text):
    """FNV-1a 32 of the leading message; lets the gateway keep a conversation on one replica."""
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
    def __init__(self, base_urls, api_key, timeout_ms=30000, max_retries=2, backoff_base_ms=200,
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
        self._random = random.Random()

    # Transport -----------------------------------------------------------------------------------

    def _send(self, base, method, path, body, headers, deadline, stream):
        parts = urlsplit(base)
        remaining = max(0.001, deadline - time.monotonic())
        connection = http.client.HTTPConnection(parts.hostname, parts.port or 80, timeout=remaining)
        try:
            connection.request(method, path, body=body, headers=headers)
            response = connection.getresponse()
            response_headers = {k.lower(): v for k, v in response.getheaders()}
            if not stream or response.status != 200:
                return _Response(response.status, response_headers, response.read(), None)
            return _Response(response.status, response_headers, b"", list(self._sse(response, deadline)))
        finally:
            connection.close()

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
                yield json.loads(data)
            else:
                buffer += line

    def _request(self, method, path, payload=None, stream=False, request_id=None, affinity=None):
        deadline = time.monotonic() + self.timeout_ms / 1000.0
        body = None if payload is None else json.dumps(payload).encode("utf-8")
        headers = {"Authorization": "Bearer " + self.api_key, "Accept": "application/json",
                   "User-Agent": "lanternfish-python/" + __version__,
                   "X-LF-Request-Id": request_id or "lf-" + secrets.token_hex(16)}
        if body is not None:
            headers["Content-Type"] = "application/json"
        if affinity:
            headers["X-LF-Affinity"] = affinity
        attempts = 0
        index = 0
        auth_retry = True
        while True:
            base = self.base_urls[index % len(self.base_urls)]
            attempts += 1
            try:
                response = self._send(base, method, path, body, headers, deadline, stream)
            except (ConnectionError, OSError) as exc:
                if attempts > self.max_retries or time.monotonic() >= deadline:
                    code = "timeout" if isinstance(exc, TimeoutError) else "connection"
                    raise LanternfishError(code, str(exc), 0, code == "connection", attempts) from exc
                index += 1
                self._backoff(attempts, None, deadline)
                continue
            if response.status < 400:
                return response, attempts
            if response.status == 401 and auth_retry and len(self.base_urls) > 1:
                # A replica whose key cache has not picked up a new key answers 401 for a while.
                auth_retry = False
                index += 1
                continue
            if response.status in RETRY_STATUSES and attempts <= self.max_retries:
                self._backoff(attempts, response.headers.get("retry-after"), deadline)
                continue
            message = self._error_message(response.body)
            raise LanternfishError(classify(response.status), message, response.status,
                                   response.status in RETRY_STATUSES, attempts)

    def _backoff(self, attempt, retry_after, deadline):
        wait = min(self.backoff_max_ms, self.backoff_base_ms * (2 ** (attempt - 1))) * self._random.random()
        if retry_after and retry_after.isdigit():
            wait = max(wait, 1000 * int(retry_after))
        wait = min(wait, max(0.0, (deadline - time.monotonic()) * 1000.0))
        time.sleep(wait / 1000.0)

    @staticmethod
    def _error_message(body):
        try:
            return json.loads(body)["error"]["message"]
        except (ValueError, KeyError, TypeError):
            return body[:200].decode("utf-8", "replace")

    @staticmethod
    def _json(response):
        try:
            return json.loads(response.body)
        except ValueError as exc:
            raise LanternfishError("protocol", "response is not JSON", response.status) from exc

    # API -----------------------------------------------------------------------------------------

    def chat(self, messages, model="sim-7b-v1", max_tokens=64, temperature=1.0, top_p=1.0, seed=0,
             stream=False, include_usage=True, prompt_ref=None, request_id=None):
        payload = {"model": model, "messages": messages, "max_tokens": int(max_tokens),
                   "temperature": temperature, "top_p": top_p, "seed": int(seed), "stream": bool(stream)}
        if stream:
            payload["stream_options"] = {"include_usage": bool(include_usage)}
        if prompt_ref:
            payload["lf_prompt_ref"] = prompt_ref
        affinity = fingerprint(messages[0]["content"]) if messages else None
        response, attempts = self._request("POST", "/v1/chat/completions", payload, stream, request_id, affinity)
        result = {"request_id": response.headers.get("x-lf-request-id", ""), "attempts": attempts}
        if not stream:
            body = self._json(response)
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
        body = self._json(response)
        body["attempts"] = attempts
        return body

    def usage(self, start_s, end_s, tenant_id=None):
        query = {"from": int(start_s), "to": int(end_s)}
        if tenant_id is not None:
            query["tenant_id"] = str(tenant_id)
        response, attempts = self._request("GET", "/v1/usage?" + urlencode(query))
        body = self._json(response)
        body["attempts"] = attempts
        return body
