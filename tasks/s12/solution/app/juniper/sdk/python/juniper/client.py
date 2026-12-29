"""Juniper v2 client. Each call owns its identity, deadline and transport."""
import http.client
import json
import re
import socket
import time
import urllib.parse
import uuid
from dataclasses import dataclass

from .errors import JuniperError, from_response

NAME = r"[a-z0-9](?:[a-z0-9-]{0,46}[a-z0-9])?"
REF = re.compile(NAME + r"(?:@(?:latest|[1-9][0-9]{0,5}))?")


@dataclass
class ChatResult:
    text: str
    finish_reason: str
    usage: dict | None
    token_events: list | None
    request_id: str
    idempotency_key: str
    attempts: int
    adapter: dict | None


def _chat_value(raw, stream, status, attempts, request_id, key):
    if not stream:
        value = json.loads(raw)
        choice = value["choices"][0]
        return ChatResult(choice["message"]["content"], choice["finish_reason"], value.get("usage"), None,
                          request_id, key, attempts, value.get("adapter"))
    events = []
    adapter = finish = usage = None
    for block in raw.replace(b"\r\n", b"\n").split(b"\n\n")[:-1]:
        fields = [line[5:].lstrip(b" ") for line in block.split(b"\n") if line.startswith(b"data:")]
        if not fields:
            continue
        data = b"\n".join(fields)
        if data == b"[DONE]":
            if finish is None:
                raise ValueError("stream has no finish reason")
            return ChatResult("".join(events), finish, usage, events, request_id, key, attempts, adapter)
        event = json.loads(data)
        if "error" in event:
            error = event["error"]
            raise JuniperError(error["code"], status, False, attempts, error.get("message", ""))
        if "adapter" in event:
            adapter = event["adapter"]
        if event.get("usage") is not None:
            usage = event["usage"]
        for choice in event["choices"]:
            delta = choice.get("delta", {})
            if "content" in delta:
                events.append(delta["content"])
            if choice.get("finish_reason") is not None:
                finish = choice["finish_reason"]
    raise JuniperError("connection", status, False, attempts, "stream ended before [DONE]")


class Client:
    def __init__(self, base_url, api_key, timeout_ms=30000, max_retries=2, backoff_ms=500):
        url = urllib.parse.urlsplit(base_url)
        if url.scheme != "http" or not url.hostname:
            raise ValueError("base_url must be http://host:port")
        self.host = url.hostname
        self.port = url.port or 80
        self.api_key = api_key
        self.timeout_ms = timeout_ms
        self.max_retries = max_retries
        self.backoff_ms = backoff_ms

    def _exchange(self, method, path, body=None, request_id=None, key=None, decode=None):
        request_id = request_id or "jr-" + uuid.uuid4().hex
        headers = {"Authorization": "Bearer " + self.api_key, "Content-Type": "application/json",
                   "X-Juniper-Request-Id": request_id}
        if key is not None:
            headers["Idempotency-Key"] = key
        payload = json.dumps(body, separators=(",", ":"), allow_nan=False).encode() if body is not None else None
        deadline = time.monotonic() + self.timeout_ms / 1000

        def remaining():
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError("logical request deadline")
            return left

        attempts = 0
        while True:
            attempts += 1
            status = 0
            connection = http.client.HTTPConnection(self.host, self.port)
            try:
                connection.timeout = remaining()
                connection.connect()
                sock = connection.sock
                sock.settimeout(remaining())
                connection.request(method, path, payload, headers)
                sock.settimeout(remaining())
                response = connection.getresponse()
                status = response.status
                content = bytearray()
                while True:
                    sock.settimeout(remaining())
                    block = response.read1(65536)
                    if not block:
                        break
                    content.extend(block)
                    if response.isclosed():
                        break
                if response.length:
                    raise http.client.IncompleteRead(content, response.length)
                if 200 <= status < 300:
                    if decode is not None:
                        return decode(content, status, attempts, request_id)
                    return attempts, json.loads(content)
                error = from_response(status, content, response.getheader("X-Juniper-Definite") == "true")
                error.attempts = attempts
                delay = response.getheader("Retry-After")
                wait = int(delay) if delay and delay.isascii() and delay.isdigit() else self.backoff_ms / 1000
                if not error.retryable or attempts > self.max_retries or wait >= deadline - time.monotonic():
                    raise error
            except socket.timeout as error:
                raise JuniperError("timeout", status, False, attempts, str(error)) from error
            except (OSError, http.client.HTTPException) as error:
                raise JuniperError("connection", status, False, attempts, str(error)) from error
            except (ValueError, KeyError, TypeError, IndexError, AttributeError) as error:
                raise JuniperError("protocol", status, False, attempts, str(error)) from error
            finally:
                connection.close()
            time.sleep(wait)

    def chat(self, model, messages, adapter=None, max_tokens=None, temperature=None, top_p=None, seed=None,
             stream=False, include_usage=False, idempotency_key=None, request_id=None):
        if adapter is not None and (not isinstance(adapter, str) or REF.fullmatch(adapter) is None):
            raise JuniperError("invalid_adapter_ref", 0, False, attempts=0)
        body = {"model": model, "messages": messages, "stream": bool(stream)}
        for name, value in (("adapter", adapter), ("max_tokens", max_tokens), ("temperature", temperature),
                            ("top_p", top_p), ("seed", seed)):
            if value is not None:
                body[name] = value
        if stream and include_usage:
            body["stream_options"] = {"include_usage": True}
        key = idempotency_key or str(uuid.uuid4())

        def decode(raw, status, attempts, tag):
            return _chat_value(raw, stream, status, attempts, tag, key)

        return self._exchange("POST", "/v1/chat/completions", body, request_id, key, decode)

    def usage(self, start=None, end=None):
        params = {name: value for name, value in (("from", start), ("to", end)) if value is not None}
        path = "/v1/usage/adapters"
        if params:
            path += "?" + urllib.parse.urlencode(params)
        return self._exchange("GET", path)[1]["data"]

    def adapters(self):
        return self._exchange("GET", "/v1/adapters")[1]["data"]

    def admin(self, operation, adapter, version=None, expected_version=None, **artifact):
        if not isinstance(adapter, str) or re.fullmatch(NAME, adapter) is None:
            raise JuniperError("invalid_adapter_ref", 0, False, attempts=0)
        if any(n is not None and (type(n) is not int or not 1 <= n <= 999999) for n in (version, expected_version)):
            raise JuniperError("invalid_adapter_ref", 0, False, attempts=0)
        prefix = "/v1/adapters/" + adapter
        if operation == "publish":
            result = self._exchange("PUT", prefix + "/versions/" + str(version), dict(artifact, base_model="sim-7b-v1"))
            fields = ("created",)
        elif operation == "set_latest":
            body = {"version": version}
            if expected_version is not None:
                body["expected_version"] = expected_version
            result = self._exchange("PUT", prefix + "/aliases/latest", body)
            fields = ("version", "previous")
        elif operation == "delete_version":
            result = self._exchange("DELETE", prefix + "/versions/" + str(version))
            fields = ("already_deleted",)
        elif operation in ("pin", "unpin"):
            result = self._exchange("PUT", prefix + "/pin", {"version": version}) if operation == "pin" else self._exchange("DELETE", prefix + "/pin")
            fields = ("pinned",)
        else:
            raise JuniperError("unsupported", 0, False, attempts=0)
        attempts, value = result
        return attempts, {k: value[k] for k in fields}
