# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Juniper client: chat completions, the adapter catalog and usage.

Every call has an identity, a time budget and connections of its own, so threads can share a client.
"""
import http.client
import json
import re
import time
import urllib.parse
import uuid
from dataclasses import dataclass
from typing import NamedTuple

from .errors import JuniperError, from_response

NAME = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,46}[a-z0-9])?")
REF = re.compile(NAME.pattern + r"(?:@(?:latest|[1-9][0-9]{0,5}))?")
CHAT_COUNTERS = ("prompt_tokens", "completion_tokens", "total_tokens")
USAGE_FIELDS = ("adapter", "version", "release", "requests", "prompt_tokens", "completion_tokens", "device_tokens")


@dataclass
class ChatResult:
    text: str
    finish_reason: str
    usage: dict | None  # None if the server sent none.
    token_events: list | None
    request_id: str
    idempotency_key: str
    attempts: int
    adapter: dict | None


class Reply(NamedTuple):
    """The value of an operation and the number of HTTP requests that it took."""
    attempts: int
    value: object


def _members(value, names):
    return {name: value[name] for name in names}


def _document(raw, status):
    """(text, finish reason, usage, token events, adapter) of a complete answer."""
    value = json.loads(raw)
    choice = value["choices"][0]
    usage = _members(value["usage"], CHAT_COUNTERS)
    return choice["message"]["content"], choice["finish_reason"], usage, None, value.get("adapter")


def _stream(raw, status):
    """The same for an event stream, which is an answer only if it ends with [DONE]."""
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
            return "".join(events), finish, usage, events, adapter
        event = json.loads(data)
        if event.get("error") is not None:
            raise JuniperError(event["error"]["code"], status, message=event["error"].get("message", ""))
        if event.get("adapter") is not None:
            adapter = event["adapter"]
        if event.get("usage") is not None:
            usage = _members(event["usage"], CHAT_COUNTERS)
        for choice in event["choices"]:
            if choice["delta"].get("content") is not None:
                events.append(choice["delta"]["content"])
            if choice.get("finish_reason") is not None:
                finish = choice["finish_reason"]
    raise JuniperError("connection", status, message="stream ended before [DONE]")


def _checked_version(number):
    if type(number) is not int or not 1 <= number <= 999999:
        raise JuniperError("invalid_adapter_ref", attempts=0, message="invalid version")
    return number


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

    def _exchange(self, method, path, decode, body=None, request_id=None, key=None):
        """Send the same request until an answer is final. The value of the reply is decode(content, status)."""
        headers = {"Authorization": "Bearer " + self.api_key, "Content-Type": "application/json",
                   "X-Juniper-Request-Id": request_id or "jr-" + uuid.uuid4().hex}
        if key is not None:
            headers["Idempotency-Key"] = key
        payload = json.dumps(body, separators=(",", ":"), allow_nan=False).encode() if body is not None else None
        deadline = time.monotonic() + self.timeout_ms / 1000

        def remaining():
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError("time budget of the call")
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
                length, content = response.length, bytearray()
                while length is None or len(content) < length:  # Without a length the response shows where it ends.
                    sock.settimeout(remaining())
                    block = response.read1(65536)
                    if not block:
                        break
                    content.extend(block)
                if length is not None and len(content) < length:
                    raise http.client.IncompleteRead(content, length - len(content))
                if 200 <= status < 300:
                    return Reply(attempts, decode(content, status))
                error = from_response(status, content, response.getheader("X-Juniper-Definite") == "true")
                delay = response.getheader("Retry-After")
                wait = int(delay) if delay and delay.isascii() and delay.isdigit() else self.backoff_ms / 1000
                if not error.retryable or attempts > self.max_retries or wait >= deadline - time.monotonic():
                    raise error
            except JuniperError as error:
                error.attempts = attempts
                raise
            except TimeoutError as error:
                raise JuniperError("timeout", status, False, attempts, str(error)) from error
            except (OSError, http.client.HTTPException) as error:
                raise JuniperError("connection", status, False, attempts, str(error)) from error
            except (ValueError, KeyError, TypeError, IndexError, AttributeError) as error:
                raise JuniperError("protocol", status, False, attempts, repr(error)) from error
            finally:
                connection.close()
            time.sleep(wait)

    def chat(self, model, messages, adapter=None, max_tokens=None, temperature=None, top_p=None, seed=None,
             stream=False, include_usage=False, idempotency_key=None, request_id=None):
        if adapter is not None and (not isinstance(adapter, str) or REF.fullmatch(adapter) is None):
            raise JuniperError("invalid_adapter_ref", attempts=0, message="invalid adapter reference")
        body = {"model": model, "messages": messages, "stream": bool(stream)}
        for name, value in (("adapter", adapter), ("max_tokens", max_tokens), ("temperature", temperature),
                            ("top_p", top_p), ("seed", seed)):
            if value is not None:
                body[name] = value
        if stream and include_usage:
            body["stream_options"] = {"include_usage": True}
        key = idempotency_key or str(uuid.uuid4())
        request_id = request_id or "jr-" + uuid.uuid4().hex
        attempts, (text, finish, usage, events, bound) = self._exchange(
            "POST", "/v1/chat/completions", _stream if stream else _document, body, request_id, key)
        return ChatResult(text, finish, usage, events, request_id, key, attempts, bound)

    def usage(self, start, end):
        """Reply with the rows of the tenant's usage in [start, end), which are seconds since the epoch."""
        query = urllib.parse.urlencode({"from": start, "to": end})
        return self._exchange("GET", "/v1/usage/adapters?" + query,
                              lambda raw, status: [_members(row, USAGE_FIELDS) for row in json.loads(raw)["data"]])

    def adapters(self):
        """Reply with the tenant's adapters and their versions."""
        return self._exchange("GET", "/v1/adapters", lambda raw, status: json.loads(raw)["data"])

    def admin(self, operation, adapter, version=None, expected_version=None, **artifact):
        """Change the catalog by publish, set_latest, delete_version, pin or unpin. Reply with a dict."""
        if not isinstance(adapter, str) or NAME.fullmatch(adapter) is None:
            raise JuniperError("invalid_adapter_ref", attempts=0, message="invalid adapter name")
        body = None
        if operation == "publish":
            method, route, fields = "PUT", "/versions/%d" % _checked_version(version), ("created",)
            body = dict(artifact, base_model="sim-7b-v1")
        elif operation == "set_latest":
            method, route, fields = "PUT", "/aliases/latest", ("version", "previous")
            body = {"version": _checked_version(version)}
            if expected_version is not None:
                body["expected_version"] = _checked_version(expected_version)
        elif operation == "delete_version":
            method, route, fields = "DELETE", "/versions/%d" % _checked_version(version), ("already_deleted",)
        elif operation == "pin":
            method, route, fields = "PUT", "/pin", ("pinned",)
            body = {"version": _checked_version(version)}
        elif operation == "unpin":
            method, route, fields = "DELETE", "/pin", ("pinned",)
        else:
            raise JuniperError("unsupported", attempts=0, message="unknown operation " + str(operation))

        return self._exchange(method, "/v1/adapters/" + adapter + route,
                              lambda raw, status: _members(json.loads(raw), fields), body)
