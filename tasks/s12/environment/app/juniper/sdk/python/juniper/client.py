# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Juniper client: chat completions with optional adapters, and usage."""
import http.client
import json
import re
import socket
import time
import urllib.parse
import uuid

from . import sse
from .errors import JuniperError, from_response

ADAPTER_NAME = re.compile(r"^[A-Za-z0-9._-]{1,64}$")


class ChatResult:
    def __init__(self, text, finish_reason, usage, token_events, request_id, idempotency_key, attempts):
        self.text = text
        self.finish_reason = finish_reason
        self.usage = usage
        self.token_events = token_events
        self.request_id = request_id
        self.idempotency_key = idempotency_key
        self.attempts = attempts


class Client:
    def __init__(self, base_url, api_key, timeout_ms=30000, max_retries=2, backoff_ms=500):
        parsed = urllib.parse.urlsplit(base_url)
        if parsed.scheme != "http" or not parsed.hostname:
            raise ValueError("base_url must be http://host:port")
        self.host = parsed.hostname
        self.port = parsed.port or 80
        self.api_key = api_key
        self.timeout_ms = timeout_ms
        self.max_retries = max_retries
        self.backoff_ms = backoff_ms

    def _connection(self):
        return http.client.HTTPConnection(self.host, self.port, timeout=self.timeout_ms / 1000.0)

    def _headers(self, extra=None):
        headers = {"Authorization": "Bearer " + self.api_key, "Content-Type": "application/json"}
        headers.update(extra or {})
        return headers

    def chat(self, model, messages, adapter=None, max_tokens=None, temperature=None, top_p=None, seed=None,
             stream=False, include_usage=False, idempotency_key=None, request_id=None):
        if adapter is not None and not ADAPTER_NAME.match(adapter):
            raise JuniperError("invalid_adapter_ref", 0, False, attempts=0, message="invalid adapter name")
        body = {"model": model, "messages": messages, "stream": bool(stream)}
        if adapter is not None:
            body["adapter"] = adapter
        for name, value in (("max_tokens", max_tokens), ("temperature", temperature), ("top_p", top_p), ("seed", seed)):
            if value is not None:
                body[name] = value
        if stream and include_usage:
            body["stream_options"] = {"include_usage": True}
        payload = json.dumps(body).encode()
        attempts = 0
        while True:
            attempts += 1
            key = idempotency_key or str(uuid.uuid4())
            headers = {"Idempotency-Key": key}
            if request_id:
                headers["X-Juniper-Request-Id"] = request_id
            connection = self._connection()
            try:
                connection.request("POST", "/v1/chat/completions", body=payload, headers=self._headers(headers))
                response = connection.getresponse()
                if response.status != 200:
                    error = from_response(response.status, response.read())
                    error.attempts = attempts
                    if error.retryable and attempts <= self.max_retries:
                        time.sleep(self.backoff_ms / 1000.0)
                        continue
                    raise error
                tag = response.getheader("X-Juniper-Request-Id", request_id)
                if stream:
                    return self._read_stream(response, tag, key, attempts)
                return self._read_body(response, tag, key, attempts)
            except socket.timeout:
                raise JuniperError("timeout", 0, False, attempts=attempts, message="no response in time")
            except (ConnectionError, http.client.HTTPException, OSError) as error:
                if attempts <= self.max_retries:
                    time.sleep(self.backoff_ms / 1000.0)
                    continue
                raise JuniperError("connection", 0, False, attempts=attempts, message=str(error))
            finally:
                connection.close()

    def _read_body(self, response, tag, key, attempts):
        try:
            value = json.loads(response.read())
            choice = value["choices"][0]
            return ChatResult(choice["message"]["content"], choice["finish_reason"], value.get("usage"), None,
                              tag, key, attempts)
        except (ValueError, KeyError, IndexError, TypeError) as error:
            raise JuniperError("protocol", response.status, False, attempts=attempts, message=str(error))

    def _read_stream(self, response, tag, key, attempts):
        text, events, finish, usage = [], [], None, None
        for data in sse.events(response):
            if data == b"[DONE]":
                break
            try:
                value = json.loads(data)
            except ValueError as error:
                raise JuniperError("protocol", response.status, False, attempts=attempts, message=str(error))
            if value.get("usage"):
                usage = value["usage"]
            for choice in value.get("choices") or []:
                delta = choice.get("delta") or {}
                if "content" in delta:
                    events.append(delta["content"])
                    text.append(delta["content"])
                if choice.get("finish_reason"):
                    finish = choice["finish_reason"]
        return ChatResult("".join(text), finish, usage, events, tag, key, attempts)

    def usage(self):
        """Usage of the caller's tenant since the router started."""
        connection = self._connection()
        try:
            connection.request("GET", "/v1/usage", headers=self._headers())
            response = connection.getresponse()
            body = response.read()
            if response.status != 200:
                error = from_response(response.status, body)
                raise error
            return json.loads(body)["data"]
        except socket.timeout:
            raise JuniperError("timeout", 0, False, message="no response in time")
        except (ConnectionError, http.client.HTTPException) as error:
            raise JuniperError("connection", 0, False, message=str(error))
        finally:
            connection.close()

    def adapters(self):
        connection = self._connection()
        try:
            connection.request("GET", "/v1/adapters", headers=self._headers())
            response = connection.getresponse()
            body = response.read()
            if response.status != 200:
                raise from_response(response.status, body)
            return json.loads(body)["data"]
        finally:
            connection.close()
