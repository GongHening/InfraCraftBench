# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Halyard API client (stdlib only)."""
import http.client
import json
import time
import urllib.parse
import uuid

from . import templates
from .tokenizer import load_default

CODES = {400: "invalid_request", 401: "authentication", 403: "permission", 404: "not_found",
         409: "conflict", 429: "overloaded", 500: "internal", 502: "upstream", 503: "overloaded"}



class HalyardError(Exception):
    def __init__(self, code, status=None, retryable=False, attempts=1, message=""):
        super().__init__("%s (%s): %s" % (code, status, message))
        self.code, self.status, self.retryable, self.attempts = code, status, retryable, attempts


class ChatResult:
    def __init__(self, text, finish_reason, usage, token_events, served, response_id, idempotency_key,
                 request_id, attempts):
        self.text, self.finish_reason, self.usage = text, finish_reason, usage
        self.token_events, self.served, self.response_id = token_events, served, response_id
        self.idempotency_key, self.request_id, self.attempts = idempotency_key, request_id, attempts


class _Stop(Exception):
    pass


class Client:
    def __init__(self, base_url, api_key, *, billing_url=None, timeout_ms=10000, max_retries=1,
                 backoff_ms=200, session=None):
        self.base = urllib.parse.urlsplit(base_url)
        self.billing = urllib.parse.urlsplit(billing_url or base_url)
        self.api_key = api_key
        self.timeout = timeout_ms / 1000.0
        self.max_retries = max_retries
        self.backoff_ms = backoff_ms
        self.session = session

    def _connection(self, target):
        return http.client.HTTPConnection(target.hostname, target.port or 80, timeout=self.timeout)

    def _get_json(self, target, path):
        conn = self._connection(target)
        try:
            conn.request("GET", path, headers={"Authorization": "Bearer " + self.api_key})
            response = conn.getresponse()
            data = response.read()
            if response.status != 200:
                raise HalyardError(CODES.get(response.status, "internal"), response.status, message=data[:200].decode("utf-8", "replace"))
            return json.loads(data)
        except (OSError, http.client.HTTPException) as error:
            raise HalyardError("connection", message=str(error)) from error
        finally:
            conn.close()

    def chat(self, model, messages, *, max_tokens=None, temperature=None, top_p=None, seed=None, stop=None,
             stream=False, include_usage=False, idempotency_key=None, request_id=None, session=None,
             on_event=None):
        body = {"model": model, "messages": messages, "stream": bool(stream)}
        for name, value in (("max_tokens", max_tokens), ("temperature", temperature), ("top_p", top_p),
                            ("seed", seed), ("stop", stop)):
            if value is not None:
                body[name] = value
        if stream:
            body["stream_options"] = {"include_usage": bool(include_usage)}
        payload = json.dumps(body, ensure_ascii=False).encode("utf-8")
        session = session or self.session
        idempotency_key = idempotency_key or str(uuid.uuid4())
        request_id = request_id or str(uuid.uuid4())
        attempts = 0
        while True:
            attempts += 1
            headers = {"Authorization": "Bearer " + self.api_key, "Content-Type": "application/json",
                       "Idempotency-Key": idempotency_key,
                       "X-Halyard-Retry": "1" if attempts > 1 else "0"}
            if request_id:
                headers["X-IDD-Request-Id"] = request_id
            if session:
                headers["X-Halyard-Session"] = session
            try:
                return self._attempt(payload, headers, stream, attempts, on_event)
            except HalyardError as error:
                if error.retryable and attempts <= self.max_retries:
                    time.sleep(max(self.backoff_ms / 1000.0, error.retry_after))
                    continue
                error.attempts = attempts
                raise

    def _attempt(self, payload, headers, stream, attempts, on_event):
        conn = self._connection(self.base)
        try:
            conn.request("POST", "/v1/chat/completions", body=payload, headers=headers)
            response = conn.getresponse()
            if response.status != 200:
                data = response.read()
                try:
                    detail = json.loads(data)["error"]
                except (ValueError, KeyError, TypeError):
                    detail = {}
                code = CODES.get(response.status, "internal")
                if response.status == 409 and detail.get("code") == "release_unavailable":
                    code = "release_unavailable"
                retryable = response.getheader("X-Halyard-Definite") == "true" and (
                    response.status in (429, 503) or code == "release_unavailable")
                failure = HalyardError(code, response.status, retryable, attempts, detail.get("message", ""))
                seconds = response.getheader("Retry-After") or ""
                failure.retry_after = int(seconds) if seconds.isascii() and seconds.isdigit() else 0
                raise failure
            adapter = response.getheader("X-Halyard-Adapter")
            served = {"release": response.getheader("X-Halyard-Release"), "adapter": None if adapter == "-" else adapter,
                      "template": response.getheader("X-Halyard-Template")}
            request_id = response.getheader("X-IDD-Request-Id")
            if not stream:
                obj = json.loads(response.read())
                choice = obj["choices"][0]
                return ChatResult(choice["message"]["content"], choice["finish_reason"], obj.get("usage"), None,
                                  served, obj.get("id"), headers["Idempotency-Key"], request_id, attempts)
            return self._read_stream(response, served, headers, request_id, attempts, on_event)
        except (OSError, http.client.HTTPException) as error:
            raise HalyardError("timeout" if isinstance(error, TimeoutError) else "connection",
                              attempts=attempts, message=str(error)) from error
        finally:
            conn.close()

    def _read_stream(self, response, served, headers, request_id, attempts, on_event):
        text, events, finish, usage, response_id = [], [], None, None, None
        pending = b""
        try:
            while True:
                chunk = response.read1(65536) if hasattr(response, "read1") else response.read(65536)
                if not chunk:
                    raise HalyardError("stream_error", 200, message="stream ended before [DONE]")
                pending += chunk
                while b"\n\n" in pending:
                    block, pending = pending.split(b"\n\n", 1)
                    data = b"\n".join(line[5:].lstrip() for line in block.split(b"\n") if line.startswith(b"data:"))
                    if not data:
                        continue
                    if data == b"[DONE]":
                        raise _Stop()
                    obj = json.loads(data)
                    if "error" in obj:
                        raise HalyardError("stream_error", 200, message=json.dumps(obj["error"]))
                    response_id = obj.get("id", response_id)
                    if obj.get("usage"):
                        usage = obj["usage"]
                    for choice in obj.get("choices", []):
                        delta = choice.get("delta", {})
                        if "content" in delta:
                            events.append(delta["content"])
                            text.append(delta["content"])
                            if on_event is not None and on_event(delta["content"]) is False:
                                raise HalyardError("cancelled", 200, message="closed by caller")
                        if choice.get("finish_reason"):
                            finish = choice["finish_reason"]
        except (OSError, http.client.HTTPException) as error:
            raise HalyardError("timeout" if isinstance(error, TimeoutError) else "stream_error",
                              200, message=str(error)) from error
        except _Stop:
            pass
        if finish is None:
            raise HalyardError("stream_error", 200, message="stream ended without finish_reason")
        return ChatResult("".join(text), finish, usage, events, served, response_id, headers["Idempotency-Key"],
                          request_id, attempts)

    def count_prompt_tokens(self, messages, release):
        count, template = templates.count_prompt_tokens(load_default(), messages, release)
        return {"prompt_tokens": count, "template": template, "release": release}

    def billing_usage(self, tenant, from_s, to_s, group_by="release"):
        query = urllib.parse.urlencode({"tenant": tenant, "from": from_s, "to": to_s, "group_by": group_by})
        return self._get_json(self.billing, "/v1/billing/usage?" + query)["data"]

    def billing_records(self, tenant, from_s, to_s, limit=100, cursor=None):
        params = {"tenant": tenant, "from": from_s, "to": to_s, "limit": limit}
        if cursor:
            params["cursor"] = cursor
        return self._get_json(self.billing, "/v1/billing/records?" + urllib.parse.urlencode(params))
