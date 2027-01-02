# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Twinlake client with bounded per-operation deadlines and stable retry identity."""
from __future__ import annotations

import base64
import json
import random
import time
import uuid
from dataclasses import dataclass, field

from . import transport
from .errors import TwinlakeError, from_response, local_error
from .routes import RouteCache
from .wire import sha256_hex


@dataclass
class Config:
    seeds: list
    api_key: str
    timeout_ms: int = 10000
    max_retries: int = 3
    backoff_base_ms: int = 100
    backoff_max_ms: int = 2000
    jitter_seed: int = 0

    @classmethod
    def from_dict(cls, value: dict) -> "Config":
        config = cls(seeds=list(value["seeds"]), api_key=value["api_key"])
        for name in ("timeout_ms", "max_retries", "backoff_base_ms", "backoff_max_ms", "jitter_seed"):
            if name in value:
                if type(value[name]) is not int or value[name] < 0:
                    raise ValueError(name + " must be a nonnegative integer")
                setattr(config, name, value[name])
        if config.max_retries > 10:
            raise ValueError("max_retries above 10")
        return config


@dataclass
class Call:
    """Fixed identity of one logical call (sdk.md section 2) and the attempts made for it."""
    method: str
    path: str
    body: bytes | None
    headers: dict
    deadline: float
    attempts: list = field(default_factory=list)


class Client:
    def __init__(self, config: Config):
        self.config = config
        self.rng = random.Random(config.jitter_seed)
        self.routes = RouteCache(config.seeds, config.api_key, self.rng)

    # ------------------------------------------------------------------ request construction
    def _call(self, method: str, path: str, body: bytes | None, extra: dict) -> Call:
        headers = {"Authorization": "Bearer " + self.config.api_key, "Accept": "application/json"}
        headers.update({k: v for k, v in extra.items() if v is not None})
        return Call(method, path, body, headers, time.monotonic() + self.config.timeout_ms / 1000.0)

    def put_object(self, namespace: str, key: str, data: bytes, idempotency_key=None, traceparent=None) -> dict:
        call = self._call("PUT", "/api/v1/objects/%s/%s" % (namespace, key), data, {
            "X-Content-SHA256": sha256_hex(data), "Content-Type": "application/octet-stream",
            "Idempotency-Key": idempotency_key or str(uuid.uuid4()), "traceparent": traceparent})
        return self._mutation(call)

    def get_object(self, namespace: str, key: str) -> dict:
        call = self._call("GET", "/api/v1/objects/%s/%s" % (namespace, key), None, {})
        return self._read(call, model=None)

    def chat(self, model: str, messages: list, max_tokens: int, seed: str, temperature=None,
             request_id=None, idempotency_key=None, traceparent=None) -> dict:
        body = {"model": model, "messages": messages, "max_tokens": max_tokens, "seed": int(seed)}
        if temperature is not None:
            body["temperature"] = temperature
        call = self._call("POST", "/v1/chat/completions", json.dumps(body, separators=(",", ":")).encode("utf-8"), {
            "Content-Type": "application/json", "X-IDD-Request-Id": request_id or uuid.uuid4().hex[:24],
            "Idempotency-Key": idempotency_key or str(uuid.uuid4()), "traceparent": traceparent})
        call.headers["X-Content-SHA256"] = sha256_hex(call.body)
        return self._read(call, model=model)

    def usage(self) -> dict:
        return self._read(self._call("GET", "/api/v1/usage", None, {}), model=None)

    def balance(self) -> dict:
        return self._read(self._call("GET", "/api/v1/billing/balance", None, {}), model=None)

    def route_view(self) -> dict:
        document = self.routes.current(time.monotonic() + self.config.timeout_ms / 1000.0)
        return {"epoch": str(document.epoch), "primary": document.primary, "ttl_ms": document.ttl_ms,
                "issued_by": document.issued_by}

    # ------------------------------------------------------------------ the algorithm of sdk.md section 4
    def _attempt(self, call: Call, destination: tuple[str, str]) -> tuple[dict | None, TwinlakeError | None, float]:
        region, base = destination
        remaining = call.deadline - time.monotonic()
        if remaining <= 0:
            return None, local_error("DEADLINE_EXCEEDED", region), 0
        result = transport.request(call.method, base.rstrip("/") + call.path, call.headers, call.body, remaining)
        call.attempts.append({"region": region, "status": result.status, "transport": result.transport})
        if result.transport:
            self.routes.invalidate()
            codes = {"refused": "CONNECTION_REFUSED", "lost": "CONNECTION_LOST", "partial": "CONNECTION_LOST",
                     "timeout": "DEADLINE_EXCEEDED"}
            return None, local_error(codes[result.transport], region), 0
        if not 200 <= result.status < 300:
            error = from_response(result.status, result.headers, result.body, region)
            if error.code in ("REGION_NOT_PRIMARY", "REGION_FENCED", "NOT_SERVING", "VERSION_NOT_IN_REGION"):
                self.routes.invalidate()
            delay = result.headers.get("retry-after-ms", "")
            return None, error, int(delay) if delay.isascii() and delay.isdigit() else 0
        headers = result.headers
        try:
            if call.method == "GET" and call.path.startswith("/api/v1/objects/"):
                value = {"data_b64": base64.b64encode(result.body).decode("ascii"),
                         "version_id": headers["x-object-version"], "sha256": headers["etag"].strip('"'),
                         "region": region}
            else:
                value = json.loads(result.body)
                if call.method == "PUT":
                    value = {k: value[k] for k in ("version_id", "bytes", "sha256", "epoch")}
                    value["region"] = headers.get("x-geo-region", region)
                elif call.path == "/v1/chat/completions":
                    choice = value["choices"][0]
                    value = {"text": choice["message"]["content"], "finish_reason": choice["finish_reason"],
                             "usage": value["usage"], "served_region": headers["x-idd-served-region"],
                             "served_version": headers["x-idd-served-model-version"],
                             "idempotency_key": call.headers["Idempotency-Key"],
                             "request_id": call.headers["X-IDD-Request-Id"]}
                else:
                    fields = ("requests", "prompt_tokens", "completion_tokens", "cost_nanos") if call.path.endswith("/usage") else (
                        "initial_nanos", "cost_nanos", "balance_nanos")
                    value = {k: value[k] for k in fields}
            value["_attempts"] = call.attempts
            return value, None, 0
        except (ValueError, KeyError, TypeError, IndexError):
            return None, TwinlakeError("UNEXPECTED_RESPONSE", False, False, result.status, region,
                                       headers.get("x-geo-epoch")), 0

    def _wait(self, call: Call, retry: int, retry_after_ms: float) -> bool:
        seconds = max(self.backoff_ms(retry), retry_after_ms) / 1000
        if time.monotonic() + seconds >= call.deadline:
            return False
        time.sleep(seconds)
        return True

    def _mutation(self, call: Call) -> dict:
        redirected = False
        last_region = None
        for n in range(self.config.max_retries + 1):
            destination = self.routes.primary_url(call.deadline)
            if redirected and destination[0] == last_region:
                break
            value, error, delay = self._attempt(call, destination)
            if error is None:
                return value
            last_region = destination[0]
            error.extra["_attempts"] = call.attempts
            if n == self.config.max_retries or redirected:
                break
            if error.code in ("REGION_NOT_PRIMARY", "REGION_FENCED"):
                redirected = True
            elif error.code == "CONNECTION_REFUSED":
                continue
            elif error.code in ("SWITCHOVER_IN_PROGRESS", "OVERLOADED", "UNAVAILABLE", "TIMEOUT", "CONNECTION_LOST"):
                if not self._wait(call, n + 1, delay):
                    break
            else:
                break
        raise error

    def _read(self, call: Call, model: str | None) -> dict:
        destination = self.routes.pick_serving(model, set(), call.deadline)
        switched = False
        replaying = False
        for n in range(self.config.max_retries + 1):
            value, error, delay = self._attempt(call, destination)
            if error is None:
                return value
            error.extra["_attempts"] = call.attempts
            if n == self.config.max_retries:
                break
            transport_failure = call.attempts[-1]["transport"] if call.attempts else None
            if transport_failure == "partial":
                replaying = True
                self.routes.current(call.deadline)
            elif error.code in ("VERSION_NOT_IN_REGION", "NOT_SERVING") or transport_failure in ("refused", "lost"):
                # Once any response bytes arrived, subsequent retries are replays in that region.
                if replaying:
                    self.routes.current(call.deadline)
                    continue
                if switched:
                    break
                try:
                    destination = self.routes.pick_serving(model, {destination[0]}, call.deadline)
                except TwinlakeError:
                    break
                switched = True
            elif error.code in ("UNAVAILABLE", "TIMEOUT", "OVERLOADED"):
                if not self._wait(call, n + 1, delay):
                    break
            else:
                break
        raise error

    def backoff_ms(self, retry: int) -> float:
        base = min(self.config.backoff_max_ms, self.config.backoff_base_ms * (2 ** (retry - 1)))
        return base * (0.5 + 0.5 * self.rng.random())


def encode_data(data_b64: str) -> bytes:
    return base64.b64decode(data_b64, validate=True)


__all__ = ["Client", "Config", "TwinlakeError", "encode_data"]
