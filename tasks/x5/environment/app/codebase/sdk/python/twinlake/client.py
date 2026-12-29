# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Twinlake client: request construction is provided; the retry, redirect and failover algorithm is not."""
from __future__ import annotations

import base64
import json
import random
import time
import uuid
from dataclasses import dataclass, field

from .errors import TwinlakeError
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
    def _mutation(self, call: Call) -> dict:
        raise NotImplementedError("mutation retry and redirect algorithm (sdk.md section 4) is not implemented")

    def _read(self, call: Call, model: str | None) -> dict:
        raise NotImplementedError("read/inference failover algorithm (sdk.md section 4) is not implemented")

    def backoff_ms(self, retry: int) -> float:
        base = min(self.config.backoff_max_ms, self.config.backoff_base_ms * (2 ** (retry - 1)))
        return base * (0.5 + 0.5 * self.rng.random())


def encode_data(data_b64: str) -> bytes:
    return base64.b64decode(data_b64, validate=True)


__all__ = ["Client", "Config", "TwinlakeError", "encode_data"]
