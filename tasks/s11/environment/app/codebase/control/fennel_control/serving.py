# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Serving config of sim-7b-v1.

Fennel 2.2 serves colocated only: every engine prefills and decodes. The document has the pool
fields that the 2.3 pilot introduced (prefill_replicas, decode_replicas), but a PUT that asks for
another mode is refused. Engines poll the internal view every few seconds.
"""
from __future__ import annotations

import json
import os
import threading
from pathlib import Path

MODES = ("colocated", "disaggregated")
SUPPORTED_MODES = ("colocated",)
PREFILL_CHUNK_TOKENS = 512
MAX_RUNNING = 48


class ConfigError(Exception):
    def __init__(self, status: int, typ: str, code: str, message: str):
        super().__init__(message)
        self.status, self.typ, self.code, self.message = status, typ, code, message

    def body(self) -> dict:
        return {"error": {"type": self.typ, "code": self.code, "message": self.message}}


class ServingConfigStore:
    def __init__(self, path: Path, engines: list[str]):
        self.path = path
        self.engines = list(engines)
        self._lock = threading.Lock()
        self.version = 1
        self.mode = "colocated"
        self.prefill_replicas = None
        self.decode_replicas = None
        self.state = "applied"
        self._load()

    def _load(self) -> None:
        try:
            doc = json.loads(self.path.read_text())
        except (OSError, ValueError):
            return
        if doc.get("mode") in SUPPORTED_MODES:
            self.version = int(doc.get("version", 1))
            self.mode = doc["mode"]

    def _save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps({"version": self.version, "mode": self.mode}))
        with open(tmp, "rb") as handle:
            os.fsync(handle.fileno())
        tmp.replace(self.path)

    def role_of(self, node: str) -> str:
        return "colocated"

    def public_view(self, serving_nodes: list[str]) -> dict:
        with self._lock:
            return {
                "version": self.version,
                "mode": self.mode,
                "prefill_replicas": self.prefill_replicas,
                "decode_replicas": self.decode_replicas,
                "state": self.state,
                "devices": [{"node": n, "role": self.role_of(n)} for n in sorted(serving_nodes)],
            }

    def internal_view(self, node: str | None = None) -> dict:
        with self._lock:
            doc = {
                "version": self.version,
                "mode": self.mode,
                "prefill_replicas": self.prefill_replicas or 0,
                "decode_replicas": self.decode_replicas or 0,
                "roles": {n: self.role_of(n) for n in self.engines},
                "prefill_chunk_tokens": PREFILL_CHUNK_TOKENS,
                "max_running": MAX_RUNNING,
            }
            if node is not None:
                doc["role"] = self.role_of(node)
            return doc

    def put(self, body) -> dict:
        if not isinstance(body, dict) or "mode" not in body:
            raise ConfigError(400, "invalid_request_error", "invalid_serving_config", "body must be an object with mode")
        mode = body["mode"]
        if mode not in MODES:
            raise ConfigError(400, "invalid_request_error", "invalid_serving_config", "unknown mode")
        if mode not in SUPPORTED_MODES:
            raise ConfigError(400, "invalid_request_error", "unsupported_mode", "mode %s is not supported by this release" % mode)
        with self._lock:
            if mode != self.mode:
                self.version += 1
                self.mode = mode
                self._save()
        return self.public_view(self.engines)
