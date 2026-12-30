# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Persistent serving configuration and per-engine application acknowledgements."""
from __future__ import annotations

import json
import os
import threading
from pathlib import Path

MODES = ("colocated", "disaggregated")
CHUNK_TOKENS = 512
PREFILL_CHUNK_TOKENS = 4096  # nothing on a prefill device waits for the next token of a stream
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
        self.engines = sorted(engines)
        self.acked: set[str] = set()
        self._lock = threading.RLock()
        self.version = 1
        self.mode = "colocated"
        self.prefill = None
        self.decode = None
        self.state = "applied"
        self._load()

    def _load(self) -> None:
        try:
            doc = json.loads(self.path.read_text())
        except (OSError, ValueError):
            return
        if doc.get("mode") in MODES:
            self.version = int(doc.get("version", 1))
            self.mode = doc["mode"]
            self.prefill = doc.get("prefill")
            self.decode = doc.get("decode")
            if self.version > 1:
                self.state = "applying"

    def _save(self) -> None:
        """Replaces the stored document; a crash leaves the old one or the new one."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        with open(tmp, "w", encoding="utf-8") as handle:
            json.dump({"version": self.version, "mode": self.mode, "prefill": self.prefill, "decode": self.decode}, handle)
            handle.flush()
            os.fsync(handle.fileno())
        tmp.replace(self.path)
        directory = os.open(self.path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)

    def role_of(self, node: str) -> str:
        if self.mode == "colocated":
            return "colocated"
        return "prefill" if node in self.engines[:self.prefill] else "decode"

    def public_view(self, serving_nodes: list[str]) -> dict:
        with self._lock:
            return {
                "version": self.version,
                "mode": self.mode,
                "prefill": self.prefill,
                "decode": self.decode,
                "state": self.state,
                "devices": [{"node": n, "role": self.role_of(n)} for n in sorted(serving_nodes)],
            }

    def internal_view(self, node: str | None = None) -> dict:
        with self._lock:
            doc = {
                "version": self.version,
                "mode": self.mode,
                "prefill": self.prefill or 0,
                "decode": self.decode or 0,
                "roles": {n: self.role_of(n) for n in self.engines},
                "prefill_chunk_tokens": PREFILL_CHUNK_TOKENS if self.role_of(node) == "prefill" else CHUNK_TOKENS,
                "max_running": MAX_RUNNING,
            }
            if node is not None:
                doc["role"] = self.role_of(node)
            return doc

    def acknowledge(self, node: str, version: int) -> None:
        with self._lock:
            if self.state == "applying" and version == self.version and node in self.engines:
                self.acked.add(node)
                if self.acked == set(self.engines):
                    self.state = "applied"

    def put(self, body) -> dict:
        if not isinstance(body, dict) or body.get("mode") not in MODES:
            raise ConfigError(400, "invalid_request_error", "invalid_serving_config", "unknown or missing mode")
        mode = body["mode"]
        prefill, decode = body.get("prefill"), body.get("decode")
        if mode == "colocated":
            valid = set(body) == {"mode"}
        else:
            valid = (set(body) == {"mode", "prefill", "decode"} and type(prefill) is int and type(decode) is int
                     and prefill > 0 and decode > 0 and prefill + decode == len(self.engines))
        if not valid:
            raise ConfigError(400, "invalid_request_error", "invalid_serving_config", "invalid fields or pool sizes")
        with self._lock:
            if self.state == "applying":
                raise ConfigError(409, "conflict_error", "config_change_in_progress", "engines are applying a change")
            if (mode, prefill, decode) != (self.mode, self.prefill, self.decode):
                current = (self.version, self.mode, self.prefill, self.decode)
                self.version, self.mode, self.prefill, self.decode = self.version + 1, mode, prefill, decode
                try:
                    self._save()
                except OSError:
                    self.version, self.mode, self.prefill, self.decode = current
                    raise
                self.state = "applying"
                self.acked.clear()
            return self.public_view(self.engines)
