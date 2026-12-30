# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Durable usage ledger (fennel-api.md Section 9) on SQLite in WAL mode."""
from __future__ import annotations

import sqlite3
import threading
import time
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS usage (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id TEXT NOT NULL,
    tenant TEXT NOT NULL,
    model TEXT NOT NULL,
    admitted_ms INTEGER NOT NULL,
    prompt_tokens INTEGER NOT NULL,
    completion_tokens INTEGER NOT NULL,
    outcome TEXT NOT NULL,
    received_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS usage_admitted ON usage(admitted_ms);
CREATE INDEX IF NOT EXISTS usage_admission ON usage(tenant, request_id, admitted_ms);
CREATE INDEX IF NOT EXISTS usage_tenant ON usage(tenant, admitted_ms);
"""

OUTCOMES = ("completed", "cancelled", "failed")


class LedgerError(ValueError):
    pass


class Ledger:
    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(str(path), check_same_thread=False, isolation_level=None)
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=FULL")
        self._db.executescript(SCHEMA)
        self._lock = threading.Lock()

    def close(self) -> None:
        with self._lock:
            self._db.close()

    def add(self, rec: dict) -> None:
        try:
            row = (str(rec["request_id"]), str(rec["tenant"]), str(rec["model"]), int(rec["admitted_ms"]),
                   int(rec["prompt_tokens"]), int(rec["completion_tokens"]), str(rec["outcome"]))
        except (KeyError, TypeError, ValueError) as exc:
            raise LedgerError("malformed usage record: %s" % exc) from exc
        if row[6] not in OUTCOMES or row[4] < 0 or row[5] < 0:
            raise LedgerError("invalid usage values")
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                # The gateway repeats a delivery whose answer was lost: an admission is billed once.
                self._db.execute(
                    "INSERT INTO usage(request_id, tenant, model, admitted_ms, prompt_tokens, completion_tokens, outcome, received_ms)"
                    " SELECT ?, ?, ?, ?, ?, ?, ?, ? WHERE NOT EXISTS "
                    "(SELECT 1 FROM usage WHERE tenant = ? AND request_id = ? AND admitted_ms = ?)",
                    row + (int(time.time() * 1000), row[1], row[0], row[3]))
                self._db.execute("COMMIT")
            except sqlite3.Error:
                self._db.execute("ROLLBACK")
                raise

    def records(self, from_ms: int, to_ms: int) -> list[dict]:
        with self._lock:
            cursor = self._db.execute(
                "SELECT request_id, tenant, model, admitted_ms, prompt_tokens, completion_tokens, outcome FROM usage"
                " WHERE admitted_ms >= ? AND admitted_ms < ? ORDER BY admitted_ms, id", (from_ms, to_ms))
            rows = cursor.fetchall()
        keys = ("request_id", "tenant", "model", "admitted_ms", "prompt_tokens", "completion_tokens", "outcome")
        return [dict(zip(keys, row)) for row in rows]

    def usage(self, tenant: str, from_s: int, to_s: int) -> list[dict]:
        with self._lock:
            cursor = self._db.execute(
                "SELECT model, COUNT(*), SUM(prompt_tokens), SUM(completion_tokens) FROM usage"
                " WHERE tenant = ? AND admitted_ms >= ? AND admitted_ms < ? GROUP BY model ORDER BY model",
                (tenant, from_s * 1000, to_s * 1000))
            rows = cursor.fetchall()
        return [{"model": m, "requests": n, "prompt_tokens": p or 0, "completion_tokens": c or 0,
                 "total_tokens": (p or 0) + (c or 0)} for m, n, p, c in rows]
