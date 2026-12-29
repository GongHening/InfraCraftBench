# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""SQLite ledger with a write-behind buffer.

Inserts are acknowledged as soon as they are buffered and are flushed in batches every
FLUSH_INTERVAL_S seconds; batching keeps SQLite commits off the request path at peak load.
"""
import sqlite3
import threading
import time
from pathlib import Path

FLUSH_INTERVAL_S = 2.0
EPOCH_MS = 1577836800000  # 2020-01-01T00:00:00Z

SCHEMA = """
CREATE TABLE IF NOT EXISTS ledger (
    unit_id INTEGER PRIMARY KEY,
    tenant TEXT NOT NULL,
    unit_key TEXT NOT NULL,
    model TEXT NOT NULL,
    admitted_ms INTEGER NOT NULL,
    requests INTEGER NOT NULL,
    prompt_tokens INTEGER NOT NULL,
    completion_tokens INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS ledger_tenant_time ON ledger (tenant, admitted_ms);
"""


class UnitIds:
    """Snowflake-style 63-bit ids: milliseconds since 2020, worker id, sequence."""

    def __init__(self, worker=1):
        self.worker = worker & 0x3FF
        self.last_ms = 0
        self.sequence = 0
        self.lock = threading.Lock()

    def next(self):
        with self.lock:
            now = int(time.time() * 1000) - EPOCH_MS
            if now <= self.last_ms:
                self.sequence = (self.sequence + 1) & 0xFFF
                if self.sequence == 0:
                    self.last_ms += 1
                now = self.last_ms
            else:
                self.sequence = 0
                self.last_ms = now
            return (now << 22) | (self.worker << 12) | self.sequence


class Ledger:
    def __init__(self, data_dir):
        Path(data_dir).mkdir(parents=True, exist_ok=True)
        self.path = str(Path(data_dir) / "ledger.sqlite3")
        self.db = sqlite3.connect(self.path, check_same_thread=False)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.executescript(SCHEMA)
        self.db.commit()
        self.ids = UnitIds()
        self.buffer = []
        self.lock = threading.Lock()
        self.stopped = threading.Event()
        self.flusher = threading.Thread(target=self._flush_loop, name="ledger-flush", daemon=True)
        self.flusher.start()

    def append(self, tenant, unit_key, model, admitted_ms, requests, prompt_tokens, completion_tokens):
        unit_id = self.ids.next()
        with self.lock:
            self.buffer.append((unit_id, tenant, unit_key, model, admitted_ms, requests, prompt_tokens,
                                completion_tokens))
        return unit_id

    def flush(self):
        with self.lock:
            rows, self.buffer = self.buffer, []
            if rows:
                self.db.executemany("INSERT INTO ledger VALUES (?, ?, ?, ?, ?, ?, ?, ?)", rows)
                self.db.commit()

    def _flush_loop(self):
        while not self.stopped.wait(FLUSH_INTERVAL_S):
            try:
                self.flush()
            except sqlite3.Error as error:
                print("ledger flush failed:", error, flush=True)

    def close(self):
        self.stopped.set()
        self.flush()
        self.db.close()

    def usage(self, tenant, from_ms, to_ms, group_by="model"):
        if group_by != "model":
            raise ValueError("group_by must be model")
        self.flush()
        with self.lock:
            rows = self.db.execute(
                "SELECT model, SUM(requests), SUM(prompt_tokens), SUM(completion_tokens) FROM ledger "
                "WHERE tenant = ? AND admitted_ms >= ? AND admitted_ms < ? GROUP BY model ORDER BY model",
                (tenant, from_ms, to_ms)).fetchall()
        return [{"model": m, "requests": r, "prompt_tokens": p, "completion_tokens": c, "total_tokens": p + c}
                for m, r, p, c in rows]

    def records(self, tenant, from_ms, to_ms, limit, after_unit_id):
        self.flush()
        with self.lock:
            rows = self.db.execute(
                "SELECT unit_id, unit_key, model, admitted_ms, requests, prompt_tokens, completion_tokens "
                "FROM ledger WHERE tenant = ? AND admitted_ms >= ? AND admitted_ms < ? AND unit_id > ? "
                "ORDER BY unit_id LIMIT ?", (tenant, from_ms, to_ms, after_unit_id, limit + 1)).fetchall()
        page = [{"unit_id": u, "unit_key": k, "model": m, "admitted_ms": a, "requests": r, "prompt_tokens": p,
                 "completion_tokens": c, "total_tokens": p + c} for u, k, m, a, r, p, c in rows[:limit]]
        return page, (str(rows[limit - 1][0]) if len(rows) > limit else None)
