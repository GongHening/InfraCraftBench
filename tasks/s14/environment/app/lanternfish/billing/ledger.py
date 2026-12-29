# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Durable usage ledger (SQLite, WAL, synchronous=FULL)."""
import sqlite3
import threading
import time

SCHEMA = """
CREATE TABLE IF NOT EXISTS ledger (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id TEXT NOT NULL,
    tenant_id INTEGER NOT NULL,
    kind TEXT NOT NULL,
    model TEXT NOT NULL,
    admitted_ms INTEGER NOT NULL,
    prompt_tokens INTEGER NOT NULL,
    completion_tokens INTEGER NOT NULL,
    cached_tokens INTEGER NOT NULL,
    charge_credits REAL NOT NULL,
    created_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS ledger_tenant_time ON ledger(tenant_id, admitted_ms);
"""

COLUMNS = ("request_id", "tenant_id", "kind", "model", "admitted_ms", "prompt_tokens",
           "completion_tokens", "cached_tokens", "charge_credits")


class Ledger:
    def __init__(self, path, read_only=False):
        if read_only:
            self.db = sqlite3.connect("file:%s?mode=ro" % path, uri=True, check_same_thread=False)
        else:
            self.db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.execute("PRAGMA synchronous=FULL")
            self.db.executescript(SCHEMA)
        self.db.row_factory = sqlite3.Row
        self.lock = threading.Lock()

    def append(self, rows):
        stamp = int(time.time() * 1000)
        with self.lock:
            self.db.execute("BEGIN IMMEDIATE")
            try:
                for row in rows:
                    self.db.execute(
                        "INSERT INTO ledger(request_id, tenant_id, kind, model, admitted_ms, prompt_tokens, "
                        "completion_tokens, cached_tokens, charge_credits, created_ms) VALUES (?,?,?,?,?,?,?,?,?,?)",
                        (row.request_id, row.tenant_id, row.kind, row.model, row.admitted_ms, row.prompt_tokens,
                         row.completion_tokens, row.cached_tokens, row.charge_credits, stamp))
            except BaseException:
                self.db.execute("ROLLBACK")
                raise
            self.db.execute("COMMIT")

    def totals(self, tenant_id, start_ms, end_ms):
        row = self.db.execute(
            "SELECT SUM(kind = 'charge') AS requests, "
            "COALESCE(SUM(CASE WHEN kind = 'charge' THEN prompt_tokens END), 0) AS prompt_tokens, "
            "COALESCE(SUM(CASE WHEN kind = 'charge' THEN completion_tokens END), 0) AS completion_tokens, "
            "COALESCE(SUM(charge_credits), 0.0) AS charge "
            "FROM ledger WHERE tenant_id = ? AND admitted_ms >= ? AND admitted_ms < ?",
            (tenant_id, start_ms, end_ms)).fetchone()
        return {"requests": int(row["requests"] or 0), "prompt_tokens": int(row["prompt_tokens"]),
                "completion_tokens": int(row["completion_tokens"]), "charge": float(row["charge"])}

    def rows(self):
        for row in self.db.execute("SELECT %s FROM ledger ORDER BY id" % ", ".join(COLUMNS)):
            yield dict(row)

    def counts(self):
        return [(row["tenant_id"], row["kind"], row["n"]) for row in self.db.execute(
            "SELECT tenant_id, kind, COUNT(*) AS n FROM ledger GROUP BY tenant_id, kind ORDER BY tenant_id, kind")]
