# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Append charge and optional shared-hit audit in the same durable transaction."""
import sqlite3
import threading
from dataclasses import astuple
from pathlib import Path

FIELDS = ("request_id", "tenant_id", "model", "admitted_ms", "prompt_tokens", "cached_tokens",
          "shared_cached_tokens", "completion_tokens", "charge_nano")
COUNTERS = FIELDS[4:]
SCHEMA = """
CREATE TABLE IF NOT EXISTS charges (
    request_id TEXT PRIMARY KEY, tenant_id INTEGER NOT NULL, model TEXT NOT NULL,
    admitted_ms INTEGER NOT NULL, prompt_tokens INTEGER NOT NULL, cached_tokens INTEGER NOT NULL,
    shared_cached_tokens INTEGER NOT NULL, completion_tokens INTEGER NOT NULL, charge_nano TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS charges_tenant_time ON charges(tenant_id, admitted_ms);
CREATE TABLE IF NOT EXISTS shared_audit (
    request_id TEXT PRIMARY KEY REFERENCES charges(request_id), tenant_id INTEGER NOT NULL,
    ts_ms INTEGER NOT NULL, prompt_id TEXT NOT NULL, prompt_version INTEGER NOT NULL, hit_tokens INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS shared_audit_time ON shared_audit(ts_ms, request_id);
"""


class Ledger:
    def __init__(self, path, read_only=False):
        if read_only:
            uri = Path(path).resolve().as_uri() + "?mode=ro"
            self.db = sqlite3.connect(uri, uri=True, check_same_thread=False)
        else:
            self.db = sqlite3.connect(path, check_same_thread=False)
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.execute("PRAGMA synchronous=FULL")
            self.db.execute("PRAGMA foreign_keys=ON")
            self.db.executescript(SCHEMA)
        self.db.row_factory = sqlite3.Row
        self.lock = threading.Lock()

    def append(self, row, event):
        values = (*astuple(row)[:-1], str(row.charge_nano))
        with self.lock, self.db:
            current = self.db.execute("SELECT * FROM charges WHERE request_id=?", (row.request_id,)).fetchone()
            if current is not None:
                if tuple(current) != values:
                    raise ValueError("conflicting duplicate request")
                return
            self.db.execute("INSERT INTO charges VALUES (?,?,?,?,?,?,?,?,?)", values)
            if row.shared_cached_tokens:
                self.db.execute("INSERT INTO shared_audit VALUES (?,?,?,?,?,?)",
                                (row.request_id, row.tenant_id, row.admitted_ms, event["prompt_ref"],
                                 event["prompt_version"], row.shared_cached_tokens))

    def totals(self, tenant_id, start_ms, end_ms):
        query = "SELECT " + ", ".join(COUNTERS) + " FROM charges WHERE tenant_id=? AND admitted_ms>=? AND admitted_ms<?"
        totals = dict.fromkeys(("requests", *COUNTERS), 0)
        with self.lock:
            for row in self.db.execute(query, (tenant_id, start_ms, end_ms)):
                totals["requests"] += 1
                for field in COUNTERS:
                    totals[field] += int(row[field])
        return totals

    def audit(self, start, end, tenant=None):
        query = "SELECT ts_ms,tenant_id,request_id,prompt_id,prompt_version,hit_tokens FROM shared_audit WHERE ts_ms>=? AND ts_ms<?"
        args = [start, end]
        if tenant is not None:
            query += " AND tenant_id=?"
            args.append(tenant)
        with self.lock:
            return [dict(row) for row in self.db.execute(query + " ORDER BY ts_ms,request_id", args)]

    def rows(self):
        with self.lock:
            for row in self.db.execute("SELECT * FROM charges ORDER BY admitted_ms,request_id"):
                yield {**dict(row), "charge_nano": int(row["charge_nano"])}

    def counts(self):
        with self.lock:
            return self.db.execute("SELECT tenant_id,COUNT(*) FROM charges GROUP BY tenant_id ORDER BY tenant_id").fetchall()
