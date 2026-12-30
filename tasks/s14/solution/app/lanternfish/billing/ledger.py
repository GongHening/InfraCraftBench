# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Durable usage ledger (SQLite, WAL, synchronous=FULL). A charge and its shared-hit audit record commit together."""
import sqlite3
import threading
from dataclasses import astuple
from pathlib import Path

COUNTERS = ("prompt_tokens", "cached_tokens", "shared_cached_tokens", "completion_tokens", "charge_nano")
FIELDS = ("request_id", "tenant_id", "model", "admitted_ms", *COUNTERS)
# The largest integer of SQLite. A query window may end later, an admission is always earlier.
LAST_MS = 2 ** 63 - 1
# Clients choose the request ID and may repeat it, so only the event ID of the gateway identifies a completion.
SCHEMA = """
CREATE TABLE IF NOT EXISTS charges (
    event_id TEXT PRIMARY KEY, request_id TEXT NOT NULL, tenant_id INTEGER NOT NULL, model TEXT NOT NULL,
    admitted_ms INTEGER NOT NULL, prompt_tokens INTEGER NOT NULL, cached_tokens INTEGER NOT NULL,
    shared_cached_tokens INTEGER NOT NULL, completion_tokens INTEGER NOT NULL, charge_nano TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS charges_tenant_time ON charges(tenant_id, admitted_ms);
CREATE TABLE IF NOT EXISTS shared_audit (
    event_id TEXT PRIMARY KEY REFERENCES charges(event_id), request_id TEXT NOT NULL, tenant_id INTEGER NOT NULL,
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
        """Store the rated event. A gateway repeats a report until it sees an answer, and a repeat changes nothing."""
        # A charge can exceed the 64-bit integers of SQLite.
        values = (*astuple(row)[:-1], str(row.charge_nano))
        with self.lock, self.db:
            stored = self.db.execute("SELECT * FROM charges WHERE event_id=?", (row.event_id,)).fetchone()
            if stored is not None:
                if tuple(stored) != values:
                    raise ValueError("the event ID belongs to a different completion")
                return
            self.db.execute("INSERT INTO charges VALUES (?,?,?,?,?,?,?,?,?,?)", values)
            if row.shared_cached_tokens:
                self.db.execute("INSERT INTO shared_audit VALUES (?,?,?,?,?,?,?)",
                                (row.event_id, row.request_id, row.tenant_id, row.admitted_ms, event["prompt_ref"],
                                 event["prompt_version"], row.shared_cached_tokens))

    def totals(self, tenant_id, start_ms, end_ms):
        query = f"SELECT {', '.join(COUNTERS)} FROM charges WHERE tenant_id=? AND admitted_ms>=? AND admitted_ms<?"
        totals = dict.fromkeys(("requests", *COUNTERS), 0)
        with self.lock:
            for row in self.db.execute(query, (tenant_id, min(start_ms, LAST_MS), min(end_ms, LAST_MS))):
                totals["requests"] += 1
                for field in COUNTERS:
                    totals[field] += int(row[field])
        return totals

    def audit(self, start, end, tenant=None):
        query = ("SELECT ts_ms, tenant_id, request_id, prompt_id, prompt_version, hit_tokens FROM shared_audit "
                 "WHERE ts_ms>=? AND ts_ms<?")
        args = [min(start, LAST_MS), min(end, LAST_MS)]
        if tenant is not None:
            query += " AND tenant_id=?"
            args.append(tenant)
        with self.lock:
            return [dict(row) for row in self.db.execute(query + " ORDER BY ts_ms, request_id", args)]

    def rows(self):
        with self.lock:
            for row in self.db.execute(f"SELECT {', '.join(FIELDS)} FROM charges ORDER BY admitted_ms, request_id"):
                yield {**dict(row), "charge_nano": int(row["charge_nano"])}

    def counts(self):
        query = "SELECT tenant_id, COUNT(*) FROM charges GROUP BY tenant_id ORDER BY tenant_id"
        with self.lock:
            return self.db.execute(query).fetchall()
