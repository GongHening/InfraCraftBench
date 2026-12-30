# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Durable, idempotent usage-event/2 storage and its logical charging view."""
import json
import sqlite3
import threading
import time
from pathlib import Path


class UnitIds:
    """Time-based positive int64 IDs; the database also supplies a persistent lower bound."""

    def __init__(self, floor=0):
        self.last = floor
        self.lock = threading.Lock()

    def next(self):
        with self.lock:
            self.last = max(self.last + 1, (time.time_ns() // 1_000_000 - 1577836800000) << 22)
            return self.last


def charged_unit(events):
    completed = [e for _, e in events if e["outcome"] == "completed"]
    if completed:
        selected = min(completed, key=lambda e: (e["attempt"], e["event_id"]))
        completion = selected["completion_tokens"]
    else:
        delivered = [e for _, e in events if e["outcome"] == "interrupted" and e["delivered_tokens"] > 0]
        if not delivered:
            return None
        selected = min(delivered, key=lambda e: (-e["delivered_tokens"], e["attempt"], e["event_id"]))
        completion = selected["delivered_tokens"]
    return {
        "unit_id": min(identifier for identifier, _ in events), "tenant": selected["tenant"],
        "unit_key": selected["unit_key"], "release": selected["release"], "adapter": selected["adapter"],
        "template": selected["template"], "admitted_ms": events[0][1]["admitted_ms"],
        "requests": 1, "prompt_tokens": selected["prompt_tokens"], "completion_tokens": completion,
        "total_tokens": selected["prompt_tokens"] + completion,
    }


def charges(db, tenant=None):
    """Sort by admission, independent of delivery order. Keep groups inside their first hour."""
    sql = "SELECT id, payload FROM usage_events"
    args = ()
    if tenant is not None:
        sql += " WHERE tenant=?"
        args = (tenant,)
    sql += " ORDER BY tenant, unit_key, admitted_ms, id"
    window = []
    for identifier, raw in db.execute(sql, args):
        event = json.loads(raw)
        if window:
            first = window[0][1]
            if ((event["tenant"], event["unit_key"]) != (first["tenant"], first["unit_key"])
                    or event["admitted_ms"] >= first["admitted_ms"] + 3_600_000):
                row = charged_unit(window)
                if row is not None:
                    yield row
                window = []
        window.append((identifier, event))
    if window:
        row = charged_unit(window)
        if row is not None:
            yield row


class Ledger:
    def __init__(self, data_dir):
        Path(data_dir).mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(Path(data_dir) / "ledger.sqlite3", check_same_thread=False)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS usage_events (
                id INTEGER PRIMARY KEY, event_id TEXT UNIQUE NOT NULL, tenant TEXT NOT NULL,
                unit_key TEXT NOT NULL, admitted_ms INTEGER NOT NULL, payload TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS events_by_unit ON usage_events (tenant, unit_key, admitted_ms);
        """)
        floor, = self.db.execute("SELECT COALESCE(MAX(id),0) FROM usage_events").fetchone()
        self.ids = UnitIds(floor)
        self.lock = threading.Lock()

    def ingest(self, event):
        payload = json.dumps(event, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        with self.lock, self.db:
            existing = self.db.execute("SELECT payload FROM usage_events WHERE event_id=?",
                                       (event["event_id"],)).fetchone()
            if existing is not None:
                return "duplicate" if existing[0] == payload else "conflict"
            self.db.execute("INSERT INTO usage_events VALUES(?,?,?,?,?,?)",
                            (self.ids.next(), event["event_id"], event["tenant"], event["unit_key"],
                             event["admitted_ms"], payload))
        return "accepted"

    def append(self, tenant, unit_key, model, admitted_ms, requests, prompt_tokens, completion_tokens):
        """Store a completed request for which only the totals are known."""
        event = dict(tenant=tenant, unit_key=unit_key, release=model, adapter=None, template=None,
                     admitted_ms=admitted_ms, outcome="completed", attempt=1, prompt_tokens=prompt_tokens,
                     completion_tokens=completion_tokens, delivered_tokens=completion_tokens,
                     event_id=f"{tenant}/{unit_key}/{admitted_ms}")
        return self.ingest(event)

    def usage(self, tenant, from_ms, to_ms, group_by="model"):
        if group_by not in ("model", "release"):
            raise ValueError("group_by must be release")
        totals = {}
        with self.lock:
            for row in charges(self.db, tenant):
                if from_ms <= row["admitted_ms"] < to_ms:
                    release = row["release"]
                    result = totals.setdefault(release, {group_by: release, "requests": 0, "prompt_tokens": 0,
                                                          "completion_tokens": 0, "total_tokens": 0})
                    for key in ("requests", "prompt_tokens", "completion_tokens", "total_tokens"):
                        result[key] += row[key]
        return [totals[k] for k in sorted(totals)]

    def records(self, tenant, from_ms, to_ms, limit, after_unit_id):
        with self.lock:
            rows = sorted((row for row in charges(self.db, tenant)
                           if from_ms <= row["admitted_ms"] < to_ms and row["unit_id"] > after_unit_id),
                          key=lambda row: row["unit_id"])
        page = rows[:limit]
        for row in page:
            row.pop("tenant")
        return page, str(page[-1]["unit_id"]) if len(rows) > limit else None

    def close(self):
        with self.lock:
            self.db.close()
