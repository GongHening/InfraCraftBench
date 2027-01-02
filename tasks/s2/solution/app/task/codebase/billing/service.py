#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Usage ledger with one row for each billing unit: the calls of a tenant with one key within an hour
of the first one. The gateway can deliver a charge repeatedly, late and in any order."""
import argparse
import json
import os
from pathlib import Path
import sqlite3
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

UNIT_MS = 3600 * 1000


class Ledger:
    def __init__(self, path):
        self.path = path
        with self.connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("""CREATE TABLE IF NOT EXISTS charges (
                id INTEGER PRIMARY KEY, tenant TEXT NOT NULL, key TEXT NOT NULL,
                request_id TEXT NOT NULL, model TEXT NOT NULL, admitted_ms INTEGER NOT NULL,
                prompt_tokens INTEGER NOT NULL, completion_tokens INTEGER NOT NULL)""")
            db.execute("CREATE INDEX IF NOT EXISTS charges_unit ON charges(tenant,key,admitted_ms)")
            if db.execute("PRAGMA user_version").fetchone()[0] == 0:
                self._merge_charges(db)
        self._publish_admissions()

    def _publish_admissions(self):
        """Give the colocated gateway the original admission of each open legacy unit.

        The gateway keeps this initial snapshot through billing outages and restarts.
        Subsequent admissions are already recorded in the gateway's own unit files.
        """
        path = Path(self.path).parent / "gateway" / "legacy-admissions.json"
        if path.exists():
            return
        path.parent.mkdir(exist_ok=True)
        with self.connect() as db:
            db.row_factory = sqlite3.Row
            cutoff = time.time_ns() // 1_000_000 - UNIT_MS
            rows = db.execute("SELECT tenant,key,admitted_ms FROM charges WHERE admitted_ms>?", (cutoff,))
            admissions = [dict(row) for row in rows]
        temporary = path.with_suffix(".tmp")
        with temporary.open("w") as output:
            json.dump(admissions, output)
            output.flush()
            os.fsync(output.fileno())
        temporary.replace(path)

    @staticmethod
    def _merge_charges(db):
        """Version 0 has one row for each delivered charge, in the order of delivery. Merge the rows of a
        unit into the row of its first admission. The transaction also covers the new version, so a
        process that is killed here starts over."""
        rows = db.execute("SELECT id,tenant,key,admitted_ms,completion_tokens FROM charges ORDER BY tenant,key,admitted_ms,id")
        unit = None
        for ident, tenant, key, admitted, completion in rows.fetchall():
            if unit is None or unit[:2] != (tenant, key) or admitted >= unit[2] + UNIT_MS:
                unit = (tenant, key, admitted, ident)
                continue
            db.execute("UPDATE charges SET completion_tokens=MAX(completion_tokens,?) WHERE id=?", (completion, unit[3]))
            db.execute("DELETE FROM charges WHERE id=?", (ident,))
        db.execute("PRAGMA user_version=1")

    def connect(self):
        db = sqlite3.connect(self.path, timeout=30)
        db.execute("PRAGMA synchronous=FULL")
        return db

    def record(self, row):
        values = tuple(row[k] for k in ("tenant", "key", "request_id", "model", "admitted_ms", "prompt_tokens", "completion_tokens"))
        if any(type(row[k]) is not int or row[k] < 0 for k in ("admitted_ms", "prompt_tokens", "completion_tokens")):
            raise ValueError("negative or noninteger usage")
        if row["completion_tokens"] == 0:
            return
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            found = db.execute("""SELECT id FROM charges WHERE tenant=? AND key=?
                AND admitted_ms>? AND admitted_ms<? ORDER BY admitted_ms LIMIT 1""",
                (row["tenant"], row["key"], row["admitted_ms"]-UNIT_MS, row["admitted_ms"]+UNIT_MS)).fetchone()
            if found is None:
                db.execute("INSERT INTO charges (tenant,key,request_id,model,admitted_ms,prompt_tokens,completion_tokens) VALUES (?,?,?,?,?,?,?)", values)
            else:
                db.execute("""UPDATE charges SET admitted_ms=MIN(admitted_ms,?), completion_tokens=MAX(completion_tokens,?)
                    WHERE id=?""", (row["admitted_ms"], row["completion_tokens"], found[0]))

    def report(self, tenant, start, end):
        with self.connect() as db:
            rows = db.execute("""SELECT model,COUNT(*),SUM(prompt_tokens),SUM(completion_tokens)
                FROM charges WHERE tenant=? AND admitted_ms>=? AND admitted_ms<? GROUP BY model""", (tenant, start*1000, end*1000)).fetchall()
        return [dict(model=m, requests=n, prompt_tokens=p, completion_tokens=c, total_tokens=p+c) for m,n,p,c in rows]


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def send(self, status, body):
        raw = json.dumps(body, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_POST(self):
        if self.path != "/internal/usage":
            return self.send(404, {"error": {"code": "not_found"}})
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 65536:
                raise ValueError("length")
            self.server.ledger.record(json.loads(self.rfile.read(length)))
            self.send(200, {"result": "recorded"})
        except (ValueError, KeyError, TypeError):
            self.send(400, {"error": {"code": "invalid_usage"}})

    def do_GET(self):
        if self.path == "/healthz":
            return self.send(200, {"ready": True})
        url = urlparse(self.path)
        if url.path != "/v1/billing/usage":
            return self.send(404, {"error": {"code": "not_found"}})
        caller = self.server.keys.get(self.headers.get("Authorization", ""))
        if caller is None:
            return self.send(401, {"error": {"code": "invalid_api_key"}})
        args = parse_qs(url.query)
        try:
            tenant = args["tenant"][0]
            if caller != tenant:
                return self.send(403, {"error": {"code": "tenant_mismatch"}})
            start, end = int(args["from"][0]), int(args["to"][0])
            if not 0 < end-start <= 2678400 or args.get("group_by", ["model"])[0] != "model":
                raise ValueError("period")
            self.send(200, {"object": "billing.usage", "tenant": tenant, "from": start, "to": end,
                            "group_by": "model", "data": self.server.ledger.report(tenant, start, end)})
        except (KeyError, ValueError):
            self.send(400, {"error": {"code": "invalid_parameter"}})


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--listen", default="0.0.0.0:8002")
    args = parser.parse_args()
    host, port = args.listen.rsplit(":", 1)
    data = Path(os.environ["IDD_DATA_DIR"])
    data.mkdir(parents=True, exist_ok=True)
    server = ThreadingHTTPServer((host, int(port)), Handler)
    server.ledger = Ledger(data / "cinder-billing.sqlite3")
    tenants = json.loads(os.environ["S2_TENANTS"])
    server.keys = {"Bearer " + t["api_key"]: t["id"] for t in tenants}
    server.serve_forever()


if __name__ == "__main__":
    main()
