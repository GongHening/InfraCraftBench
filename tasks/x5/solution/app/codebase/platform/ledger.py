# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Escrow token admission and mergeable accounting for completed SimAccel executions."""
from __future__ import annotations

import http.client
import json
import threading
import time
import uuid

from journal import encoded
from lease import APIError, exchange

REGIONS = ("east", "west")


class Ledger:
    def __init__(self, journal, config, replica):
        self.journal = journal
        self.region = config["region"]
        self.peer = replica.peer
        self.url = replica.url + "ledger/"
        self.key = replica.credential
        self.limits = {name: int(quota["inference_tokens"]) for name, quota in config["quotas"].items()}
        self.balances = {name: int(value) for name, value in config["initial_balances"].items()}
        self.prices = (int(config["prices"]["prompt_token_nanos"]), int(config["prices"]["completion_token_nanos"]))
        self.reserved = {}
        # Reconsider outstanding balances on restart, even if no new inference arrives.
        self.rebalance_after = dict.fromkeys(self.limits, 0.)
        self.stop = threading.Event()
        self.journal.db.executescript("""
            CREATE TABLE IF NOT EXISTS usage_events (
                region TEXT NOT NULL, seq INTEGER NOT NULL, tenant TEXT NOT NULL, unit TEXT NOT NULL,
                kind TEXT NOT NULL, prompt INTEGER NOT NULL, completion INTEGER NOT NULL, data BLOB NOT NULL,
                PRIMARY KEY(region,seq), UNIQUE(region,tenant,unit,kind)
            );
            CREATE INDEX IF NOT EXISTS usage_tenant ON usage_events(tenant,kind,region,unit,prompt,completion);
        """)

    def highest(self, region):
        return self.journal.db.execute("SELECT COALESCE(MAX(seq),0) FROM usage_events WHERE region=?", (region,)).fetchone()[0]

    def through(self, region):
        return self.journal.db.execute("""
            SELECT COALESCE(MAX(seq),0) FROM (
                SELECT seq,ROW_NUMBER() OVER (ORDER BY seq) AS expected
                FROM usage_events WHERE region=?
            ) WHERE seq=expected
        """, (region,)).fetchone()[0]

    def rows(self, region, minimum):
        rows = self.journal.db.execute("""
            SELECT seq,tenant,unit,kind,data FROM usage_events WHERE region=? AND seq>? ORDER BY seq LIMIT 200
        """, (region, minimum))
        return [{"region": region, "seq": seq, "tenant": tenant, "unit": unit, "kind": kind, "data": json.loads(data)}
                for seq, tenant, unit, kind, data in rows]

    def add(self, tenant, unit, kind, data):
        event = {"region": self.region, "seq": self.highest(self.region) + 1,
                 "tenant": tenant, "unit": unit, "kind": kind, "data": data}
        self.merge(event, self.region)
        return event

    def merge(self, event, origin):
        if event["region"] != origin or type(event["seq"]) is not int or event["seq"] < 1:
            raise APIError("BAD_BATCH")
        if event["tenant"] not in self.limits or event["kind"] not in ("execution", "credit"):
            raise APIError("BAD_BATCH")
        tokens = (0, 0)
        if event["kind"] == "execution":
            usage = event["data"]["body"]["usage"]
            tokens = usage["prompt_tokens"], usage["completion_tokens"]
        row = self.journal.db.execute("INSERT OR IGNORE INTO usage_events VALUES (?,?,?,?,?,?,?,?)",
                                      (origin, event["seq"], event["tenant"], event["unit"], event["kind"],
                                       *tokens, encoded(event["data"])))
        if row.rowcount:
            # Coalesce bursts and let a borrower use its grant before balancing again.
            self.rebalance_after[event["tenant"]] = time.monotonic() + 1.

    def rebalance(self, acknowledged, busy):
        """Split unspent tokens after both logs have converged for an idle tenant."""
        now = time.monotonic()
        busy.update(tenant for tenant, _ in self.reserved)
        for tenant, deadline in tuple(self.rebalance_after.items()):
            if now < deadline or tenant in busy:
                continue
            if self.journal.db.execute("""
                SELECT 1 FROM usage_events WHERE region=? AND seq>? AND tenant=? LIMIT 1
            """, (self.region, acknowledged, tenant)).fetchone():
                continue
            free = {region: row["limit_tokens"] - row["used_tokens"]
                    for region, row in self.quota(tenant).items()}
            target = (sum(free.values()) + (self.region == "east")) // 2
            surplus = free[self.region] - target
            if surplus > 0:
                # Only the donor can move its own escrow. Commit the debit before replying;
                # on reply loss the ordinary log sync delivers this same credit exactly once.
                self.add(tenant, uuid.uuid4().hex, "credit", {"to": self.peer, "tokens": surplus})
            del self.rebalance_after[tenant]

    def sync(self, body):
        with self.journal.transaction():
            for record in body["events"]:
                self.merge(record, self.peer)
            through = self.through(self.peer)
            # A direct grant can be ahead of the contiguous log, as can a partial sync.
            if through == body.get("head") == self.highest(self.peer):
                self.rebalance(body["since"], set(body.get("busy", ())))
            return {"through": through, "events": self.rows(self.region, body["since"])}

    def run(self):
        acknowledged = 0
        while not self.stop.is_set():
            try:
                with self.journal.lock:
                    body = {"since": self.through(self.peer), "head": self.highest(self.region),
                            "busy": sorted({tenant for tenant, _ in self.reserved}),
                            "events": self.rows(self.region, acknowledged)}
                status, result = exchange(self.url + "sync", self.key, body, timeout=1.2)
                if status == 200:
                    with self.journal.transaction():
                        for record in result["events"]:
                            self.merge(record, self.peer)
                    acknowledged = result["through"]
            except (OSError, ValueError, http.client.HTTPException, APIError):
                pass
            self.stop.wait(0.25)

    def totals(self, tenant):
        """Units, prompt and completion tokens per region. A unit that both regions ran counts in east only."""
        result = {name: (0, 0, 0) for name in REGIONS}
        for region, *sums in self.journal.db.execute("""
            SELECT region, COUNT(*), SUM(prompt), SUM(completion) FROM usage_events AS run
            WHERE tenant=? AND kind='execution' AND (region='east' OR NOT EXISTS (
                SELECT 1 FROM usage_events AS twin
                WHERE twin.region='east' AND twin.tenant=run.tenant AND twin.unit=run.unit AND twin.kind='execution'))
            GROUP BY region
        """, (tenant,)):
            result[region] = tuple(sums)
        return result

    def quota(self, tenant):
        limit = self.limits[tenant]
        budgets = {"east": (limit + 1) // 2, "west": limit // 2}
        for source, raw in self.journal.db.execute("""
            SELECT region,data FROM usage_events WHERE tenant=? AND kind='credit'
        """, (tenant,)):
            event = json.loads(raw)
            budgets[source] -= event["tokens"]
            budgets[event["to"]] += event["tokens"]
        usage = self.totals(tenant)
        result = {}
        reserved = sum(amount for (name, _), (amount, _) in self.reserved.items() if name == tenant)
        for region in REGIONS:
            result[region] = {"limit_tokens": budgets[region], "used_tokens": sum(usage[region][1:]),
                              "reserved_tokens": reserved if region == self.region else 0}
        return result

    def available(self, tenant):
        row = self.quota(tenant)[self.region]
        return row["limit_tokens"] - row["used_tokens"] - row["reserved_tokens"]

    def grant(self, request):
        tenant, key, amount = (request["tenant"], request["id"], request["tokens"])
        if tenant not in self.limits or not isinstance(key, str) or type(amount) is not int or amount < 0:
            raise APIError("BAD_BATCH")
        with self.journal.transaction():
            existing = self.journal.db.execute("""
                SELECT seq,data FROM usage_events WHERE tenant=? AND unit=? AND region=? AND kind='credit'
            """, (tenant, key, self.region)).fetchone()
            if existing is not None:
                return {"region": self.region, "seq": existing[0], "tenant": tenant, "unit": key,
                        "kind": "credit", "data": json.loads(existing[1])}
            return self.add(tenant, key, "credit", {"to": self.peer, "tokens": max(0, min(self.available(tenant), amount))})

    def receive_credit(self, tenant, amount):
        status, response = exchange(self.url + "grant", self.key,
                                    {"tenant": tenant, "id": uuid.uuid4().hex,
                                     "tokens": max(amount, self.limits[tenant] // 4)}, timeout=0.8)
        if status == 200:
            # Receiving an event directly must not skip missing intervening records during sync.
            with self.journal.transaction():
                self.merge(response, self.peer)

    def replay(self, tenant, unit, fingerprint):
        record = self.journal.db.execute("""
            SELECT data FROM usage_events WHERE region=? AND tenant=? AND kind='execution' AND unit=?
        """, (self.region, tenant, unit)).fetchone()
        if record:
            data = json.loads(record[0])
            if data["fingerprint"] != fingerprint:
                raise APIError("CONFLICT")
            return data["body"]
        return None

    def reserve(self, tenant, unit, fingerprint, amount, owner):
        for retry in (True, False):
            with self.journal.lock:
                replay = self.replay(tenant, unit, fingerprint)
                if replay is not None:
                    return replay
                if (tenant, unit) in self.reserved:
                    raise APIError("CONFLICT", retry_after_ms=200)    # the original is still being served
                if self.available(tenant) >= amount:
                    self.reserved[(tenant, unit)] = amount, owner
                    return None
            if retry:
                try:
                    self.receive_credit(tenant, amount)
                except (OSError, ValueError, http.client.HTTPException):
                    pass
        raise APIError("QUOTA_EXCEEDED")

    def complete(self, tenant, unit, fingerprint, body):
        with self.journal.lock:
            with self.journal.transaction():
                existing = self.replay(tenant, unit, fingerprint)
                if existing is None:
                    self.add(tenant, unit, "execution", {"fingerprint": fingerprint, "body": body})
                elif existing != body:
                    raise APIError("CONFLICT")
            # Never give up the reservation on a rolled-back commit.
            self.reserved.pop((tenant, unit), None)

    def abort(self, tenant, unit, owner):
        with self.journal.lock:
            # A failed handler may finish after recovery has discarded a
            # prefix and admitted another attempt of the same unit.
            reservation = self.reserved.get((tenant, unit))
            if reservation is not None and reservation[1] is owner:
                del self.reserved[tenant, unit]

    def get(self, tenant, path):
        with self.journal.lock:
            totals = tuple(sum(column) for column in zip(*self.totals(tenant).values()))
            requests, prompt, completion = totals
            cost = prompt * self.prices[0] + completion * self.prices[1]
            if path == "/api/v1/usage":
                return {"tenant": tenant, "requests": str(requests), "prompt_tokens": str(prompt),
                        "completion_tokens": str(completion), "cost_nanos": str(cost),
                        "as_of": {region: str(self.highest(region)) for region in REGIONS}}
            if path == "/api/v1/billing/balance":
                start = self.balances[tenant]
                return {"tenant": tenant, "initial_nanos": str(start), "cost_nanos": str(cost),
                        "balance_nanos": str(start - cost)}
            regions = self.quota(tenant)
            return {"tenant": tenant, "limit_tokens": str(self.limits[tenant]), "used_tokens": str(prompt+completion),
                    "reserved_tokens": str(sum(row["reserved_tokens"] for row in regions.values())),
                    "regions": {region: {key: str(value) for key, value in row.items()} for region, row in regions.items()}}
