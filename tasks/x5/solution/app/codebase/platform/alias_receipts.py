# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Durable alias receipts that can cross the WAN while the object journal transmits blobs."""
from __future__ import annotations

import json
import re

from journal import HEX, digest, encoded
from lease import APIError

REF = re.compile(r"([a-z0-9-]{1,32})@([1-9][0-9]*)")


def version_parts(ref):
    match = REF.fullmatch(ref)
    if not match:
        raise ValueError("invalid version reference")
    return "model/" + match[1], match[2]


class AliasReceipts:
    def __init__(self, journal):
        self.journal = journal
        self.db = journal.db
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS alias_receipts (
                id TEXT PRIMARY KEY, tenant TEXT NOT NULL, alias TEXT NOT NULL, idem TEXT, event BLOB NOT NULL);
            CREATE INDEX IF NOT EXISTS changes_alias_pos ON changes(pos) WHERE space='aliases';
            CREATE INDEX IF NOT EXISTS alias_receipts_lookup ON alias_receipts(tenant,alias);
            CREATE INDEX IF NOT EXISTS alias_receipts_idem ON alias_receipts(tenant,idem);
        """)

    def has(self, identity):
        return self.db.execute("SELECT 1 FROM alias_receipts WHERE id=?", (identity,)).fetchone() is not None

    def version_exists(self, tenant, ref):
        space, version = version_parts(ref)
        try:
            self.journal.get(tenant, space, version)
            return True
        except APIError as error:
            if error.code == "NOT_FOUND":
                return False
            raise

    def accept(self, event, epoch):
        if not isinstance(event, dict) or set(event) - {
            "id", "epoch", "pos", "prev", "tenant", "idem", "fingerprint", "status", "response",
            "changes", "blobs", "nonce", "traceparent", "blob_set_sha256"
        }:
            raise ValueError("invalid alias receipt envelope")
        identity = event["id"]
        core = {key: value for key, value in event.items() if key not in ("id", "traceparent", "blob_set_sha256")}
        if not HEX.fullmatch(identity) or digest(encoded(core)) != identity:
            raise ValueError("invalid alias receipt id")
        change, = event["changes"]
        value = change["value"]
        if (type(event["pos"]) is not int or event["pos"] < 1
                or not re.fullmatch(r"[1-9][0-9]*", event["epoch"]) or int(event["epoch"]) > epoch
                or event["status"] != 200 or event["blobs"] != [] or change["space"] != "aliases"
                or set(value) != {"alias", "ref", "epoch", "seq"} or value != event["response"]
                or value["alias"] != change["key"] or value["epoch"] != event["epoch"]
                or not re.fullmatch(r"[1-9][0-9]*", value["seq"])):
            raise ValueError("invalid alias receipt commit")
        if not self.version_exists(event["tenant"], value["ref"]):
            return False
        self.db.execute("INSERT OR IGNORE INTO alias_receipts VALUES (?,?,?,?,?)",
                        (identity, event["tenant"], value["alias"], event["idem"], encoded(event)))
        return True

    def pending(self, after, epoch, sent):
        rows = self.db.execute("""
            SELECT content, 0 FROM events WHERE pos>? AND EXISTS
                (SELECT 1 FROM changes WHERE changes.pos=events.pos AND changes.space='aliases')
            UNION ALL SELECT event, 1 FROM alias_receipts
        """, (after,))
        result = []
        seen = set(sent)
        for raw, receipt in rows:
            event = json.loads(raw)
            if event["id"] in seen or int(event["epoch"]) > epoch:
                continue
            if len(event["changes"]) != 1 or event["changes"][0]["space"] != "aliases":
                continue
            # A local receipt from an old lineage is transferable only if the peer already
            # placed it in the durable parallel stream or it is in our own current epoch.
            if int(event["epoch"]) != epoch and not receipt:
                continue
            if not self.version_exists(event["tenant"], event["response"]["ref"]):
                continue
            seen.add(event["id"])
            result.append(event)
            if len(result) == 32:
                break
        return result

    @staticmethod
    def order(value):
        return int(value["seq"]), int(value["epoch"])

    def visible(self, tenant, alias, value):
        rows = self.db.execute("SELECT event FROM alias_receipts WHERE tenant=? AND alias=?", (tenant, alias))
        for raw, in rows:
            candidate = json.loads(raw)["response"]
            if ((value is None or self.order(candidate) > self.order(value))
                    and self.version_exists(tenant, candidate["ref"])):
                value = candidate
        return value

    def idem(self, tenant, key):
        rows = self.db.execute("SELECT event FROM alias_receipts WHERE tenant=? AND idem=?", (tenant, key))
        for raw, in rows:
            event = json.loads(raw)
            if self.version_exists(tenant, event["response"]["ref"]):
                return event
        return None

    def keys(self, tenant, prefix, cursor):
        rows = self.db.execute("""
            SELECT key FROM changes WHERE tenant=? AND space='aliases' AND key>? AND substr(key,1,length(?))=?
            UNION
            SELECT alias FROM alias_receipts WHERE tenant=? AND alias>? AND substr(alias,1,length(?))=?
            ORDER BY 1
        """, (tenant, cursor, prefix, prefix, tenant, cursor, prefix, prefix))
        return [row[0] for row in rows]
