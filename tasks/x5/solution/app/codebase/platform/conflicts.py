# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Track divergent acknowledged tenant mutations and resolve them in the new lineage."""
from __future__ import annotations

import json
from urllib.parse import urlsplit
import http.client
import uuid

from journal import change, encoded
from lease import APIError
from store import mutation, object_name

SCOPE = "__operator"


def from_event(event):
    """Expand one atomic commit into the resource identities it acknowledged."""
    for update in event["changes"]:
        value, space, key = update["value"], update["space"], update["key"]
        result = {"id": event["id"] + "." + update["version"], "tenant": event["tenant"],
                  "old_epoch": event["epoch"], "state": "open"}
        if space.startswith("objects/"):
            ns = space.removeprefix("objects/")
            if ns == "checkpoints":
                continue
            if value is None:
                result.update(kind="delete", namespace=ns, key=key,
                              version_id=event["response"]["deleted_version_id"])
            else:
                result.update(kind="object", namespace=ns, key=key,
                              version_id=value["version_id"], sha256=value["sha256"])
        elif space == "aliases":
            result.update(kind="alias", alias=key, ref=value["ref"])
        elif space.startswith("model/"):
            result.update(kind="version", model=value["model"], version=value["version"],
                          manifest_sha256=value["manifest_sha256"])
        elif space == "jobs" and event["idem"] is not None:
            result.update(kind="job", job_id=key)
        else:
            continue
        yield result, update


class Conflicts:
    def __init__(self, journal, lease, replica, store):
        self.journal = journal
        self.lease = lease
        self.replica = replica
        self.store = store
        self.journal.db.execute("CREATE TABLE IF NOT EXISTS conflicts (id TEXT PRIMARY KEY, source BLOB NOT NULL)")

    def record(self, events):
        with self.journal.transaction():
            self.record_in_transaction(events)

    def record_in_transaction(self, events):
        for event in events:
            for record, update in from_event(event):
                if record["kind"] == "alias" and self.replica.aliases.has(event["id"]):
                    continue
                self.journal.db.execute("INSERT OR IGNORE INTO conflicts VALUES (?,?)",
                                        (record["id"], encoded({"record": record, "update": update})))

    def documents(self):
        result = []
        with self.journal.lock:
            for row, in self.journal.db.execute("SELECT source FROM conflicts ORDER BY id"):
                original = json.loads(row)["record"]
                result.append(self.lookup(original["id"], original))
        return result

    def open_count(self):
        return sum(row["state"] == "open" for row in self.documents())

    def lookup(self, identity, default):
        try:
            return self.journal.get(SCOPE, "resolutions", identity)
        except APIError as error:
            if error.code == "NOT_FOUND":
                return default
            raise

    def download(self, sha):
        if self.journal.blob(sha).is_file():
            return
        target = urlsplit(self.replica.url + "blobs/" + sha)
        kind = http.client.HTTPSConnection if target.scheme == "https" else http.client.HTTPConnection
        conn = kind(target.hostname, target.port, timeout=30)
        try:
            conn.request("GET", target.path, headers={"Authorization": "Bearer " + self.replica.credential})
            response = conn.getresponse()
            if response.status != 200:
                raise APIError("BLOB_MISSING", missing=[sha])
            self.journal.publish_blob(iter(lambda: response.read(1024 * 1024), b""), sha)
        finally:
            conn.close()

    def resolve(self, identity, action):
        if action not in ("discard", "reapply"):
            raise APIError("BAD_REQUEST")
        with self.journal.lock:
            epoch = self.lease.guard()
            source = self.journal.db.execute("SELECT source FROM conflicts WHERE id=?", (identity,)).fetchone()
            if source is None:
                raise APIError("NOT_FOUND")
            source = json.loads(source[0])
            entry, update = source["record"], source["update"]
            current = self.lookup(identity, entry)
            if current["state"] != "open":
                return current
        value = update["value"]
        if action == "reapply" and entry["kind"] == "object":
            self.download(value["sha256"])

        with self.journal.transaction():
            self.lease.guard(epoch)
            current = self.lookup(identity, entry)
            if current["state"] != "open":
                return current
            if action == "reapply":
                status, body, updates, blobs = self.reapply(entry, update, epoch)
                event = self.journal.make_event(epoch, entry["tenant"], None, None, status, body, updates, blobs, None)
                self.journal.append(event)
            resolved = {**entry, "state": "reapplied" if action == "reapply" else "discarded"}
            event = self.journal.make_event(epoch, SCOPE, None, None, 200, resolved,
                                            [change("resolutions", identity, resolved)], [], None)
            self.journal.append(event)
            self.lease.guard(epoch)
            return resolved

    def reapply(self, entry, update, epoch):
        kind, tenant, value = entry["kind"], entry["tenant"], update["value"]
        if kind == "object":
            row = self.store.object_record(entry["namespace"], entry["key"], value["sha256"], value["bytes"], epoch)
            space, key = object_name(entry["namespace"], entry["key"])
            return mutation(200, row, [change(space, key, row)], [row["sha256"]])
        if kind == "delete":
            space, key = object_name(entry["namespace"], entry["key"])
            return mutation(200, entry, [change(space, key, None)])
        if kind == "alias":
            try:
                current = self.journal.get(tenant, "aliases", value["alias"])
                previous = current["ref"]
            except APIError as error:
                if error.code != "NOT_FOUND":
                    raise
                previous = None
            return self.store.prepare(tenant, "PUT", "/api/v1/registry/aliases/" + value["alias"],
                                      encoded({"ref": value["ref"], "expected_ref": previous}), {}, epoch)
        if kind == "version":
            manifest = next((obj for obj in value["objects"] if obj["sha256"] == value["manifest_sha256"]), None)
            if manifest is None:
                raise APIError("BLOB_MISSING", missing=[value["manifest_sha256"]])
            return self.store.create_version(tenant, value["model"], {
                "native_release": value["native_release"], "adapter": value["adapter"], "manifest": manifest}, epoch)
        if kind == "job":
            row = {**value, "id": uuid.uuid4().hex, "epoch": str(epoch), "state": "PENDING",
                   "region": self.lease.region}
            return mutation(201, row, [change("jobs", row["id"], row)])
        raise APIError("BAD_REQUEST")
