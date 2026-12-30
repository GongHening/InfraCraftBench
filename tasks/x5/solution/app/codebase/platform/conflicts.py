# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Track divergent acknowledged tenant mutations and resolve them in the new lineage."""
from __future__ import annotations

import json
from urllib.parse import urlsplit
import http.client

from jobs import cancelled, require_dataset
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
        # An id begins with the id of the event. If the region that had acknowledged a change takes over again
        # before it was resynchronised, the event is part of the lineage after all and the change no conflict.
        self.journal.db.executescript("""
            CREATE TABLE IF NOT EXISTS conflicts (id TEXT PRIMARY KEY, source BLOB NOT NULL);
            CREATE VIEW IF NOT EXISTS lost AS SELECT id, source FROM conflicts
                WHERE NOT EXISTS (SELECT 1 FROM events WHERE events.id=substr(conflicts.id, 1, 64));
        """)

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

    def sources(self):
        return [json.loads(row) for row, in self.journal.db.execute("SELECT source FROM lost ORDER BY id")]

    def documents(self):
        with self.journal.lock:
            return [self.lookup(source["record"]["id"], source["record"]) for source in self.sources()]

    def open_count(self):
        with self.journal.lock:
            return self.journal.db.execute("""
                SELECT COUNT(*) FROM lost WHERE NOT EXISTS (
                    SELECT 1 FROM changes WHERE tenant=? AND space='resolutions' AND key=lost.id)
            """, (SCOPE,)).fetchone()[0]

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
            source = self.journal.db.execute("SELECT source FROM lost WHERE id=?", (identity,)).fetchone()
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

        with self.journal.mutation(self.lease, epoch):
            current = self.lookup(identity, entry)
            if current["state"] != "open":
                return current
            changes = []
            if action == "reapply":
                status, body, updates, blobs = self.reapply(entry, update, epoch)
                event = self.journal.make_event(epoch, entry["tenant"], None, None, status, body, updates, blobs, None)
                self.journal.append(event)
                changes.append(change("replacements", identity, body))
            resolved = {**entry, "state": "reapplied" if action == "reapply" else "discarded"}
            changes.append(change("resolutions", identity, resolved))
            self.journal.append(self.journal.make_event(epoch, SCOPE, None, None, 200, resolved, changes, [], None))
            return resolved

    def replacement(self, tenant, kind, **identity):
        """What an item of the lost lineage became when it was reapplied, or None if it is not in conflict.

        An entry may refer to an item that only the lost lineage acknowledged. That item exists here once its
        own entry has been reapplied. Objects and versions then have a new identity.
        """
        for source in self.sources():
            record, value = source["record"], source["update"]["value"]
            if (record["tenant"], record["kind"]) != (tenant, kind) or not identity.items() <= record.items():
                continue
            if kind == "job" and value["state"] != "PENDING":
                continue    # a cancellation, which created nothing
            try:
                return self.journal.get(SCOPE, "replacements", record["id"])
            except APIError as error:
                if error.code != "NOT_FOUND":
                    raise
                raise APIError("CONFLICT", depends_on=record["id"]) from error
        return None

    def current_object(self, tenant, reference):
        replaced = self.replacement(tenant, "object", version_id=reference["version_id"])
        if replaced is not None:
            return replaced
        try:
            return self.store.file(tenant, reference)
        except APIError as error:
            if error.code != "NOT_FOUND":
                raise
            raise APIError("BLOB_MISSING", missing=[reference["key"]]) from error

    def reapply(self, entry, update, epoch):
        kind, tenant, value = entry["kind"], entry["tenant"], update["value"]
        if kind == "object":
            row = self.store.object_record(entry["namespace"], entry["key"], value["sha256"], value["bytes"], epoch)
            space, key = object_name(entry["namespace"], entry["key"])
            return mutation(200, row, [change(space, key, row)], [row["sha256"]])
        if kind == "delete":
            return self.store.deletion(entry["namespace"], entry["key"], entry["version_id"], epoch)
        if kind == "alias":
            model, _, number = value["ref"].rpartition("@")
            replaced = self.replacement(tenant, "version", model=model, version=int(number))
            try:
                current = self.journal.get(tenant, "aliases", value["alias"])
                previous = current["ref"]
            except APIError as error:
                if error.code != "NOT_FOUND":
                    raise
                previous = None
            return self.store.prepare(tenant, "PUT", "/api/v1/registry/aliases/" + value["alias"],
                                      encoded({"ref": replaced["ref"] if replaced else value["ref"],
                                               "expected_ref": previous}), {}, epoch)
        if kind == "version":
            # The release was verified when the version was created, and its objects keep their content.
            objects = [self.current_object(tenant, reference) for reference in value["objects"]]
            return self.store.new_version(tenant, value["model"], value["native_release"], value["adapter"],
                                          value["manifest_sha256"], objects, epoch)
        if kind == "job" and value["state"] == "PENDING":    # its submission
            require_dataset(self.store, tenant, value["dataset"])
            row = {**value, "epoch": str(epoch), "region": self.lease.region}
            return mutation(201, row, [change("jobs", row["id"], row)])
        if kind == "job":    # its cancellation
            self.replacement(tenant, "job", job_id=value["id"])
            row = cancelled(self.journal.get(tenant, "jobs", value["id"]), epoch)
            return mutation(200, row, [change("jobs", row["id"], row)])
        raise APIError("BAD_REQUEST")
