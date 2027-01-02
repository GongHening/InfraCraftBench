# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Durable regional lineage, idempotency records, versioned state and content-addressed blobs."""
from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import tempfile
import threading
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

from lease import APIError

HEX = re.compile(r"[0-9a-f]{64}")
ROOT = "0" * 64


def encoded(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, sort_keys=True, allow_nan=False).encode()


def digest(data):
    return hashlib.sha256(data).hexdigest()


class Journal:
    def __init__(self, path):
        directory = Path(path)
        directory.mkdir(parents=True, exist_ok=True)
        self.directory = directory
        self.blobs = directory / "blobs"
        self.blobs.mkdir(exist_ok=True)
        for unfinished in self.blobs.glob(".incoming-*"):    # left by a killed predecessor
            unfinished.unlink(missing_ok=True)
        self.lock = threading.RLock()
        self.grown = threading.Event()    # wakes the publisher after a commit
        self.alias_receipts = None
        self.db = sqlite3.connect(directory / "journal.sqlite3", check_same_thread=False, isolation_level=None)
        self.db.executescript("""
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=FULL;
            PRAGMA foreign_keys=ON;
            CREATE TABLE IF NOT EXISTS events (
                pos INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE, content BLOB NOT NULL,
                tenant TEXT NOT NULL, idem TEXT, born_ns INTEGER NOT NULL, UNIQUE(tenant, idem));
            CREATE TABLE IF NOT EXISTS changes (
                tenant TEXT NOT NULL, space TEXT NOT NULL, key TEXT NOT NULL, version TEXT NOT NULL,
                pos INTEGER NOT NULL REFERENCES events(pos) ON DELETE CASCADE,
                value BLOB, PRIMARY KEY (tenant, space, key, version));
            CREATE INDEX IF NOT EXISTS changes_at ON changes(tenant, space, key, pos DESC);
            CREATE TABLE IF NOT EXISTS orphans (id TEXT PRIMARY KEY, event BLOB NOT NULL);
            CREATE TABLE IF NOT EXISTS epochs (epoch INTEGER PRIMARY KEY, holder TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS switchover_views (id TEXT PRIMARY KEY, value BLOB NOT NULL);
        """)

    @contextmanager
    def transaction(self):
        with self.lock:
            self.db.execute("BEGIN IMMEDIATE")
            try:
                yield
                self.db.execute("COMMIT")
            except BaseException:
                if self.db.in_transaction:
                    self.db.execute("ROLLBACK")
                raise
        self.grown.set()

    @contextmanager
    def mutation(self, lease, expected_epoch=None):
        """A transaction whose changes may be acknowledged to a client once the block has been left.

        The lock outlives the transaction: a switchover starts to drain under the same lock, so it comes
        either before the mutation, which is then refused, or after the mutation is known to be safe.
        """
        with self.lock:
            with self.transaction():
                epoch = lease.guard(expected_epoch)
                yield epoch
                lease.guard(epoch)
            try:
                lease.guard(epoch)
            except APIError as error:
                # The lease ended while the commit reached the disk. The peer may own the next epoch
                # already, so this region cannot tell what will become of the mutation.
                raise APIError("UNAVAILABLE") from error

    def close(self):
        self.db.close()

    def blob(self, sha):
        if not isinstance(sha, str) or not HEX.fullmatch(sha):
            raise APIError("BAD_REQUEST")
        return self.blobs / sha

    def publish_blob(self, blocks, expected=None):
        checksum = hashlib.sha256()
        size = 0
        with tempfile.NamedTemporaryFile(dir=self.blobs, prefix=".incoming-", delete=False) as f:
            temp = Path(f.name)
            try:
                for block in blocks:
                    checksum.update(block)
                    size += len(block)
                    f.write(block)
                sha = checksum.hexdigest()
                if expected is not None and sha != expected:
                    raise APIError("CHECKSUM_MISMATCH")
                f.flush()
                os.fsync(f.fileno())
                try:
                    os.link(temp, self.blob(sha))
                except FileExistsError:
                    pass
                dir_fd = os.open(self.blobs, os.O_DIRECTORY)
                try:
                    os.fsync(dir_fd)
                finally:
                    os.close(dir_fd)
                return sha, size
            finally:
                temp.unlink(missing_ok=True)

    def head(self):
        row = self.db.execute("SELECT pos,id FROM events ORDER BY pos DESC LIMIT 1").fetchone()
        return row or (0, ROOT)

    def at(self, pos):
        if pos == 0:
            return ROOT
        row = self.db.execute("SELECT id FROM events WHERE pos=?", (pos,)).fetchone()
        return row[0] if row else None

    def events_after(self, pos, limit=32):
        return [json.loads(row[0]) for row in self.db.execute(
            "SELECT content FROM events WHERE pos>? ORDER BY pos LIMIT ?", (pos, limit))]

    def oldest_age(self, confirmed):
        row = self.db.execute("SELECT born_ns FROM events WHERE pos>? ORDER BY pos LIMIT 1", (confirmed,)).fetchone()
        return self.age_ms(row[0]) if row else 0

    def value_age(self, tenant, space, key):
        """How long this region has held the current value. No clock of another region is involved."""
        row = self.db.execute("""
            SELECT born_ns FROM events WHERE pos=(SELECT MAX(pos) FROM changes WHERE tenant=? AND space=? AND key=?)
        """, (tenant, space, key)).fetchone()
        return self.age_ms(row[0]) if row else 0

    @staticmethod
    def age_ms(born_ns):
        # The monotonic clock starts again when the host does, so an old stamp can lie ahead of it.
        return max(0, time.monotonic_ns() - born_ns) // 1_000_000

    def get(self, tenant, space, key, version=None):
        prefix = "SELECT value FROM changes WHERE tenant=? AND space=? AND key=?"
        row = self.db.execute(prefix + (" AND version=?" if version is not None else " ORDER BY pos DESC LIMIT 1"),
                              (tenant, space, key, version) if version is not None else (tenant, space, key)).fetchone()
        value = json.loads(row[0]) if row is not None and row[0] is not None else None
        if space == "aliases" and version is None and self.alias_receipts is not None:
            value = self.alias_receipts.visible(tenant, key, value)
        if value is None:
            raise APIError("NOT_FOUND")
        return value

    def items(self, tenant, space, prefix="", cursor="", limit=1000):
        if space == "aliases" and self.alias_receipts is not None:
            selected = []
            for key in self.alias_receipts.keys(tenant, prefix, cursor):
                try:
                    value = self.get(tenant, space, key)
                except APIError as error:
                    if error.code != "NOT_FOUND":
                        raise
                else:
                    if len(selected) == limit:
                        return selected, selected[-1]["alias"]
                    selected.append(value)
            return selected, None
        rows = self.db.execute("""
            WITH selected AS (
                SELECT key, value, ROW_NUMBER() OVER (PARTITION BY key ORDER BY pos DESC) AS rank
                FROM changes WHERE tenant=? AND space=? AND key>? AND substr(key,1,length(?))=?)
            SELECT key,value FROM selected WHERE rank=1 AND value IS NOT NULL ORDER BY key LIMIT ?
        """, (tenant, space, cursor, prefix, prefix, limit + 1)).fetchall()
        return [json.loads(r[1]) for r in rows[:limit]], (rows[limit-1][0] if len(rows)>limit else None)

    def remember_epoch(self, epoch, holder):
        with self.transaction():
            self.db.execute("INSERT OR IGNORE INTO epochs VALUES (?,?)", (epoch, holder))

    def epoch_holder(self, epoch):
        row = self.db.execute("SELECT holder FROM epochs WHERE epoch=?", (epoch,)).fetchone()
        return row[0] if row else None

    def last_epoch(self):
        """The newest epoch this region has ever learned of, with its holder."""
        return self.db.execute("SELECT epoch,holder FROM epochs ORDER BY epoch DESC LIMIT 1").fetchone() or (0, None)

    def make_event(self, epoch, tenant, idem, fingerprint, status, response, changes, blobs, traceparent):
        pos, previous = self.head()
        record = {"epoch": str(epoch), "pos": pos + 1, "prev": previous, "tenant": tenant, "idem": idem,
                  "fingerprint": fingerprint, "status": status, "response": response, "changes": changes,
                  "blobs": sorted(set(blobs)), "nonce": uuid.uuid4().hex}
        return {**record, "id": digest(encoded(record)), "traceparent": traceparent}

    def verify_next(self, event, prev_pos, prev):
        if event["pos"] != prev_pos + 1 or event["prev"] != prev:
            raise APIError("DIVERGED", position=prev_pos, head=prev)
        if event["id"] != digest(encoded({k: v for k, v in event.items()
                                         if k not in ("id", "traceparent", "blob_set_sha256")})):
            raise APIError("BAD_BATCH")

    def require_batch_blobs(self, events, supplied=()):
        """Check the batch prefix and report its missing content in one reply."""
        durable_pos, head = self.head()
        pos = durable_pos
        pending = {}
        missing = {}
        for event in events:
            next_pos = event["pos"]
            matching = self.at(next_pos) if next_pos <= durable_pos else pending.get(next_pos)
            if matching is not None and matching == event["id"]:
                continue
            self.verify_next(event, pos, head)
            for sha in event["blobs"]:
                if sha not in supplied and sha not in missing and not self.blob(sha).is_file():
                    missing[sha] = None
            pos, head = next_pos, event["id"]
            pending[pos] = head
        if missing:
            raise APIError("BLOB_MISSING", missing=list(missing))

    def append(self, event):
        pos = event["pos"]
        existing = self.at(pos)
        if existing is not None and existing == event["id"]:
            return False
        self.verify_next(event, *self.head())
        missing = [sha for sha in event["blobs"] if not self.blob(sha).is_file()]
        if missing:
            raise APIError("BLOB_MISSING", missing=missing)
        self.db.execute("INSERT INTO events VALUES (?,?,?,?,?,?)",
                        (pos, event["id"], encoded(event), event["tenant"], event["idem"], time.monotonic_ns()))
        for change in event["changes"]:
            value = change["value"]
            self.db.execute("INSERT INTO changes VALUES (?,?,?,?,?,?)", (
                event["tenant"], change["space"], change["key"], change["version"], pos,
                encoded(value) if value is not None else None))
        return True

    def replay(self, tenant, idem, fingerprint):
        """Check idempotency while the journal lock is held."""
        if idem is None:
            return None
        row = self.db.execute("SELECT content FROM events WHERE tenant=? AND idem=?", (tenant, idem)).fetchone()
        record = json.loads(row[0]) if row else (
            self.alias_receipts.idem(tenant, idem) if self.alias_receipts is not None else None)
        if record is not None and record["fingerprint"] != fingerprint:
            raise APIError("CONFLICT")
        return record

    def commit(self, lease, tenant, idem, fingerprint, traceparent, prepare, expected_epoch=None):
        with self.mutation(lease, expected_epoch) as epoch:
            record = self.replay(tenant, idem, fingerprint)
            if record is not None:
                return record, True
            status, response, changes, blobs = prepare(epoch)
            event = self.make_event(epoch, tenant, idem, fingerprint, status, response, changes, blobs, traceparent)
            self.append(event)
            return event, False

    def truncate(self, common, expected):
        if self.at(common) != expected:
            raise APIError("DIVERGED", position=self.head()[0])
        # Preserve the old owner's acknowledged tail independently of local realtime.
        self.db.execute("INSERT OR IGNORE INTO orphans SELECT id,content FROM events WHERE pos>?", (common,))
        self.db.execute("DELETE FROM events WHERE pos>?", (common,))


def change(space, key, value):
    version = value.get("version_id") if isinstance(value, dict) else None
    return {"space": space, "key": key, "version": version or uuid.uuid4().hex, "value": value}
