# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""SQLite store of the adapter registry.

One row per adapter and one per adapter version. ``latest`` follows the newest published version.
Every change bumps the registry revision, which the router and the engines use to notice changes.
"""
import json
import sqlite3
import threading
import time

SCHEMA = """
CREATE TABLE IF NOT EXISTS adapters (
    name TEXT PRIMARY KEY,
    base_model TEXT NOT NULL,
    latest INTEGER,
    static INTEGER NOT NULL DEFAULT 0,
    created_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS versions (
    name TEXT NOT NULL,
    version INTEGER NOT NULL,
    release TEXT NOT NULL,
    blob_prefix TEXT NOT NULL,
    manifest_sha256 TEXT NOT NULL,
    deleted INTEGER NOT NULL DEFAULT 0,
    created_ms INTEGER NOT NULL,
    PRIMARY KEY (name, version)
);
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


def now_ms():
    return int(time.time() * 1000)


class NotFound(Exception):
    pass


class Store:
    def __init__(self, path):
        self._db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=NORMAL")
        self._db.executescript(SCHEMA)
        self._lock = threading.Lock()

    def _bump(self):
        row = self._db.execute("SELECT value FROM meta WHERE key='revision'").fetchone()
        revision = int(row[0]) + 1 if row else 1
        self._db.execute("INSERT OR REPLACE INTO meta(key, value) VALUES('revision', ?)", (str(revision),))
        return revision

    def revision(self):
        row = self._db.execute("SELECT value FROM meta WHERE key='revision'").fetchone()
        return int(row[0]) if row else 0

    def empty(self):
        return self._db.execute("SELECT COUNT(*) FROM adapters").fetchone()[0] == 0

    def publish(self, name, version, release, blob_prefix, manifest_sha256, base_model, static=False):
        """Registers (or re-registers) an adapter version and points latest at the newest one."""
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                if self._db.execute("SELECT 1 FROM adapters WHERE name=?", (name,)).fetchone() is None:
                    self._db.execute("INSERT INTO adapters(name, base_model, latest, static, created_ms) VALUES(?,?,?,?,?)",
                                     (name, base_model, None, int(static), now_ms()))
                self._db.execute(
                    "INSERT OR REPLACE INTO versions(name, version, release, blob_prefix, manifest_sha256, deleted, created_ms)"
                    " VALUES(?,?,?,?,?,0,?)", (name, version, release, blob_prefix, manifest_sha256, now_ms()))
                newest = self._db.execute("SELECT MAX(version) FROM versions WHERE name=? AND deleted=0", (name,)).fetchone()[0]
                self._db.execute("UPDATE adapters SET latest=? WHERE name=?", (newest, name))
                revision = self._bump()
                self._db.execute("COMMIT")
            except Exception:
                self._db.execute("ROLLBACK")
                raise
        return revision

    def set_latest(self, name, version):
        with self._lock:
            if self._db.execute("SELECT 1 FROM versions WHERE name=? AND version=?", (name, version)).fetchone() is None:
                raise NotFound("%s@%d" % (name, version))
            self._db.execute("BEGIN IMMEDIATE")
            self._db.execute("UPDATE adapters SET latest=? WHERE name=?", (version, name))
            revision = self._bump()
            self._db.execute("COMMIT")
        return revision

    def delete(self, name, version):
        with self._lock:
            if self._db.execute("SELECT 1 FROM versions WHERE name=? AND version=?", (name, version)).fetchone() is None:
                raise NotFound("%s@%d" % (name, version))
            self._db.execute("BEGIN IMMEDIATE")
            self._db.execute("UPDATE versions SET deleted=1 WHERE name=? AND version=?", (name, version))
            revision = self._bump()
            self._db.execute("COMMIT")
        return revision

    def adapter(self, name):
        row = self._db.execute("SELECT name, base_model, latest, static FROM adapters WHERE name=?", (name,)).fetchone()
        if row is None:
            raise NotFound(name)
        versions = [dict(version=v, release=r, blob_prefix=b, manifest_sha256=m, deleted=bool(d))
                    for v, r, b, m, d in self._db.execute(
                        "SELECT version, release, blob_prefix, manifest_sha256, deleted FROM versions WHERE name=? ORDER BY version",
                        (name,))]
        return dict(name=row[0], base_model=row[1], latest=row[2], static=bool(row[3]), versions=versions)

    def resolve(self, name):
        row = self._db.execute("SELECT latest FROM adapters WHERE name=?", (name,)).fetchone()
        if row is None or row[0] is None:
            raise NotFound(name)
        return row[0]

    def snapshot(self):
        names = [r[0] for r in self._db.execute("SELECT name FROM adapters ORDER BY name")]
        return dict(revision=self.revision(), adapters=[self.adapter(n) for n in names])

    def static_adapters(self):
        """Latest version of every adapter that engines load at start-up."""
        out = []
        for (name,) in self._db.execute("SELECT name FROM adapters WHERE static=1 ORDER BY name").fetchall():
            info = self.adapter(name)
            current = [v for v in info["versions"] if v["version"] == info["latest"]]
            if current:
                out.append(dict(name=name, version=info["latest"], **{k: current[0][k] for k in ("release", "blob_prefix", "manifest_sha256")}))
        return out

    def seed(self, path):
        """Loads the initial adapters of a fresh deployment."""
        with open(path, encoding="utf-8") as stream:
            entries = json.load(stream)
        for entry in entries:
            self.publish(entry["name"], entry["version"], entry["release"], entry["blob_prefix"],
                         entry.get("manifest_sha256", ""), entry["base_model"], static=entry.get("static", False))
