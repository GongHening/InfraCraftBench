"""Juniper v2's durable tenant catalog, independent of the legacy local loader."""
import re
import sqlite3
import threading
from contextlib import contextmanager
from blobstore import BlobError
from syncer import validated_manifest

NAME = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,46}[a-z0-9])?")
VERSION = re.compile(r"[1-9][0-9]{0,5}")
DEVICE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,30}")
DEVICE_VERSION = re.compile(r"[A-Za-z0-9][A-Za-z0-9._]{0,30}")
DIGEST = re.compile(r"[0-9a-f]{64}")

SCHEMA = """
CREATE TABLE IF NOT EXISTS v2_adapters (
    tenant TEXT, name TEXT, latest INTEGER NOT NULL, pinned INTEGER,
    PRIMARY KEY (tenant, name)
);
CREATE TABLE IF NOT EXISTS v2_versions (
    tenant TEXT, name TEXT, version INTEGER, release TEXT NOT NULL UNIQUE,
    blob_prefix TEXT NOT NULL, manifest_sha256 TEXT NOT NULL, deleted INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant, name, version)
);
"""


class Problem(Exception):
    def __init__(self, status, code):
        super().__init__(code)
        self.status, self.code = status, code


def valid_version(value):
    return type(value) is int and 1 <= value <= 999999


class Catalog:
    def __init__(self, path, legacy, blobs):
        self.db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.db.executescript(SCHEMA)
        self.lock = threading.Lock()
        self.blobs = blobs
        with self.transaction():
            for old in legacy:
                self.db.execute("INSERT OR IGNORE INTO v2_adapters VALUES ('acme', ?, ?, NULL)",
                                (old["name"], old["latest"]))
                for version in old["versions"]:
                    self.db.execute("INSERT OR IGNORE INTO v2_versions VALUES ('acme', ?, ?, ?, ?, ?, ?)",
                                    (old["name"], version["version"], version["release"], version["blob_prefix"],
                                     version["manifest_sha256"], version["deleted"]))

    @contextmanager
    def transaction(self, write=True):
        with self.lock:
            self.db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            try:
                yield
                self.db.execute("COMMIT")
            except BaseException:
                self.db.execute("ROLLBACK")
                raise

    def adapter(self, tenant, name):
        row = self.db.execute("SELECT latest, pinned FROM v2_adapters WHERE tenant=? AND name=?",
                              (tenant, name)).fetchone()
        if row is None:
            raise Problem(404, "adapter_not_found")
        versions = [dict(version=v, release=r, deleted=bool(d)) for v, r, d in self.db.execute(
            "SELECT version,release,deleted FROM v2_versions WHERE tenant=? AND name=? ORDER BY version", (tenant, name))]
        return dict(name=name, latest=row[0], pinned=row[1], versions=versions)

    def version(self, tenant, name, version):
        self.adapter(tenant, name)
        row = self.db.execute("SELECT release,deleted FROM v2_versions WHERE tenant=? AND name=? AND version=?",
                              (tenant, name, version)).fetchone()
        if row is None:
            raise Problem(404, "adapter_version_not_found")
        if row[1]:
            raise Problem(409, "adapter_version_deleted")
        return row[0]

    def publish(self, tenant, name, version, body):
        release, prefix, digest = (body.get(key) for key in ("release", "blob_prefix", "manifest_sha256"))
        if not isinstance(release, str) or not isinstance(digest, str):
            raise Problem(400, "invalid_request")
        device, _, device_version = release.rpartition("-")
        if (not DEVICE_ID.fullmatch(device) or not DEVICE_VERSION.fullmatch(device_version)
                or prefix != f"adapters/sim-7b-v1/{device}/{device_version}/"
                or not DIGEST.fullmatch(digest) or body.get("base_model") != "sim-7b-v1"):
            raise Problem(400, "invalid_request")
        existing = self.db.execute(
            "SELECT release,blob_prefix,manifest_sha256,deleted FROM v2_versions WHERE tenant=? AND name=? AND version=?",
            (tenant, name, version)).fetchone()
        if existing and existing[3]:
            raise Problem(409, "adapter_version_deleted")
        if existing and existing[:3] != (release, prefix, digest):
            raise Problem(409, "version_conflict")
        if existing is None:
            if self.db.execute("SELECT 1 FROM v2_versions WHERE release=?", (release,)).fetchone():
                raise Problem(409, "version_conflict")
            if self.blobs is None:
                raise Problem(503, "overloaded")
            try:
                validated_manifest(self.blobs, {"release":release, "blob_prefix":prefix, "manifest_sha256":digest})
            except (BlobError, OSError, ValueError, TypeError, AttributeError, KeyError) as error:
                raise Problem(400, "invalid_request") from error
            self.db.execute("INSERT OR IGNORE INTO v2_adapters VALUES (?, ?, ?, NULL)", (tenant, name, version))
            self.db.execute("INSERT INTO v2_versions VALUES (?, ?, ?, ?, ?, ?, 0)",
                            (tenant, name, version, release, prefix, digest))
        return (201 if existing is None else 200), dict(name=name, version=version, release=release, created=existing is None)

    def engine_inventory(self):
        with self.transaction(write=False):
            rows = self.db.execute("""
                SELECT v.tenant, v.name, v.version, v.release, v.deleted, a.pinned=v.version
                FROM v2_versions v JOIN v2_adapters a ON a.tenant=v.tenant AND a.name=v.name
                ORDER BY v.tenant, v.name, v.version
            """)
            return [dict(tenant=t, name=n, version=v, release=r, deleted=bool(d), pinned=bool(p))
                    for t, n, v, r, d, p in rows]

    def request(self, tenant, method, parts, body):
        with self.transaction(write=method != "GET"):
            if not parts and method == "GET":
                names = [name for (name,) in self.db.execute(
                    "SELECT name FROM v2_adapters WHERE tenant=? ORDER BY name", (tenant,))]
                return 200, {"object": "list", "data": [self.adapter(tenant, name) for name in names]}
            if not parts or not NAME.fullmatch(parts[0]):
                raise Problem(400, "invalid_adapter_ref")
            name = parts[0]
            tail = parts[1:]
            if not tail and method == "GET":
                return 200, self.adapter(tenant, name)
            if len(tail) == 3 and tail[0] == "versions" and tail[2] == "artifact" and method == "GET":
                if not VERSION.fullmatch(tail[1]):
                    raise Problem(400, "invalid_adapter_ref")
                version = int(tail[1])
                self.version(tenant, name, version)
                release, prefix, digest = self.db.execute(
                    "SELECT release,blob_prefix,manifest_sha256 FROM v2_versions WHERE tenant=? AND name=? AND version=?",
                    (tenant, name, version)).fetchone()
                return 200, dict(release=release, blob_prefix=prefix, manifest_sha256=digest)
            if len(tail) == 2 and tail[0] == "versions":
                if not VERSION.fullmatch(tail[1]):
                    raise Problem(400, "invalid_adapter_ref")
                version = int(tail[1])
                if method == "PUT":
                    return self.publish(tenant, name, version, body)
                if method == "DELETE":
                    item = self.adapter(tenant, name)
                    existing = next((v for v in item["versions"] if v["version"] == version), None)
                    if existing is None:
                        raise Problem(404, "adapter_version_not_found")
                    if item["latest"] == version:
                        raise Problem(409, "alias_target")
                    self.db.execute("UPDATE v2_versions SET deleted=1 WHERE tenant=? AND name=? AND version=?",
                                    (tenant, name, version))
                    self.db.execute("UPDATE v2_adapters SET pinned=NULL WHERE tenant=? AND name=? AND pinned=?",
                                    (tenant, name, version))
                    return 200, dict(name=name, version=version, deleted=True, already_deleted=existing["deleted"])
            if tail == ["aliases", "latest"] and method == "PUT":
                version = body.get("version")
                expected = body.get("expected_version")
                if not valid_version(version) or ("expected_version" in body and not valid_version(expected)):
                    raise Problem(400, "invalid_request")
                current = self.adapter(tenant, name)["latest"]
                if expected is not None and current != expected:
                    raise Problem(409, "version_conflict")
                self.version(tenant, name, version)
                self.db.execute("UPDATE v2_adapters SET latest=? WHERE tenant=? AND name=?", (version, tenant, name))
                return 200, dict(alias="latest",version=version,previous=current)
            if tail == ["pin"]:
                item = self.adapter(tenant, name)
                if method == "DELETE":
                    self.db.execute("UPDATE v2_adapters SET pinned=NULL WHERE tenant=? AND name=?", (tenant, name))
                    return 200, dict(name=name, pinned=False)
                if method == "PUT":
                    version = body.get("version")
                    if not valid_version(version):
                        raise Problem(400, "invalid_request")
                    self.version(tenant, name, version)
                    count, = self.db.execute(
                        "SELECT COUNT(*) FROM v2_adapters WHERE tenant=? AND name<>? AND pinned IS NOT NULL",
                        (tenant, name)).fetchone()
                    if count >= 2:
                        raise Problem(409, "pin_quota")
                    self.db.execute("UPDATE v2_adapters SET pinned=? WHERE tenant=? AND name=?", (version, tenant, name))
                    return 200, dict(name=name, version=version, pinned=True)
            raise Problem(404, "adapter_not_found")
