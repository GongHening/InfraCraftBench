# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The durable tenant catalog: adapters, their immutable versions, the `latest` alias and the pins.

The catalog revision changes with every deletion and every change of a pin. Those are the changes that the engines
follow (leases.py).
"""
import re
import sqlite3
import threading
from contextlib import contextmanager

from blobstore import BlobError, BlobMissing
from syncer import validated_manifest

NAME = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,46}[a-z0-9])?")
VERSION = re.compile(r"[1-9][0-9]{0,5}")
DEVICE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,30}")
DEVICE_VERSION = re.compile(r"[A-Za-z0-9][A-Za-z0-9._]{0,30}")
DIGEST = re.compile(r"[0-9a-f]{64}")

SCHEMA = """
CREATE TABLE IF NOT EXISTS v2_adapters (
    tenant TEXT, name TEXT, latest INTEGER NOT NULL, pinned INTEGER, pin_node TEXT,
    PRIMARY KEY (tenant, name)
);
CREATE TABLE IF NOT EXISTS v2_versions (
    tenant TEXT, name TEXT, version INTEGER, release TEXT NOT NULL UNIQUE,
    blob_prefix TEXT NOT NULL, manifest_sha256 TEXT NOT NULL, deleted INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant, name, version)
);
CREATE TABLE IF NOT EXISTS v2_state (revision INTEGER NOT NULL);
"""


class Problem(Exception):
    def __init__(self, status, code):
        super().__init__(code)
        self.status, self.code = status, code


def valid_version(value):
    return type(value) is int and 1 <= value <= 999999


def artifact_of(body):
    """(release, blob_prefix, manifest_sha256) of a publication."""
    release, prefix, digest = (body.get(key) for key in ("release", "blob_prefix", "manifest_sha256"))
    if not isinstance(release, str) or not isinstance(digest, str):
        raise Problem(400, "invalid_request")
    device, _, device_version = release.rpartition("-")
    if (not DEVICE_ID.fullmatch(device) or not DEVICE_VERSION.fullmatch(device_version)
            or prefix != f"adapters/sim-7b-v1/{device}/{device_version}/"
            or not DIGEST.fullmatch(digest) or body.get("base_model") != "sim-7b-v1"):
        raise Problem(400, "invalid_request")
    return release, prefix, digest


class Catalog:
    def __init__(self, path, legacy, blobs, nodes):
        """`legacy` are the adapters to take over for acme; `nodes()` lists the nodes that can take a pin."""
        self.db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        # With a write-ahead log a commit is one fsync, and FULL makes sure that it is one.
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript(SCHEMA)
        self.lock = threading.Lock()
        self.blobs, self.nodes = blobs, nodes
        with self.transaction():
            if self.db.execute("SELECT 1 FROM v2_state").fetchone() is None:
                self.db.execute("INSERT INTO v2_state VALUES (1)")
            for old in legacy:
                self.db.execute("INSERT OR IGNORE INTO v2_adapters VALUES ('acme', ?, ?, NULL, NULL)",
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

    def revision(self):
        with self.transaction(write=False):
            return self._revision()

    def _revision(self):
        return self.db.execute("SELECT revision FROM v2_state").fetchone()[0]

    def _advance(self):
        """The engines have to apply what this transaction changes."""
        self.db.execute("UPDATE v2_state SET revision=revision+1")

    def adapter(self, tenant, name):
        row = self.db.execute("SELECT latest, pinned FROM v2_adapters WHERE tenant=? AND name=?",
                              (tenant, name)).fetchone()
        if row is None:
            raise Problem(404, "adapter_not_found")
        versions = [dict(version=v, release=r, deleted=bool(d)) for v, r, d in self.db.execute(
            "SELECT version,release,deleted FROM v2_versions WHERE tenant=? AND name=? ORDER BY version",
            (tenant, name))]
        return dict(name=name, latest=row[0], pinned=row[1], versions=versions)

    def artifact(self, tenant, name, version):
        """The artifact of a version that exists and is not deleted."""
        self.adapter(tenant, name)
        row = self.db.execute("SELECT release,blob_prefix,manifest_sha256,deleted FROM v2_versions"
                              " WHERE tenant=? AND name=? AND version=?", (tenant, name, version)).fetchone()
        if row is None:
            raise Problem(404, "adapter_version_not_found")
        if row[3]:
            raise Problem(409, "adapter_version_deleted")
        return dict(release=row[0], blob_prefix=row[1], manifest_sha256=row[2])

    def _is_published(self, tenant, name, version, artifact):
        """Whether the version exists with this very artifact. Any other use of the number or the artifact conflicts."""
        row = self.db.execute("SELECT release,blob_prefix,manifest_sha256,deleted FROM v2_versions"
                              " WHERE tenant=? AND name=? AND version=?", (tenant, name, version)).fetchone()
        if row is None:
            if self.db.execute("SELECT 1 FROM v2_versions WHERE release=?", (artifact[0],)).fetchone():
                raise Problem(409, "version_conflict")
            return False
        if row[3]:
            raise Problem(409, "adapter_version_deleted")
        if row[:3] != artifact:
            raise Problem(409, "version_conflict")
        return True

    def _validate(self, artifact):
        try:
            validated_manifest(self.blobs, dict(zip(("release", "blob_prefix", "manifest_sha256"), artifact)))
        except (BlobMissing, ValueError, TypeError, AttributeError, KeyError) as error:
            raise Problem(400, "invalid_request") from error
        except (BlobError, OSError) as error:
            raise Problem(503, "overloaded") from error

    def publish(self, tenant, name, version, body):
        artifact = artifact_of(body)
        with self.transaction(write=False):
            known = self._is_published(tenant, name, version, artifact)
        if not known:
            # The BlobStore can be slow. No other request waits for it.
            self._validate(artifact)
            with self.transaction():
                known = self._is_published(tenant, name, version, artifact)
                if not known:
                    self.db.execute("INSERT OR IGNORE INTO v2_adapters VALUES (?, ?, ?, NULL, NULL)",
                                    (tenant, name, version))
                    self.db.execute("INSERT INTO v2_versions VALUES (?, ?, ?, ?, ?, ?, 0)",
                                    (tenant, name, version, *artifact))
        return (200 if known else 201), dict(name=name, version=version, release=artifact[0], created=not known)

    def _pin_home(self, nodes):
        """The node with the fewest pins, the first of equals. The pin stays there until the node is lost."""
        pins = dict(self.db.execute(
            "SELECT pin_node, COUNT(*) FROM v2_adapters WHERE pin_node IS NOT NULL GROUP BY pin_node"))
        return min(nodes, key=lambda node: pins.get(node, 0), default=None)

    def move_pins(self):
        """Give the pins whose node is lost to another one. Returns whether the engines have to follow a change."""
        nodes = self.nodes()
        with self.transaction():
            pins = self.db.execute("SELECT tenant,name,pin_node FROM v2_adapters WHERE pinned IS NOT NULL"
                                   " ORDER BY tenant,name").fetchall()
            homeless = [(tenant, name) for tenant, name, node in pins if node not in nodes]
            if not homeless or not nodes:
                return False
            for tenant, name in homeless:
                self.db.execute("UPDATE v2_adapters SET pin_node=? WHERE tenant=? AND name=?",
                                (self._pin_home(nodes), tenant, name))
            self._advance()
            return True

    def engine_inventory(self):
        """(revision, rows): what the engines need to know of every version."""
        with self.transaction(write=False):
            rows = self.db.execute("""
                SELECT v.tenant, v.name, v.version, v.release, v.deleted, a.pinned=v.version, a.pin_node
                FROM v2_versions v JOIN v2_adapters a ON a.tenant=v.tenant AND a.name=v.name
                ORDER BY v.tenant, v.name, v.version
            """)
            return self._revision(), [dict(tenant=t, name=n, version=v, release=r, deleted=bool(d), pinned=bool(p),
                                           pin_node=node if p else None) for t, n, v, r, d, p, node in rows.fetchall()]

    def request(self, tenant, method, parts, body):
        """Answer a catalog route with (status, body)."""
        if parts and not NAME.fullmatch(parts[0]) or not parts and method != "GET":
            raise Problem(400, "invalid_adapter_ref")
        name, tail = (parts[0], parts[1:]) if parts else (None, [])
        version = None
        if len(tail) in (2, 3) and tail[0] == "versions":
            if not VERSION.fullmatch(tail[1]):
                raise Problem(400, "invalid_adapter_ref")
            version = int(tail[1])
            if method == "PUT" and len(tail) == 2:
                return self.publish(tenant, name, version, body)
        with self.transaction(write=method != "GET"):
            if not parts:
                names = [row[0] for row in self.db.execute(
                    "SELECT name FROM v2_adapters WHERE tenant=? ORDER BY name", (tenant,)).fetchall()]
                return 200, {"object": "list", "data": [self.adapter(tenant, name) for name in names]}
            if not tail and method == "GET":
                return 200, self.adapter(tenant, name)
            if version is not None and tail[2:] == ["artifact"] and method == "GET":
                return 200, self.artifact(tenant, name, version)
            if version is not None and len(tail) == 2 and method == "DELETE":
                return self._delete(tenant, name, version)
            if tail == ["aliases", "latest"] and method == "PUT":
                return self._move_latest(tenant, name, body)
            if tail == ["pin"] and method == "PUT":
                return self._pin(tenant, name, body)
            if tail == ["pin"] and method == "DELETE":
                return self._unpin(tenant, name)
            raise Problem(404, "adapter_not_found")

    def _delete(self, tenant, name, version):
        adapter = self.adapter(tenant, name)
        deleted = next((row["deleted"] for row in adapter["versions"] if row["version"] == version), None)
        if deleted is None:
            raise Problem(404, "adapter_version_not_found")
        if adapter["latest"] == version:
            raise Problem(409, "alias_target")
        if not deleted:
            self.db.execute("UPDATE v2_versions SET deleted=1 WHERE tenant=? AND name=? AND version=?",
                            (tenant, name, version))
            self.db.execute("UPDATE v2_adapters SET pinned=NULL, pin_node=NULL WHERE tenant=? AND name=? AND pinned=?",
                            (tenant, name, version))
            self._advance()
        return 200, dict(name=name, version=version, deleted=True, already_deleted=deleted)

    def _move_latest(self, tenant, name, body):
        version, expected = body.get("version"), body.get("expected_version")
        if not valid_version(version) or ("expected_version" in body and not valid_version(expected)):
            raise Problem(400, "invalid_request")
        current = self.adapter(tenant, name)["latest"]
        if expected is not None and current != expected:
            raise Problem(409, "version_conflict")
        self.artifact(tenant, name, version)
        self.db.execute("UPDATE v2_adapters SET latest=? WHERE tenant=? AND name=?", (version, tenant, name))
        return 200, dict(alias="latest", version=version, previous=current)

    def _pin(self, tenant, name, body):
        version = body.get("version")
        pinned = self.adapter(tenant, name)["pinned"]
        if not valid_version(version):
            raise Problem(400, "invalid_request")
        self.artifact(tenant, name, version)
        others, = self.db.execute("SELECT COUNT(*) FROM v2_adapters WHERE tenant=? AND name<>? AND pinned IS NOT NULL",
                                  (tenant, name)).fetchone()
        if others >= 2:
            raise Problem(409, "pin_quota")
        if pinned != version:
            self.db.execute("UPDATE v2_adapters SET pinned=?, pin_node=COALESCE(pin_node, ?) WHERE tenant=? AND name=?",
                            (version, self._pin_home(self.nodes()), tenant, name))
            self._advance()
        return 200, dict(name=name, version=version, pinned=True)

    def _unpin(self, tenant, name):
        if self.adapter(tenant, name)["pinned"] is not None:
            self.db.execute("UPDATE v2_adapters SET pinned=NULL, pin_node=NULL WHERE tenant=? AND name=?",
                            (tenant, name))
            self._advance()
        return 200, dict(name=name, pinned=False)
