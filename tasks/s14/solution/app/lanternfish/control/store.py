# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""SQLite persistence of tenants, API keys and the platform prompt library.

All threads share one connection. Every access holds the lock, so a reader never sees a part of a change.
"""
import contextlib
import functools
import hashlib
import json
import secrets
import sqlite3
import threading
import time

SCHEMA = """
CREATE TABLE IF NOT EXISTS tenants (
    tenant_id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    prices TEXT NOT NULL,
    quota_blocks INTEGER NOT NULL,
    shared_opt_in INTEGER NOT NULL DEFAULT 0,
    created_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS api_keys (
    key_id TEXT PRIMARY KEY,
    key_sha256 TEXT NOT NULL UNIQUE,
    tenant_id INTEGER NOT NULL REFERENCES tenants(tenant_id),
    status TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    revoked_ms INTEGER
);
CREATE TABLE IF NOT EXISTS prompts (
    prompt_id TEXT PRIMARY KEY,
    version INTEGER NOT NULL,
    text TEXT NOT NULL,
    status TEXT NOT NULL,
    published_ms INTEGER NOT NULL,
    unpublished_ms INTEGER
);
CREATE TABLE IF NOT EXISTS changes (
    version INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL,
    subject TEXT NOT NULL,
    at_ms INTEGER NOT NULL
);
"""

PRICE_FIELDS = ("input", "cached", "shared_cached", "output")


class Conflict(Exception):
    """The request conflicts with existing state."""


class SharedCapacityExceeded(Conflict):
    """The published prompts would need more blocks than the shared capacity."""


class NotFound(Exception):
    """The addressed object does not exist."""


def now_ms():
    return int(time.time() * 1000)


def key_hash(key):
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def check_prices(prices):
    if not isinstance(prices, dict) or set(prices) != set(PRICE_FIELDS):
        raise ValueError("prices_nano needs exactly " + ", ".join(PRICE_FIELDS))
    for name in PRICE_FIELDS:
        value = prices[name]
        if type(value) is not int or value < 0:
            raise ValueError("price %s must be a non-negative integer" % name)
    return prices


def encode_prices(prices):
    return json.dumps(check_prices(prices), sort_keys=True)


def encode_quota(value):
    if type(value) is not int or not 0 <= value < 2 ** 63:
        raise ValueError("cache_quota_blocks must be a non-negative signed 64-bit integer")
    return value


def encode_opt_in(value):
    if type(value) is not bool:
        raise ValueError("shared_opt_in must be a boolean")
    return int(value)


# The tenant fields of the admin API with their columns and the stored form of a value.
TENANT_FIELDS = {
    "name": ("name", str),
    "prices_nano": ("prices", encode_prices),
    "cache_quota_blocks": ("quota_blocks", encode_quota),
    "shared_opt_in": ("shared_opt_in", encode_opt_in),
}


def tenant_columns(fields):
    if not fields.keys() <= TENANT_FIELDS.keys():
        raise ValueError("unsupported tenant fields: " + ", ".join(sorted(fields.keys() - TENANT_FIELDS.keys())))
    return {column: encode(fields[name]) for name, (column, encode) in TENANT_FIELDS.items() if name in fields}


def check_tenant_id(value):
    if type(value) is str and value.lstrip("-").isdigit():
        value = int(value)
    if type(value) is not int or not 0 < value < 2 ** 63:
        raise ValueError("tenant_id must be a positive signed 64-bit integer")
    return value


class Store:
    def __init__(self, path, *, shared_capacity=None, measure_blocks=None):
        if shared_capacity is not None and (type(shared_capacity) is not int or shared_capacity < 0
                                            or measure_blocks is None):
            raise ValueError("shared capacity requires a non-negative integer and a tokenizer")
        self.shared_capacity = shared_capacity
        self.full_blocks = functools.lru_cache(maxsize=256)(measure_blocks or (lambda text: 0))
        self.lock = threading.Lock()
        self.db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript(SCHEMA)

    @contextlib.contextmanager
    def transaction(self):
        with self.lock:
            self.db.execute("BEGIN IMMEDIATE")
            try:
                yield self.db
            except BaseException:
                self.db.execute("ROLLBACK")
                raise
            self.db.execute("COMMIT")

    def _change(self, db, kind, subject):
        db.execute("INSERT INTO changes(kind, subject, at_ms) VALUES (?, ?, ?)", (kind, str(subject), now_ms()))

    # Tenants -----------------------------------------------------------------------------------

    def _tenant_row(self, row):
        return {"tenant_id": row["tenant_id"], "name": row["name"], "prices_nano": json.loads(row["prices"]),
                "cache_quota_blocks": row["quota_blocks"], "shared_opt_in": bool(row["shared_opt_in"]),
                "created_ms": row["created_ms"]}

    def _tenant(self, db, tenant_id):
        row = db.execute("SELECT * FROM tenants WHERE tenant_id = ?", (tenant_id,)).fetchone()
        if row is None:
            raise NotFound("tenant")
        return self._tenant_row(row)

    def create_tenant(self, tenant_id, name, prices, quota_blocks, shared_opt_in):
        tenant_id = check_tenant_id(tenant_id)
        values = {"tenant_id": tenant_id, "created_ms": now_ms(),
                  **tenant_columns({"name": name, "prices_nano": prices, "cache_quota_blocks": quota_blocks,
                                    "shared_opt_in": shared_opt_in})}
        with self.transaction() as db:
            if db.execute("SELECT 1 FROM tenants WHERE tenant_id = ?", (tenant_id,)).fetchone():
                raise Conflict("tenant exists")
            db.execute(f"INSERT INTO tenants({', '.join(values)}) VALUES ({', '.join('?' * len(values))})",
                       tuple(values.values()))
            self._change(db, "tenant", tenant_id)
            return self._tenant(db, tenant_id)

    def update_tenant(self, tenant_id, fields):
        tenant_id = check_tenant_id(tenant_id)
        values = tenant_columns(fields)
        with self.transaction() as db:
            current = self._tenant(db, tenant_id)
            if not values:
                return current
            db.execute(f"UPDATE tenants SET {', '.join(column + ' = ?' for column in values)} WHERE tenant_id = ?",
                       (*values.values(), tenant_id))
            self._change(db, "tenant", tenant_id)
            return self._tenant(db, tenant_id)

    def tenants(self):
        with self.lock:
            return [self._tenant_row(row) for row in self.db.execute("SELECT * FROM tenants ORDER BY tenant_id")]

    # Keys ----------------------------------------------------------------------------------------

    def issue_key(self, tenant_id, key=None, key_id=None):
        tenant_id = check_tenant_id(tenant_id)
        key = key or "lf-" + secrets.token_hex(24)
        key_id = key_id or "k-" + secrets.token_hex(6)
        digest = key_hash(key)
        with self.transaction() as db:
            self._tenant(db, tenant_id)
            if db.execute("SELECT 1 FROM api_keys WHERE key_id = ? OR key_sha256 = ?", (key_id, digest)).fetchone():
                raise Conflict("key exists")
            db.execute("INSERT INTO api_keys VALUES (?, ?, ?, 'active', ?, NULL)",
                       (key_id, digest, tenant_id, now_ms()))
            self._change(db, "key", key_id)
        return {"key_id": key_id, "key": key, "tenant_id": tenant_id}

    def revoke_key(self, key_id):
        with self.transaction() as db:
            row = db.execute("SELECT status, revoked_ms FROM api_keys WHERE key_id = ?", (key_id,)).fetchone()
            if row is None:
                raise NotFound("key")
            revoked = row["revoked_ms"]
            if row["status"] != "revoked":
                revoked = now_ms()
                db.execute("UPDATE api_keys SET status = 'revoked', revoked_ms = ? WHERE key_id = ?", (revoked, key_id))
                self._change(db, "key", key_id)
        return {"key_id": key_id, "status": "revoked", "revoked_ms": revoked}

    def keys(self, tenant_id=None):
        query = "SELECT key_id, tenant_id, status, created_ms, revoked_ms FROM api_keys"
        args = ()
        if tenant_id is not None:
            query += " WHERE tenant_id = ?"
            args = (check_tenant_id(tenant_id),)
        with self.lock:
            return [dict(row) for row in self.db.execute(query + " ORDER BY created_ms, key_id", args)]

    def key_record(self, digest):
        with self.lock:
            row = self.db.execute(
                "SELECT k.key_id, k.tenant_id, k.status, t.name, t.shared_opt_in, t.prices FROM api_keys k "
                "JOIN tenants t ON t.tenant_id = k.tenant_id WHERE k.key_sha256 = ?", (digest,)).fetchone()
        if row is None:
            raise NotFound("key")
        return {"key_id": row["key_id"], "tenant_id": row["tenant_id"], "tenant_name": row["name"],
                "status": row["status"], "shared_opt_in": bool(row["shared_opt_in"]),
                "prices_nano": json.loads(row["prices"])}

    # Prompts -------------------------------------------------------------------------------------

    def publish(self, prompt_id, text):
        blocks = self.full_blocks(text)
        with self.transaction() as db:
            if self.shared_capacity is not None:
                rows = db.execute("SELECT text FROM prompts WHERE status = 'published' AND prompt_id != ?",
                                  (prompt_id,))
                current = sum(self.full_blocks(row["text"]) for row in rows)
                if current + blocks > self.shared_capacity:
                    raise SharedCapacityExceeded("published prompts exceed configured shared capacity")
            row = db.execute("SELECT version FROM prompts WHERE prompt_id = ?", (prompt_id,)).fetchone()
            version = 1 if row is None else row["version"] + 1
            published = now_ms()
            db.execute("INSERT INTO prompts VALUES (?, ?, ?, 'published', ?, NULL) "
                       "ON CONFLICT(prompt_id) DO UPDATE SET version = excluded.version, text = excluded.text, "
                       "status = 'published', published_ms = excluded.published_ms, unpublished_ms = NULL",
                       (prompt_id, version, text, published))
            self._change(db, "prompt", prompt_id)
        return {"prompt_id": prompt_id, "version": version, "published_ms": published, "full_blocks": blocks}, row is None

    def unpublish(self, prompt_id):
        with self.transaction() as db:
            row = db.execute("SELECT version, status FROM prompts WHERE prompt_id = ?", (prompt_id,)).fetchone()
            if row is None or row["status"] != "published":
                raise NotFound("prompt")
            stamp = now_ms()
            db.execute("UPDATE prompts SET status = 'unpublished', unpublished_ms = ? WHERE prompt_id = ?", (stamp, prompt_id))
            self._change(db, "prompt", prompt_id)
        return {"prompt_id": prompt_id, "version": row["version"], "unpublished_ms": stamp}

    def _published(self):
        return self.db.execute("SELECT * FROM prompts WHERE status = 'published' ORDER BY prompt_id").fetchall()

    def prompt(self, prompt_id):
        with self.lock:
            row = self.db.execute("SELECT * FROM prompts WHERE prompt_id = ?", (prompt_id,)).fetchone()
        if row is None:
            raise NotFound("prompt")
        return {"prompt_id": row["prompt_id"], "version": row["version"], "text": row["text"],
                "status": row["status"], "published_ms": row["published_ms"]}

    def prompts(self):
        with self.lock:
            rows = self._published()
        return [{"prompt_id": row["prompt_id"], "version": row["version"], "published_ms": row["published_ms"],
                 "full_blocks": self.full_blocks(row["text"])} for row in rows]

    # Engines -------------------------------------------------------------------------------------

    def engine_policy(self):
        """What every engine enforces: the published prompts and the quota of each tenant, read as one state."""
        with self.lock:
            prompts = self._published()
            quotas = self.db.execute("SELECT tenant_id, quota_blocks FROM tenants ORDER BY tenant_id").fetchall()
        return {"prompts": [{key: row[key] for key in ("prompt_id", "version", "text")} for row in prompts],
                "quotas": {str(row["tenant_id"]): row["quota_blocks"] for row in quotas}}

    # Change feed ---------------------------------------------------------------------------------

    def _head(self):
        return self.db.execute("SELECT COALESCE(MAX(version), 0) FROM changes").fetchone()[0]

    def changes(self, since, limit=1000):
        with self.lock:
            rows = self.db.execute("SELECT version, kind, subject, at_ms FROM changes WHERE version > ? "
                                   "ORDER BY version LIMIT ?", (since, limit)).fetchall()
            return {"version": self._head(), "changes": [dict(row) for row in rows]}

    def counts(self):
        with self.lock:
            keys = dict(self.db.execute("SELECT status, COUNT(*) FROM api_keys GROUP BY status").fetchall())
            return keys, len(self._published()), self._head()
