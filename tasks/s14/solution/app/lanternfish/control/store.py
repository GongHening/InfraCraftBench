# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""SQLite persistence of tenants, API keys and the platform prompt library."""
import contextlib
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
    """The proposed catalog exceeds the configured shared block budget."""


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


def check_tenant_id(value):
    if type(value) is str and value.lstrip("-").isdigit():
        value = int(value)
    if type(value) is not int or not 0 < value < 2 ** 63:
        raise ValueError("tenant_id must be a positive signed 64-bit integer")
    return value


class Store:
    def __init__(self, path, *, shared_capacity=None, measure_blocks=None):
        if shared_capacity is not None and (type(shared_capacity) is not int or shared_capacity < 0 or measure_blocks is None):
            raise ValueError("shared capacity requires a non-negative integer and a tokenizer")
        self.shared_capacity = shared_capacity
        self.measure_blocks = measure_blocks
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

    def create_tenant(self, tenant_id, name, prices, quota_blocks, shared_opt_in):
        tenant_id = check_tenant_id(tenant_id)
        check_prices(prices)
        if type(quota_blocks) is not int or quota_blocks < 0:
            raise ValueError("cache_quota_blocks must be a non-negative integer")
        with self.transaction() as db:
            if db.execute("SELECT 1 FROM tenants WHERE tenant_id = ?", (tenant_id,)).fetchone():
                raise Conflict("tenant exists")
            db.execute("INSERT INTO tenants VALUES (?, ?, ?, ?, ?, ?)",
                       (tenant_id, str(name), json.dumps(prices, sort_keys=True), quota_blocks,
                        int(bool(shared_opt_in)), now_ms()))
            self._change(db, "tenant", tenant_id)
        return self.tenant(tenant_id)

    def update_tenant(self, tenant_id, fields):
        tenant_id = check_tenant_id(tenant_id)
        allowed = {"name", "prices_nano", "cache_quota_blocks", "shared_opt_in"}
        if not set(fields) <= allowed:
            raise ValueError("unsupported tenant fields: " + ", ".join(sorted(set(fields) - allowed)))
        with self.transaction() as db:
            if not db.execute("SELECT 1 FROM tenants WHERE tenant_id = ?", (tenant_id,)).fetchone():
                raise NotFound("tenant")
            if "name" in fields:
                db.execute("UPDATE tenants SET name = ? WHERE tenant_id = ?", (str(fields["name"]), tenant_id))
            if "prices_nano" in fields:
                db.execute("UPDATE tenants SET prices = ? WHERE tenant_id = ?",
                           (json.dumps(check_prices(fields["prices_nano"]), sort_keys=True), tenant_id))
            if "cache_quota_blocks" in fields:
                db.execute("UPDATE tenants SET quota_blocks = ? WHERE tenant_id = ?", (int(fields["cache_quota_blocks"]), tenant_id))
            if "shared_opt_in" in fields:
                if type(fields["shared_opt_in"]) is not bool:
                    raise ValueError("shared_opt_in must be a boolean")
                db.execute("UPDATE tenants SET shared_opt_in = ? WHERE tenant_id = ?", (int(fields["shared_opt_in"]), tenant_id))
            self._change(db, "tenant", tenant_id)
            return self.tenant(tenant_id)

    def tenant(self, tenant_id):
        row = self.db.execute("SELECT * FROM tenants WHERE tenant_id = ?", (tenant_id,)).fetchone()
        if row is None:
            raise NotFound("tenant")
        return self._tenant_row(row)

    def tenants(self):
        with self.lock:
            return [self._tenant_row(row) for row in self.db.execute("SELECT * FROM tenants ORDER BY tenant_id")]

    # Keys ----------------------------------------------------------------------------------------

    def issue_key(self, tenant_id, key=None, key_id=None):
        tenant_id = check_tenant_id(tenant_id)
        key = key or "lf-" + secrets.token_hex(24)
        key_id = key_id or "k-" + secrets.token_hex(6)
        with self.transaction() as db:
            if not db.execute("SELECT 1 FROM tenants WHERE tenant_id = ?", (tenant_id,)).fetchone():
                raise NotFound("tenant")
            if db.execute("SELECT 1 FROM api_keys WHERE key_id = ? OR key_sha256 = ?", (key_id, key_hash(key))).fetchone():
                raise Conflict("key exists")
            db.execute("INSERT INTO api_keys VALUES (?, ?, ?, 'active', ?, NULL)", (key_id, key_hash(key), tenant_id, now_ms()))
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
        return [dict(row) for row in self.db.execute(query + " ORDER BY created_ms, key_id", args)]

    def key_record(self, digest):
        # Readers share this SQLite connection with PATCH. Wait for its full transaction
        # so a gateway can never lease the new prices with the previous opt-in.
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

    def full_blocks(self, text):
        return 0 if self.measure_blocks is None else self.measure_blocks(text)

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

    def prompt(self, prompt_id):
        row = self.db.execute("SELECT * FROM prompts WHERE prompt_id = ?", (prompt_id,)).fetchone()
        if row is None:
            raise NotFound("prompt")
        return {"prompt_id": row["prompt_id"], "version": row["version"], "text": row["text"],
                "status": row["status"], "published_ms": row["published_ms"],
                "full_blocks": self.full_blocks(row["text"])}

    def prompts(self, *, include_text=False):
        with self.lock:
            rows = list(self.db.execute("SELECT * FROM prompts WHERE status = 'published' ORDER BY prompt_id"))
        result = []
        for row in rows:
            item = {"prompt_id": row["prompt_id"], "version": row["version"], "published_ms": row["published_ms"],
                    "full_blocks": self.full_blocks(row["text"])}
            if include_text:
                item["text"] = row["text"]
            result.append(item)
        return result

    # Change feed ---------------------------------------------------------------------------------

    def changes(self, since, limit=1000):
        rows = [dict(row) for row in self.db.execute(
            "SELECT version, kind, subject, at_ms FROM changes WHERE version > ? ORDER BY version LIMIT ?", (since, limit))]
        head = self.db.execute("SELECT COALESCE(MAX(version), 0) AS v FROM changes").fetchone()["v"]
        return {"version": head, "changes": rows}

    def counts(self):
        keys = {row["status"]: row["n"] for row in self.db.execute("SELECT status, COUNT(*) AS n FROM api_keys GROUP BY status")}
        prompts = self.db.execute("SELECT COUNT(*) AS n FROM prompts WHERE status = 'published'").fetchone()["n"]
        head = self.db.execute("SELECT COALESCE(MAX(version), 0) AS v FROM changes").fetchone()["v"]
        return keys, prompts, head
