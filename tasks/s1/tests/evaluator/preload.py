"""The evaluator's own RocksDB driver and the v0 record schema."""
import base64
from ctypes import CDLL, POINTER, byref, c_char_p, c_int, c_size_t, c_ubyte, c_void_p, cast, string_at
from ctypes.util import find_library
import json

from traffic import binary, canonical, sha256


def bind(library, name, result, *args):
    method = getattr(library, "rocksdb_" + name)
    method.argtypes = args
    method.restype = result
    return method


class Rocks:
    def __init__(self, path, read_only):
        library = CDLL(find_library("rocksdb") or "librocksdb.so")
        self.free = bind(library, "free", None, c_void_p)
        self.close_db = bind(library, "close", None, c_void_p)
        self.options_destroy = bind(library, "options_destroy", None, c_void_p)
        self.readoptions_destroy = bind(library, "readoptions_destroy", None, c_void_p)
        self.writeoptions_destroy = bind(library, "writeoptions_destroy", None, c_void_p)
        self.batch_destroy = bind(library, "writebatch_destroy", None, c_void_p)
        self.options = bind(library, "options_create", c_void_p)()
        bind(library, "options_set_create_if_missing", None, c_void_p, c_ubyte)(self.options, not read_only)
        bind(library, "options_set_write_buffer_size", None, c_void_p, c_size_t)(self.options, 32 * 1024**2)
        self.read_options = bind(library, "readoptions_create", c_void_p)()
        bind(library, "readoptions_set_fill_cache", None, c_void_p, c_ubyte)(self.read_options, 0)
        self.write_options = bind(library, "writeoptions_create", c_void_p)()
        bind(library, "writeoptions_set_sync", None, c_void_p, c_ubyte)(self.write_options, 1)
        self.batch = bind(library, "writebatch_create", c_void_p)()
        self.put = bind(library, "writebatch_put", None, c_void_p, c_char_p, c_size_t, c_char_p, c_size_t)
        self.clear = bind(library, "writebatch_clear", None, c_void_p)
        self.get = bind(library, "get", c_void_p,
                        c_void_p, c_void_p, c_char_p, c_size_t, POINTER(c_size_t), POINTER(c_char_p))
        self.delete = bind(library, "delete", None, c_void_p, c_void_p, c_char_p, c_size_t, POINTER(c_char_p))
        self.write = bind(library, "write", None, c_void_p, c_void_p, c_void_p, POINTER(c_char_p))
        error = c_char_p()
        if read_only:
            open_db = bind(library, "open_for_read_only", c_void_p, c_void_p, c_char_p, c_ubyte, POINTER(c_char_p))
            self.db = open_db(self.options, bytes(path), 0, byref(error))
        else:
            open_db = bind(library, "open", c_void_p, c_void_p, c_char_p, POINTER(c_char_p))
            self.db = open_db(self.options, bytes(path), byref(error))
        self.check(error)
        if not self.db:
            raise OSError("RocksDB returned an empty handle")

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close_db(self.db)
        self.batch_destroy(self.batch)
        self.writeoptions_destroy(self.write_options)
        self.readoptions_destroy(self.read_options)
        self.options_destroy(self.options)

    def check(self, error):
        if error.value is not None:
            message = error.value.decode("utf-8", "replace")
            self.free(cast(error, c_void_p))
            raise OSError(message)

    def append(self, key, value):
        self.put(self.batch, key, len(key), value, len(value))

    def flush_batch(self):
        error = c_char_p()
        self.write(self.db, self.write_options, self.batch, byref(error))
        self.check(error)
        self.clear(self.batch)

    def remove(self, key):
        error = c_char_p()
        self.delete(self.db, self.write_options, key, len(key), byref(error))
        self.check(error)

    def read(self, key):
        size = c_size_t()
        error = c_char_p()
        value = self.get(self.db, self.read_options, key, len(key), byref(size), byref(error))
        self.check(error)
        if not value:
            return None
        try:
            return string_at(value, size.value)
        finally:
            self.free(value)


def shard(key):
    # v0 placement is pinned for the durable fixtures and for the relay shard.
    h = 14695981039346656037
    for byte in key:
        h = ((h ^ byte) * 1099511628211) & ((1 << 64) - 1)
    return h % 16


def placement(key):
    number = shard(key)
    return {f"d{(number + replica) % 5 + 1}" for replica in range(3)}


def records(fixture, seed, node, count):
    for index in range(count):
        key = ("kv/" + fixture.key(index).hex()).encode()
        if node not in placement(key):
            continue
        value = fixture.value(seed, index, 1)
        digest = sha256(value)
        record = {"key": key.decode(), "value": binary(value), "version": 1, "deleted": False,
                  "session_key": "", "digest": digest,
                  "response": {"status": "ok", "definite": True, "retryable": False, "version": "1"}}
        yield index, key, value, digest, canonical(record)


def snapshot(database, keys, include_missing=False, *, receipts=None):
    """Read a stopped or evaluator-snapshotted volume using independent RocksDB."""
    with Rocks(database, read_only=True) as db:
        for key in keys:
            raw = db.read(key.encode())
            if raw is None:
                if include_missing:
                    yield {"key":key,"status":"not-found","value_hash":None}
                continue
            row = json.loads(raw)
            data = base64.b64decode(row["value"], validate=True)
            version = row["version"]
            if row["key"] != key or type(version) is not int or version <= 0 or row["deleted"]:
                raise ValueError(f"invalid retained record {key}")
            observed = {"key":key,"value_hash":sha256(data),"version":str(version)}
            if receipts is not None:
                if row["deleted"] is not False:
                    raise ValueError(f"invalid ledger deletion flag {key}")
                observed.update(session_key=row["session_key"], digest=row["digest"], response=row["response"],
                                receipts={})
                for token in receipts[key]:
                    raw = db.read(token.encode())
                    if raw is None:
                        observed["receipts"][token] = None
                    else:
                        receipt = json.loads(raw)
                        observed["receipts"][token] = dict(digest=receipt["digest"], response=receipt["response"])
            if include_missing:
                observed["status"] = "ok"
            yield observed


