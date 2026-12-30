# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Error codes, strict JSON, schema checks and file access shared by everything that reads or writes checkpoints."""
import hashlib
import json
import os
from pathlib import Path
import re

from .layout import BYTES

WINDOW = 8 * 1024 * 1024


class Invalid(ValueError):
    def __init__(self, code, detail):
        super().__init__(detail)
        self.code = code


def check(ok, code, detail):
    if not ok:
        raise Invalid(code, detail)


def integer(value, minimum=0):
    return type(value) is int and value >= minimum


def strict_json(data, code):
    def pairs(items):
        result = dict(items)
        check(len(result) == len(items), code, "duplicate JSON key")
        return result

    def constant(token):
        raise Invalid(code, "non-finite JSON number " + token)

    try:
        return json.loads(data.decode("utf-8"), object_pairs_hook=pairs, parse_constant=constant)
    except (UnicodeError, json.JSONDecodeError) as error:
        raise Invalid(code, str(error)) from error


def schema_valid(schema, obj):
    if "const" in schema:
        return type(obj) is type(schema["const"]) and obj == schema["const"]
    if "enum" in schema:
        return any(type(obj) is type(item) and obj == item for item in schema["enum"])
    kind = schema["type"]
    if kind == "object":
        return (type(obj) is dict and set(schema["required"]).issubset(obj)
                and obj.keys() <= schema["properties"].keys()
                and all(schema_valid(schema["properties"][k], v) for k, v in obj.items()))
    if kind == "array":
        return (type(obj) is list and schema["minItems"] <= len(obj) <= schema["maxItems"]
                and all(schema_valid(schema["items"], item) for item in obj))
    if kind == "string":
        return (isinstance(obj, str) and schema.get("minLength", 0) <= len(obj) <= schema.get("maxLength", len(obj))
                and re.fullmatch(schema.get("pattern", "(?s:.*)"), obj) is not None)
    if kind == "integer":
        return integer(obj, schema.get("minimum", 0)) and obj <= schema.get("maximum", obj)
    raise ValueError("unsupported schema type " + kind)


def check_schema(name, obj, code):
    schema = json.loads(Path(__file__).with_name(name + ".schema.json").read_bytes())
    check(schema_valid(schema, obj), code, name + " schema")


def manifest_at(directory):
    path = directory / "manifest.json"
    check(path.is_file() and not path.is_symlink(), "uncommitted", "manifest.json missing")
    obj = strict_json(path.read_bytes(), "invalid_manifest")
    check(isinstance(obj, dict), "invalid_manifest", "expected an object")
    return obj


def sha_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def read_block(stream, offset, code="shard_size_mismatch"):
    stream.seek(offset)
    data = stream.read(BYTES)
    check(len(data) == BYTES, code, str(stream.name))
    # Sequential scans must not leave an entire multi-shard checkpoint in the worker's page cache.
    boundary = (offset + BYTES) // WINDOW * WINDOW
    if boundary > offset and hasattr(os, "posix_fadvise"):
        os.posix_fadvise(stream.fileno(), boundary - WINDOW, WINDOW, os.POSIX_FADV_DONTNEED)
    return data


def sync_directory(path):
    """Make what was created, renamed or removed in a directory durable."""
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
