"""Encoding used by the independent wire client and the fixture ledger."""
import base64
import hashlib
import json


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def binary(data):
    return base64.b64encode(data).decode("ascii")


