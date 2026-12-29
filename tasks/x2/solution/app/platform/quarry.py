"""Common wire and index operations used by the Quarry processes."""
import base64
import hashlib
import hmac
from http.client import HTTPConnection, HTTPException
import json
import os
from pathlib import Path
import re
import time
from urllib.parse import urlsplit


def compact(data):
    return json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def now_ms():
    return time.time_ns() // 1_000_000


class Error(Exception):
    def __init__(self, code, definite=True, after=None):
        self.code, self.definite, self.after = code, definite, after
        super().__init__(code)


def call(address, method, path, token, body=None, headers=None, timeout=10, *, quick_connect=False):
    url = urlsplit(address if "://" in address else "http://" + address)
    conn = HTTPConnection(url.hostname, url.port or 80, timeout=timeout)
    try:
        if quick_connect:
            deadline = time.monotonic() + timeout
            for attempt in range(3):
                conn.timeout = min(.10, max(.001, deadline - time.monotonic()))
                try:
                    conn.connect()
                    break
                except (TimeoutError, ConnectionRefusedError):
                    if attempt == 2 or time.monotonic() >= deadline:
                        raise
                    conn.close()
                    time.sleep(min(.005, max(0, deadline - time.monotonic())))
            conn.sock.settimeout(max(.001, deadline - time.monotonic()))
        conn.request(method, url.path.rstrip("/") + path, body=body,
                     headers={"Authorization": "Bearer " + token, "Content-Type": "application/json", **(headers or {})})
        response = conn.getresponse()
        return response.status, {k.lower():v for k,v in response.getheaders()}, response.read()
    finally:
        conn.close()


def internal(address, action, token, payload, timeout=10):
    status, headers, raw = call(address, "POST", "/" + action, token, compact(payload), timeout=timeout, quick_connect=True)
    value = json.loads(raw)
    if status != 200:
        err = value["error"]
        raise Error(err["code"], err["definite"], headers.get("retry-after-ms"))
    return value


def chunks(data, maximum, overlap):
    start, size = 0, len(data)
    while start < size:
        end = min(start + maximum, size)
        if end < size:
            low = start + maximum // 2
            # Search rightmost eligible END within the range, respecting separator priority.
            pair = data.rfind(b"\n\n", low - 1, end)
            if pair >= 0:
                end = pair + 2
            else:
                sentence = [data.rfind(bytes((mark, space)), low - 1, end) for mark in b".!?" for space in b" \n"]
                if max(sentence) >= 0:
                    end = max(sentence) + 2
                else:
                    space = max(data.rfind(bytes((c,)), low, end) for c in b" \r\n\t")
                    if space >= 0:
                        end = space + 1
                    else:
                        while data[end] & 0xC0 == 0x80:
                            end -= 1
        yield start, end
        if end == size:
            break
        start = max(start + 1, end - overlap)
        while start < end and data[start] & 0xC0 == 0x80:
            start += 1


def describe(doc, chunk):
    raw = doc["text"].encode("utf-8")
    spans = chunks(raw, chunk["max_bytes"], chunk["overlap_bytes"])
    return [{"chunk_id": f"{doc['doc_id']}~{doc['version']}~{i}", "ordinal": i, "start": a, "end": b}
            for i, (a, b) in enumerate(spans)]


def matches(collection, doc_id, labels, condition):
    return (("collections" not in condition or collection in condition["collections"]) and
            doc_id.startswith(condition.get("doc_id_prefix", "")) and
            all(labels.get(k) in (v if isinstance(v, list) else [v]) for k, v in condition.get("labels", {}).items()))


def shard_for(tenant, collection, doc_id, count):
    name = "\0".join((tenant, collection, doc_id)).encode()
    return int.from_bytes(hashlib.blake2b(name, digest_size=8).digest(), "big") % count


def session_token(secret, tenant, version, binary_version):
    value = compact([tenant, version])
    prefix = f"s{binary_version}."
    signature = hmac.digest(secret.encode(), prefix.encode() + value, "sha256")
    return prefix + base64.urlsafe_b64encode(value + signature).rstrip(b"=").decode()


def session_version(secret, tenant, token):
    if token is None:
        return 0
    if not re.fullmatch(r"s[12]\.[A-Za-z0-9_-]{1,1021}", token):
        raise Error("INVALID_SESSION")
    body = token[3:].encode()
    try:
        raw = base64.urlsafe_b64decode(body + b"=" * (-len(body) % 4))
        value, signature = raw[:-32], raw[-32:]
        if not hmac.compare_digest(signature, hmac.digest(secret.encode(), token[:3].encode() + value, "sha256")):
            raise ValueError
        owner, version = json.loads(value)
        if owner != tenant or type(version) is not int or not 0 <= version < 2**64:
            raise ValueError
        if session_token(secret, tenant, version, int(token[1])) != token:
            raise ValueError
    except (ValueError, TypeError, UnicodeError):
        raise Error("INVALID_SESSION") from None
    return version


def required(value, condition):
    if not condition:
        raise Error("BAD_REQUEST")
    return value


def check_body(action, body, config):
    keys = {"ingest": {"text","labels"}, "retrieve": {"query","k","filter","view"},
            "answer": {"question","k","filter","template","max_tokens","temperature","top_p","seed","stream","view"},
            "delete": set()}
    required(body, type(body) is dict and not (body.keys() - keys[action]))
    if action == "delete":
        return
    if action == "ingest":
        required(body, type(body.get("text")) is str)
        try:
            length = len(body["text"].encode())
        except UnicodeEncodeError:
            raise Error("INVALID_TEXT")
        if not length:
            raise Error("INVALID_TEXT")
        if length > config["ingest"]["max_document_bytes"]:
            raise Error("PAYLOAD_TOO_LARGE")
        labels = body.get("labels", {})
        required(labels, isinstance(labels, dict) and len(labels) <= 16 and
                 all(re.fullmatch(r"[a-z][a-z0-9_]{0,31}", k) and isinstance(v,str) and 1 <= len(v.encode()) <= 64
                     for k, v in labels.items()))
        return
    if "view" in body and not (isinstance(body["view"], str) and
                               re.fullmatch(r"new|[A-Za-z0-9_-]{32,128}", body["view"])):
        raise Error("INVALID_VIEW")
    value = body.get("query" if action=="retrieve" else "question")
    required(value, isinstance(value, str) and 1 <= len(value.encode()) <= 4096)
    if "k" in body:
        required(body, type(body["k"]) is int and 1 <= body["k"] <= (8 if action=="answer" else config["retrieval"]["max_k"]))
    condition = body.get("filter", {})
    required(condition, isinstance(condition,dict) and not condition.keys()-{"collections","labels","doc_id_prefix"})
    if "collections" in condition:
        values = condition["collections"]
        required(values, isinstance(values,list) and 1 <= len(values) <= 8 and
                 all(isinstance(v,str) and re.fullmatch(r"[a-z][a-z0-9-]{0,62}",v) for v in values))
    if "doc_id_prefix" in condition:
        required(condition, isinstance(condition["doc_id_prefix"],str) and re.fullmatch(r"[A-Za-z0-9._-]{1,128}",condition["doc_id_prefix"]))
    if "labels" in condition:
        labels = condition["labels"]
        required(labels, isinstance(labels,dict) and 1 <= len(labels) <= 16)
        for k, v in labels.items():
            items = v if isinstance(v,list) else [v]
            required(items, re.fullmatch(r"[a-z][a-z0-9_]{0,31}",k) and 1 <= len(items) <= 16 and
                     all(isinstance(s,str) and 1 <= len(s.encode()) <= 64 for s in items))
    if action=="answer":
        required(body, body.get("template","rag-v1") in ("rag-v1","rag-v2") and type(body.get("stream",False)) is bool)
        maximum = body.get("max_tokens",config["generation"]["default_max_tokens"])
        required(maximum, type(maximum) is int and 1 <= maximum <= config["generation"]["max_tokens_limit"])
        temp, top, seed = body.get("temperature",0), body.get("top_p",1), body.get("seed","0")
        required(body,type(temp) in (int,float) and 0 <= temp <= 2 and type(top) in (int,float) and 0 < top <= 1)
        required(seed,isinstance(seed,str) and re.fullmatch(r"-?(0|[1-9][0-9]{0,18})",seed) and -(2**63) <= int(seed) < 2**63)
