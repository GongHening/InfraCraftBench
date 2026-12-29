#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Versioned object store used for policy weights and checkpoints (task/interfaces/objstore.md).

The evaluator runs its own copy of this service outside participant allocations
and keeps the operation log. Participants may run this copy for local development.
Standard library only.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit

MAX_OBJECT_BYTES = 4194304
HEX64 = re.compile(r"^[0-9a-f]{64}$")
BUCKET = re.compile(r"^[a-z][a-z0-9-]{2,62}$")
RETRYABLE = {"UNAVAILABLE"}


class StoreError(Exception):
    def __init__(self, status, code, message):
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


class Store:
    """Content-addressed blobs plus an fsynced JSONL metadata journal."""

    def __init__(self, root: Path, buckets):
        self.root = root
        (root / "blobs").mkdir(parents=True, exist_ok=True)
        self.journal_path = root / "journal.jsonl"
        self.buckets = set(buckets)
        self.objects = {}
        self.generation = 0
        self.lock = threading.Lock()
        if self.journal_path.exists():
            for line in self.journal_path.read_text(encoding="utf-8").splitlines():
                entry = json.loads(line)
                self.generation = max(self.generation, entry["generation"])
                key = (entry["bucket"], entry["key"])
                if entry["op"] == "put":
                    self.objects[key] = {"generation": entry["generation"], "etag": entry["etag"], "size": entry["size"]}
                else:
                    self.objects.pop(key, None)
        self.journal = self.journal_path.open("a", encoding="utf-8")

    def _append(self, entry):
        self.journal.write(json.dumps(entry, sort_keys=True) + "\n")
        self.journal.flush()
        os.fsync(self.journal.fileno())

    def blob_path(self, etag):
        return self.root / "blobs" / etag

    def put(self, bucket, key, data, digest, if_match, if_none_match):
        if hashlib.sha256(data).hexdigest() != digest:
            raise StoreError(422, "DIGEST_MISMATCH", "body sha256 differs from X-Content-SHA256")
        path = self.blob_path(digest)
        if not path.exists():
            temporary = path.with_name(path.name + ".%d.tmp" % threading.get_ident())
            with temporary.open("wb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, path)
        with self.lock:
            current = self.objects.get((bucket, key))
            if if_none_match and current is not None:
                raise StoreError(412, "PRECONDITION_FAILED", "object exists")
            if if_match is not None and (current is None or current["etag"] != if_match):
                raise StoreError(412, "PRECONDITION_FAILED", "etag differs")
            self.generation += 1
            record = {"generation": self.generation, "etag": digest, "size": len(data)}
            self._append({"op": "put", "bucket": bucket, "key": key, "at_ms": int(time.time() * 1000), **record})
            self.objects[(bucket, key)] = record
            return dict(record, created=current is None)

    def get(self, bucket, key, if_match):
        with self.lock:
            current = self.objects.get((bucket, key))
            if current is None:
                raise StoreError(404, "NOT_FOUND", "no such object")
            if if_match is not None and current["etag"] != if_match:
                raise StoreError(412, "PRECONDITION_FAILED", "etag differs")
            return dict(current)

    def delete(self, bucket, key, if_match):
        with self.lock:
            current = self.objects.get((bucket, key))
            if current is None:
                raise StoreError(404, "NOT_FOUND", "no such object")
            if if_match is not None and current["etag"] != if_match:
                raise StoreError(412, "PRECONDITION_FAILED", "etag differs")
            self.generation += 1
            self._append({"op": "delete", "bucket": bucket, "key": key, "generation": self.generation,
                          "at_ms": int(time.time() * 1000)})
            del self.objects[(bucket, key)]
            return {"generation": self.generation}

    def list(self, bucket, prefix, start_after, limit):
        with self.lock:
            keys = sorted((k for (b, k) in self.objects if b == bucket and k.startswith(prefix)
                           and k.encode() > start_after.encode()), key=lambda k: k.encode())
            page = keys[:limit]
            items = [{"key": k, **self.objects[(bucket, k)]} for k in page]
        return {"items": items, "next_start_after": page[-1] if len(keys) > limit else None}


class Faults:
    """Evaluator-controlled deterministic fault rules (replaced atomically through the admin API)."""

    def __init__(self):
        self.rules, self.installed, self.counter, self.lock = [], time.monotonic(), 0, threading.Lock()

    def replace(self, rules):
        for rule in rules:
            if rule.get("action") not in ("unavailable", "delay", "reset_after_commit"):
                raise ValueError("unknown fault action")
        with self.lock:
            self.rules, self.installed = list(rules), time.monotonic()

    def select(self, method, bucket, key, principal):
        with self.lock:
            self.counter += 1
            counter, elapsed_ms = self.counter, (time.monotonic() - self.installed) * 1000
            rules = list(self.rules)
        for rule in rules:
            if method not in rule.get("methods", [method]) or rule.get("until_ms", float("inf")) <= elapsed_ms:
                continue
            if rule.get("bucket") not in (None, bucket) or rule.get("principal") not in (None, principal):
                continue
            if not (key or "").startswith(rule.get("key_prefix", "")):
                continue
            draw = int.from_bytes(hashlib.sha256(b"%d:%d" % (rule.get("seed", 0), counter)).digest()[:8], "little")
            if draw / 2.0 ** 64 < rule.get("probability", 1.0):
                return rule
        return None


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "rlpost-objstore/1"

    def log_message(self, *_):
        pass

    def _record(self, **fields):
        server = self.server
        with server.log_lock:
            server.sequence += 1
            fields["seq"] = server.sequence
            if server.log is not None:
                server.log.write(json.dumps(fields, sort_keys=True) + "\n")
                server.log.flush()

    def _send(self, status, body=b"", headers=None, content_type="application/json"):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _error(self, error):
        body = json.dumps({"error": {"code": error.code, "message": error.message,
                                     "retryable": error.code in RETRYABLE}}).encode()
        self._send(error.status, body, {"X-Error-Code": error.code})

    def _principal(self):
        header = self.headers.get("Authorization", "")
        if not header.startswith("Bearer "):
            raise StoreError(401, "UNAUTHENTICATED", "missing bearer credential")
        entry = self.server.credentials.get(header[7:])
        if entry is None:
            raise StoreError(401, "UNAUTHENTICATED", "unknown credential")
        return entry

    def _route(self):
        parts = urlsplit(self.path)
        segments = parts.path.split("/")
        if len(segments) >= 5 and segments[1:3] == ["v1", "b"] and segments[4] == "o":
            bucket = unquote(segments[3])
            key = unquote("/".join(segments[5:])) if len(segments) > 5 else None
            return bucket, key, parse_qs(parts.query, keep_blank_values=True)
        raise StoreError(404, "NOT_FOUND", "unknown route")

    def _condition(self, name):
        value = self.headers.get(name)
        if value is None:
            return None
        if name == "If-None-Match":
            if value != "*":
                raise StoreError(400, "BAD_REQUEST", "If-None-Match supports only *")
            return True
        if len(value) != 66 or value[0] != '"' or value[-1] != '"' or not HEX64.match(value[1:-1]):
            raise StoreError(400, "BAD_REQUEST", "If-Match must be a quoted sha256 ETag")
        return value[1:-1]

    def _handle(self):
        start = time.monotonic_ns()
        log = {"start_ns": start, "method": self.command, "path": self.path, "peer": "%s:%d" % self.client_address[:2],
               "principal": None, "bucket": None, "key": None, "fault": None, "delivered": False}
        status = 500
        try:
            if self.command == "GET" and self.path == "/healthz":
                status = 200
                self._send(200, b'{"ok":true}')
                log["delivered"] = True
                return
            if self.path.startswith("/admin/v1/faults") and self.command == "POST":
                token = self.headers.get("Authorization", "")
                if not self.server.admin_token or token != "Bearer " + self.server.admin_token:
                    raise StoreError(403, "PERMISSION_DENIED", "admin credential required")
                length = int(self.headers.get("Content-Length", "-1"))
                self.server.faults.replace(json.loads(self.rfile.read(length))["rules"])
                status = 200
                self._send(200, b'{"ok":true}')
                log["delivered"] = True
                return
            entry = self._principal()
            log["principal"] = entry["principal"]
            bucket, key, query = self._route()
            log.update(bucket=bucket, key=key)
            if bucket not in self.server.store.buckets or not BUCKET.match(bucket):
                raise StoreError(404, "NO_SUCH_BUCKET", "unknown bucket")
            if bucket not in entry["buckets"]:
                raise StoreError(403, "PERMISSION_DENIED", "credential not valid for bucket")
            if key is not None and (not 1 <= len(key.encode()) <= 1024 or "\x00" in key):
                raise StoreError(400, "BAD_REQUEST", "invalid object key")
            rule = self.server.faults.select(self.command, bucket, key, entry["principal"])
            if rule is not None:
                log["fault"] = rule.get("id", rule["action"])
                if rule["action"] == "delay":
                    time.sleep(rule.get("delay_ms", 0) / 1000.0)
                elif rule["action"] == "unavailable":
                    raise StoreError(503, "UNAVAILABLE", "injected unavailability")
            store = self.server.store
            if key is None:
                if self.command != "GET":
                    raise StoreError(405, "BAD_REQUEST", "method not allowed")
                limit = int(query.get("limit", ["1000"])[-1])
                if not 1 <= limit <= 1000:
                    raise StoreError(400, "BAD_REQUEST", "limit must be 1..1000")
                page = store.list(bucket, query.get("prefix", [""])[-1], query.get("start_after", [""])[-1], limit)
                status = 200
                self._send(200, json.dumps(page, sort_keys=True).encode())
            elif self.command == "PUT":
                length = self.headers.get("Content-Length")
                if length is None or not length.isdigit():
                    raise StoreError(400, "BAD_REQUEST", "Content-Length required")
                if int(length) > self.server.max_bytes:
                    remaining = min(int(length), 4 * self.server.max_bytes)
                    while remaining > 0:  # drain so the client can read the 413 response
                        chunk = self.rfile.read(min(remaining, 1 << 20))
                        if not chunk:
                            break
                        remaining -= len(chunk)
                    raise StoreError(413, "TOO_LARGE", "object exceeds %d bytes" % self.server.max_bytes)
                digest = self.headers.get("X-Content-SHA256", "")
                if not HEX64.match(digest):
                    raise StoreError(400, "BAD_REQUEST", "X-Content-SHA256 required")
                if_match, if_none = self._condition("If-Match"), self._condition("If-None-Match")
                log["condition"] = {"if_match": if_match, "if_none_match": bool(if_none)}
                data = self.rfile.read(int(length))
                result = store.put(bucket, key, data, digest, if_match, if_none)
                log.update(generation=result["generation"], etag=result["etag"], size=result["size"])
                if rule is not None and rule["action"] == "reset_after_commit":
                    status = 0
                    self.close_connection = True
                    self.connection.shutdown(socket.SHUT_RDWR)
                    return
                status = 200
                self._send(200, json.dumps({"bucket": bucket, "key": key, **result}, sort_keys=True).encode(),
                           {"ETag": '"%s"' % result["etag"], "X-Generation": str(result["generation"])})
            elif self.command in ("GET", "HEAD"):
                current = store.get(bucket, key, self._condition("If-Match"))
                data = store.blob_path(current["etag"]).read_bytes() if self.command == "GET" else b""
                log.update(generation=current["generation"], etag=current["etag"], size=current["size"])
                status = 200
                headers = {"ETag": '"%s"' % current["etag"], "X-Generation": str(current["generation"])}
                if self.command == "HEAD":
                    self.send_response(200)
                    self.send_header("Content-Type", "application/octet-stream")
                    self.send_header("Content-Length", str(current["size"]))
                    for name, value in headers.items():
                        self.send_header(name, value)
                    self.end_headers()
                else:
                    self._send(200, data, headers, "application/octet-stream")
            elif self.command == "DELETE":
                result = store.delete(bucket, key, self._condition("If-Match"))
                log["generation"] = result["generation"]
                status = 200
                self._send(200, json.dumps(result).encode())
            else:
                raise StoreError(405, "BAD_REQUEST", "method not allowed")
            log["delivered"] = True
        except StoreError as error:
            status = error.status
            log["code"] = error.code
            if self.command in ("PUT", "POST"):
                self.close_connection = True  # an unread request body must not leak into the next request
            try:
                self._error(error)
                log["delivered"] = True
            except OSError:
                pass
        except (OSError, ValueError, KeyError) as error:
            status = 500
            log["code"] = "INTERNAL"
            self.close_connection = True
            try:
                self._error(StoreError(500, "INTERNAL", type(error).__name__))
            except OSError:
                pass
        finally:
            log.update(status=status, end_ns=time.monotonic_ns())
            self._record(**log)

    do_GET = do_PUT = do_HEAD = do_DELETE = do_POST = _handle


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--listen", default="127.0.0.1:9000")
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--credentials", type=Path, required=True,
                        help='JSON {"tokens": {"<token>": {"principal": "...", "buckets": ["..."]}}}')
    parser.add_argument("--log", type=Path)
    parser.add_argument("--admin-token-file", type=Path)
    parser.add_argument("--max-object-bytes", type=int, default=MAX_OBJECT_BYTES)
    args = parser.parse_args()
    host, port = args.listen.rsplit(":", 1)
    credentials = json.loads(args.credentials.read_text(encoding="utf-8"))["tokens"]
    buckets = {bucket for entry in credentials.values() for bucket in entry["buckets"]}
    server = ThreadingHTTPServer((host, int(port)), Handler)
    server.daemon_threads = True
    server.store = Store(args.data, buckets)
    server.credentials, server.faults, server.max_bytes = credentials, Faults(), args.max_object_bytes
    server.admin_token = args.admin_token_file.read_text().strip() if args.admin_token_file else None
    server.log = args.log.open("a", encoding="utf-8") if args.log else None
    server.log_lock, server.sequence = threading.Lock(), 0
    server.serve_forever()


if __name__ == "__main__":
    main()
