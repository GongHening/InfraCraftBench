#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Development witness implementing interfaces/witness.md (in memory, single process, monotonic clock).

This is a development aid. The graded witness is a separate evaluator service with the same API, its own clock
and its own records; nothing this process prints is evidence for grading.

    python3 codebase/tools/dev_witness.py --listen 127.0.0.1:7400 --credentials witness-keys.json --log witness.jsonl

`witness-keys.json` is {"east": "<key>", "west": "<key>"}.
"""
from __future__ import annotations

import argparse
import hmac
import json
import re
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NAME = re.compile(r"[a-z0-9-]{1,64}")
EPOCH = re.compile(r"(0|[1-9][0-9]{0,19})")


class Lease:
    def __init__(self, name: str):
        self.name = name
        self.epoch = 0
        self.holder = None
        self.ttl_ms = 0
        self.valid_from = 0.0
        self.released = False

    def state(self, now: float) -> str:
        if self.epoch == 0:
            return "never"
        if self.released:
            return "released"
        return "held" if now < self.valid_from + self.ttl_ms / 1000.0 else "expired"

    def remaining_ms(self, now: float) -> int:
        if self.state(now) != "held":
            return 0
        return max(0, int((self.valid_from + self.ttl_ms / 1000.0 - now) * 1000))

    def view(self, now: float) -> dict:
        return {"name": self.name, "epoch": str(self.epoch), "holder": self.holder, "ttl_ms": self.ttl_ms,
                "remaining_ms": self.remaining_ms(now), "state": self.state(now)}


class Witness:
    def __init__(self, credentials: dict, log):
        self.credentials = credentials
        self.leases: dict[str, Lease] = {}
        self.lock = threading.Lock()
        self.log = log

    def authenticate(self, header: str | None) -> str | None:
        if not header or not header.startswith("Bearer "):
            return None
        token = header[len("Bearer "):]
        for region, key in self.credentials.items():
            if hmac.compare_digest(token.encode(), key.encode()):
                return region
        return None

    def record(self, **fields) -> None:
        if self.log is not None:
            self.log.write(json.dumps({"mono_s": time.monotonic(), **fields}, sort_keys=True) + "\n")
            self.log.flush()

    def handle(self, region: str, name: str, op: str, body: dict) -> tuple[int, dict]:
        now = time.monotonic()
        lease = self.leases.setdefault(name, Lease(name))
        if op == "get":
            if lease.epoch == 0:
                return 404, {"error": {"code": "NOT_FOUND", "message": "lease never granted"}}
            return 200, lease.view(now)
        if body.get("holder") != region:
            return 403, {"error": {"code": "PERMISSION_DENIED", "message": "holder must be the caller's region"}}
        ttl = body.get("ttl_ms", lease.ttl_ms)
        if op in ("acquire", "renew", "transfer") and (type(ttl) is not int or not 2000 <= ttl <= 10000):
            return 400, {"error": {"code": "BAD_REQUEST", "message": "ttl_ms must be an integer in [2000, 10000]"}}
        state = lease.state(now)
        if op == "acquire":
            expected = body.get("expected_epoch")
            if not isinstance(expected, str) or not EPOCH.fullmatch(expected):
                return 400, {"error": {"code": "BAD_REQUEST", "message": "expected_epoch must be a decimal string"}}
            if state == "held":
                return 409, {"error": {"code": "LEASE_HELD", "message": "lease is held"}, **lease.view(now)}
            if int(expected) != lease.epoch:
                return 409, {"error": {"code": "EPOCH_MISMATCH", "message": "epoch differs"}, **lease.view(now)}
            lease.epoch, lease.holder, lease.ttl_ms, lease.valid_from, lease.released = lease.epoch + 1, region, ttl, now, False
            self.record(event="grant", name=name, epoch=lease.epoch, holder=region, ttl_ms=ttl)
            return 200, {"epoch": str(lease.epoch), "holder": region, "ttl_ms": ttl}
        epoch = body.get("epoch")
        if not isinstance(epoch, str) or not EPOCH.fullmatch(epoch):
            return 400, {"error": {"code": "BAD_REQUEST", "message": "epoch must be a decimal string"}}
        if state != "held" or lease.holder != region or int(epoch) != lease.epoch:
            return 409, {"error": {"code": "LEASE_LOST", "message": "lease is not held by the caller"}, **lease.view(now)}
        if op == "renew":
            lease.valid_from, lease.ttl_ms = now, ttl
            self.record(event="renew", name=name, epoch=lease.epoch, holder=region, ttl_ms=ttl)
            return 200, {"epoch": str(lease.epoch), "remaining_ms": lease.remaining_ms(now)}
        if op == "transfer":
            target = body.get("to")
            if target not in self.credentials or target == region:
                return 400, {"error": {"code": "BAD_REQUEST", "message": "transfer target must be the other region"}}
            lease.epoch, lease.holder, lease.ttl_ms, lease.valid_from = lease.epoch + 1, target, ttl, now
            self.record(event="grant", name=name, epoch=lease.epoch, holder=target, ttl_ms=ttl, via="transfer")
            return 200, {"epoch": str(lease.epoch), "holder": target}
        if op == "release":
            lease.released = True
            self.record(event="release", name=name, epoch=lease.epoch, holder=region)
            return 200, {"epoch": str(lease.epoch), "state": "released"}
        return 404, {"error": {"code": "NOT_FOUND", "message": "unknown operation"}}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    witness: Witness

    def log_message(self, *args) -> None:
        pass

    def reply(self, status: int, value: dict) -> None:
        data = json.dumps(value).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def route(self, method: str) -> None:
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        region = self.witness.authenticate(self.headers.get("Authorization"))
        if region is None:
            self.reply(401, {"error": {"code": "UNAUTHENTICATED", "message": "unknown credential"}})
            return
        match = re.fullmatch(r"/v1/leases/([a-z0-9-]{1,64})(?::(acquire|renew|transfer|release))?", self.path)
        if match is None or (method == "GET") != (match.group(2) is None):
            self.reply(404, {"error": {"code": "NOT_FOUND", "message": "unknown path"}})
            return
        try:
            body = json.loads(raw) if raw else {}
            if not isinstance(body, dict):
                raise ValueError
        except ValueError:
            self.reply(400, {"error": {"code": "BAD_REQUEST", "message": "body must be a JSON object"}})
            return
        with self.witness.lock:
            status, value = self.witness.handle(region, match.group(1), match.group(2) or "get", body)
        self.reply(status, value)

    def do_GET(self) -> None:
        self.route("GET")

    def do_POST(self) -> None:
        self.route("POST")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Development witness (interfaces/witness.md)")
    parser.add_argument("--listen", default="127.0.0.1:7400")
    parser.add_argument("--credentials", required=True, help="JSON file {\"east\": key, \"west\": key}")
    parser.add_argument("--log", help="append JSON lines of grants, renewals and releases")
    args = parser.parse_args(argv)
    credentials = json.loads(open(args.credentials, encoding="utf-8").read())
    if set(credentials) != {"east", "west"} or not all(isinstance(v, str) and len(v) >= 16 for v in credentials.values()):
        parser.error("credentials must map east and west to keys of at least 16 characters")
    host, port = args.listen.rsplit(":", 1)
    log = open(args.log, "a", encoding="utf-8") if args.log else None
    Handler.witness = Witness(credentials, log)
    server = ThreadingHTTPServer((host, int(port)), Handler)
    server.daemon_threads = True
    print("dev witness listening on %s" % args.listen, file=sys.stderr)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
