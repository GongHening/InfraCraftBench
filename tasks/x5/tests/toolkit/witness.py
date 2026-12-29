#!/usr/bin/env python3
"""Case-owned linearizable lease service. The observer log is private to the evaluator."""
from __future__ import annotations

import argparse
import hmac
import json
import os
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

LEASE = "/v1/leases/twinlake-primary"
REGIONS = {"east", "west"}


class Witness:
    def __init__(self, credentials, log):
        if set(credentials) != REGIONS or len(set(credentials.values())) != 2:
            raise ValueError("two distinct witness credentials are required")
        self.credentials = credentials
        self.log = log
        self.lock = threading.Lock()
        self.epoch = 0
        self.holder = None
        self.expires = 0
        self.ttl_ms = 0
        self.released = False

    def request(self, method, path, authorization, body):
        caller = next((region for region, token in self.credentials.items()
                       if hmac.compare_digest(authorization.encode(), ("Bearer " + token).encode())), None)
        with self.lock:
            now = time.monotonic_ns()
            if caller is None:
                status, result = 401, {"error": {"code": "UNAUTHENTICATED"}}
            elif path != LEASE and not path.startswith(LEASE + ":"):
                status, result = 404, {"error": {"code": "NOT_FOUND"}}
            else:
                status, result = self.apply(method, path, caller, body, now)
            # Do not log bearer credentials. Only allow the lease fields into the raw log.
            safe_body = {k: body[k] for k in ("holder", "to", "epoch", "expected_epoch", "ttl_ms") if k in body}
            row = {"at_ns": now, "region": caller, "method": method, "path": path, "request": safe_body,
                   "status": status, "response": result}
            self.log.write(json.dumps(row, separators=(",", ":")) + "\n")
            self.log.flush()
            return status, result

    def apply(self, method, path, caller, body, now):
        held = not self.released and now < self.expires
        if method == "GET" and path == LEASE:
            if not self.epoch:
                return 404, {"error": {"code": "NOT_FOUND"}}
            return 200, {"name": "twinlake-primary", "epoch": str(self.epoch), "holder": self.holder,
                         "ttl_ms": self.ttl_ms, "remaining_ms": max(0, self.expires - now) // 1_000_000,
                         "state": "held" if held else ("released" if self.released else "expired")}
        action = path.removeprefix(LEASE + ":")
        if method != "POST" or action not in ("acquire", "renew", "transfer", "release"):
            return 404, {"error": {"code": "NOT_FOUND"}}
        if body.get("holder") != caller:
            return 403, {"error": {"code": "PERMISSION_DENIED"}}
        epoch = body.get("expected_epoch" if action == "acquire" else "epoch")
        if not isinstance(epoch, str) or not re.fullmatch(r"0|[1-9][0-9]{0,19}", epoch) or int(epoch) >= 1 << 64:
            return 400, {"error": {"code": "BAD_REQUEST"}}
        ttl = body.get("ttl_ms")
        if action != "release" and (type(ttl) is not int or not 2000 <= ttl <= 10000):
            return 400, {"error": {"code": "BAD_REQUEST"}}
        if action == "transfer" and (body.get("to") not in REGIONS or body["to"] == caller):
            return 400, {"error": {"code": "BAD_REQUEST"}}
        if action == "acquire":
            if held:
                return 409, {"error": {"code": "LEASE_HELD"}}
            if int(epoch) != self.epoch:
                return 409, {"error": {"code": "EPOCH_MISMATCH"}}
        elif int(epoch) != self.epoch or self.holder != caller or not held:
            return 409, {"error": {"code": "LEASE_LOST"}}
        if action == "release":
            self.expires, self.released = now, True
            return 200, {"epoch": str(self.epoch), "state": "released"}
        if action in ("acquire", "transfer"):
            self.epoch += 1
            self.holder = caller if action == "acquire" else body["to"]
        self.ttl_ms, self.expires, self.released = ttl, now + ttl * 1_000_000, False
        if action == "renew":
            return 200, {"epoch": str(self.epoch), "remaining_ms": ttl}
        result = {"epoch": str(self.epoch), "holder": self.holder}
        if action == "acquire":
            result["ttl_ms"] = ttl
        return 200, result


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def handle_request(self):
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 <= length <= 2048:
                raise ValueError("invalid length")
            body = json.loads(self.rfile.read(length)) if length else {}
            if not isinstance(body, dict):
                raise ValueError("invalid document")
        except (ValueError, UnicodeError):
            self.send_error(400)
            return
        status, reply = self.server.witness.request(self.command, self.path, self.headers.get("Authorization", ""), body)
        encoded = json.dumps(reply, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    do_GET = do_POST = handle_request


def grants_from_log(log):
    """Derive the grant table from ordered, successful operations recorded by the witness."""
    grants = []
    for line in log:
        event = json.loads(line)
        if event["status"] != 200 or event["method"] != "POST":
            continue
        action = event["path"].split(":")[-1]
        at = event["at_ns"]
        response = event["response"]
        if action in ("acquire", "transfer"):
            if int(response["epoch"]) != len(grants) + 1:
                raise ValueError("missing grant in witness log")
            if action == "transfer":
                grants[-1]["released_ns"] = at
            grants.append({"epoch": response["epoch"], "holder": response["holder"], "granted_ns": at,
                           "ttl_ms": event["request"]["ttl_ms"], "renewals_ns": [], "released_ns": None,
                           "via": action})
        else:
            if not grants or grants[-1]["epoch"] != response["epoch"]:
                raise ValueError("renew or release without a recorded grant")
            if action == "renew":
                # The evidence protocol records one TTL per epoch. Reject ambiguous grant tables.
                if event["request"]["ttl_ms"] != grants[-1]["ttl_ms"]:
                    raise ValueError("TTL changed during one epoch; interval evidence needs per-renewal TTLs")
                grants[-1]["renewals_ns"].append(at)
            elif action == "release":
                grants[-1]["released_ns"] = at
            else:
                raise ValueError("unknown successful witness operation")
    return grants


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bind", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--credentials", type=Path, required=True)
    parser.add_argument("--log", type=Path, required=True)
    args = parser.parse_args()
    os.umask(0o077)
    with args.log.open("x", encoding="utf-8") as log, ThreadingHTTPServer((args.bind, args.port), Handler) as server:
        server.witness = Witness(json.loads(args.credentials.read_text()), log)
        server.serve_forever()


if __name__ == "__main__":
    main()
