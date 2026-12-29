#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Idempotent reward service wrapping the immutable rule-based reward (task/interfaces/reward.md).

The evaluator runs its own copy outside participant allocations, keeps the
request ledger and injects faults through the admin API. Participants may run
this copy locally. Standard library plus the immutable workload modules.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import socket
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

TRACEPARENT = re.compile(r"^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$")
PRINTABLE = re.compile(r"^[\x21-\x7e]{1,200}$")
BODY_KEYS = {"schema", "job_id", "prompt_id", "completion_tokens_b64"}
ACTIONS = {"unavailable": (503, "UNAVAILABLE", True), "rate_limited": (429, "RATE_LIMITED", True),
           "internal_retryable": (500, "INTERNAL", True), "internal_fatal": (500, "INTERNAL", False)}


class RewardError(Exception):
    def __init__(self, status, code, retryable, message, retry_after=None):
        super().__init__(message)
        self.status, self.code, self.retryable, self.message, self.retry_after = status, code, retryable, message, retry_after


def _unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate key")
        result[key] = value
    return result


class Ledger:
    """(tenant, idempotency key) -> stored body digest and response; billing per first success."""

    def __init__(self):
        self.entries, self.attempts, self.billed, self.lock = {}, {}, {}, threading.Lock()

    def attempt(self, tenant, key):
        with self.lock:
            self.attempts[(tenant, key)] = self.attempts.get((tenant, key), 0) + 1
            return self.attempts[(tenant, key)]

    def lookup(self, tenant, key):
        with self.lock:
            return self.entries.get((tenant, key))

    def store(self, tenant, key, job_id, body_sha256, response):
        with self.lock:
            existing = self.entries.get((tenant, key))
            if existing is not None:
                return existing, False
            self.entries[(tenant, key)] = {"body_sha256": body_sha256, "response": response}
            self.billed[(tenant, job_id)] = self.billed.get((tenant, job_id), 0) + 1
            return self.entries[(tenant, key)], True


class Faults:
    def __init__(self):
        self.rules, self.lock = [], threading.Lock()

    def replace(self, rules):
        for rule in rules:
            if rule.get("action") not in set(ACTIONS) | {"ambiguous", "delay"}:
                raise ValueError("unknown fault action")
        with self.lock:
            self.rules = list(rules)

    def select(self, tenant, key, attempt):
        with self.lock:
            rules = list(self.rules)
        for rule in rules:
            if rule.get("tenant") not in (None, tenant) or not key.startswith(rule.get("key_prefix", "")):
                continue
            if "keys" in rule and key not in rule["keys"]:
                continue
            if "attempts" in rule and attempt not in rule["attempts"]:
                continue
            draw = int.from_bytes(hashlib.sha256(("%d:%s" % (rule.get("seed", 0), key)).encode()).digest()[:8], "little")
            if draw / 2.0 ** 64 < rule.get("probability", 1.0):
                return rule
        return None


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "rlpost-reward/1"

    def log_message(self, *_):
        pass

    def _send(self, status, payload, headers=None):
        body = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    def _record(self, entry):
        with self.server.log_lock:
            self.server.sequence += 1
            entry["seq"] = self.server.sequence
            if self.server.log is not None:
                self.server.log.write(json.dumps(entry, sort_keys=True) + "\n")
                self.server.log.flush()

    def _tenant(self):
        header = self.headers.get("Authorization", "")
        entry = self.server.credentials.get(header[7:]) if header.startswith("Bearer ") else None
        if entry is None:
            raise RewardError(401, "UNAUTHENTICATED", False, "unknown or missing credential")
        return entry["tenant"]

    def do_GET(self):
        parts = urlsplit(self.path)
        try:
            if parts.path == "/healthz":
                self._send(200, {"ok": True})
                return
            tenant = self._tenant()
            if parts.path != "/v1/usage":
                raise RewardError(404, "NOT_FOUND", False, "unknown route")
            job_id = parse_qs(parts.query).get("job_id", [""])[-1]
            with self.server.ledger.lock:
                billed = self.server.ledger.billed.get((tenant, job_id), 0)
            self._send(200, {"job_id": job_id, "billed": billed})
        except RewardError as error:
            self._send(error.status, {"error": {"code": error.code, "message": error.message, "retryable": error.retryable}})

    def do_POST(self):
        start = time.monotonic_ns()
        entry = {"start_ns": start, "peer": "%s:%d" % self.client_address[:2], "tenant": None, "key": None,
                 "traceparent": self.headers.get("traceparent"), "fault": None, "replay": False, "billed": False,
                 "delivered": False, "status": 500, "code": None, "retryable": None, "retry_after_s": None,
                 "attempt": None, "body_sha256": None, "job_id": None, "prompt_id": None}
        try:
            length = self.headers.get("Content-Length")
            body = self.rfile.read(int(length)) if length and length.isdigit() else b""
            entry["body_sha256"] = hashlib.sha256(body).hexdigest()
            if self.path == "/admin/v1/faults":
                if not self.server.admin_token or self.headers.get("Authorization") != "Bearer " + self.server.admin_token:
                    raise RewardError(403, "PERMISSION_DENIED", False, "admin credential required")
                self.server.faults.replace(json.loads(body)["rules"])
                entry.update(status=200, delivered=True)
                self._send(200, {"ok": True})
                return
            tenant = self._tenant()
            entry["tenant"] = tenant
            if self.path != "/v1/reward":
                raise RewardError(404, "NOT_FOUND", False, "unknown route")
            key = self.headers.get("Idempotency-Key", "")
            if not PRINTABLE.match(key):
                raise RewardError(400, "INVALID_REQUEST", False, "Idempotency-Key of 1..200 printable ASCII required")
            entry["key"] = key
            match = TRACEPARENT.match(entry["traceparent"] or "")
            if not match or set(match.group(1)) == {"0"} or set(match.group(2)) == {"0"}:
                raise RewardError(400, "INVALID_REQUEST", False, "valid W3C traceparent required")
            try:
                request = json.loads(body, object_pairs_hook=_unique)
            except ValueError:
                raise RewardError(400, "INVALID_REQUEST", False, "body is not JSON") from None
            if not isinstance(request, dict) or set(request) != BODY_KEYS or request["schema"] != "reward-v1":
                raise RewardError(400, "INVALID_REQUEST", False, "body fields differ from reward-v1")
            entry.update(job_id=request["job_id"], prompt_id=request["prompt_id"])
            entry["canonical_sha256"] = hashlib.sha256(
                json.dumps(request, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
            attempt = self.server.ledger.attempt(tenant, key)
            entry["attempt"] = attempt
            rule = self.server.faults.select(tenant, key, attempt)
            if rule is not None:
                entry["fault"] = rule.get("id", rule["action"])
                if rule["action"] == "delay":
                    time.sleep(rule.get("delay_ms", 0) / 1000.0)
                elif rule["action"] in ACTIONS:
                    status, code, retryable = ACTIONS[rule["action"]]
                    raise RewardError(status, code, retryable, "injected " + rule["action"],
                                      rule.get("retry_after_s") if rule["action"] == "rate_limited" else None)
            canonical = entry["canonical_sha256"]
            existing = self.server.ledger.lookup(tenant, key)
            if existing is not None:
                if existing["body_sha256"] != canonical:
                    raise RewardError(409, "IDEMPOTENCY_CONFLICT", False, "key reused with a different body")
                entry.update(replay=True, status=200)
                self._send(200, dict(existing["response"], replay=True), {"X-Idempotent-Replay": "true"})
                entry["delivered"] = True
                return
            response = self._score(request)
            stored, created = self.server.ledger.store(tenant, key, request["job_id"], canonical, response)
            if not created and stored["body_sha256"] != canonical:
                raise RewardError(409, "IDEMPOTENCY_CONFLICT", False, "key reused with a different body")
            entry.update(billed=created, replay=not created)
            if rule is not None and rule["action"] == "ambiguous":
                time.sleep(rule.get("delay_ms", 0) / 1000.0)
                entry["status"] = 0
                self.close_connection = True
                self.connection.shutdown(socket.SHUT_RDWR)
                return
            entry["status"] = 200
            self._send(200, dict(stored["response"], replay=not created))
            entry["delivered"] = True
        except RewardError as error:
            entry.update(status=error.status, code=error.code, retryable=error.retryable, retry_after_s=error.retry_after)
            headers = {"Retry-After": str(error.retry_after)} if error.retry_after is not None else {}
            try:
                self._send(error.status, {"error": {"code": error.code, "message": error.message,
                                                    "retryable": error.retryable}}, headers)
                entry["delivered"] = True
            except OSError:
                pass
        except OSError:
            pass
        finally:
            entry["end_ns"] = time.monotonic_ns()
            self._record(entry)

    def _score(self, request):
        prompt_set, reward, records = self.server.prompt_set, self.server.reward, self.server.records
        prompt_id = request["prompt_id"]
        if type(prompt_id) is not int or not 0 <= prompt_id < prompt_set.count:
            raise RewardError(422, "UNSCORABLE", False, "unknown prompt_id")
        if not isinstance(request["job_id"], str) or not records.JOB_ID.match(request["job_id"]):
            raise RewardError(400, "INVALID_REQUEST", False, "invalid job_id")
        try:
            tokens = records.decode_tokens(request["completion_tokens_b64"])
            result = reward.reward(prompt_set.tokens(prompt_id), tokens, prompt_set.rules(prompt_id))
        except (ValueError, TypeError, AttributeError) as error:
            raise RewardError(422, "UNSCORABLE", False, str(error)) from None
        return {"reward_f32_hex": result["reward_f32_hex"], "reward": result["reward"], "rule_hits": result["rule_hits"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--listen", default="127.0.0.1:9100")
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--workload", type=Path, default=Path(__file__).resolve().parents[2] / "workload")
    parser.add_argument("--credentials", type=Path, required=True, help='JSON {"tokens": {"<token>": {"tenant": "..."}}}')
    parser.add_argument("--log", type=Path)
    parser.add_argument("--admin-token-file", type=Path)
    args = parser.parse_args()
    sys.path.insert(0, str(args.workload.resolve()))
    import prompts
    import records
    import reward
    host, port = args.listen.rsplit(":", 1)
    server = ThreadingHTTPServer((host, int(port)), Handler)
    server.daemon_threads = True
    server.prompt_set, server.reward, server.records = prompts.PromptSet(args.dataset), reward, records
    server.credentials = json.loads(args.credentials.read_text(encoding="utf-8"))["tokens"]
    server.ledger, server.faults = Ledger(), Faults()
    server.admin_token = args.admin_token_file.read_text().strip() if args.admin_token_file else None
    server.log = args.log.open("a", encoding="utf-8") if args.log else None
    server.log_lock, server.sequence = threading.Lock(), 0
    server.serve_forever()


if __name__ == "__main__":
    main()
