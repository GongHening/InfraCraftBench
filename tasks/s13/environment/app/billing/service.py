#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""halyard-billing: usage ingestion, usage reports and billing records."""
import argparse
import json
import os
import signal
import sys
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from ledger import Ledger  # noqa: E402
import usage_tokens  # noqa: E402

MAX_RANGE_S = 31 * 86400


class State:
    def __init__(self, ledger, tenants, internal_token):
        self.ledger = ledger
        self.keys = {t["api_key"]: t["id"] for t in tenants if t.get("api_key")}
        self.internal_token = internal_token


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "halyard-billing/2.3"

    def log_message(self, fmt, *args):
        pass

    @property
    def state(self):
        return self.server.state

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def error(self, status, code, message=""):
        self.reply(status, {"error": {"code": code, "message": message}})

    def bearer(self):
        header = self.headers.get("Authorization", "")
        return header[7:] if header.startswith("Bearer ") else None

    def do_GET(self):
        url = urllib.parse.urlsplit(self.path)
        if url.path == "/healthz":
            return self.reply(200, {"status": "ok"})
        query = dict(urllib.parse.parse_qsl(url.query))
        if url.path not in ("/v1/billing/usage", "/v1/billing/records"):
            return self.error(404, "not_found")
        caller = self.state.keys.get(self.bearer() or "")
        if caller is None:
            return self.error(401, "invalid_api_key")
        tenant = query.get("tenant", "")
        if tenant != caller:
            return self.error(403, "permission_denied")
        try:
            start, end = int(query["from"]), int(query["to"])
        except (KeyError, ValueError):
            return self.error(400, "invalid_request", "from and to are epoch seconds")
        if start >= end or end - start > MAX_RANGE_S:
            return self.error(400, "invalid_request", "bad time range")
        if url.path == "/v1/billing/usage":
            try:
                data = self.state.ledger.usage(tenant, start * 1000, end * 1000, query.get("group_by", "model"))
            except ValueError as error:
                return self.error(400, "invalid_request", str(error))
            return self.reply(200, {"object": "billing.usage", "tenant": tenant, "from": start, "to": end,
                                    "group_by": "model", "data": data})
        try:
            limit = min(max(int(query.get("limit", "100")), 1), 1000)
            after = int(query.get("cursor") or 0)
        except ValueError:
            return self.error(400, "invalid_request", "bad limit or cursor")
        page, cursor = self.state.ledger.records(tenant, start * 1000, end * 1000, limit, after)
        return self.reply(200, {"object": "list", "data": page, "next_cursor": cursor})

    def do_POST(self):
        url = urllib.parse.urlsplit(self.path)
        if url.path != "/internal/v1/usage":
            return self.error(404, "not_found")
        if self.state.internal_token and self.bearer() != self.state.internal_token:
            return self.error(401, "invalid_internal_token")
        length = int(self.headers.get("Content-Length", "0"))
        try:
            event = json.loads(self.rfile.read(length))
            prompt = usage_tokens.prompt_tokens(event["messages"])
            completion = usage_tokens.completion_tokens(event.get("text", ""), event.get("finish_reason"))
            unit_id = self.state.ledger.append(event["tenant"], event["request_id"], event["model"],
                                               int(event.get("finished_ms", 0)), 1, prompt, completion)
        except (ValueError, KeyError, TypeError) as error:
            return self.error(400, "invalid_request", str(error))
        return self.reply(201, {"unit_id": unit_id, "prompt_tokens": prompt, "completion_tokens": completion})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--listen", default=os.environ.get("HALYARD_BILLING_LISTEN", "0.0.0.0:8090"))
    parser.add_argument("--data-dir", default=os.environ.get("HALYARD_BILLING_DATA",
                                                             os.path.join(os.environ.get("IDD_DATA_DIR", "/data"), "billing")))
    parser.add_argument("--tenants", help="JSON file with [{id, api_key, cache_group?}]")
    parser.add_argument("--internal-token-file")
    args = parser.parse_args()
    if args.tenants:
        tenants = json.loads(Path(args.tenants).read_text())
    else:
        tenants = json.loads(os.environ.get("HALYARD_TENANTS", "[]"))
    token = Path(args.internal_token_file).read_text().strip() if args.internal_token_file else \
        os.environ.get("HALYARD_INTERNAL_TOKEN", "")
    host, _, port = args.listen.rpartition(":")
    ledger = Ledger(args.data_dir)
    server = ThreadingHTTPServer((host or "0.0.0.0", int(port)), Handler)
    server.daemon_threads = True
    server.state = State(ledger, tenants, token)

    def stop(signum, frame):
        threading.Thread(target=server.shutdown, daemon=True).start()
    signal.signal(signal.SIGTERM, stop)
    try:
        server.serve_forever()
    finally:
        ledger.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
