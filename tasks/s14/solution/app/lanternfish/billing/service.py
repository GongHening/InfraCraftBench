#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""lf-billing: receives usage events from the gateways, rates them and answers usage queries.

Configuration comes from LF_BILLING_CONFIG: listen, admin_token and internal_token. Its price plans
are not read, because every usage event carries the prices of its admission. The ledger lives in
$IDD_DATA_DIR/billing/ledger.sqlite3.
"""
import hmac
import json
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parent))
from ledger import Ledger  # noqa: E402
from rating import rate  # noqa: E402

MAX_BODY = 1 << 20
MAX_WINDOW_S = 31 * 24 * 3600


def same_token(given, expected):
    # As strings, a token with other than ASCII characters would raise an error instead of being wrong.
    return hmac.compare_digest(given.encode(), expected.encode())


class BillingServer(ThreadingHTTPServer):
    request_queue_size = 128

    def __init__(self, address, ledger, admin_token, internal_token):
        super().__init__(address, Handler)
        self.ledger = ledger
        self.admin_token = admin_token
        self.internal_token = internal_token


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "lf-billing/0.7"
    # The head and the body of an answer leave together instead of waiting for an acknowledgement in between.
    wbufsize = -1
    disable_nagle_algorithm = True

    def log_message(self, fmt, *args):
        sys.stderr.write("billing: " + (fmt % args) + "\n")

    def send_json(self, status, value):
        data = json.dumps(value).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        if self.close_connection:
            self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(data)

    def send_error_json(self, status, code, message):
        self.send_json(status, {"error": {"type": "invalid_request_error" if status < 500 else "server_error",
                                          "code": code, "message": message}})

    def internal_ok(self):
        return same_token(self.headers.get("X-LF-Internal-Token", ""), self.server.internal_token)

    def admin_ok(self):
        value = self.headers.get("Authorization", "")
        return value.startswith("Bearer ") and same_token(value[7:].strip(), self.server.admin_token)

    def usage(self, query):
        tenant = int(query["tenant_id"][0])
        start, end = int(query["from"][0]), int(query["to"][0])
        if start >= end or end - start > MAX_WINDOW_S:
            raise ValueError("invalid window")
        totals = self.server.ledger.totals(tenant, start * 1000, end * 1000)
        return {"object": "usage", "tenant_id": tenant, "from": start, "to": end, **totals}

    def do_GET(self):
        parts = urlsplit(self.path)
        query = parse_qs(parts.query)
        try:
            if parts.path == "/healthz":
                return self.send_json(200, {"ok": True})
            if parts.path == "/metrics":
                return self.metrics()
            if parts.path == "/internal/v1/usage":
                if not self.internal_ok():
                    return self.send_error_json(401, "invalid_api_key", "internal token required")
                return self.send_json(200, self.usage(query))
            if parts.path == "/admin/v1/usage":
                if not self.admin_ok():
                    return self.send_error_json(401, "invalid_api_key", "admin token required")
                return self.send_json(200, self.usage(query))
            if parts.path in ("/internal/v1/audit/shared-hits", "/admin/v1/audit/shared-hits"):
                internal = parts.path.startswith("/internal/")
                if not (self.internal_ok() if internal else self.admin_ok()):
                    return self.send_error_json(401, "invalid_api_key", "authorization required")
                start, end = int(query["from_ms"][0]), int(query["to_ms"][0])
                if start < 0 or end <= start:
                    raise ValueError("invalid audit window")
                tenant = int(query["tenant_id"][0]) if "tenant_id" in query or internal else None
                return self.send_json(200, {"object": "list", "data": self.server.ledger.audit(start, end, tenant)})
            return self.send_error_json(404, "not_found", "no such route")
        except (KeyError, ValueError, OverflowError) as exc:
            return self.send_error_json(400, "invalid_request", str(exc))

    def read_body(self):
        """The whole body, which must be read before any answer: the connection carries further requests."""
        length = self.headers.get("Content-Length") or "0"
        if not length.isdecimal() or int(length) > MAX_BODY:
            self.close_connection = True
            raise ValueError("unusable Content-Length")
        return self.rfile.read(int(length))

    def do_POST(self):
        try:
            body = self.read_body()
            if urlsplit(self.path).path != "/internal/v1/usage":
                return self.send_error_json(404, "not_found", "no such route")
            if not self.internal_ok():
                return self.send_error_json(401, "invalid_api_key", "internal token required")
            event = json.loads(body)
            self.server.ledger.append(rate(event), event)
        except (KeyError, ValueError, TypeError, OverflowError) as exc:
            return self.send_error_json(400, "invalid_request", str(exc))
        except Exception as exc:  # the gateway repeats the report later
            return self.send_error_json(500, "internal", type(exc).__name__)
        return self.send_json(200, {"rows": 1})

    def metrics(self):
        lines = ["# TYPE lf_billing_ledger_rows gauge"]
        for tenant, count in self.server.ledger.counts():
            lines.append('lf_billing_ledger_rows{tenant="%d"} %d' % (tenant, count))
        data = ("\n".join(lines) + "\n").encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def main():
    config = json.loads(os.environ["LF_BILLING_CONFIG"])
    data = Path(os.environ.get("IDD_DATA_DIR", ".")) / "billing"
    data.mkdir(parents=True, exist_ok=True)
    ledger = Ledger(str(data / "ledger.sqlite3"))
    host, _, port = config.get("listen", "0.0.0.0:8400").rpartition(":")
    server = BillingServer((host, int(port)), ledger, config["admin_token"], config["internal_token"])
    sys.stderr.write("billing: listening on %s:%s\n" % (host, port))
    server.serve_forever()


if __name__ == "__main__":
    main()
