#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""HTTP entry point for the release controller."""
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import signal
import sys
import threading

from rollout import ControlError, Controller


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "halyard-controller/2.3"

    def log_message(self, fmt, *args):
        sys.stderr.write("controller: " + (fmt % args) + "\n")

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def serve(self):
        controller = self.server.controller
        if self.command == "GET" and self.path == "/healthz":
            return self.reply(200, {"status": "ok"})
        token = controller.config.get("admin_token", "")
        if token and not hmac.compare_digest(self.headers.get("Authorization", ""), "Bearer " + token):
            return self.reply(401, {"error": {"code": "unauthorized"}})
        try:
            if self.command == "POST":
                try:
                    length = int(self.headers.get("Content-Length", "0"))
                    if not 0 <= length <= 65536:
                        raise ValueError("invalid length")
                    body = json.loads(self.rfile.read(length) or b"{}")
                except ValueError as error:
                    raise ControlError(400, "invalid_json") from error
                status, value = controller.post(self.path, self.headers.get("Idempotency-Key"), body)
                return self.reply(status, value)
            if self.path == "/admin/v1/rollouts":
                return self.reply(200, {"data": controller.list()})
            if self.path.startswith("/admin/v1/rollouts/"):
                return self.reply(200, controller.get(self.path.removeprefix("/admin/v1/rollouts/")))
            if self.path == "/admin/v1/placement":
                return self.reply(200, controller.placement())
            raise ControlError(404, "not_found")
        except ControlError as error:
            self.reply(error.status, {"error": {"code": error.code}})
        except (OSError, ValueError, RuntimeError) as error:
            self.reply(502, {"error": {"code": "upstream", "message": str(error)}})

    do_GET = do_POST = serve


def main():
    raw = os.environ.get("HALYARD_CONTROLLER_CONFIG_JSON")
    if not raw:
        raw = Path(os.environ["HALYARD_CONTROLLER_CONFIG"]).read_text()
    config = json.loads(raw)
    catalog_file = Path(os.environ.get("HALYARD_CATALOG", ".halyard-build/catalog/release-catalog.json"))
    catalog = json.loads(catalog_file.read_text())
    host, _, port = config.get("listen", "0.0.0.0:8070").rpartition(":")
    server = ThreadingHTTPServer((host, int(port)), Handler)
    server.daemon_threads = True
    server.controller = Controller(config, catalog)
    signal.signal(signal.SIGTERM, lambda *_: threading.Thread(target=server.shutdown, daemon=True).start())
    server.serve_forever()
    server.controller.placement_pool.shutdown(wait=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
