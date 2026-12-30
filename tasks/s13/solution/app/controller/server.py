#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""HTTP entry point of the rollout controller."""
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import signal
import sys
import threading

from rollout import FAILURES, ROLLOUTS, ControlError, Controller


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
        if self.close_connection:
            self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(data)

    def command_body(self):
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 <= length <= 65536:
                raise ValueError("invalid length")
            return json.loads(self.rfile.read(length) or b"{}")
        except ValueError as error:
            raise ControlError(400, "invalid_json") from error

    def answer(self):
        controller = self.server.controller
        expected = "Bearer " + controller.token
        if not hmac.compare_digest(self.headers.get("Authorization", "").encode(), expected.encode()):
            raise ControlError(401, "unauthorized")
        if self.command == "POST":
            return controller.post(self.path, self.headers.get("Idempotency-Key"), self.command_body())
        if self.path == ROLLOUTS:
            return 200, {"data": controller.list()}
        if self.path.startswith(ROLLOUTS + "/"):
            return 200, controller.get(self.path.removeprefix(ROLLOUTS + "/"))
        if self.path == "/admin/v1/placement":
            return 200, controller.placement()
        raise ControlError(404, "not_found")

    def serve(self):
        if self.command == "GET" and self.path == "/healthz":
            return self.reply(200, {"status": "ok"})
        try:
            status, body = self.answer()
        except ControlError as error:
            status, body = error.status, error.body
            self.close_connection = True  # The request body may still be unread.
        except FAILURES as error:
            status, body = 502, {"error": {"code": "upstream", "message": str(error)}}
        self.reply(status, body)

    do_GET = do_POST = serve


def main():
    config = json.loads(os.environ["HALYARD_CONTROLLER_CONFIG_JSON"])
    catalog_file = os.environ.get("HALYARD_CATALOG", ".halyard-build/catalog/release-catalog.json")
    catalog = json.loads(Path(catalog_file).read_text())
    host, _, port = config.get("listen", "0.0.0.0:8070").rpartition(":")
    controller = Controller(config, catalog, Path(os.environ["IDD_DATA_DIR"]) / "controller")
    server = ThreadingHTTPServer((host, int(port)), Handler)
    server.daemon_threads = True
    server.controller = controller
    signal.signal(signal.SIGTERM, lambda *_: threading.Thread(target=server.shutdown, daemon=True).start())
    controller.start()
    server.serve_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())
