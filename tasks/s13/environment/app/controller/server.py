#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""halyard-controller: the operator API for rolling model upgrades."""
import json
import os
import signal
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from rollout import Controller  # noqa: E402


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

    def authorized(self):
        token = self.server.controller.config.get("admin_token", "")
        if token and self.headers.get("Authorization") != "Bearer " + token:
            self.reply(401, {"error": {"code": "unauthorized"}})
            return False
        return True

    def do_GET(self):
        if self.path == "/healthz":
            return self.reply(200, {"status": "ok"})
        if not self.authorized():
            return None
        controller = self.server.controller
        if self.path == "/admin/v1/rollouts":
            return self.reply(200, {"data": controller.list()})
        if self.path.startswith("/admin/v1/rollouts/"):
            view = controller.get(self.path.rsplit("/", 1)[1])
            return self.reply(200, view) if view else self.reply(404, {"error": {"code": "not_found"}})
        return self.reply(404, {"error": {"code": "not_found"}})

    def do_POST(self):
        if not self.authorized():
            return None
        length = int(self.headers.get("Content-Length", "0"))
        try:
            body = json.loads(self.rfile.read(length) or b"{}")
        except ValueError:
            return self.reply(400, {"error": {"code": "invalid_json"}})
        controller = self.server.controller
        parts = self.path.strip("/").split("/")
        try:
            if parts == ["admin", "v1", "rollouts"]:
                return self.reply(201, controller.start(body))
            if len(parts) == 5 and parts[:3] == ["admin", "v1", "rollouts"] and parts[4] == "rollback":
                view = controller.rollback(parts[3])
                return self.reply(200, view) if view else self.reply(404, {"error": {"code": "not_found"}})
        except ValueError as error:
            return self.reply(400, {"error": {"code": "invalid_request", "message": str(error)}})
        except RuntimeError as error:
            return self.reply(409, {"error": {"code": "conflict", "message": str(error)}})
        except OSError as error:
            return self.reply(502, {"error": {"code": "upstream", "message": str(error)}})
        return self.reply(404, {"error": {"code": "not_found"}})


def main():
    raw = os.environ.get("HALYARD_CONTROLLER_CONFIG_JSON")
    if not raw:
        path = os.environ.get("HALYARD_CONTROLLER_CONFIG")
        if not path:
            sys.exit("HALYARD_CONTROLLER_CONFIG_JSON or HALYARD_CONTROLLER_CONFIG is required")
        raw = Path(path).read_text()
    config = json.loads(raw)
    host, _, port = config.get("listen", "0.0.0.0:8070").rpartition(":")
    server = ThreadingHTTPServer((host, int(port)), Handler)
    server.daemon_threads = True
    server.controller = Controller(config)
    signal.signal(signal.SIGTERM, lambda *_: threading.Thread(target=server.shutdown, daemon=True).start())
    server.serve_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())
