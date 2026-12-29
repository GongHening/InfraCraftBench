#!/usr/bin/env python3
"""Bounded evaluator HTTP-delay proxy for controller-to-agent requests."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import build_opener, ProxyHandler, Request

OPENER = build_opener(ProxyHandler({}))


class Proxy(BaseHTTPRequestHandler):
    def do_GET(self):
        self.forward("GET")

    def do_POST(self):
        self.forward("POST")

    def forward(self, method):
        target = urlsplit(self.path)
        if target.hostname not in {f"worker-{i}" for i in range(4)} or target.port != 7401:
            self.send_error(403)
            return
        size = int(self.headers.get("Content-Length", 0))
        if not 0 <= size <= 65536:
            self.send_error(413)
            return
        data = self.rfile.read(size) if method == "POST" else None
        try:
            rule = json.loads(Path("/controls/management.json").read_text())
        except FileNotFoundError:
            rule = {}
        if rule.get("node") == target.hostname and rule["ends"] > time.monotonic():
            print(json.dumps({"at_ns": time.monotonic_ns(), "node": target.hostname, "path": target.path}), flush=True)
            time.sleep(rule["delay"])
        try:
            response = OPENER.open(Request(self.path, data=data, method=method,
                                           headers={"Content-Type": "application/json"}), timeout=10)
        except HTTPError as error:
            response = error
        except URLError:
            self.send_error(502)
            return
        with response:
            payload = response.read()
            self.send_response(response.status)
            self.send_header("Content-Type", response.headers.get("Content-Type", "application/json"))
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            try:
                self.wfile.write(payload)
            except BrokenPipeError:
                pass

    def log_message(self, _format, *_args):
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("", 7800), Proxy).serve_forever()
