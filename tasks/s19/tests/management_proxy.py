#!/usr/bin/env python3
"""Bounded evaluator HTTP proxy for controller-to-agent requests. It can delay them and deliver them again."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import threading
import time
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import build_opener, ProxyHandler, Request

OPENER = build_opener(ProxyHandler({}))
CONTROLS = Path("/controls")
DELIVERED = []      # (url, body) of every POST request in the order of delivery


def log(event, url, **fields):
    target = urlsplit(url)
    print(json.dumps({"event": event, "at_ns": time.monotonic_ns(), "node": target.hostname, "path": target.path,
                      **fields}), flush=True)


def control(name):
    try:
        return json.loads((CONTROLS / f"{name}.json").read_text())
    except FileNotFoundError:
        return {}


def deliver(url, data, method):
    return OPENER.open(Request(url, data=data, method=method, headers={"Content-Type": "application/json"}), timeout=10)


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
        rule = control("management")
        if rule.get("node") == target.hostname and rule["ends"] > time.monotonic():
            log("delayed", self.path)
            time.sleep(rule["delay"])
        if method == "POST":
            DELIVERED.append((self.path, data))
        # The sender may have given up or died in the meantime. Its request arrives all the same.
        try:
            response = deliver(self.path, data, method)
        except HTTPError as error:
            response = error
        except OSError:
            self.send_error(502)
            return
        with response:
            payload = response.read()
            self.send_response(response.status)
            self.send_header("Content-Type", response.headers.get("Content-Type", "application/json"))
            self.send_header("Content-Length", str(len(payload)))
            try:
                self.end_headers()
                self.wfile.write(payload)
            except ConnectionError:
                pass

    def log_message(self, _format, *_args):
        pass


def redeliver():
    """When told to, send a second copy of every POST request delivered so far, in the same order."""
    while not control("redeliver"):
        time.sleep(0.05)
    for url, data in dict.fromkeys(DELIVERED):
        try:
            with deliver(url, data, "POST") as response:
                status = response.status
        except HTTPError as error:
            status = error.code
        except OSError as error:
            log("failed", url, reason=str(error))
            continue
        log("redelivered", url, status=status)


if __name__ == "__main__":
    threading.Thread(target=redeliver, daemon=True).start()
    ThreadingHTTPServer(("", 7800), Proxy).serve_forever()
