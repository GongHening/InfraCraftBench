"""Scripted HTTP server for black-box SDK checks: answers requests from a per-scenario script and
records every request it receives (method, path, headers, body, arrival time)."""
from __future__ import annotations

import json
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def reply(status, body=None, headers=None, raw=None):
    """A scripted response; body is JSON-serialized unless raw bytes are given."""
    data = raw if raw is not None else (b"" if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8"))
    head = {"Content-Type": "application/json", "X-Quarry-Version": "1"}
    head.update(headers or {})
    return {"kind": "http", "status": status, "headers": head, "body": data}


def error(status, code, definite, retryable, retry_after_ms=None, extra_headers=None):
    headers = {"X-Quarry-Definite": "true" if definite else "false"}
    if retry_after_ms is not None:
        headers["Retry-After-Ms"] = str(retry_after_ms)
    headers.update(extra_headers or {})
    body = {"error": {"code": code, "message": "scripted " + code.lower(), "definite": definite, "retryable": retryable}}
    return reply(status, body, headers)


def reset():
    return {"kind": "reset"}


def silence(seconds):
    """No answer until the client gives up, or for the given time."""
    return {"kind": "silence", "seconds": seconds}


def trickle(status, body, seconds):
    """A complete head at once, then the body byte by byte over the given time."""
    action = reply(status, body)
    return dict(action, kind="trickle", pause=seconds / len(action["body"]))


def stream(fragments, headers=None, pause_s=0.002):
    head = {"Content-Type": "text/event-stream", "X-Quarry-Version": "1"}
    head.update(headers or {})
    return {"kind": "sse", "status": 200, "headers": head, "fragments": fragments, "pause": pause_s}


class Recorder(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self):
        super().__init__(("127.0.0.1", 0), Handler)
        self.lock = threading.Lock()
        self.script = []
        self.log = []
        self.default = reply(500, {"error": {"code": "INTERNAL", "message": "script exhausted", "definite": False,
                                             "retryable": False}}, {"X-Quarry-Definite": "false"})

    @property
    def url(self):
        return "http://127.0.0.1:%d" % self.server_address[1]

    def load(self, script):
        with self.lock:
            self.script = list(script)
            self.log = []

    def next(self, record):
        with self.lock:
            self.log.append(record)
            return self.script.pop(0) if self.script else self.default

    def start(self):
        thread = threading.Thread(target=self.serve_forever, daemon=True)
        thread.start()
        return self


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def _handle(self):
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        record = {"method": self.command, "path": self.path, "headers": {k.lower(): v for k, v in self.headers.items()},
                  "body": body, "mono": time.monotonic(), "epoch_ms": int(time.time() * 1000), "done": None}
        action = self.server.next(record)
        # "done" is taken before the last bytes leave, so that a delay of this thread cannot shorten a measured wait.
        record["done"] = time.monotonic()
        if action["kind"] == "reset":
            self.close_connection = True
            try:
                self.connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            return
        if action["kind"] == "silence":
            self.close_connection = True
            self.connection.settimeout(action["seconds"])
            try:
                self.connection.recv(1)
            except OSError:
                pass
            return
        try:
            self._respond(action, record)
        except OSError:
            # A client whose deadline has passed closes the connection.
            self.close_connection = True

    def _respond(self, action, record):
        self.send_response(action["status"])
        for name, value in action["headers"].items():
            self.send_header(name, value)
        if action["kind"] == "sse":
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            for fragment in action["fragments"]:
                self.wfile.write(b"%x\r\n" % len(fragment) + fragment + b"\r\n")
                self.wfile.flush()
                time.sleep(action["pause"])
            record["done"] = time.monotonic()
            self.wfile.write(b"0\r\n\r\n")
            self.wfile.flush()
        else:
            body = action["body"]
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if action["kind"] == "trickle":
                for value in body:
                    self.wfile.write(bytes([value]))
                    self.wfile.flush()
                    time.sleep(action["pause"])
            else:
                self.wfile.write(body)
                self.wfile.flush()

    do_GET = do_PUT = do_POST = do_DELETE = _handle
