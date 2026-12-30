# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""JSON over HTTP: how the nodes talk to each other, and the base of every server of the platform."""
from __future__ import annotations

from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import socketserver
import sys
import threading
from urllib.request import ProxyHandler, Request, build_opener

direct = build_opener(ProxyHandler({}))                  # no node is ever reached by way of a proxy


def post(address: str, port: int, path: str, message: dict, timeout: float) -> dict:
    """Send a message and return the answer. Whatever goes wrong on the way is an OSError."""
    request = Request(f"http://{address}:{port}{path}", data=json.dumps(message, allow_nan=False).encode(),
                      headers={"Content-Type": "application/json"})
    try:
        with direct.open(request, timeout=timeout) as response:
            return json.load(response)
    except (HTTPException, ValueError) as error:         # the other side has died while it answered
        raise ConnectionError(f"{address}:{port}{path}: {error!r}") from error


class Handler(BaseHTTPRequestHandler):
    """Reads and writes JSON bodies. What a request means is up to the subclass."""
    protocol_version = "HTTP/1.1"
    timeout = 60                                         # for a client that connects and then says nothing

    def log_message(self, *args):
        pass

    def message(self) -> dict:
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")

    def reply(self, status: int, body, content_type: str = "application/json", headers=()) -> None:
        payload = body.encode() if isinstance(body, str) else json.dumps(body, allow_nan=False).encode()
        self.send_response(status)
        for name, value in (("Content-Type", content_type), ("Content-Length", str(len(payload))), *headers):
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(payload)


class Server(ThreadingHTTPServer):
    allow_reuse_address = daemon_threads = True
    request_queue_size = 128

    def server_bind(self):
        # HTTPServer would also ask the name service for the name of this host, which can take long without one.
        socketserver.TCPServer.server_bind(self)
        self.server_name, self.server_port = self.server_address[:2]

    def handle_error(self, request, client_address):
        if not isinstance(sys.exc_info()[1], ConnectionError):       # a client that has gone is no error here
            super().handle_error(request, client_address)


def serve(address: str, port: int, handler: type[Handler]) -> Server:
    """Answer requests from now on, in threads of this process. Port 0 is any free one."""
    server = Server((address, port), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server
