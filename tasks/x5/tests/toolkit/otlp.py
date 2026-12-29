#!/usr/bin/env python3
"""Capture JSON OTLP trace and metric exports without interpreting participant spans."""
from __future__ import annotations

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import time

from capture import Artifacts


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        try:
            if self.path not in ("/v1/traces", "/v1/metrics", "/v1/logs"):
                self.send_error(404)
                return
            size = int(self.headers["Content-Length"])
            if not 0 < size <= 32 * 1024 * 1024:
                raise ValueError("invalid OTLP body length")
            raw = self.rfile.read(size)
            if len(raw) != size:
                raise ValueError("truncated OTLP body")
            received = time.monotonic_ns()
            body = json.loads(raw)
            if not isinstance(body, dict):
                raise ValueError("invalid OTLP envelope")
        except (ValueError, KeyError, TypeError):
            self.send_error(400)
            return
        artifact = self.server.artifacts.put(raw)
        self.server.artifacts.append("otlp.jsonl", {"collector_region": self.server.region, "received_ns": received,
                                                   "path": self.path, "body": artifact})
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"{}")

    def log_message(self, _format, *args):
        return


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bind", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--region", choices=("east", "west"), required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(mode=0o700)
    with ThreadingHTTPServer((args.bind, args.port), Handler) as server:
        server.region = args.region
        server.artifacts = Artifacts(args.out)
        server.serve_forever()


if __name__ == "__main__":
    main()
