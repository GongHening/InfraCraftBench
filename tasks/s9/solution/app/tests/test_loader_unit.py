#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Loader unit tests with a fake daemon (no deployment needed).

    PYTHONPATH=loader python3 -m unittest discover -s tests -p 'test_*.py'
"""
import hashlib
import json
import os
import sys
import struct
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "loader"))

import bramble_loader  # noqa: E402


class FakeDaemon(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, status, value=None):
        body = b"" if value is None else json.dumps(value).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        parts = self.path.strip("/").split("/")
        if parts[:2] == ["v1", "versions"] and len(parts) == 4:
            state = self.server.versions.get((parts[2], parts[3]))
            if state is None:
                return self.reply(404, {"code": "NOT_FOUND", "message": "unknown"})
            return self.reply(200, {"model": parts[2], "version": parts[3], "state": state, "root": self.server.digest, "path": self.server.root})
        self.reply(404, {"code": "NOT_FOUND", "message": "no route"})

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))) or b"{}")
        if self.path != "/v1/leases":
            return self.reply(404)
        self.server.pins.append(body)
        self.reply(201, {"root": self.server.digest, "lease_id": "lease-unit", "expires_in_ms": body["ttl_ms"]})

    def do_DELETE(self):
        self.server.unpins.append(self.path)
        self.reply(204)


class LoaderTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.files = {"a.bin": os.urandom(70000), "b.bin": b"tiny"}
        entries, leaves = [], []
        for name, data in sorted(self.files.items()):
            with open(os.path.join(self.tmp.name, name), "wb") as handle:
                handle.write(data)
            digest = hashlib.sha256(data).digest()
            leaves.append(hashlib.sha256(b"\0bramble-leaf-v2\0" + name.encode() + b"\0" +
                                         struct.pack(">QQ", 0, len(data)) + digest).digest())
            entries.append({"bytes": len(data), "name": name, "chunks": [digest.hex()], "sha256": digest.hex()})
        root = hashlib.sha256(b"\1" + leaves[0] + leaves[1]).hexdigest()
        manifest = {"format": "bramble-manifest-v2", "chunk_bytes": 4194304, "merkle_root": root, "files": entries, "model": "m", "total_bytes": sum(e["bytes"] for e in entries), "version": "v1"}
        with open(os.path.join(self.tmp.name, "MANIFEST.json"), "w", encoding="utf-8") as handle:
            json.dump(manifest, handle, sort_keys=True, separators=(",", ":"))
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), FakeDaemon)
        self.server.root, self.server.digest = self.tmp.name, root
        self.server.versions = {("m", "v1"): "ready", ("m", "v2"): "downloading"}
        self.server.pins, self.server.unpins = [], []
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.loader = bramble_loader.Loader("http://127.0.0.1:{}".format(self.server.server_port), holder="unit")

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()

    def test_open_maps_files_and_pins(self):
        with self.loader.open("m", "v1", verify=True) as release:
            for name, data in self.files.items():
                self.assertEqual(bytes(release.files[name]), data)
        self.assertEqual(self.server.pins[0]["holder"], "unit")
        self.assertEqual(self.server.pins[0]["root"], self.server.digest)
        self.assertEqual(self.server.unpins, ["/v1/leases/lease-unit"])

    def test_not_ready_and_unknown(self):
        with self.assertRaises(bramble_loader.BrambleError):
            self.loader.open("m", "v2")
        with self.assertRaises(bramble_loader.BrambleError):
            self.loader.open("m", "v9")

    def test_size_mismatch(self):
        with open(os.path.join(self.tmp.name, "b.bin"), "ab") as handle:
            handle.write(b"!")
        with self.assertRaises(bramble_loader.BrambleError):
            self.loader.open("m", "v1")


if __name__ == "__main__":
    unittest.main()
