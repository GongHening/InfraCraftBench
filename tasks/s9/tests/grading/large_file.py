# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""One published file longer than 2^31 bytes, served by a stand-in for the daemon's local API.

A real rollout of such a release would take minutes. The loader needs only the local API of
daemon-http.md and the published directory, so a sparse file and this server are enough.
"""
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
import secrets
import shutil
import threading

import oracle
from common import CHUNK, MODEL_LOCAL, canonical

SIZE = 2 ** 31 + CHUNK
VERSION = "large"
NAME = "layers-00.bin"


def manifest(size=SIZE):
    """The canonical manifest and root of one file of `size` zero bytes."""
    zeros = bytes(CHUNK)
    digest, whole = hashlib.sha256(zeros).hexdigest(), hashlib.sha256()
    chunks = [digest] * (size // CHUNK)
    for _ in chunks:
        whole.update(zeros)
    root = oracle.merkle([oracle.leaf_hash(NAME, i * CHUNK, CHUNK, digest) for i in range(len(chunks))]).hex()
    value = {"chunk_bytes": CHUNK, "format": "bramble-manifest-v2", "merkle_root": root, "model": MODEL_LOCAL,
             "total_bytes": size, "version": VERSION,
             "files": [{"bytes": size, "chunks": chunks, "name": NAME, "sha256": whole.hexdigest()}]}
    return canonical(value), root


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def answer(self):
        length = int(self.headers.get("Content-Length") or 0)
        body = json.loads(self.rfile.read(length) or b"{}")
        status, value = self.server.respond(self.command, self.path.split("?")[0], body)
        raw = b"" if value is None else json.dumps(value).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    do_GET = do_POST = do_PUT = do_DELETE = answer


class Daemon(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, root, path, chunks):
        super().__init__(("127.0.0.1", 0), Handler)
        self.root, self.path, self.leases, self.lock = root, path, {}, threading.Lock()
        self.release = {"blocked_reason": None, "bytes_on_disk": SIZE, "leases": 0, "model": MODEL_LOCAL, "path": path,
                        "root": root, "state": "published", "total_chunks": chunks, "verified_chunks": chunks,
                        "version": VERSION}
        self.url = "http://127.0.0.1:{}".format(self.server_address[1])
        threading.Thread(target=self.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()

    def respond(self, method, path, body):
        binding = {"model": MODEL_LOCAL, "version": VERSION, "root": self.root, "path": self.path}
        with self.lock:
            fixed = {"/healthz": {"node": "large", "ready": True},
                     "/v1/versions/{}/{}".format(MODEL_LOCAL, VERSION): dict(binding, state="ready"),
                     "/v1/models/{}/active".format(MODEL_LOCAL): dict(binding, previous_root=None),
                     "/v1/releases": {"node": "large", "releases": [self.release]},
                     "/v1/releases/" + self.root: self.release,
                     "/v1/leases": {"leases": list(self.leases.values())}}
            if method == "GET" and path in fixed:
                return 200, fixed[path]
            if method == "POST" and path == "/v1/leases" and body.get("root") == self.root:
                lease = {"lease_id": secrets.token_hex(8), "root": self.root,
                         "expires_in_ms": body.get("ttl_ms"), "holder": body.get("holder")}
                self.leases[lease["lease_id"]] = lease
                return 201, {k: lease[k] for k in ("expires_in_ms", "lease_id", "root")}
            known = re.fullmatch(r"/v1/leases/(.+)", path)
            if known and known[1] in self.leases:
                if method == "PUT":
                    return 200, {k: self.leases[known[1]][k] for k in ("expires_in_ms", "lease_id", "root")}
                if method == "DELETE":
                    del self.leases[known[1]]
                    return 204, None
        return 404, {"code": "NOT_FOUND", "message": "not found"}


def probe(engine, work):
    """Open the intact file, flip one byte past 2^31, and open it again."""
    raw, root = manifest()
    path = os.path.join(work, "large", "releases", root)
    os.makedirs(path)
    server = Daemon(root, path, SIZE // CHUNK)
    try:
        with open(os.path.join(path, "MANIFEST.json"), "wb") as handle:
            handle.write(raw)
        with open(os.path.join(path, NAME), "wb") as handle:
            handle.truncate(SIZE)
        out = {"root": root, "bytes": SIZE, "intact": engine.open(server.url, MODEL_LOCAL, VERSION, root, "large")}
        if out["intact"].get("ok"):
            engine.close_release("large")
        with open(os.path.join(path, NAME), "r+b") as handle:
            handle.seek(2 ** 31 + 4099)
            handle.write(b"\x5a")
        out["flipped"] = engine.open(server.url, MODEL_LOCAL, VERSION, root, "large")
        return out
    finally:
        server.shutdown()
        server.server_close()
        shutil.rmtree(os.path.join(work, "large"))
