# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Juniper adapter registry service.

Operators publish adapter versions here (the weights already live in the BlobStore); the router
reads a snapshot, engines resolve ``latest``, and node syncers fetch the static adapter list.
Everything is served under /internal/ on the control node and is not exposed to tenants.
"""
import json
import hmac
import os
import re
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parent))

import names  # noqa: E402
from blobstore import BlobStore  # noqa: E402
from catalog_v2 import Catalog, Problem  # noqa: E402
from store import NotFound, Store  # noqa: E402

VERSION_ROUTE = re.compile(r"^/internal/v1/adapters/([^/]+)/versions/([0-9]+)$")
LATEST_ROUTE = re.compile(r"^/internal/v1/adapters/([^/]+)/latest$")
ADAPTER_ROUTE = re.compile(r"^/internal/v1/adapters/([^/]+)$")


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    # Headers and the small CAS reply are separate writes on a persistent connection.
    disable_nagle_algorithm = True
    server_version = "juniper-registry/1.4"

    def log_message(self, fmt, *args):
        if os.environ.get("JUNIPER_REGISTRY_ACCESS_LOG"):
            sys.stderr.write("registry: " + (fmt % args) + "\n")

    @property
    def store(self):
        return self.server.store

    def reply(self, status, body):
        data = json.dumps(body, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def fail(self, status, code, message):
        self.reply(status, {"error": {"code": code, "message": message}})

    def body(self):
        length = int(self.headers.get("Content-Length") or 0)
        if length > 1 << 20:
            raise ValueError("body too large")
        raw = self.rfile.read(length) if length else b"{}"
        value = json.loads(raw)
        if not isinstance(value, dict):
            raise ValueError("body must be an object")
        return value

    def catalog_v2(self, path):
        tenant = self.headers.get("X-Juniper-Tenant")
        if not tenant:
            return self.fail(400, "invalid_request", "tenant is required")
        parts = path.removeprefix("/internal/v2/adapters").removeprefix("/")
        try:
            status, body = self.server.catalog.request(
                tenant, self.command, parts.split("/") if parts else [],
                self.body() if self.command == "PUT" else {})
        except Problem as error:
            return self.fail(error.status, error.code, error.code)
        except ValueError as error:
            return self.fail(400, "invalid_request", str(error))
        return self.reply(status, body)

    def do_PUT(self):
        path = urlsplit(self.path).path
        if path.startswith("/internal/v2/adapters/"):
            return self.catalog_v2(path)
        return self.fail(404, "not_found", "no such route")

    def do_GET(self):
        url = urlsplit(self.path)
        if url.path == "/internal/v2/adapters" or url.path.startswith("/internal/v2/adapters/"):
            return self.catalog_v2(url.path)
        query = parse_qs(url.query)
        if url.path == "/healthz":
            return self.reply(200, {"ok": True})
        if url.path == "/internal/v2/engine-inventory":
            token = os.environ.get("JUNIPER_USAGE_TOKEN")
            value = self.headers.get("Authorization", "")
            if not token or not hmac.compare_digest(value, "Bearer " + token):
                return self.fail(404, "not_found", "no such route")
            return self.reply(200, self.server.catalog.engine_inventory())
        if url.path == "/internal/v1/snapshot":
            return self.reply(200, self.store.snapshot())
        if url.path == "/internal/v1/static":
            return self.reply(200, {"revision": self.store.revision(), "adapters": self.store.static_adapters()})
        if url.path == "/internal/v1/resolve":
            name = (query.get("name") or [""])[0]
            try:
                return self.reply(200, {"name": name, "version": self.store.resolve(name)})
            except NotFound:
                return self.fail(404, "adapter_not_found", "unknown adapter")
        match = ADAPTER_ROUTE.match(url.path)
        if match:
            try:
                return self.reply(200, self.store.adapter(match.group(1)))
            except NotFound:
                return self.fail(404, "adapter_not_found", "unknown adapter")
        return self.fail(404, "not_found", "no such route")

    def do_POST(self):
        url = urlsplit(self.path)
        try:
            body = self.body()
        except ValueError as error:
            return self.fail(400, "invalid_request", str(error))
        if url.path == "/internal/v1/adapters":
            name, version = body.get("name"), body.get("version")
            if not names.valid_name(name) or not names.valid_version(version):
                return self.fail(400, "invalid_request", "invalid adapter name or version")
            release = body.get("release") or names.release_for(name, version)
            blob_prefix = body.get("blob_prefix") or ""
            if body.get("base_model", "sim-7b-v1") not in names.BASE_MODELS or not blob_prefix.endswith("/"):
                return self.fail(400, "invalid_request", "invalid base model or blob prefix")
            revision = self.store.publish(name, version, release, blob_prefix, body.get("manifest_sha256", ""),
                                          body.get("base_model", "sim-7b-v1"), static=bool(body.get("static")))
            return self.reply(200, {"name": name, "version": version, "release": release, "revision": revision})
        match = LATEST_ROUTE.match(url.path)
        if match:
            version = body.get("version")
            if not names.valid_version(version):
                return self.fail(400, "invalid_request", "invalid version")
            try:
                revision = self.store.set_latest(match.group(1), version)
            except NotFound:
                return self.fail(404, "adapter_version_not_found", "unknown version")
            return self.reply(200, {"name": match.group(1), "latest": version, "revision": revision})
        return self.fail(404, "not_found", "no such route")

    def do_DELETE(self):
        path = urlsplit(self.path).path
        if path.startswith("/internal/v2/adapters/"):
            return self.catalog_v2(path)
        match = VERSION_ROUTE.match(urlsplit(self.path).path)
        if not match:
            return self.fail(404, "not_found", "no such route")
        try:
            revision = self.store.delete(match.group(1), int(match.group(2)))
        except NotFound:
            return self.fail(404, "adapter_version_not_found", "unknown version")
        return self.reply(200, {"name": match.group(1), "version": int(match.group(2)), "deleted": True,
                                "revision": revision})


class Registry(ThreadingHTTPServer):
    # A full fleet may resolve distinct aliases concurrently while fetchers check manifests.
    request_queue_size = 128
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address, store, catalog):
        super().__init__(address, Handler)
        self.store = store
        self.catalog = catalog


def main():
    data_dir = Path(os.environ.get("IDD_DATA_DIR", "/tmp"))
    state_dir = Path(os.environ.get("JUNIPER_STATE_DIR", data_dir / "juniper" / "state"))
    state_dir.mkdir(parents=True, exist_ok=True)
    store = Store(str(state_dir / "registry.db"))
    if store.empty():
        store.seed(str(Path(__file__).resolve().parent / "seed.json"))
    host, _, port = os.environ.get("JUNIPER_REGISTRY_LISTEN", "0.0.0.0:8090").rpartition(":")
    blobs = BlobStore.from_env() if "JUNIPER_BLOBSTORE" in os.environ else None
    catalog = Catalog(str(state_dir / "catalog-v2.db"), store.snapshot()["adapters"], blobs)
    server = Registry((host or "0.0.0.0", int(port)), store, catalog)
    sys.stderr.write("registry: revision %d, listening on %s:%s\n" % (store.revision(), host, port))
    server.serve_forever()


if __name__ == "__main__":
    main()
