# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Juniper adapter registry service.

The router resolves and administers the tenants' adapters here, engines follow deletions and pins, and
node syncers fetch artifact descriptions. Everything is served under /internal/ on the control node and
is not exposed to tenants.
"""
import hmac
import json
import os
import sqlite3
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parent))

from blobstore import BlobStore  # noqa: E402
from catalog_v2 import Catalog, Problem  # noqa: E402
from leases import LEASE_SECONDS, Leases  # noqa: E402
from legacy import legacy_adapters  # noqa: E402

# A node that has been silent for this long is lost, and its pins move. A restart of its engine takes less.
LOST_SECONDS = 5.0
# A publication reads the manifest while its client waits.
MANIFEST_SECONDS = 5.0


def json_object(content):
    """The object in a request body. A request without a body stands for an empty one."""
    value = json.loads(content or b"{}")
    if not isinstance(value, dict):
        raise ValueError("body must be an object")
    return value


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    # Headers and the small CAS reply are separate writes on a persistent connection.
    disable_nagle_algorithm = True
    server_version = "juniper-registry/1.4"

    def log_message(self, fmt, *args):
        if os.environ.get("JUNIPER_REGISTRY_ACCESS_LOG"):
            sys.stderr.write("registry: " + (fmt % args) + "\n")

    def reply(self, status, body):
        data = json.dumps(body, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def fail(self, status, code, message):
        self.reply(status, {"error": {"code": code, "message": message}})

    def catalog_v2(self, path, content):
        tenant = self.headers.get("X-Juniper-Tenant")
        if not tenant:
            return self.fail(400, "invalid_request", "tenant is required")
        parts = path.removeprefix("/internal/v2/adapters").split("/")[1:]
        catalog, leases = self.server.catalog, self.server.leases
        try:
            status, body = catalog.request(tenant, self.command, parts,
                                           json_object(content) if self.command == "PUT" else {})
        except Problem as error:
            return self.fail(error.status, error.code, error.code)
        except ValueError as error:
            return self.fail(400, "invalid_request", str(error))
        if self.command != "GET":
            revision = catalog.revision()
            leases.advance(revision)
            if "deleted" in body:
                # Also when the version was deleted before: that delete may still be waiting for an engine.
                leases.settle(revision)
        return self.reply(status, body)

    def engine_inventory(self, query):
        """What the engines need of the catalog. With `node` and `applied` it is the poll that renews a lease."""
        token = os.environ.get("JUNIPER_USAGE_TOKEN")
        if not token or not hmac.compare_digest(self.headers.get("Authorization", ""), "Bearer " + token):
            return self.fail(404, "not_found", "no such route")
        reply = {"lease_ms": int(LEASE_SECONDS * 1000)}
        if "node" in query:
            try:
                applied = int(query["applied"][0])
            except (KeyError, ValueError):
                return self.fail(400, "invalid_request", "applied must be a catalog revision")
            if self.server.leases.renew(query["node"][0], applied) == applied:
                return self.reply(200, {"revision": applied, **reply})
        revision, releases = self.server.catalog.engine_inventory()
        return self.reply(200, {"revision": revision, "releases": releases, **reply})

    def answer(self):
        # Read also where none is used. The tenants' requests share connections, and the next one starts after the body.
        content = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        url = urlsplit(self.path)
        if url.path == "/internal/v2/adapters" or url.path.startswith("/internal/v2/adapters/"):
            return self.catalog_v2(url.path, content)
        if self.command == "GET" and url.path == "/internal/v2/engine-inventory":
            return self.engine_inventory(parse_qs(url.query))
        if self.command == "GET" and url.path == "/healthz":
            return self.reply(200, {"ok": True})
        return self.fail(404, "not_found", "no such route")

    do_GET = do_PUT = do_DELETE = answer


class Registry(ThreadingHTTPServer):
    # A full fleet may resolve distinct aliases concurrently while fetchers check manifests.
    request_queue_size = 128
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address, catalog, leases):
        super().__init__(address, Handler)
        self.catalog = catalog
        self.leases = leases


def keep_pins(catalog, leases):
    """Move the pins of lost nodes, for as long as the process lives."""
    while True:
        time.sleep(1)
        try:
            if catalog.move_pins():
                leases.advance(catalog.revision())
        except sqlite3.Error as error:
            sys.stderr.write("registry: moving pins: %s\n" % error)


def main():
    data_dir = Path(os.environ.get("IDD_DATA_DIR", "/tmp"))
    state_dir = Path(os.environ.get("JUNIPER_STATE_DIR", data_dir / "juniper" / "state"))
    state_dir.mkdir(parents=True, exist_ok=True)
    legacy = legacy_adapters(state_dir / "registry.db", Path(__file__).resolve().parent / "seed.json")
    host, _, port = os.environ.get("JUNIPER_REGISTRY_LISTEN", "0.0.0.0:8090").rpartition(":")
    blobs = BlobStore.from_env(give_up=MANIFEST_SECONDS)
    catalog = Catalog(str(state_dir / "catalog-v2.db"), legacy, blobs,
                      nodes=lambda: leases.heard_within(LOST_SECONDS))
    leases = Leases([node for node in os.environ["JUNIPER_FLEET_NODES"].split(",") if node], catalog.revision())
    threading.Thread(target=keep_pins, args=(catalog, leases), daemon=True).start()
    server = Registry((host or "0.0.0.0", int(port)), catalog, leases)
    sys.stderr.write("registry: revision %d, listening on %s:%s\n" % (catalog.revision(), host, port))
    server.serve_forever()


if __name__ == "__main__":
    main()
