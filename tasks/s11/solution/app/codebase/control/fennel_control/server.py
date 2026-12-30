# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""HTTP surface of the control plane: admin, billing and the internal API of engines and gateway."""
from __future__ import annotations

import json
import logging
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

from .ledger import Ledger, LedgerError
from .registry import Registry
from .serving import ConfigError, ServingConfigStore
from .settings import Settings

MAX_BODY = 1 << 20
MAX_RANGE_S = 31 * 86400
log = logging.getLogger("control")


class App:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.registry = Registry(settings.engines, settings.heartbeat_timeout_s)
        self.serving = ServingConfigStore(settings.state_dir / "serving.json", settings.engines)
        self.ledger = Ledger(settings.state_dir / "ledger.sqlite3")
        self.flush_lock = threading.Lock()

    def close(self) -> None:
        self.ledger.close()

    def flush_engines(self) -> tuple[bool, dict]:
        results = {}
        ok = True
        with self.flush_lock:
            for node, address in sorted(self.registry.addresses().items()):
                request = urllib.request.Request("http://%s/v1/engine/flush" % address, data=b"{}", method="POST",
                                                 headers={"Content-Type": "application/json"})
                try:
                    with urllib.request.urlopen(request, timeout=8) as response:
                        results[node] = json.loads(response.read() or b"{}")
                except (OSError, ValueError) as exc:
                    ok = False
                    results[node] = {"error": str(exc)}
        return ok, results


class Handler(BaseHTTPRequestHandler):
    server_version = "fennel-control/2.2"
    protocol_version = "HTTP/1.1"

    @property
    def app(self) -> App:
        return self.server.app  # type: ignore[attr-defined]

    def log_message(self, fmt, *args):
        log.debug("%s %s", self.address_string(), fmt % args)

    # -- helpers -------------------------------------------------------------------------------
    def _send(self, status: int, doc, headers: dict | None = None) -> None:
        body = json.dumps(doc, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)

    def _error(self, status: int, typ: str, code: str, message: str, headers: dict | None = None) -> None:
        self._send(status, {"error": {"type": typ, "code": code, "message": message}}, headers)

    def _bearer(self) -> str:
        auth = self.headers.get("Authorization", "")
        return auth[7:] if auth.startswith("Bearer ") else ""

    def _require(self, token: str) -> bool:
        if token and self._bearer() == token:
            return True
        self._error(401, "authentication_error", "invalid_api_key", "invalid credentials")
        return False

    def _internal_ok(self) -> bool:
        token = self.app.settings.internal_token
        if not token or self._bearer() == token:
            return True
        self._error(401, "authentication_error", "invalid_api_key", "invalid internal token")
        return False

    def _body(self):
        length = int(self.headers.get("Content-Length") or 0)
        if length > MAX_BODY:
            raise ValueError("body too large")
        raw = self.rfile.read(length) if length else b""
        return json.loads(raw) if raw else None

    # -- routes ----------------------------------------------------------------------------------
    def do_GET(self):
        url = urlsplit(self.path)
        query = parse_qs(url.query)
        if url.path == "/healthz":
            return self._send(200, {"ok": True})
        if url.path == "/readyz":
            return self._send(200 if self.app.registry.all_ready() else 503, {"ready": self.app.registry.all_ready()})
        if url.path == "/admin/v1/serving-config":
            if self._require(self.app.settings.admin_token):
                self._send(200, self.app.serving.public_view(self.app.registry.ready_nodes()))
            return
        if url.path == "/admin/v1/replicas":
            if self._require(self.app.settings.admin_token):
                self._send(200, {"replicas": self.app.registry.listing()})
            return
        if url.path == "/admin/v1/usage/records":
            if self._require(self.app.settings.admin_token):
                try:
                    lo, hi = int(query["from"][0]), int(query["to"][0])
                except (KeyError, ValueError, IndexError):
                    return self._error(400, "invalid_request_error", "invalid_parameter", "from and to are epoch milliseconds")
                self._send(200, {"object": "list", "data": self.app.ledger.records(lo, hi)})
            return
        if url.path == "/v1/billing/usage":
            tenant = self.app.settings.tenants.get(self._bearer())
            if tenant is None:
                return self._error(401, "authentication_error", "invalid_api_key", "invalid API key")
            try:
                lo, hi = int(query["from"][0]), int(query["to"][0])
            except (KeyError, ValueError, IndexError):
                return self._error(400, "invalid_request_error", "invalid_parameter", "from and to are epoch seconds")
            if lo >= hi or hi - lo > MAX_RANGE_S:
                return self._error(400, "invalid_request_error", "invalid_parameter", "invalid range")
            return self._send(200, {"object": "billing.usage", "tenant": tenant, "from": lo, "to": hi,
                                    "data": self.app.ledger.usage(tenant, lo, hi)})
        if url.path == "/internal/v1/replicas":
            if self._internal_ok():
                self._send(200, {"replicas": self.app.registry.listing()})
            return
        if url.path == "/internal/v1/serving-config":
            if self._internal_ok():
                node = query.get("node", [None])[0]
                self._send(200, self.app.serving.internal_view(node))
            return
        self._error(404, "not_found_error", "not_found", "unknown route")

    def do_PUT(self):
        url = urlsplit(self.path)
        if url.path != "/admin/v1/serving-config":
            return self._error(404, "not_found_error", "not_found", "unknown route")
        if not self._require(self.app.settings.admin_token):
            return
        try:
            body = self._body()
        except ValueError:
            return self._error(400, "invalid_request_error", "invalid_serving_config", "body is not JSON")
        try:
            doc = self.app.serving.put(body)
        except ConfigError as exc:
            headers = {"Retry-After": "1", "X-Fennel-Definite": "true"} if exc.status == 409 else None
            return self._send(exc.status, exc.body(), headers)
        except OSError as exc:
            log.error("cannot store the serving config: %s", exc)
            return self._error(500, "internal_error", "internal", "cannot store the serving config")
        self._send(200, doc)

    def do_POST(self):
        url = urlsplit(self.path)
        if url.path == "/admin/v1/flush":
            if not self._require(self.app.settings.admin_token):
                return
            ok, results = self.app.flush_engines()
            return self._send(200 if ok else 502, {"flushed": ok, "engines": results})
        if not url.path.startswith("/internal/"):
            return self._error(404, "not_found_error", "not_found", "unknown route")
        if not self._internal_ok():
            return
        try:
            body = self._body()
        except ValueError:
            return self._error(400, "invalid_request_error", "invalid_json", "body is not JSON")
        if url.path == "/internal/v1/heartbeat":
            try:
                replica = self.app.registry.heartbeat(body or {})
                if replica.ready:
                    self.app.serving.acknowledge(replica.node, replica.config_version)
            except (ValueError, TypeError) as exc:
                return self._error(400, "invalid_request_error", "invalid_heartbeat", str(exc))
            return self._send(200, {"node": replica.node, "config_version": self.app.serving.version})
        if url.path == "/internal/v1/usage":
            try:
                self.app.ledger.add(body or {})
            except LedgerError as exc:
                return self._error(400, "invalid_request_error", "invalid_usage", str(exc))
            return self._send(201, {"recorded": True})
        self._error(404, "not_found_error", "not_found", "unknown route")


class ControlServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, settings: Settings):
        super().__init__((settings.listen_host, settings.listen_port), Handler)
        self.app = App(settings)
        self.shutdown_requested = False


def build_server(settings: Settings) -> ControlServer:
    return ControlServer(settings)
