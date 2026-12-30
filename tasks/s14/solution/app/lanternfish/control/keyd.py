#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""lf-control: tenants, API keys and the platform prompt library.

Admin routes (`/admin/v1/...`) need the admin token; internal routes (`/internal/v1/...`) are
used by the gateways and the engines and need the internal token. Configuration comes from
LF_CONTROL_CONFIG.
"""
import contextlib
import ctypes
import hmac
import json
import os
import re
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parent))
from store import Conflict, NotFound, SharedCapacityExceeded, Store  # noqa: E402

PROMPT_ID = re.compile(r"[a-z0-9][a-z0-9-]{0,39}")
MAX_BODY = 1 << 20


def same_token(given, expected):
    # As strings, a token with other than ASCII characters would raise an error instead of being wrong.
    return hmac.compare_digest(given.encode(), expected.encode())


class ControlServer(ThreadingHTTPServer):
    request_queue_size = 128

    def __init__(self, address, store, admin_token, internal_token):
        super().__init__(address, Handler)
        self.store = store
        self.admin_token = admin_token
        self.internal_token = internal_token


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "lf-control/0.9"
    # The head and the body of an answer leave together instead of waiting for an acknowledgement in between.
    wbufsize = -1
    disable_nagle_algorithm = True

    def log_message(self, fmt, *args):
        sys.stderr.write("control: " + (fmt % args) + "\n")

    # Plumbing ------------------------------------------------------------------------------------

    def send_json(self, status, value):
        data = json.dumps(value, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        if self.close_connection:
            self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(data)

    def send_error_json(self, status, code, message):
        self.send_json(status, {"error": {"type": "invalid_request_error" if status < 500 else "server_error",
                                          "code": code, "message": message}})

    def read_body(self):
        """The whole body, which must be read before any answer: the connection carries further requests."""
        length = self.headers.get("Content-Length") or "0"
        if not length.isdecimal() or int(length) > MAX_BODY:
            self.close_connection = True
            raise ValueError("unusable Content-Length")
        return self.rfile.read(int(length))

    def read_json(self):
        value = json.loads(self.body or b"{}")
        if not isinstance(value, dict):
            raise ValueError("body must be a JSON object")
        return value

    def bearer_ok(self, token):
        value = self.headers.get("Authorization", "")
        return value.startswith("Bearer ") and same_token(value[7:].strip(), token)

    def internal_ok(self):
        return same_token(self.headers.get("X-LF-Internal-Token", ""), self.server.internal_token)

    def route(self):
        parts = urlsplit(self.path)
        return parts.path.rstrip("/") or "/", parse_qs(parts.query)

    def dispatch(self, method):
        path, query = self.route()
        try:
            self.body = self.read_body()
            if path == "/healthz" and method == "GET":
                return self.send_json(200, {"ok": True})
            if path == "/metrics" and method == "GET":
                return self.metrics()
            if path.startswith("/internal/"):
                if not self.internal_ok():
                    return self.send_error_json(401, "invalid_api_key", "internal token required")
                return self.internal(method, path, query)
            if path.startswith("/admin/"):
                if not self.bearer_ok(self.server.admin_token):
                    return self.send_error_json(401, "invalid_api_key", "admin token required")
                return self.admin(method, path, query)
            return self.send_error_json(404, "not_found", "no such route")
        except NotFound as exc:
            return self.send_error_json(404, "not_found", "unknown " + str(exc))
        except SharedCapacityExceeded as exc:
            return self.send_error_json(409, "shared_capacity_exceeded", str(exc))
        except Conflict as exc:
            return self.send_error_json(409, "conflict", str(exc))
        except (ValueError, KeyError, TypeError) as exc:
            return self.send_error_json(400, "invalid_request", str(exc))

    def do_GET(self):
        self.dispatch("GET")

    def do_POST(self):
        self.dispatch("POST")

    def do_PATCH(self):
        self.dispatch("PATCH")

    def do_DELETE(self):
        self.dispatch("DELETE")

    # Routes --------------------------------------------------------------------------------------

    def metrics(self):
        keys, prompts, head = self.server.store.counts()
        lines = ["# TYPE lf_control_keys gauge"]
        for status in ("active", "revoked"):
            outcome = "ok" if status == "active" else "revoked"
            lines.append('lf_control_keys{outcome="%s"} %d' % (outcome, keys.get(status, 0)))
        lines += ["# TYPE lf_control_published_prompts gauge", "lf_control_published_prompts %d" % prompts,
                  "# TYPE lf_control_change_version gauge", "lf_control_change_version %d" % head]
        data = ("\n".join(lines) + "\n").encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def internal(self, method, path, query):
        store = self.server.store
        match = re.fullmatch(r"/internal/v1/keys/([0-9a-f]{64})", path)
        if match and method == "GET":
            return self.send_json(200, store.key_record(match.group(1)))
        if path == "/internal/v1/engine-policy" and method == "GET":
            return self.send_json(200, store.engine_policy())
        match = re.fullmatch(r"/internal/v1/prompts/([^/]+)", path)
        if match and method == "GET":
            return self.send_json(200, store.prompt(match.group(1)))
        if path == "/internal/v1/changes" and method == "GET":
            since = int(query.get("since", ["0"])[0])
            return self.send_json(200, store.changes(since))
        return self.send_error_json(404, "not_found", "no such route")

    def admin(self, method, path, query):
        store = self.server.store
        if path == "/admin/v1/tenants":
            if method == "GET":
                return self.send_json(200, {"data": store.tenants()})
            if method == "POST":
                body = self.read_json()
                tenant = store.create_tenant(body["tenant_id"], body["name"], body["prices_nano"],
                                             body["cache_quota_blocks"], body.get("shared_opt_in", False))
                return self.send_json(201, tenant)
        match = re.fullmatch(r"/admin/v1/tenants/(-?[0-9]+)", path)
        if match and method == "PATCH":
            return self.send_json(200, store.update_tenant(int(match.group(1)), self.read_json()))
        if path == "/admin/v1/keys":
            if method == "GET":
                tenant = query.get("tenant_id", [None])[0]
                return self.send_json(200, {"data": store.keys(tenant)})
            if method == "POST":
                body = self.read_json()
                return self.send_json(201, store.issue_key(body["tenant_id"]))
        match = re.fullmatch(r"/admin/v1/keys/([A-Za-z0-9._-]{1,64})/revoke", path)
        if match and method == "POST":
            return self.send_json(200, store.revoke_key(match.group(1)))
        if path == "/admin/v1/prompts":
            if method == "GET":
                return self.send_json(200, {"data": store.prompts()})
            if method == "POST":
                body = self.read_json()
                prompt_id, text = body["prompt_id"], body["text"]
                if not isinstance(prompt_id, str) or not PROMPT_ID.fullmatch(prompt_id):
                    raise ValueError("invalid prompt_id")
                if not isinstance(text, str) or not text or "\0" in text or len(text.encode()) > 16384:
                    raise ValueError("text must be 1 to 16384 bytes without NUL")
                result, created = store.publish(prompt_id, text)
                return self.send_json(201 if created else 200, result)
        match = re.fullmatch(r"/admin/v1/prompts/([a-z0-9-]{1,40})", path)
        if match and method == "DELETE":
            return self.send_json(200, store.unpublish(match.group(1)))
        return self.send_error_json(404, "not_found", "no such route")


def bootstrap(store, config):
    """Creates the tenants, keys and prompts of the deployment that never existed.

    An interrupted first start is completed by the next one, and later changes by the operator stay.
    """
    for tenant in config.get("tenants", []):
        with contextlib.suppress(Conflict):
            store.create_tenant(tenant["tenant_id"], tenant["name"], tenant["prices_nano"],
                                tenant["cache_quota_blocks"], tenant.get("shared_opt_in", False))
        for key in tenant.get("keys", []):
            with contextlib.suppress(Conflict):
                store.issue_key(tenant["tenant_id"], key=key["key"], key_id=key["key_id"])
    for prompt in config.get("prompts", []):
        try:
            store.prompt(prompt["prompt_id"])
        except NotFound:
            store.publish(prompt["prompt_id"], prompt["text"])


class PromptBlockMeter:
    """Counts the full blocks of a published prefix: BOS, SYSTEM, the text and END."""

    def __init__(self, block_tokens):
        if type(block_tokens) is not int or block_tokens <= 0:
            raise ValueError("block_tokens must be a positive integer")
        self.block_tokens = block_tokens
        path = os.environ.get("LF_SIMTOK_LIBRARY", "/opt/infracraftbench/lib/libsimtok.so")
        self.library = ctypes.CDLL(path)
        self.library.simtok_load.argtypes = [ctypes.c_char_p, ctypes.POINTER(ctypes.c_void_p)]
        self.library.simtok_load.restype = ctypes.c_int32
        self.library.simtok_encode.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_size_t,
                                               ctypes.POINTER(ctypes.c_uint32), ctypes.c_size_t]
        self.library.simtok_encode.restype = ctypes.c_size_t
        self.library.simtok_free.argtypes = [ctypes.c_void_p]
        self.library.simtok_free.restype = None
        self.handle = ctypes.c_void_p()
        vocab = os.environ.get("LF_SIMTOK_MERGES", "/opt/infracraftbench/share/simtok-v0.merges")
        if self.library.simtok_load(os.fsencode(vocab), ctypes.byref(self.handle)):
            raise RuntimeError("could not load the prompt tokenizer")

    def __call__(self, text):
        encoded = text.encode("utf-8")
        text_tokens = self.library.simtok_encode(self.handle, encoded, len(encoded), None, 0)
        return (text_tokens + 3) // self.block_tokens

    def close(self):
        self.library.simtok_free(self.handle)


def main():
    config = json.loads(os.environ["LF_CONTROL_CONFIG"])
    data = Path(os.environ.get("IDD_DATA_DIR", ".")) / "control"
    data.mkdir(parents=True, exist_ok=True)
    meter = PromptBlockMeter(config.get("block_tokens", 16))
    store = Store(str(data / "control.sqlite3"), shared_capacity=config.get("shared_capacity_blocks"),
                  measure_blocks=meter)
    bootstrap(store, config.get("bootstrap", {}))
    host, _, port = config.get("listen", "0.0.0.0:8300").rpartition(":")
    server = ControlServer((host, int(port)), store, config["admin_token"], config["internal_token"])
    sys.stderr.write("control: listening on %s:%s\n" % (host, port))
    try:
        server.serve_forever()
    finally:
        server.server_close()
        meter.close()


if __name__ == "__main__":
    main()
