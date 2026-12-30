# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Entry point of every Quarry container: the HTTP listener, and the role that QUARRY_ROLE names behind it."""
from contextlib import suppress
import hmac
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import itertools
import json
import os
from pathlib import Path
from queue import SimpleQueue
import re
import signal
import sys
import threading
import time
from urllib.parse import unquote
import uuid

from observability import context, Telemetry
from quarry import compact, Error, is_match, required
from storage import Bucket


class Application:
    """The settings of the process, and its role.

    A role has the actions that other services can call, by name, and the methods start, ready and stop. `start` is
    repeated until it succeeds, and `stop` gets a function that waits for the requests under way."""

    def __init__(self):
        self.settings = json.loads(Path(os.environ["QUARRY_SETTINGS"]).read_bytes())
        if "credentials" not in self.settings:
            root = Path(os.environ.get("QUARRY_SECRETS", "/var/run/quarry"))
            self.settings["credentials"] = {
                "internal": (root / "internal/secret").read_bytes().hex(),      # random bytes do not fit into a header
                **{name: (root / name / "token").read_text() for name in ("blobstore", "operator", "health")},
                "tenants": {name: (root / "tenants" / name).read_text() for name in self.settings["config"]["tenants"]}}
        credentials = self.settings["credentials"]
        self.known = [*((kind, None, credentials[kind]) for kind in ("internal", "operator", "health")),
                      *(("tenant", name, secret) for name, secret in credentials["tenants"].items())]
        self.name = os.environ["QUARRY_ROLE"]
        self.version = int(os.environ.get("QUARRY_VERSION", "1"))
        self.pod = os.environ.get("QUARRY_POD", self.name)
        self.errors = {row["code"]: row for row in json.loads(Path(os.environ["ERRORS"]).read_bytes())["codes"]}
        self.telemetry = Telemetry(self.settings["otlp_endpoint"])
        self.role = self.create()
        self.role.actions["version"] = lambda _: {"pod": self.pod, "binary_version": self.version}

    def create(self):
        bucket = Bucket(self.settings)
        if self.name == "gateway":
            from gateway import Gateway
            service = os.environ.get("QUARRY_SERVICE", self.pod)
            return Gateway(self.settings, bucket, self.telemetry, self.pod, service, self.version)
        if self.name == "generator":
            from generation import Generator
            return Generator(self.settings, os.environ["TEMPLATES"], os.environ["SIMTOK_VOCAB"])
        import hng
        library = hng.load_library(os.environ["HNG_LIB"])
        if self.name == "shard":
            from index import Shard
            return Shard(self.settings, bucket, library, self.telemetry, int(os.environ["QUARRY_SHARD"]), self.pod)
        if self.name == "ingest":
            from election import Election
            return Election(self.settings, bucket, library, self.telemetry, self.pod)
        raise ValueError("unknown QUARRY_ROLE " + self.name)

    def start(self):
        """Start the role. What it needs may be starting too."""
        while True:
            try:
                return self.role.start()
            except Exception as error:
                report("start", error)
                time.sleep(.3)

    def show_readiness(self, path):
        """Keep a file for as long as the role is ready, for a probe that cannot send the health token."""
        while True:
            if self.role.ready():
                path.touch()
            else:
                path.unlink(missing_ok=True)
            time.sleep(.5)

    def identify(self, authorization):
        """The kind of the credential in an Authorization header, and the tenant that it belongs to."""
        scheme, _, token = (authorization or "").partition(" ")
        if scheme.lower() == "bearer":
            for kind, tenant, secret in self.known:
                if hmac.compare_digest(token.encode(), secret.encode()):
                    return kind, tenant
        return None, None


def report(what, error):
    """Log a failure by its type: its text could contain what must not be logged."""
    print(f"{what} failed: {type(error).__name__}", file=sys.stderr, flush=True)


class QuarryHTTPServer(ThreadingHTTPServer):
    # Several services call an instance at the same moment. Its accept loop may be slowed down by a CPU limit, and
    # must catch up without dropping handshakes at the default backlog of five connections.
    request_queue_size = 128

    def __init__(self, *args, **options):
        super().__init__(*args, **options)
        self.open, self.changed = 0, threading.Condition()

    def process_request(self, request, client_address):
        with self.changed:
            self.open += 1
        super().process_request(request, client_address)

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            with self.changed:
                self.open -= 1
                self.changed.notify_all()

    def drain(self, timeout):
        """Wait until no request is under way."""
        with self.changed:
            self.changed.wait_for(lambda: not self.open, timeout)

    def handle_error(self, request, client_address):
        report("connection", sys.exc_info()[1])


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True      # an event must not wait for the acknowledgement of the one before it
    timeout = 30                        # seconds for a peer that neither sends nor reads

    def log_message(self, *_):
        pass

    def begin(self, status, headers):
        """Send the status line and the headers. The end of the connection ends the response."""
        self.status = status
        self.send_response(status)
        for name, value in {"X-Quarry-Version": self.server.app.version, "X-Quarry-Request-Id": self.request_id,
                            "Connection": "close", **headers}.items():
            self.send_header(name, str(value))
        self.end_headers()

    def reply(self, status, data=b"", headers=None):
        raw = data if isinstance(data, bytes) else compact(data)
        self.begin(status, {"Content-Type": "application/json", "Content-Length": len(raw), **(headers or {})})
        if self.command != "HEAD":
            self.wfile.write(raw)

    def event(self, kind, value):
        """Send one server-sent event."""
        self.wfile.write(b"event: " + kind.encode() + b"\ndata: " + compact(value) + b"\n\n")

    def pass_on(self, events):
        """Reply to another service with one JSON value per line, but with an error if it fails before the first one."""
        first = next(events)

        def send(write, *args):
            with suppress(OSError):
                write(*args)
                return True
            return False

        connected = send(self.begin, 200, {"Content-Type": "application/x-ndjson"})
        try:
            for event in itertools.chain([first], events):
                connected = connected and send(self.wfile.write, compact(event) + b"\n")
                if not connected and self.server.app.name == "generator":
                    return      # the coordinator has given up or turned to another generator
                # A coordinator finishes the answer for a gateway that has gone: it is charged, and its key returns it.
        except Error as error:
            if connected:
                send(self.wfile.write, compact(["error", {"code": error.code, "definite": error.definite}]) + b"\n")

    def body(self):
        """The JSON body of the request, {} without one."""
        app, length = self.server.app, self.unread
        if app.name == "gateway" and length > app.settings["config"]["ingest"]["max_document_bytes"] + 65536:
            raise Error("PAYLOAD_TOO_LARGE")
        raw, self.unread = self.rfile.read(length), 0
        try:
            return json.loads(raw.decode("utf-8"), parse_constant=no_constant) if raw else {}
        except (ValueError, RecursionError):
            raise Error("BAD_REQUEST") from None

    def discard(self):
        """Read the rest of a refused request: to close before that could cost its sender the response."""
        self.connection.settimeout(1)
        limit = time.monotonic() + 3
        while self.unread > 0 and time.monotonic() < limit:
            data = self.rfile.read1(min(self.unread, 1 << 16))
            if not data:
                break
            self.unread -= len(data)

    def serve(self):
        app, length = self.server.app, self.headers.get("Content-Length", "0")
        required(is_match(r"[0-9]{1,15}", length))
        self.unread = int(length)
        path, _, query = self.path.partition("?")
        route = unquote(path)
        credential, self.tenant = app.identify(self.headers.get("Authorization"))
        if route in ("/readyz", "/livez"):
            if credential != "health":
                raise Error("PERMISSION_DENIED" if credential in ("operator", "tenant") else "UNAUTHENTICATED")
            return self.reply(200 if route == "/livez" or app.role.ready() else 503)
        action = app.role.actions.get(route.removeprefix("/")) if self.command == "POST" else None
        if credential == "internal" and (action or app.name != "gateway"):
            if action is None:
                raise Error("NOT_FOUND")
            result = action(self.body())
            return self.reply(200, result) if isinstance(result, dict) else self.pass_on(result)
        if app.name != "gateway":
            raise Error("UNAUTHENTICATED")
        app.role.serve(self, credential, route, query)

    def describe(self, error):
        """The error object of a response."""
        rule = self.server.app.errors[error.code]
        body = dict(code=error.code, message=rule["when"], definite=error.definite,
                    retryable=error.definite and rule["retryable"] is not False)
        if self.trace["parent"]:
            body["trace_id"] = self.trace["trace"]
        return body

    def refuse(self, error):
        if error.code in Error.INTERNAL:
            status, body = 503, dict(code=error.code, message=Error.INTERNAL[error.code], definite=error.definite,
                                     retryable=True)
        else:
            status, body = self.server.app.errors[error.code]["status"], self.describe(error)
        headers = {"X-Quarry-Definite": str(error.definite).lower()}
        if status == 429 or status == 503 and error.definite:
            headers["Retry-After-Ms"] = error.after if error.after is not None else 100
        self.reply(status, {"error": body}, headers)

    def handle_request(self):
        """Answer one request. Every failure before the status line becomes an error response."""
        given = self.headers.get("X-Quarry-Request-Id")
        self.request_id = given if given and re.fullmatch(r"[!-~]{1,256}", given) else str(uuid.uuid4())
        self.trace = context(self.headers.get("traceparent"))
        self.tenant, self.route, self.status, self.unread = None, "admin", None, 0
        began = time.time_ns()
        try:
            self.serve()
        except Exception as error:
            if isinstance(error, (OSError, HTTPException)):
                error = Error("UNAVAILABLE", False)
            elif not isinstance(error, Error):
                report("request", error)
                error = Error("INTERNAL", False)
            if self.status is None:
                with suppress(OSError):
                    self.refuse(error)
        if self.server.app.name == "gateway" and self.status is not None:
            self.server.app.role.record(self, self.status, began)
        with suppress(OSError):
            self.discard()

    do_GET = do_HEAD = do_POST = do_PUT = do_DELETE = do_PATCH = do_OPTIONS = handle_request


def no_constant(name):
    raise ValueError(name + " is not JSON")


def main():
    # A handler may interrupt the main thread anywhere, and unlike an Event a SimpleQueue allows that while it waits.
    stopping = SimpleQueue()
    signal.signal(signal.SIGTERM, lambda *_: stopping.put(None))
    app = Application()
    address = os.environ.get("QUARRY_BIND", "0.0.0.0"), int(os.environ.get("QUARRY_PORT", "7070"))
    server = QuarryHTTPServer(address, Handler)
    server.app = app
    # The listener answers from the beginning, so that other services tell a starting instance from a dead one.
    threading.Thread(target=server.serve_forever, daemon=True).start()
    threading.Thread(target=app.start, daemon=True).start()
    if "QUARRY_READY_FILE" in os.environ:
        threading.Thread(target=app.show_readiness, args=(Path(os.environ["QUARRY_READY_FILE"]),), daemon=True).start()
    stopping.get()
    app.role.stop(server.drain)
    app.telemetry.flush(.3)
    os._exit(0)     # without waiting for pool threads that still call an instance that has gone


if __name__ == "__main__":
    main()
