"""Private rack relay and recording alert endpoint."""
from observations import fragment_write, misplaced_write
import collections
import hashlib
import http.client
import json
from pathlib import Path
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LIMIT = 16 * 1024 * 1024
RATE = 312_500_000
READ = 0.040
WRITE = 0.040
FLUSH = 0.200
root = Path(sys.argv[1])
nodes = json.loads((root / "fabric.json").read_text())
sources = {row["backend_ip"]: name for name, row in nodes.items()}
lock = threading.Lock()
buckets = collections.Counter()
alerts = set()
clock = time.monotonic
origin = clock()
next_free = {}
slow_targets = {}
events = open(root / "fabric.jsonl", "a", buffering=1)
events.write(json.dumps({"origin": origin}) + "\n")


def config():
    return json.loads((root / "controls.json").read_text())


def record(row):
    with lock:
        events.write(json.dumps(row, separators=(",", ":")) + "\n")


def move(src, dest, kind, n):
    if not n:
        return
    now = clock()
    source_rack = nodes.get(src, {}).get("rack", "core")
    dest_rack = nodes.get(dest, {}).get("rack", "core")
    with lock:
        if source_rack != dest_rack:
            racks = [(source_rack, "out"), (dest_rack, "in")]
            for rack, direction in racks:
                if rack != "core":
                    key = (rack, direction)
                    start = max(now, next_free.get(key, now))
                    next_free[key] = start + n / RATE
                    now = next_free[key]
                    if kind == "bg":
                        buckets[(int((now-origin)*10), "rack", rack, direction, kind)] += n
        if src in nodes:
            buckets[(int((now-origin)*10), "node", src, "out", kind)] += n
        if dest in nodes:
            buckets[(int((now-origin)*10), "node", dest, "in", kind)] += n
    time.sleep(max(0, now - clock()))


def flush_buckets():
    while True:
        time.sleep(0.5)
        with lock:
            if buckets:
                events.write(json.dumps({"wire": [[*key, size] for key, size in sorted(buckets.items())]}) + "\n")
                buckets.clear()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def send_body(self, code, body=b"", headers=()):
        self.send_response_only(code)
        for key, value in headers:
            if key.lower() not in ("connection", "transfer-encoding", "content-length"):
                self.send_header(key, value)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        if body:
            self.wfile.write(body)

    def serve(self):
        self.connection.settimeout(8)
        try:
            n = int(self.headers.get("Content-Length", "0"))
            if not 0 <= n <= LIMIT:
                self.send_body(413)
                return
            body = self.rfile.read(n)
            if self.server.target == "alerts":
                digest = hashlib.sha256(body).hexdigest()
                with lock:
                    code = 204 if digest in alerts else 503
                    alerts.add(digest)
                record({"alert": body.decode("utf-8", "replace"), "status": code,
                        "sha256": digest, "time": clock()})
                self.send_body(code)
                return
            target, port, background = self.server.target
            source = sources.get(self.client_address[0], "core")
            controls = config()
            if target in controls.get("offline", ()):
                record({"offline": [source, target], "method": self.command, "path": self.path, "time": clock()})
                self.send_body(503, b'{"code":"NETWORK_UNREACHABLE"}', [("Content-Type","application/json")])
                return
            isolated = controls.get("partition")
            if isolated and ((nodes.get(source, {}).get("rack") == isolated) !=
                             (nodes[target]["rack"] == isolated)):
                record({"drop": [source, target], "method": self.command, "path": self.path, "time": clock()})
                self.send_body(503, b'{"code":"NETWORK_UNREACHABLE"}', [("Content-Type","application/json")])
                return
            kind = "bg" if background else ("fg_internode" if source != "core" else "client")
            move(source, target, kind, n)
            if misplaced_write("peer" in nodes.get(source, {}), background, self.command, self.path):
                record({"misplaced": [source, target], "method": self.command, "path": self.path, "time": clock()})
            if self.command == "POST" and self.path.startswith("/v1/reconstruct"):
                record({"reconstruct": target, "source": source, "time": clock()})
            delayed = None
            arm = controls.get("slow")
            if arm and background:
                # Select exactly one node on the first *actual* peer write.
                # A fragment encoded locally may never cross this relay.
                obj = arm["object_id"]
                part = (fragment_write(arm, self.command, self.path, body)
                        if "peer" in nodes.get(source, {}) else None)
                with lock:
                    first = part is not None and obj not in slow_targets
                    if first:
                        slow_targets[obj] = target
                    selected = slow_targets.get(obj)
                if first:
                    record({"slow_start": target, "object_id": obj, "fragment": part, "time": clock()})
                if selected == target:
                    started = clock()
                    time.sleep(READ if self.command == "GET" else WRITE + FLUSH)
                    delayed = {"slow": target, "source": source, "path": self.path,
                               "method": self.command, "seconds": clock() - started,
                               "time": started, "object_id": obj, "fragment": part}
            if controls.get("encode_hold") and self.path.startswith("/internal/v1/encode"):
                until = clock() + 15  # The trial releases it up to 6 s after a kill, which takes time as well.
                record({"encode_hold": target, "path": self.path, "time": clock()})
                while config().get("encode_hold") and clock() < until:
                    time.sleep(0.03)
            hold = controls.get("hold_reclaim")
            if (hold and self.command == "DELETE" and source == hold["primary"] and
                    target == hold["node"] and self.path == hold["path"] and
                    self.headers.get("x-tide-replica-cycle") == hold["cycle"]):
                record({"held_reclaim": hold, "time": clock()})
                until = clock() + 8
                while config().get("hold_reclaim") == hold and clock() < until:
                    time.sleep(.02)
                record({"released_reclaim": hold, "time": clock()})
            upstream = http.client.HTTPConnection(nodes[target]["backend_ip"], port, timeout=7)
            try:
                headers = {k: v for k, v in self.headers.items()
                           if k.lower() not in ("host", "connection", "transfer-encoding")}
                started = clock()
                upstream.request(self.command, self.path, body, headers)
                reply = upstream.getresponse()
                reply_body = reply.read(LIMIT+1)
                if (self.command == "POST" and self.path.split("?")[0] == "/internal/v1/encode"
                        and source in ("meta-a", "meta-b") and "peer" in nodes[target] and not background):
                    record({"encode": target, "source": source, "begin": started, "end": clock(),
                            "status": reply.status})
                if delayed:
                    record({**delayed, "status": reply.status})
                if len(reply_body) > LIMIT:
                    self.send_body(502)
                    return
                if self.command == "DELETE" and self.path.startswith("/v1/chunks/"):
                    # Capture actual acknowledged intents. Derive the caller
                    # from the network, never from a participant-supplied id.
                    record({"replica_delete": self.path, "source": source, "target": target,
                            "background": background, "time": clock(), "status": reply.status,
                            "epoch": self.headers.get("x-tide-meta-epoch"),
                            "cycle": self.headers.get("x-tide-replica-cycle")})
                move(target, source, kind, len(reply_body))
                self.send_body(reply.status, reply_body, reply.getheaders())
            finally:
                upstream.close()
        except (OSError, ValueError, http.client.HTTPException):
            try:
                self.send_body(503, b'{"code":"NETWORK_UNREACHABLE"}', [("Content-Type","application/json")])
            except OSError:
                pass

    do_GET = do_POST = do_DELETE = do_PUT = serve


class Relay(ThreadingHTTPServer):
    request_queue_size = 128
    daemon_threads = True


def start(port, target):
    server = Relay(("0.0.0.0", port), Handler)
    server.target = target
    threading.Thread(target=server.serve_forever, daemon=True).start()


for name, row in nodes.items():
    start(row["port"], (name, row["port"], False))
    if "peer" in row:
        start(row["peer"], (name, row["peer"], True))
start(9000, "alerts")
threading.Thread(target=flush_buckets, daemon=True).start()
(root / "relay-ready").touch()
threading.Event().wait()
