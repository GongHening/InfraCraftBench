"""SDK checks: both sdk-testee drivers against evaluator script servers (sdk.md).

The servers below impersonate metadata members and chunk servers. They count every
request that actually arrives; nothing an SDK reports about its own attempts is trusted.
"""
from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import random
import select
import signal
import socket
import struct
import subprocess
import threading
import time
import urllib.parse

import codec
from common import CHUNK, Missing, Violation, require
import content

LANGS = (("python", "sdk/python/sdk-testee"), ("java", "sdk/java/sdk-testee"))
COMPARED = ("result", "code", "retryable", "definite", "object_id", "version", "size", "length", "sha256")


class Script:
    """Evaluator HTTP servers with scripted behavior and a shared request log."""

    def __init__(self):
        self.log = []
        self.lock = threading.Lock()
        self.servers = []

    def serve(self, name, handler):
        script = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_):
                pass

            def handle_any(self):
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length) if length else b""
                entry = {"t": time.monotonic(), "server": name, "method": self.command, "path": self.path,
                         "headers": {k.lower(): v for k, v in self.headers.items()}, "body": body}
                with script.lock:
                    script.log.append(entry)
                action = handler(entry)
                if action.get("delay"):
                    time.sleep(action["delay"])
                if action.get("close"):
                    self.close_connection = True
                    try:
                        self.connection.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    return
                payload = action.get("body", b"")
                if not isinstance(payload, (bytes, bytearray)):
                    payload = json.dumps(payload).encode()
                try:
                    self.send_response(action.get("status", 200))
                    for key, value in action.get("headers", {}).items():
                        self.send_header(key, value)
                    self.send_header("Content-Length", str(len(payload)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(payload)
                except OSError:
                    pass
                self.close_connection = True

            do_GET = do_POST = do_PUT = do_DELETE = handle_any

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.servers.append(server)
        return f"http://127.0.0.1:{server.server_address[1]}"

    def close(self):
        for server in self.servers:
            server.shutdown()
            server.server_close()

    def requests(self, server=None, method=None, prefix=None):
        with self.lock:
            return [e for e in self.log if (server is None or e["server"] == server)
                    and (method is None or e["method"] == method)
                    and (prefix is None or urllib.parse.urlsplit(e["path"]).path.startswith(prefix))]


def dead_url():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    return f"http://127.0.0.1:{port}"


def error(status, code, retryable, definite, **extra):
    return {"status": status, "body": dict({"code": code, "message": code.lower(), "retryable": retryable,
                                            "definite": definite}, **extra)}


class FakeObject:
    """Deterministic object content addressed by absolute offset (tw-gen-v1 of `seed`)."""

    def __init__(self, seed, key, object_id, size, version):
        self.seed, self.key, self.object_id, self.size, self.version = seed, key, str(object_id), size, str(version)
        self.crcs = {}

    def bytes(self, offset, length):
        end = min(self.size, offset + length)
        return content.tw_gen_range(self.seed, offset, max(0, end - offset))

    def chunk_length(self, index):
        return min(CHUNK, self.size - index * CHUNK)

    def chunk_crc(self, index):
        if index not in self.crcs:
            self.crcs[index] = f"{codec.crc32c(self.bytes(index * CHUNK, self.chunk_length(index))):08x}"
        return self.crcs[index]

    def chunks(self):
        return (self.size + CHUNK - 1) // CHUNK

    def view(self, state, replicas=None, holders=None, size_number=False, crc_for=None):
        """replicas: per-chunk [(node, url)]; holders: {frag_index: (node, url)} used for every stripe."""
        chunks = []
        for index in range(self.chunks()):
            crc = self.chunk_crc(index) if crc_for is None or index in crc_for else "00000000"
            refs = [{"node": n, "url": u} for n, u in (replicas[index] if replicas else [])]
            chunks.append({"index": index, "length": str(self.chunk_length(index)), "crc32c": crc, "replicas": refs})
        stripes = []
        if holders:
            for s in range((self.chunks() + 5) // 6):
                d = min(6, self.chunks() - 6 * s)
                frags = [{"frag_index": j, "node": holders[j][0], "url": holders[j][1], "peer_url": holders[j][1]}
                         for j in list(range(d)) + [6, 7, 8]]
                stripes.append({"index": s, "generation": 4, "data_count": d,
                                "parity_length": str(self.chunk_length(6 * s)), "fragments": frags})
        return {"key": self.key, "version": self.version, "object_id": self.object_id,
                "size": self.size if size_number else str(self.size), "chunk_size": "4194304", "live": True,
                "state": state, "layout_epoch": "3", "codec": "rs-6-3-cauchy-11d" if stripes else None,
                "chunks": chunks, "stripes": stripes}


def chunk_server(obj, behavior="good"):
    """Handler for a fake chunk server holding `obj`. behavior: good, stale, corrupt, delay:<s>."""

    def handler(entry):
        parts = urllib.parse.urlsplit(entry["path"])
        query = dict(urllib.parse.parse_qsl(parts.query))
        segments = parts.path.strip("/").split("/")
        if behavior == "stale":
            return error(410, "STALE_LAYOUT", True, True)
        if behavior.startswith("delay:"):
            time.sleep(float(behavior.split(":")[1]))
        if entry["method"] == "PUT" and segments[:2] == ["v1", "chunks"]:
            want = entry["headers"].get("x-tide-crc32c", "")
            if want != f"{codec.crc32c(entry['body']):08x}":
                return error(400, "CRC_MISMATCH", False, True)
            return {"status": 201, "body": {"stored": [n for n in entry["headers"].get("x-tide-replicas", "").split(",") if n]}}
        if entry["method"] == "GET" and segments[:2] == ["v1", "chunks"]:
            index = int(segments[3])
            base = index * CHUNK
        elif entry["method"] == "GET" and segments[:2] == ["v1", "fragments"]:
            stripe, frag = int(segments[3]), int(segments[4])
            if frag >= 6:
                return error(410, "STALE_LAYOUT", True, True)
            index = 6 * stripe + frag
            base = index * CHUNK
        elif entry["method"] == "POST" and parts.path == "/v1/reconstruct":
            body = json.loads(entry["body"])
            index = 6 * int(body["stripe"]) + int(body["frag_index"])
            base = index * CHUNK
            query = {"offset": body["offset"], "length": body["length"]}
        else:
            return error(404, "INVALID_ARGUMENT", False, True)
        length_total = obj.chunk_length(index)
        offset = int(query.get("offset", "0"))
        length = int(query.get("length", str(length_total)))
        if offset > length_total:
            return error(416, "INVALID_RANGE", False, True)
        data = obj.bytes(base + offset, min(length, length_total - offset))
        crc = f"{codec.crc32c(data):08x}"
        if behavior == "corrupt" and data:
            data = bytes([data[0] ^ 0xFF]) + data[1:]
        return {"status": 200, "headers": {"x-tide-crc32c": crc, "x-tide-payload-length": str(length_total),
                                           "Content-Type": "application/octet-stream"}, "body": data}
    return handler


def meta_server(views, uploads=None, deletes=None, not_found=None, unavailable=False, hint=None):
    """Fake metadata member. views: {"key": view or callable, "object": view or callable}."""
    state = {"commit": 0, "delete": 0, "object": 0}

    def handler(entry):
        path = urllib.parse.urlsplit(entry["path"]).path
        if hint is not None:
            return {"status": 503, "headers": {"x-tide-primary": hint},
                    "body": {"code": "NOT_PRIMARY", "message": "standby", "retryable": True, "definite": True}}
        if unavailable:
            return error(503, "UNAVAILABLE", True, True)
        if entry["method"] == "GET" and path.startswith("/v1/keys/"):
            if not_found is not None:
                return error(404, "NOT_FOUND", False, True, version=not_found)
            view = views["key"]
            return {"status": 200, "body": view(entry) if callable(view) else view}
        if entry["method"] == "GET" and path.startswith("/v1/objects/"):
            state["object"] += 1
            view = views.get("object", views.get("key"))
            return {"status": 200, "body": view(entry) if callable(view) else view}
        if entry["method"] == "POST" and path == "/v1/uploads" and uploads:
            return uploads["begin"](entry)
        if entry["method"] == "POST" and path.endswith("/commit") and uploads:
            state["commit"] += 1
            return uploads["commit"](entry, state["commit"])
        if entry["method"] == "DELETE" and deletes:
            state["delete"] += 1
            return deletes(entry, state["delete"])
        return error(404, "INVALID_ARGUMENT", False, True)
    return handler


class Testee:
    def __init__(self, path, cwd, env, log_path):
        self.log = open(log_path, "ab")
        self.proc = subprocess.Popen([str(path)], cwd=cwd, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=self.log, start_new_session=True)

    def call(self, request, timeout):
        data = json.dumps(request).encode()
        try:
            self.proc.stdin.write(struct.pack(">I", len(data)) + data)
            self.proc.stdin.flush()
        except OSError as exc:
            raise Violation(f"sdk-testee stdin closed: {exc}") from exc
        deadline = time.monotonic() + timeout
        head = self._read(4, deadline)
        (length,) = struct.unpack(">I", head)
        require(length <= 16 * 1024 * 1024, "sdk-testee frame too large")
        try:
            return json.loads(self._read(length, deadline))
        except ValueError as exc:
            raise Violation(f"sdk-testee replied with malformed JSON: {exc}") from exc

    def _read(self, n, deadline):
        buffer = b""
        fd = self.proc.stdout.fileno()
        while len(buffer) < n:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise Missing("sdk-testee response watchdog expired")
            ready, _, _ = select.select([fd], [], [], remaining)
            if not ready:
                raise Missing("sdk-testee response watchdog expired")
            piece = os.read(fd, n - len(buffer))
            require(piece, "sdk-testee exited or closed stdout")
            buffer += piece
        return buffer

    def close(self):
        try:
            self.call({"op": "bye"}, 10)
        except (Missing, Violation, OSError, ValueError):
            pass
        try:
            os.killpg(self.proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        self.proc.wait()
        self.log.close()


def connect(testee, urls, timeout_ms=30000):
    reply = testee.call({"op": "connect", "config": {"meta_urls": urls, "timeout_ms": timeout_ms}}, 30)
    require(reply.get("ok") is True, f"connect rejected a valid configuration: {reply}")


def expect_fields(outcome, expected, where):
    for field, value in expected.items():
        require(outcome.get(field) == value, f"{where}: {field} = {outcome.get(field)!r}, expected {value!r}")


def object_id_for(rng):
    return rng.randrange(2 ** 63 + 1, 2 ** 64 - 1)


# -- scenarios ---------------------------------------------------------------------------
def scenario_not_found(rng, seed):
    script = Script()
    meta = script.serve("m1", meta_server({}, not_found="7"))
    request = {"op": "get", "key": f"nf/{seed}"}
    expected = {"result": "error", "code": "NOT_FOUND", "retryable": False, "definite": True}

    def verify(outcome, elapsed):
        require(len(script.requests("m1", "GET", "/v1/keys/")) == 1, "NOT_FOUND must not be retried")
    return script, [meta], request, expected, verify, 30000


def _good_holders(script, obj, prefix, positions=(0, 1, 2, 3, 4, 5, 6, 7, 8), behavior=None):
    holders = {}
    for j in positions:
        name = f"{prefix}{j}"
        holders[j] = (name, script.serve(name, chunk_server(obj, (behavior or {}).get(j, "good"))))
    return holders


def scenario_stale_refresh(rng, seed):
    script = Script()
    obj = FakeObject(f"sdk/{seed}/stale", f"stale/{seed}", object_id_for(rng), CHUNK + rng.randint(1000, CHUNK // 2), 5)
    stale = [(f"s{i}", script.serve(f"s{i}", chunk_server(obj, "stale"))) for i in range(3)]
    holders = _good_holders(script, obj, "h")
    key_view = obj.view("REPLICATED", replicas=[stale] * obj.chunks())
    fresh = obj.view("REPLICAS_RECLAIMED", holders=holders)
    meta = script.serve("m1", meta_server({"key": key_view, "object": fresh}))
    offset = CHUNK - rng.randint(100, 5000)
    length = rng.randint(6000, 60000)
    request = {"op": "range", "key": obj.key, "offset": str(offset), "length": str(length)}
    returned = min(length, obj.size - offset)
    expected = {"result": "ok", "object_id": obj.object_id, "version": obj.version, "size": str(obj.size),
                "length": str(returned), "sha256": codec.digest(obj.bytes(offset, returned))}

    def verify(outcome, elapsed):
        require(len(script.requests("m1", "GET", "/v1/keys/")) == 1, "the key must be resolved once per call")
        refreshes = len(script.requests("m1", "GET", "/v1/objects/"))
        require(1 <= refreshes <= 2, f"expected 1..2 layout refreshes by object id, saw {refreshes}")
    return script, [meta], request, expected, verify, 30000


def scenario_stale_persistent(rng, seed):
    script = Script()
    obj = FakeObject(f"sdk/{seed}/gone", f"gone/{seed}", object_id_for(rng), rng.randint(1000, CHUNK), 3)
    stale = [(f"s{i}", script.serve(f"s{i}", chunk_server(obj, "stale"))) for i in range(3)]
    view = obj.view("REPLICATED", replicas=[stale] * obj.chunks())
    meta = script.serve("m1", meta_server({"key": view, "object": view}))
    request = {"op": "get", "key": obj.key}
    expected = {"result": "error", "code": "DATA_UNAVAILABLE", "retryable": True, "definite": True}

    def verify(outcome, elapsed):
        require(len(script.requests("m1", "GET", "/v1/keys/")) == 1, "the key must be resolved once per call")
        refreshes = len(script.requests("m1", "GET", "/v1/objects/"))
        require(refreshes == 2, f"exactly two layout refreshes are allowed per call, saw {refreshes}")
    return script, [meta], request, expected, verify, 30000


def scenario_stale_then_replica(rng, seed):
    """A stale first source persists through both refreshes. The next replica still works."""
    script = Script()
    obj = FakeObject(f"sdk/{seed}/mixed", f"mixed/{seed}", object_id_for(rng), rng.randint(1000, 65536), 4)
    replicas = [(name, script.serve(name, chunk_server(obj, behavior)))
                for name, behavior in (("s0", "stale"), ("s1", "good"), ("s2", "good"))]
    view = obj.view("REPLICATED", replicas=[replicas])
    meta = script.serve("m1", meta_server({"key": view, "object": view}))
    request = {"op": "get", "key": obj.key}
    expected = {"result": "ok", "object_id": obj.object_id, "version": obj.version, "size": str(obj.size),
                "length": str(obj.size), "sha256": codec.digest(obj.bytes(0, obj.size))}

    def verify(outcome, elapsed):
        path = f"/v1/objects/{obj.object_id}/layout"
        calls = script.requests()
        require([r["server"] for r in calls] == ["m1", "s0", "m1", "s0", "m1", "s0", "s1"]
                and calls[0]["path"].startswith("/v1/keys/")
                and all(r["method"] == "GET" for r in calls)
                and all(calls[i]["path"] == path for i in (2, 4)),
                "refresh the original object twice, then try the next replica")
    return script, [meta], request, expected, verify, 30000


def scenario_not_primary(rng, seed):
    script = Script()
    obj = FakeObject(f"sdk/{seed}/hint", f"hint/{seed}", object_id_for(rng), rng.randint(1000, CHUNK), 8)
    replicas = [(f"r{i}", script.serve(f"r{i}", chunk_server(obj))) for i in range(3)]
    primary = script.serve("m2", meta_server({"key": obj.view("REPLICATED", replicas=[replicas])}))
    standby = script.serve("m1", meta_server({}, hint=primary))
    request = {"op": "get", "key": obj.key}
    expected = {"result": "ok", "object_id": obj.object_id, "version": obj.version, "length": str(obj.size),
                "sha256": codec.digest(obj.bytes(0, obj.size))}

    def verify(outcome, elapsed):
        require(len(script.requests("m2", "GET", "/v1/keys/")) == 1, "the hinted primary must serve the key")
    return script, [standby, dead_url()], request, expected, verify, 30000


def scenario_meta_unavailable(rng, seed):
    script = Script()
    obj = FakeObject(f"sdk/{seed}/unavail", f"unavail/{seed}", object_id_for(rng), rng.randint(1000, CHUNK), 2)
    replicas = [(f"r{i}", script.serve(f"r{i}", chunk_server(obj))) for i in range(3)]
    first = script.serve("m1", meta_server({}, unavailable=True))
    second = script.serve("m2", meta_server({"key": obj.view("REPLICATED", replicas=[replicas])}))
    request = {"op": "get", "key": obj.key}
    expected = {"result": "ok", "sha256": codec.digest(obj.bytes(0, obj.size))}

    def verify(outcome, elapsed):
        require(len(script.requests(None, "GET", "/v1/keys/")) <= 3, "more than three metadata attempts")
    return script, [first, second], request, expected, verify, 30000


def scenario_reconstruct(rng, seed):
    script = Script()
    obj = FakeObject(f"sdk/{seed}/rec", f"rec/{seed}", object_id_for(rng), 3 * CHUNK + rng.randint(1, CHUNK - 1), 6)
    want = rng.randrange(3)
    holders = _good_holders(script, obj, "h", positions=[j for j in (0, 1, 2, 3, 6, 7, 8) if j != want])
    holders[want] = ("dead", dead_url())
    view = obj.view("REPLICAS_RECLAIMED", holders=holders)
    meta = script.serve("m1", meta_server({"key": view, "object": view}))
    offset = want * CHUNK + rng.randint(0, CHUNK - 70000)
    length = 65536
    request = {"op": "range", "key": obj.key, "offset": str(offset), "length": str(length)}
    expected = {"result": "ok", "length": str(length), "sha256": codec.digest(obj.bytes(offset, length))}
    first_choice = f"h{min(j for j in holders if j != want)}"

    def verify(outcome, elapsed):
        calls = script.requests(None, "POST", "/v1/reconstruct")
        require(1 <= len(calls) <= 2, f"expected one or two reconstruct requests, saw {len(calls)}")
        require(calls[0]["server"] == first_choice, f"first coordinator must be {first_choice}, was {calls[0]['server']}")
        body = json.loads(calls[0]["body"])
        require(body.get("object_id") == obj.object_id and int(body.get("frag_index", -1)) == want
                and int(body.get("generation", -1)) == 4 and isinstance(body.get("offset"), str)
                and isinstance(body.get("length"), str) and len(body.get("sources", [])) == 7,
                f"reconstruct request malformed: {body}")
    return script, [meta], request, expected, verify, 30000


def scenario_deadline(rng, seed):
    script = Script()
    obj = FakeObject(f"sdk/{seed}/slow", f"slow/{seed}", object_id_for(rng), rng.randint(1000, CHUNK), 4)
    replicas = [(f"r{i}", script.serve(f"r{i}", chunk_server(obj, "delay:6"))) for i in range(3)]
    meta = script.serve("m1", meta_server({"key": obj.view("REPLICATED", replicas=[replicas])}))
    request = {"op": "get", "key": obj.key}
    expected = {"result": "error", "code": "TIMEOUT", "retryable": True, "definite": True}

    def verify(outcome, elapsed):
        # Expiring before the configured timeout and starting fresh requests
        # after expiry violate the SDK protocol. Report reply latency separately.
        require(script.log and any(e["server"].startswith("r") for e in script.log),
                "TIMEOUT without a delayed replica request")
        require(elapsed >= 1.8, f"2000 ms deadline expired prematurely after {elapsed:.2f} s")
        started = min(e["t"] for e in script.log)
        late = [e for e in script.log if e["t"] > started + 2.05]
        require(not late, f"{len(late)} requests started after the total deadline")
    return script, [meta], request, expected, verify, 2000


def scenario_ambiguous_commit(rng, seed):
    script = Script()
    size = CHUNK + rng.randint(1000, CHUNK)
    gen_seed = f"sdk/{seed}/put"
    data = content.tw_gen(gen_seed, size)
    object_id = str(object_id_for(rng))
    servers = [(f"r{i}", script.serve(f"r{i}", chunk_server(FakeObject(gen_seed, "", object_id, size, 1)))) for i in range(3)]

    def begin(entry):
        body = json.loads(entry["body"])
        return {"status": 200, "body": {"upload_id": "77", "object_id": object_id, "key": body["key"], "size": body["size"],
                                        "chunk_size": "4194304", "committed": False,
                                        "chunks": [{"index": i, "length": str(min(CHUNK, size - i * CHUNK)),
                                                    "replicas": [{"node": n, "url": u} for n, u in servers]}
                                                   for i in range(2)]}}

    def commit(entry, count):
        if count == 1:
            return {"delay": 0.3, "close": True}
        return {"status": 200, "body": {"key": f"put/{seed}", "object_id": object_id, "version": "9", "size": str(size)}}

    meta = script.serve("m1", meta_server({}, uploads={"begin": begin, "commit": commit}))
    request = {"op": "put", "key": f"put/{seed}", "data": {"gen": "tw-gen-v1", "seed": gen_seed, "size": str(size)}}
    expected = {"result": "ok", "object_id": object_id, "version": "9", "size": str(size)}

    def verify(outcome, elapsed):
        begins = script.requests("m1", "POST", "/v1/uploads")
        begins = [e for e in begins if urllib.parse.urlsplit(e["path"]).path == "/v1/uploads"]
        require(1 <= len(begins) <= 3 and len({e["body"] for e in begins}) == 1, "upload begin retried with a different token")
        token = json.loads(begins[0]["body"]).get("upload_token", "")
        require(16 <= len(token) <= 64, "upload_token must be 16..64 characters")
        commits = [e for e in script.log if e["method"] == "POST" and e["path"].endswith("/commit")]
        require(2 <= len(commits) <= 3, f"ambiguous commit must be retried (saw {len(commits)})")
        require(all(e["path"] == "/v1/uploads/77/commit" for e in commits) and len({e["body"] for e in commits}) == 1,
                "commit retries must reuse the upload id and body")
        puts = [e for e in script.log if e["method"] == "PUT"]
        for index in range(2):
            mine = [e for e in puts if e["path"].endswith(f"/{index}")]
            require(mine and all(e["body"] == data[index * CHUNK:(index + 1) * CHUNK] for e in mine), f"chunk {index} bytes wrong")
    return script, [meta], request, expected, verify, 30000


def scenario_ranges(rng, seed):
    script = Script()
    obj = FakeObject(f"sdk/{seed}/range", f"range/{seed}", object_id_for(rng), 3 * 1024 * 1024 + rng.randint(1, 9999), 5)
    replicas = [(f"r{i}", script.serve(f"r{i}", chunk_server(obj))) for i in range(3)]
    meta = script.serve("m1", meta_server({"key": obj.view("REPLICATED", replicas=[replicas])}))
    request = {"op": "range", "key": obj.key, "offset": str(obj.size + 10), "length": "5"}
    expected = {"result": "error", "code": "INVALID_RANGE", "retryable": False, "definite": True}

    def verify(outcome, elapsed):
        require(not [e for e in script.log if e["server"].startswith("r")], "INVALID_RANGE must be decided before chunk requests")
    follow = {"op": "range", "key": obj.key, "offset": str(obj.size - 10), "length": "100"}
    follow_expected = {"result": "ok", "length": "10", "sha256": codec.digest(obj.bytes(obj.size - 10, 10))}
    return script, [meta], request, expected, verify, 30000, (follow, follow_expected)


def scenario_delete_retry(rng, seed):
    script = Script()

    def deletes(entry, count):
        if count == 1:
            return {"delay": 0.2, "close": True}
        return {"status": 200, "body": {"key": f"del/{seed}", "version": "12"}}
    meta = script.serve("m1", meta_server({}, deletes=deletes))
    request = {"op": "delete", "key": f"del/{seed}"}
    expected = {"result": "ok", "version": "12"}

    def verify(outcome, elapsed):
        calls = [e for e in script.log if e["method"] == "DELETE"]
        tokens = {e["headers"].get("x-tide-request-token") for e in calls}
        require(2 <= len(calls) <= 3 and len(tokens) == 1 and None not in tokens and "" not in tokens,
                "delete retries must reuse one x-tide-request-token")
    return script, [meta], request, expected, verify, 30000


def scenario_passthrough(rng, seed):
    script = Script()
    meta = script.serve("m1", meta_server({}, uploads={"begin": lambda e: error(413, "TOO_LARGE", False, True),
                                                       "commit": lambda e, c: error(500, "X", False, False)}))
    request = {"op": "put", "key": f"big/{seed}", "data": {"b64": "AAAA"}}
    expected = {"result": "error", "code": "TOO_LARGE", "retryable": False, "definite": True}

    def verify(outcome, elapsed):
        require(len(script.requests("m1", "POST")) == 1, "a definite non-retryable error must not be retried")
    return script, [meta], request, expected, verify, 30000


def scenario_huge(rng, seed, size_number):
    script = Script()
    size = 6 * 1024 ** 3 + 777 + seed % 1000
    obj = FakeObject(f"sdk/{seed}/huge", f"huge/{seed}", 2 ** 64 - 59 - seed % 1000, size, 9007199254740993)
    pool = _good_holders(script, obj, "h")
    ranges = [(2 ** 32 - 100, 200), (1026 * CHUNK - 1000, 5000), (size - 500, 2000)]
    touched = {o // CHUNK for o, n in ranges} | {(o + n - 1) // CHUNK for o, n in ranges if o + n <= size} | {(size - 1) // CHUNK}
    view = obj.view("REPLICAS_RECLAIMED", holders=pool, size_number=size_number, crc_for=touched)
    meta = script.serve("m1", meta_server({"key": view, "object": view}))
    requests = []
    for offset, length in ranges:
        returned = min(length, size - offset)
        requests.append(({"op": "range", "key": obj.key, "offset": str(offset), "length": str(length)},
                         {"result": "ok", "object_id": obj.object_id, "version": obj.version, "size": str(size),
                          "length": str(returned), "sha256": codec.digest(obj.bytes(offset, returned))}))
    requests.append(({"op": "range", "key": obj.key, "offset": str(size + 1), "length": "1"},
                     {"result": "error", "code": "INVALID_RANGE", "retryable": False, "definite": True}))
    return script, [meta], requests


def scenario_keys(rng, seed):
    script = Script()
    keys = ["a b+c/ü", "café", "café", "100%x", f"plain-{seed}"]
    replica = script.serve("r0", chunk_server(FakeObject("", "", "1", 0, 1)))
    stored = {}

    def begin(entry):
        body = json.loads(entry["body"])
        stored[body["key"]] = body
        return {"status": 200, "body": {"upload_id": str(len(stored)), "object_id": str(2 ** 63 + len(stored)), "key": body["key"],
                                        "size": body["size"], "chunk_size": "4194304", "committed": False,
                                        "chunks": [{"index": 0, "length": body["size"],
                                                    "replicas": [{"node": "r0", "url": replica}] * 3}]}}

    def commit(entry, count):
        upload = int(entry["path"].split("/")[3])
        key = list(stored)[upload - 1]
        return {"status": 200, "body": {"key": key, "object_id": str(2 ** 63 + upload), "version": "1", "size": stored[key]["size"]}}

    def key_view(entry):
        raw = urllib.parse.urlsplit(entry["path"]).path[len("/v1/keys/"):]
        key = urllib.parse.unquote(raw)
        return {"key": key, "version": "1", "object_id": "1", "size": "0", "chunk_size": "4194304", "live": True,
                "state": "REPLICATED", "layout_epoch": "1", "codec": None, "chunks": [], "stripes": []}

    meta = script.serve("m1", meta_server({"key": key_view}, uploads={"begin": begin, "commit": commit}))
    requests = []
    for i, key in enumerate(keys):
        requests.append(({"op": "put", "key": key, "data": {"gen": "tw-gen-v1", "seed": f"k{i}", "size": "100"}},
                         {"result": "ok", "version": "1"}))
        requests.append(({"op": "stat", "key": key}, {"result": "ok", "size": "0"}))

    def verify():
        begun = [json.loads(e["body"])["key"] for e in script.requests("m1", "POST", "/v1/uploads") if e["path"] == "/v1/uploads"]
        require(begun == keys, f"keys sent in upload bodies changed: {begun!r}")
        paths = [urllib.parse.urlsplit(e["path"]).path for e in script.requests("m1", "GET", "/v1/keys/")]
        wanted = ["/v1/keys/" + urllib.parse.quote(k.encode("utf-8"), safe="-._~") for k in keys]
        require(paths == wanted, f"key paths {paths!r} != {wanted!r}")
    return script, [meta], requests, verify


def scenario_corrupt_replica(rng, seed):
    script = Script()
    obj = FakeObject(f"sdk/{seed}/cr", f"cr/{seed}", object_id_for(rng), rng.randint(70000, CHUNK), 2)
    replicas = [("bad", script.serve("bad", chunk_server(obj, "corrupt"))), ("good1", script.serve("good1", chunk_server(obj))),
                ("good2", script.serve("good2", chunk_server(obj)))]
    meta = script.serve("m1", meta_server({"key": obj.view("REPLICATED", replicas=[replicas])}))
    request = {"op": "get", "key": obj.key}
    expected = {"result": "ok", "length": str(obj.size), "sha256": codec.digest(obj.bytes(0, obj.size))}

    def verify(outcome, elapsed):
        require(script.requests("good1") or script.requests("good2"), "SDK never moved past the corrupt replica")
    return script, [meta], request, expected, verify, 30000


def scenario_corrupt_reconstruct(rng, seed):
    script = Script()
    obj = FakeObject(f"sdk/{seed}/crr", f"crr/{seed}", object_id_for(rng), 2 * CHUNK + rng.randint(1, 9999), 2)
    holders = _good_holders(script, obj, "h", positions=(0, 1, 2, 6, 7, 8), behavior={0: "corrupt", 1: "corrupt"})
    view = obj.view("REPLICAS_RECLAIMED", holders=holders)
    meta = script.serve("m1", meta_server({"key": view, "object": view}))
    offset, length = rng.randint(0, CHUNK - 70000), 65536
    request = {"op": "range", "key": obj.key, "offset": str(offset), "length": str(length)}
    expected = {"result": "ok", "length": str(length), "sha256": codec.digest(obj.bytes(offset, length))}

    def verify(outcome, elapsed):
        calls = script.requests(None, "POST", "/v1/reconstruct")
        require(len(calls) == 2 and calls[0]["server"] == "h1" and calls[1]["server"] == "h2",
                f"expected reconstruct via h1 (corrupt) then h2, saw {[c['server'] for c in calls]}")
    return script, [meta], request, expected, verify, 30000


def scenario_all_corrupt(rng, seed):
    script = Script()
    obj = FakeObject(f"sdk/{seed}/ac", f"ac/{seed}", object_id_for(rng), rng.randint(1000, CHUNK), 2)
    replicas = [(f"bad{i}", script.serve(f"bad{i}", chunk_server(obj, "corrupt"))) for i in range(3)]
    view = obj.view("REPLICATED", replicas=[replicas])
    meta = script.serve("m1", meta_server({"key": view, "object": view}))
    request = {"op": "get", "key": obj.key}
    expected = {"result": "error", "code": "DATA_UNAVAILABLE", "retryable": True, "definite": True}

    def verify(outcome, elapsed):
        require("data_b64" not in outcome and "sha256" not in outcome, "an error reply carried data")
    return script, [meta], request, expected, verify, 30000


SEMANTICS = (scenario_not_found, scenario_stale_refresh, scenario_stale_persistent, scenario_not_primary,
             scenario_meta_unavailable, scenario_reconstruct, scenario_deadline, scenario_ambiguous_commit,
             scenario_ranges, scenario_delete_retry, scenario_passthrough, scenario_stale_then_replica)
VERIFICATION = (scenario_corrupt_replica, scenario_corrupt_reconstruct, scenario_all_corrupt)


def _normalized(outcome):
    return {k: outcome.get(k) for k in COMPARED if k in outcome}


def _run_simple(testee, scenario_fn, rng, seed, deadlines=None):
    built = scenario_fn(rng, seed)
    script, urls, request, expected, verify, timeout_ms = built[:6]
    follow = built[6] if len(built) > 6 else None
    try:
        connect(testee, urls, timeout_ms)
        started = time.monotonic()
        outcome = testee.call(dict(request, id=scenario_fn.__name__), timeout_ms / 1000 + 60)
        elapsed = time.monotonic() - started
        expect_fields(outcome, expected, scenario_fn.__name__)
        verify(outcome, elapsed)
        if deadlines is not None and scenario_fn is scenario_deadline:
            deadlines.append(elapsed)
        outcomes = [_normalized(outcome)]
        if follow:
            extra = testee.call(dict(follow[0], id=scenario_fn.__name__ + "-follow"), 60)
            expect_fields(extra, follow[1], scenario_fn.__name__ + " (short read)")
            outcomes.append(_normalized(extra))
        return outcomes
    finally:
        script.close()


def _with_testees(ctx, check_id, body):
    results = {}
    for lang, relative in LANGS:
        path = ctx.clean / relative
        require(path.is_file() and os.access(path, os.X_OK), f"{relative} missing or not executable after build")
        testee = Testee(path, ctx.clean, ctx.env, ctx.work / f"{check_id}-{lang}-{ctx.seed}.log")
        try:
            hello = testee.call({"op": "hello"}, 60)
            require(hello.get("ok") is True and hello.get("lang") == lang, f"{lang} testee hello reply wrong: {hello}")
            bad = testee.call({"op": "connect", "config": {"meta_urls": ["http://127.0.0.1:9"], "bogus": 1}}, 30)
            require(bad.get("ok") is False and bad.get("code") == "INVALID_ARGUMENT", f"{lang}: unknown connect field accepted")
            results[lang] = body(testee, random.Random(f"{check_id}/{ctx.seed}"))
        finally:
            testee.close()
    require(results["python"] == results["java"], f"Python and Java outcomes differ: {results}")
    return {"outcomes": results["python"]}


def sdk_semantics(ctx):
    deadlines = []

    def body(testee, rng):
        out = {}
        for scenario in SEMANTICS:
            out[scenario.__name__] = _run_simple(testee, scenario, rng, ctx.seed, deadlines)
        return out
    result = _with_testees(ctx, "S5-SDK-001", body)
    if len(deadlines) == len(LANGS):
        result["deadline_reply_s"] = max(deadlines)
    return result


def sdk_int64(ctx):
    def body(testee, rng):
        out = {}
        for size_number in (False, True):
            script, urls, requests = scenario_huge(rng, ctx.seed, size_number)
            try:
                connect(testee, urls)
                rows = []
                for i, (request, expected) in enumerate(requests):
                    outcome = testee.call(dict(request, id=f"huge-{i}"), 120)
                    expect_fields(outcome, expected, f"huge range {i} (size as {'number' if size_number else 'string'})")
                    rows.append(_normalized(outcome))
                out["huge_number" if size_number else "huge_string"] = rows
            finally:
                script.close()
        script, urls, requests, verify = scenario_keys(rng, ctx.seed)
        try:
            connect(testee, urls)
            rows = []
            for i, (request, expected) in enumerate(requests):
                outcome = testee.call(dict(request, id=f"key-{i}"), 60)
                expect_fields(outcome, expected, f"key case {i}")
                rows.append(_normalized(outcome))
            verify()
            out["keys"] = rows
        finally:
            script.close()
        return out
    return _with_testees(ctx, "S5-SDK-002", body)


def sdk_verification(ctx):
    def body(testee, rng):
        return {scenario.__name__: _run_simple(testee, scenario, rng, ctx.seed) for scenario in VERIFICATION}
    return _with_testees(ctx, "S5-SDK-003", body)


class SdkContext:
    def __init__(self, clean, env, work, seed):
        self.clean, self.env, self.work, self.seed = Path(clean), env, Path(work), seed


CHECKS = {"S5-SDK-001": sdk_semantics, "S5-SDK-002": sdk_int64, "S5-SDK-003": sdk_verification}
