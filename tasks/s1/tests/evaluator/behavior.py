"""Evaluator-owned black-box probes. No submitted test result determines a pass."""
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, suppress
from http.client import HTTPException
from itertools import count
import json
import math
import os
from pathlib import Path
import re
import selectors
import socket
import struct
import subprocess
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def encode(value):
    return base64.b64encode(value).decode()


# The participants are addressed directly, whatever proxy the environment names.
urlopen = urllib.request.build_opener(urllib.request.ProxyHandler({})).open


def wire(base, body, timeout=20):
    payload = body if isinstance(body, bytes) else json.dumps(body).encode()
    request = urllib.request.Request(base + "/v1/op", payload, {"Content-Type": "application/json"})
    try:
        with urlopen(request, timeout=timeout) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as response:
        return response.code, json.load(response)


def accepted(answer, version):
    status, body = answer
    assert (status == 200 and body.get("status") == "ok" and body.get("definite") is True
            and body.get("retryable") is False and body.get("version") == version), ("expected success", version, answer)
    return body


def refused(answer, code):
    """The definite rows of the error table. None of them may be retried."""
    status, body = answer
    assert (status == (400 if code == "INVALID_REQUEST" else 200) and body.get("status") == "error"
            and body.get("code") == code and body.get("definite") is True
            and body.get("retryable") is False), ("expected refusal", code, answer)


def requests_of(seed, index):
    """The put, delete and object put that regression() leaves behind for one key."""
    session = f"grader-{seed}-{index}"
    key = encode(bytes([0, 255, index]) + session.encode())
    put = {"op": "put", "key": key, "value": encode(bytes(range(256)) * (index + 1)), "session": session,
           "sequence": "9007199254740993", "expected_version": "0"}
    return (put, dict(put, op="delete", sequence="9007199254740995", expected_version="1"),
            dict(put, op="object_put", sequence="9007199254740996", value=encode(bytes(range(256)) * 8193)))


def persisted(base, seed):
    """After a restart: object bytes, the tombstone and the receipt of an overwritten version."""
    put, delete, stored = requests_of(seed, 31)
    read = accepted(wire(base, {"op": "object_get", "key": put["key"]}), "1")
    assert read.get("value") == stored["value"], "object changed across a restart"
    refused(wire(base, {"op": "get", "key": put["key"]}), "NOT_FOUND")
    for request, version in ((put, "1"), (delete, "2"), (stored, "1")):
        accepted(wire(base, request), version)
    refused(wire(base, {"op": "get", "key": put["key"]}), "NOT_FOUND")


def write_until_gone(base, worker):
    """One client that writes fresh keys until the gateway has stopped. Returns every request with its answer."""
    rows, stop = [], time.monotonic() + 60
    for index in count():
        name = f"shutdown-{worker}-{index}"
        request = {"op": "put", "key": encode(name.encode()), "value": encode(name.encode() * 64),
                   "session": name, "sequence": "1"}
        try:
            rows.append((request, wire(base, request, timeout=40)))
        except (OSError, ValueError, HTTPException):
            return [*rows, (request, None)]
        assert time.monotonic() < stop, "the gateway did not stop"
        time.sleep(.02)


def kept(base, rows):
    """After an orderly stop and a restart: acknowledged writes, and one effect for each request sent again."""
    def check(row):
        request, answer = row
        read = {"op": "get", "key": request["key"]}
        if answer and answer[1].get("status") == "ok":
            assert accepted(wire(base, read), "1").get("value") == request["value"], "lost an acknowledged write"
        accepted(wire(base, request), "1")
        assert accepted(wire(base, read), "1").get("value") == request["value"], "a repeated write is not readable"
    assert sum(answer is not None and answer[1].get("status") == "ok" for _, answer in rows) >= 8, "too few writes"
    with ThreadPoolExecutor(max_workers=16) as pool:
        list(pool.map(check, rows))


def boundaries(base, seed):
    """Documented sizes, encodings and number formats, on both sides of each limit."""
    name = f"limits-{seed}"
    good = {"op": "put", "key": encode(name.encode()), "value": encode(b"x"), "session": name, "sequence": "1"}
    bad = [dict(good, sequence=value) for value in ("", "0", "01", "+1", "-1", "18446744073709551616", 1)]
    bad += [dict(good, expected_version=value) for value in ("01", "-1")]
    bad += [dict(good, session=value) for value in ("", "a/b", "a\0b", "s" * 129)]
    bad += [dict(good, op="increment"), dict(good, key="eA"), dict(good, value="eA"),
            dict(good, key=encode(bytes(4097))), dict(good, value=encode(bytes((1 << 20) + 1))),
            dict(good, op="object_put", value=encode(bytes((16 << 20) + 1))),
            json.dumps({"op": "get", "key": good["key"]}).encode() + b" {}"]
    for body in bad:
        refused(wire(base, body), "INVALID_REQUEST")
    refused(wire(base, {"op": "get", "key": good["key"]}), "NOT_FOUND")

    largest = dict(good, key=encode(name.encode().ljust(4096, b"k")), value=encode(bytes(range(256)) * 4096),
                   session=name.ljust(128, "s"), sequence="18446744073709551615")
    accepted(wire(base, largest), "1")
    assert accepted(wire(base, {"op": "get", "key": largest["key"]}), "1").get("value") == largest["value"]
    empty = dict(good, key=encode(f"{name}-empty".encode()), value="", sequence="2")
    accepted(wire(base, empty), "1")
    assert accepted(wire(base, {"op": "get", "key": empty["key"]}), "1").get("value", "") == ""

    # Deleting a missing key creates a tombstone, which is version 1 and not 0.
    gone = {"op": "delete", "key": encode(f"{name}-gone".encode()), "session": name, "sequence": "3"}
    accepted(wire(base, gone), "1")
    refused(wire(base, {"op": "get", "key": gone["key"]}), "NOT_FOUND")
    again = dict(good, key=gone["key"], sequence="4", expected_version="0")
    refused(wire(base, again), "CONFLICT")
    accepted(wire(base, dict(again, sequence="5", expected_version="1")), "2")
    return len(bad)


def overwrite_race(base, seed):
    """Concurrent object overwrites are atomic: every read returns the exact bytes of one version."""
    key = encode(f"race-{seed}".encode())
    values = [encode(bytes([65 + index]) * (1 << 20)) for index in range(4)]
    read = {"op": "object_get", "key": key}
    with ThreadPoolExecutor(max_workers=8) as pool:
        writes = [pool.submit(wire, base, {"op": "object_put", "key": key, "value": value,
                                           "session": f"race-{seed}-{index}", "sequence": "1"})
                  for index, value in enumerate(values)]
        reads = [job.result() for job in [pool.submit(wire, base, read) for _ in range(12)]]
    written = {job.result()[1].get("version"): value for job, value in zip(writes, values)}
    assert set(written) == {"1", "2", "3", "4"}, ("versions of concurrent overwrites", sorted(map(str, written)))
    for answer in reads:
        if answer[1].get("code") == "NOT_FOUND":
            refused(answer, "NOT_FOUND")
        else:
            body = accepted(answer, answer[1].get("version"))
            assert body.get("value") == written.get(body["version"]), "a read mixed two overwrites"
    assert accepted(wire(base, read), "4").get("value") == written["4"], "the last overwrite is not the current one"


def admin_views(controls, cluster_id):
    """The documented fields of both control interfaces, on every controller."""
    names = {f"d{i}" for i in range(1, 6)}
    for controller in controls:
        views = []
        for path in ("/admin/v1/nodes", "/admin/v1/routes"):
            with urlopen(controller + path, timeout=5) as response:
                views.append(json.load(response))
        nodes, routes = views
        assert nodes["cluster_id"] == cluster_id and len(nodes["nodes"]) == 5, nodes
        assert {node["id"] for node in nodes["nodes"]} == names, nodes
        assert len(routes) == 16 and {route["shard"] for route in routes} == set(range(16)), routes
        for route in routes:
            assert len(route["replicas"]) == 3 and len(set(route["replicas"])) == 3 and set(route["replicas"]) <= names, route
            assert route["leader"] in route["replicas"], route
            assert isinstance(route["epoch"], str) and re.fullmatch(r"0|[1-9][0-9]*", route["epoch"]), route
        for node in nodes["nodes"]:
            assert node["health"] in {"ok", "slow", "isolated"} and type(node["reachable"]) is bool, node
            assert sorted(node["leaders"]) == sorted(r["shard"] for r in routes if r["leader"] == node["id"]), (node, routes)


def regression(endpoints, seed):
    base = endpoints["gateway"]
    evidence = []
    assert len(endpoints["controls"]) == 3 and set(endpoints["data"]) == {f"d{i}" for i in range(1,6)}, "incomplete endpoints"
    for address in [base, *endpoints["controls"], *endpoints["data"].values()]:
        with urlopen(address + "/healthz", timeout=2) as response:
            assert response.status == 200 and json.load(response).get("ready") is True, "service not ready"
    for index in range(32):
        request, delete, object_request = requests_of(seed, index)
        session, key, value = request["session"], request["key"], request["value"]
        first = accepted(wire(base, request), "1")
        _, replay = wire(base, request)
        assert replay == first, ("replay changed response", replay, first)
        got = accepted(wire(base, {"op": "get", "key": key}), "1")
        assert got.get("value") == value, ("read bytes", got)
        refused(wire(base, dict(request, value=encode(b"collision"))), "SESSION_CONFLICT")
        other_key = encode(base64.b64decode(key) + b"/other")
        refused(wire(base, dict(request, key=other_key)), "SESSION_CONFLICT")
        _, other_read = wire(base, {"op": "get", "key": other_key})
        assert other_read.get("code") == "NOT_FOUND", "conflicting session created another key"
        refused(wire(base, dict(request, op="object_put")), "SESSION_CONFLICT")
        _, namespace_read = wire(base, {"op": "object_get", "key": key})
        assert namespace_read.get("code") == "NOT_FOUND", "conflicting session crossed namespaces"
        refused(wire(base, dict(request, sequence="9007199254740994", expected_version="9")), "CONFLICT")
        accepted(wire(base, delete), "2")
        refused(wire(base, {"op": "get", "key": key}), "NOT_FOUND")
        accepted(wire(base, object_request), "1")
        _, object_read = wire(base, {"op": "object_get", "key": key})
        assert object_read.get("value") == object_request["value"]
        _, still_missing = wire(base, {"op": "get", "key": key})
        assert still_missing.get("code") == "NOT_FOUND", "object aliases KV"
        evidence.append({"session": session, "operations": 14, "bytes": len(base64.b64decode(object_request["value"]))})
    for body in ({"op": "get", "key": "!"}, {"op": "get", "key": ""},
                 {"op": "put", "key": encode(b"x"), "value": "eA=="},
                 {"op": "get", "key": "eA==", "unknown_field": 1}):
        refused(wire(base, body), "INVALID_REQUEST")
    evidence.append({"session": f"limits-{seed}", "operations": boundaries(base, seed)})
    overwrite_race(base, seed)
    return evidence


class ScriptServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, actions, bind="127.0.0.1"):
        super().__init__((bind, 0), ScriptHandler)
        self.actions = actions
        self.requests = []
        self.lock = threading.Lock()


class ScriptHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_args):
        pass

    def handle(self):
        # Deadline cases can disconnect during a response or the next keep-alive read.
        with suppress(BrokenPipeError, ConnectionResetError):
            super().handle()

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        with self.server.lock:
            index = len(self.server.requests)
            self.server.requests.append({"t": time.monotonic(), "path": self.path, "body": json.loads(body)})
            action = self.server.actions[min(index, len(self.server.actions) - 1)]
        if action.get("delay"):
            time.sleep(action["delay"])
        if action.get("disconnect"):
            self.close_connection = True
            self.connection.shutdown(socket.SHUT_RDWR)
            self.connection.close()
            return
        encoded = json.dumps(action["body"]).encode()
        self.send_response(action.get("http", 200))
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        pause = action.get("trickle", 0)
        size = math.ceil(len(encoded) / 8) if pause else len(encoded)
        for start in range(0, len(encoded), size):
            self.wfile.write(encoded[start:start + size])
            time.sleep(pause)


def read_frame(pipe, deadline):
    buffer = bytearray()
    size = 4
    with selectors.DefaultSelector() as selector:
        selector.register(pipe, selectors.EVENT_READ)
        while len(buffer) < size:
            left = deadline - time.monotonic()
            if left <= 0 or not selector.select(left):
                raise TimeoutError("sdk-testee frame deadline")
            chunk = os.read(pipe.fileno(), size - len(buffer))
            if not chunk:
                raise EOFError("sdk-testee closed stdout")
            buffer.extend(chunk)
            if len(buffer) == 4 and size == 4:
                length = struct.unpack(">I", buffer)[0]
                if length > 24 * 1024 * 1024:
                    raise ValueError("oversized SDK frame")
                size = 4 + length
        return json.loads(buffer[4:])


def exchange(process, command, timeout=8):
    encoded = json.dumps(command).encode()
    process.stdin.write(struct.pack(">I", len(encoded)) + encoded)
    process.stdin.flush()
    return read_frame(process.stdout, time.monotonic() + timeout)


def sdk_matrix(submission, directory, env, seed, *, bind="127.0.0.1", launcher=None):
    ok = {"status": "ok", "definite": True, "retryable": False, "version": "9007199254740993", "value": encode(bytes(range(256)))}
    retry = {"status": "error", "code": "UNAVAILABLE", "definite": True, "retryable": True}
    ambiguous = dict(retry, definite=False)
    terminal = {"status": "error", "code": "CONFLICT", "definite": True, "retryable": False}
    cases = [
        ("binary", [{"body": ok}], {}, "ok", None, 1, None),
        ("definite_retry", [{"body": retry}, {"body": ok}], {}, "ok", None, 2, None),
        ("ambiguous_no_retry", [{"body": ambiguous}], {}, "error", "UNAVAILABLE", 1, None),
        ("terminal", [{"body": terminal}], {}, "error", "CONFLICT", 1, None),
        ("retry_budget", [{"body": retry}], {}, "error", "UNAVAILABLE", 2, None),
        ("configured_one_attempt", [{"body": retry}], {"max_attempts": 1}, "error", "UNAVAILABLE", 1, None),
        ("default_deadline", [{"body": ok, "delay": 2.5}], {}, "error", "TIMEOUT", 1, 1.0),
        ("shared_deadline", [{"body": retry, "delay": .65}, {"body": ok, "delay": .65}], {}, "error", "TIMEOUT", 2, 1.0),
        # This endpoint file names a closed port: the request must follow base_url.
        ("custom_deadline", [{"body": ok, "delay": 1.5}], {"timeout_ms": 300, "base_url": None}, "error", "TIMEOUT", 1, .3),
        # Each piece of the body arrives in time, the whole body does not.
        ("trickled_body", [{"body": ok, "trickle": .3}], {}, "error", "TIMEOUT", 1, 1.0),
        ("disconnect", [{"disconnect": True}], {}, "error", "CONNECTION", 1, None),
    ]
    observations = []
    canonical = {}
    for language in ("python", "java"):
        for name, actions, config, result_kind, code, attempts, timeout in cases:
            with ExitStack() as resources:
                server = resources.enter_context(ScriptServer(actions, bind))
                thread = threading.Thread(target=server.serve_forever, daemon=True)
                thread.start()
                resources.callback(thread.join)
                resources.callback(server.shutdown)
                endpoint_file = directory / f"sdk-{language}-{name}.json"
                gateway = f"http://{bind}:{server.server_port}"
                endpoint_file.write_text(json.dumps({"gateway": "http://127.0.0.1:9" if "base_url" in config else gateway}))
                config = {field: gateway if field == "base_url" else value for field, value in config.items()}
                stderr = resources.enter_context((directory / f"sdk-{language}-{name}.stderr").open("wb"))
                if launcher is None:
                    process = subprocess.Popen([str(submission/"sdk"/language/"sdk-testee"), "--endpoints", str(endpoint_file)],
                                               stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=stderr, env=env)
                else:
                    process = launcher(language, endpoint_file, stderr)
                # Stop a failed driver before closing its buffered pipes.
                resources.enter_context(process.stdin)
                resources.enter_context(process.stdout)
                try:
                    # The card sets no limit for the start of the driver.
                    hello = exchange(process, {"cmd": "hello"}, timeout=30)
                    assert hello.get("lang") == language and hello.get("optional_features") == []
                    assert isinstance(hello.get("sdk_version"), str) and hello["sdk_version"]
                    connected = exchange(process, {"cmd": "connect", "config": config})
                    assert connected.get("result") == "ok"
                    args = {"key": encode(b"\x00\xffsdk" + str(seed).encode()), "value": encode(bytes(range(256))),
                            "session": f"sdk-probe-{seed}", "sequence": "9007199254740993"}
                    start = time.monotonic()
                    result = exchange(process, {"cmd": "op", "id": "opaque-id", "op": "put", "args": args})
                    elapsed = time.monotonic() - start
                    # Wait past the deadline to catch an abandoned hedge/retry.
                    time.sleep(.1)
                    requests = list(server.requests)
                    assert len(requests) == attempts, (language, name, "wire attempt count", len(requests), attempts)
                    assert result.get("attempts") == len(requests), (language, name, "claimed attempts disagree")
                    assert result.get("id") == "opaque-id" and result.get("result") == result_kind, (language, name, result)
                    assert result.get("code") == code, (language, name, result)
                    expected_request = dict(args, op="put")
                    assert all(r["body"] == expected_request and r["path"] == "/v1/op" for r in requests), "SDK changed byte/int64 arguments"
                    if timeout is not None:
                        assert timeout * .9 <= elapsed <= timeout + .25, (language, name, "total deadline", elapsed)
                    if result_kind == "ok":
                        assert result.get("version") == ok["version"] and result.get("value") == ok["value"]
                    expected_retryable = False if result_kind == "ok" or code == "CONFLICT" else True
                    assert result.get("retryable") is expected_retryable
                    definite = actions[-1]["body"]["definite"] if code not in {"TIMEOUT", "CONNECTION"} else False
                    assert result.get("definite") is definite, (language, name, "certainty", result)
                    signature = (result_kind, code, result.get("retryable"), result.get("definite"), len(requests))
                    if name in canonical:
                        assert signature == canonical[name], ("language mismatch", name, signature, canonical[name])
                    else:
                        canonical[name] = signature
                    observations.append({"lang": language, "case": name, "seed": seed, "elapsed_s": elapsed, "result": result, "requests": requests})
                    # Validate configuration through the actual framed driver.
                    for invalid in ({"timeout_ms": 0}, {"max_attempts": 3}, {"unknown": True}):
                        bad_config = exchange(process, {"cmd": "connect", "config": invalid})
                        assert bad_config.get("result") == "error" and bad_config.get("code") == "INVALID_REQUEST", (language,"invalid config silently accepted",invalid)
                    closed = exchange(process, {"cmd": "close"})
                    assert closed.get("result") != "runtime_error", (language, name, closed)
                    exchange(process, {"cmd": "bye"})
                    process.wait(timeout=3)
                    assert process.returncode == 0
                finally:
                    if process.poll() is None:
                        process.kill()
                        process.wait(timeout=3)
    return observations
