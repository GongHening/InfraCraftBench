"""Black-box SDK checks (S11-SDK-001..003). The built sdk-testee executables run in subprocesses with
a scrubbed environment; they talk to this module's scripted HTTP server on 127.0.0.1. The server,
not the testee, counts requests, keeps raw request bytes and observes connection closes. No SDK
source is read or imported."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import os
import random
import re
import select
import signal
import shlex
import uuid
import socket
import struct
import subprocess
import threading
import time
from pathlib import Path

from evidence import Missing, Violation, violate_if

LANGS = ("python", "typescript")
BIG = 9007199254740993


def now_ms():
    return time.monotonic() * 1000.0


# ---------------------------------------------------------------------------------------------
# Scripted server

class Conn:
    def __init__(self, sock):
        self.sock = sock
        self.closed_by_peer_ms = None

    def send(self, data: bytes):
        self.sock.sendall(data)

    def status(self, code, headers, body=None):
        reason = {200: "OK", 409: "Conflict", 500: "Internal Server Error", 503: "Service Unavailable"}.get(code, "Status")
        lines = ["HTTP/1.1 %d %s" % (code, reason)]
        for key, value in headers.items():
            lines.append("%s: %s" % (key, value))
        if body is not None:
            lines.append("Content-Length: %d" % len(body))
        lines.append("Connection: close")
        self.send(("\r\n".join(lines) + "\r\n\r\n").encode())
        if body is not None:
            self.send(body)

    def sse_start(self):
        self.status(200, {"Content-Type": "text/event-stream", "Cache-Control": "no-cache"})

    def event(self, obj, sep=b"\n"):
        self.send(b"data: " + json.dumps(obj, ensure_ascii=False).encode() + sep + sep)

    def peer_closed(self, timeout):
        """True when the client closed or reset the connection within timeout seconds."""
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            ready, _, _ = select.select([self.sock], [], [], remaining)
            if not ready:
                return False
            try:
                data = self.sock.recv(4096)
            except OSError:
                return True
            if not data:
                return True

    def reset(self):
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        self.sock.close()


class Server:
    def __init__(self):
        self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.listener.bind((os.environ.get("CB_S11_SDK_ADDRESS", "127.0.0.1"), 0))
        self.listener.listen(64)
        self.port = self.listener.getsockname()[1]
        self.scripts = {}
        self.unnamed = None  # The script of requests whose id the client made up
        self.requests = []
        self.lock = threading.Lock()
        self.errors = []
        self.running = True
        threading.Thread(target=self._accept, daemon=True).start()

    @property
    def base_url(self):
        return "http://%s:%d" % (self.listener.getsockname()[0], self.port)

    def close(self):
        self.running = False
        try:
            self.listener.close()
        except OSError:
            pass

    def _accept(self):
        while self.running:
            try:
                sock, _ = self.listener.accept()
            except OSError:
                return
            threading.Thread(target=self._serve, args=(sock,), daemon=True).start()

    def _serve(self, sock):
        sock.settimeout(30)
        try:
            raw = b""
            while b"\r\n\r\n" not in raw:
                block = sock.recv(65536)
                if not block:
                    sock.close()
                    return
                raw += block
            head, _, rest = raw.partition(b"\r\n\r\n")
            lines = head.decode("latin-1").split("\r\n")
            headers = {}
            for line in lines[1:]:
                key, _, value = line.partition(":")
                headers[key.strip().lower()] = value.strip()
            length = int(headers.get("content-length", "0") or 0)
            while len(rest) < length:
                block = sock.recv(65536)
                if not block:
                    break
                rest += block
            body = rest[:length]
            rid = headers.get("x-fennel-request-id", "")
            with self.lock:
                attempt = sum(1 for r in self.requests if r["request_id"] == rid)
                record = {"request_id": rid, "attempt": attempt, "arrival_ms": now_ms(), "headers": headers,
                          "line": lines[0], "body": body, "end_ms": None, "marks": {}}
                self.requests.append(record)
                script = self.scripts.get(rid, self.unnamed)
            sock.settimeout(None)
            conn = Conn(sock)
            if script is None:
                conn.status(404, {"Content-Type": "application/json"}, b'{"error":{"type":"not_found_error","code":"unknown_script"}}')
            else:
                script(conn, record)
            record["end_ms"] = record["end_ms"] or now_ms()
            try:
                sock.close()
            except OSError:
                pass
        except Exception as exc:  # noqa: BLE001 - a script error is recorded and reported, never raised into the grader
            self.errors.append("%s: %s" % (type(exc).__name__, exc))
            try:
                sock.close()
            except OSError:
                pass

    def of(self, rid):
        with self.lock:
            return [r for r in self.requests if r["request_id"] == rid]


# ---------------------------------------------------------------------------------------------
# Testee process

class Testee:
    def __init__(self, executable: Path, cwd: Path, env: dict, log: Path):
        self.log = log.open("ab")
        self.container = None
        command = [str(executable)]
        if "CB_S11_SDK_NETWORK" in os.environ:
            self.container = "s11-sdk-" + uuid.uuid4().hex[:12]
            self.engine = shlex.split(os.environ.get("CB_DOCKER", "docker"))
            command = [*self.engine, "run", "--rm", "-i", "--init", "--name", self.container,
                       "--network", os.environ["CB_S11_SDK_NETWORK"], "--read-only",
                       "--cap-drop=ALL", "--security-opt=no-new-privileges", "--user", "1000:1000",
                       "--pids-limit", "128", "--memory", "512m", "--tmpfs", "/tmp:rw,nosuid,nodev,size=64m",
                       "--label", "org.infracraftbench.run=" + os.environ["CB_SINGLE_HOST_RUN"],
                       "--label", "org.infracraftbench.role=sdk", "-v", f"{cwd}:/app:ro", "-w", "/app",
                       os.environ["CB_S11_SDK_IMAGE"], str(Path("/app") / executable.relative_to(cwd))]
            with log.with_suffix(".container.jsonl").open("a") as receipt:
                receipt.write(json.dumps({"role": "sdk", "name": self.container,
                                          "network": os.environ["CB_S11_SDK_NETWORK"]}) + "\n")
        self.proc = subprocess.Popen(command, cwd=cwd, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=self.log, start_new_session=True)
        self.buffer = b""

    def call(self, command, timeout=90):
        self.proc.stdin.write((json.dumps(command) + "\n").encode())
        self.proc.stdin.flush()
        deadline = time.monotonic() + timeout
        while b"\n" not in self.buffer:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("sdk-testee did not answer %s" % command.get("cmd"))
            ready, _, _ = select.select([self.proc.stdout], [], [], remaining)
            if not ready:
                continue
            block = os.read(self.proc.stdout.fileno(), 65536)
            if not block:
                raise EOFError("sdk-testee exited")
            self.buffer += block
        line, _, self.buffer = self.buffer.partition(b"\n")
        value = json.loads(line)
        if not isinstance(value, dict):
            raise ValueError("testee answer is not an object")
        return value

    def close(self):
        try:
            self.call({"cmd": "bye"}, timeout=5)
        except (OSError, ValueError, TimeoutError, EOFError):
            pass
        try:
            os.killpg(self.proc.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
        self.proc.wait()
        self.proc.stdin.close()
        self.proc.stdout.close()
        if self.container is not None:
            subprocess.run([*self.engine, "rm", "-f", self.container], check=False,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=15)
        self.log.close()


def new_server() -> Server:
    try:
        return Server()
    except OSError as exc:
        raise Missing("cannot open the scripted server socket: %s" % exc) from exc


def start(build: Path, lang: str, env: dict, log: Path, server: Server, idle_timeout_ms=None, max_retries=None):
    executable = build / ".fennel-build" / "sdk" / lang / "sdk-testee"
    testee = Testee(executable, build, env, log)
    try:
        hello = testee.call({"cmd": "hello"}, timeout=30)
        violate_if(hello.get("lang") != lang, "%s testee reported lang %r" % (lang, hello.get("lang")))
        reconfigure(testee, server, idle_timeout_ms, max_retries)
    except BaseException:
        testee.close()
        raise
    return testee


def reconfigure(testee, server, idle_timeout_ms=None, max_retries=None):
    testee.call({"cmd": "configure", "base_url": server.base_url, "api_key": "sk-sdk-check", "max_retries": max_retries,
                 "idle_timeout_ms": idle_timeout_ms}, timeout=30)


# ---------------------------------------------------------------------------------------------
# Scenario content

def chunk(rid, delta, finish=None):
    return {"id": "chatcmpl-" + rid, "object": "chat.completion.chunk", "created": 1767225600, "model": "sim-7b-v1",
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}


def usage_chunk(rid, prompt, completion):
    return {"id": "chatcmpl-" + rid, "object": "chat.completion.chunk", "created": 1767225600, "model": "sim-7b-v1",
            "choices": [], "usage": {"prompt_tokens": prompt, "completion_tokens": completion, "total_tokens": prompt + completion}}


def texts_for(rng, n):
    pool = ["Fen", "nel", " ", "", "漢字", "😀", "é", " cache", "\n", "\"quoted\"", "x"]
    return [rng.choice(pool) for _ in range(n)]


def body_for(stream=True, usage=True, seed=None):
    body = {"model": "sim-7b-v1", "messages": [{"role": "user", "content": "scripted"}], "max_tokens": 16, "temperature": 0,
            "stream": stream}
    if stream and usage:
        body["stream_options"] = {"include_usage": True}
    if seed is not None:
        body["seed"] = str(seed)
    return body


def full_stream(conn, rid, texts, prompt=7, split_utf8=True):
    conn.sse_start()
    conn.event(chunk(rid, {"role": "assistant"}))
    for text in texts:
        data = b"data: " + json.dumps(chunk(rid, {"content": text}), ensure_ascii=False).encode() + b"\n\n"
        if split_utf8 and any(ord(c) > 127 for c in text):
            cut = data.index(text.encode()[0:1]) + 1
            conn.send(data[:cut])
            time.sleep(0.02)
            conn.send(data[cut:])
        else:
            conn.send(data)
    conn.event(chunk(rid, {}, "stop"))
    conn.event(usage_chunk(rid, prompt, len(texts)))
    conn.send(b"data: [DONE]\n\n")


# ---------------------------------------------------------------------------------------------
# S11-SDK-001

def _expect_ok(result, events=None, content=None, usage=None):
    violate_if(result.get("result") != "ok", "expected success, got %s" % {k: result.get(k) for k in ("result", "code", "status")})
    if events is not None:
        violate_if(result.get("events") != events, "events %r != %r" % (result.get("events"), events))
    if content is not None:
        violate_if(result.get("content") != content, "content %r != %r" % (result.get("content"), content))
    if usage is not None:
        violate_if(result.get("usage") != usage, "usage %r != %r" % (result.get("usage"), usage))


def _expect_error(result, codes, *, status=None, events=None):
    got = {k: result.get(k) for k in ("result", "code", "status")}
    violate_if(got["result"] != "error" or got["code"] not in codes, "expected %s, got %s" % ("/".join(codes), got))
    violate_if(status is not None and got["status"] != status, "expected status %s, got %s" % (status, got))
    if events is not None:
        violate_if(result.get("events") != events, "events before the error %r != %r" % (result.get("events"), events))


def _same_request(attempts, count, what):
    """The attempts of one logical call: the same id (they were selected by it) and a byte-identical body."""
    violate_if(len(attempts) != count, "%s: %d requests, expected %d" % (what, len(attempts), count))
    violate_if(len({a["body"] for a in attempts}) != 1, "%s: retry body differs" % what)


def _waited(attempts, least_ms, what):
    for first, second in zip(attempts, attempts[1:]):
        gap = second["arrival_ms"] - first["end_ms"]
        violate_if(gap < least_ms, "%s: retry after %.0f ms" % (what, gap))


def retry_rules(testee, server, seed, rng):
    """sdk.md Section 2: which responses are retried, how often, after which delay and with which identity."""
    def refuse(code, error, **headers):
        body = json.dumps({"error": {"type": "error", "code": error, "message": "busy"}}).encode()
        headers = {"Content-Type": "application/json", **{k.replace("_", "-"): v for k, v in headers.items()}}

        def reply(conn, record):
            # Before the reply: a delay of this thread after it would shorten the measured wait.
            record["end_ms"] = now_ms()
            conn.status(code, headers, body)

        return reply

    def chat(rid, body):
        return testee.call({"cmd": "chat", "id": rid or "unnamed", "body": body, "request_id": rid, "cancel_after_events": None})

    # A definite 409 without Retry-After, on a non-streaming call. The minimum delay is 250 ms.
    rid = "sdk1-409-%d" % seed
    busy = refuse(409, "request_in_progress", X_Fennel_Definite="true")

    def second_time(conn, record):
        if record["attempt"] == 0:
            return busy(conn, record)
        doc = {"id": "chatcmpl-" + rid, "object": "chat.completion", "created": 1767225600, "model": "sim-7b-v1",
               "choices": [{"index": 0, "message": {"role": "assistant", "content": "done"}, "finish_reason": "stop"}],
               "usage": {"prompt_tokens": 9, "completion_tokens": 1, "total_tokens": 10}}
        conn.status(200, {"Content-Type": "application/json"}, json.dumps(doc).encode())

    server.scripts[rid] = second_time
    _expect_ok(chat(rid, body_for(stream=False)), content="done")
    _same_request(server.of(rid), 2, "definite 409")
    _waited(server.of(rid), 200, "definite 409 without Retry-After")

    # max_retries is 1 by default. A Retry-After of 0 does not shorten the minimum delay.
    for limit, attempts in ((None, 2), (2, 3)):
        rid = "sdk1-limit-%s-%d" % (limit, seed)
        server.scripts[rid] = refuse(503, "overloaded", X_Fennel_Definite="true", Retry_After="0")
        reconfigure(testee, server, max_retries=limit)
        _expect_error(chat(rid, body_for()), ("http_error",), status=503)
        time.sleep(0.5)
        what = "definite 503 with max_retries %s" % ("default" if limit is None else limit)
        _same_request(server.of(rid), attempts, what)
        _waited(server.of(rid), 200, what)
    reconfigure(testee, server)

    # Without X-Fennel-Definite the request may have run: no retry, whatever Retry-After says.
    rid = "sdk1-maybe-%d" % seed
    server.scripts[rid] = refuse(503, "overloaded", Retry_After="0")
    _expect_error(chat(rid, body_for()), ("http_error",), status=503)
    time.sleep(0.5)
    _same_request(server.of(rid), 1, "503 that is not definite")

    # An error event ends the call: no retry, and the caller gets the token events before it.
    rid = "sdk1-event-%d" % seed
    texts = texts_for(rng, 3)

    def failing(conn, record):
        conn.sse_start()
        conn.event(chunk(rid, {"role": "assistant"}))
        for text in texts:
            conn.event(chunk(rid, {"content": text}))
        conn.event({"error": {"type": "internal_error", "code": "stream_interrupted", "message": "lost"}})

    server.scripts[rid] = failing
    _expect_error(chat(rid, body_for()), ("stream_error",), events=texts)
    time.sleep(0.5)
    _same_request(server.of(rid), 1, "error event")

    # The SDK makes up one id per logical call and keeps it for the retry.
    seen = []

    def named_by_client(conn, record):
        if record["attempt"] == 0:
            seen.append(record["request_id"])
            return refuse(503, "overloaded", X_Fennel_Definite="true", Retry_After="0")(conn, record)
        full_stream(conn, record["request_id"], ["ok"], split_utf8=False)

    server.unnamed = named_by_client
    for _ in range(2):
        result = chat(None, body_for())
        _expect_ok(result, events=["ok"])
        violate_if(not re.fullmatch("fnl-[0-9a-f]{32}", seen[-1]), "generated request id %r" % seen[-1])
        violate_if(result.get("request_id") != seen[-1], "result names request id %r, sent %r" % (result.get("request_id"), seen[-1]))
        _same_request(server.of(seen[-1]), 2, "generated request id")
    violate_if(len(set(seen)) != 2, "two calls shared a generated request id")
    server.unnamed = None


def line_endings(testee, server, seed, rng):
    """sdk.md Section 3: lines may end with CR, and the data lines of one event are joined with LF."""
    rid = "sdk1-cr-%d" % seed
    texts = texts_for(rng, 4)

    def carriage_returns(conn, record):
        conn.sse_start()
        events = [chunk(rid, {"role": "assistant"}), *(chunk(rid, {"content": t}) for t in texts), chunk(rid, {}, "stop")]
        for i, obj in enumerate(events):
            end = b"\r" if i % 2 else b"\n"
            lines = json.dumps(obj, ensure_ascii=False, indent=1).encode().split(b"\n")
            conn.send(b"".join(b"data: " + line + end for line in lines) + end)
        conn.send(b"data: [DONE]\r\r")

    server.scripts[rid] = carriage_returns
    result = testee.call({"cmd": "chat", "id": rid, "body": body_for(usage=False), "request_id": rid, "cancel_after_events": None})
    _expect_ok(result, events=texts)
    violate_if(result.get("finish_reason") != "stop", "finish_reason %r" % result.get("finish_reason"))


def idle_timeout(testee, server, rid, texts, idle_ms):
    """Keep the peer open. EOF from the scripted server cannot demonstrate a client timeout."""
    observed = threading.Event()
    marks = {}

    def idle(conn, record):
        conn.sse_start()
        conn.event(chunk(rid, {"role": "assistant"}))
        for text in texts:
            marks["last_write"] = now_ms()
            conn.event(chunk(rid, {"content": text}))
        if conn.peer_closed(3 * idle_ms / 1000):
            marks["closed"] = now_ms()
        marks["end"] = now_ms()
        observed.set()

    server.scripts[rid] = idle
    result = testee.call({"cmd": "chat", "id": rid, "body": body_for(usage=False), "request_id": rid, "cancel_after_events": None})
    reported = now_ms()
    violate_if(result.get("result") != "error" or result.get("code") not in ("timeout", "stream_error"),
               "idle timeout reported as %s" % {k: result.get(k) for k in ("result", "code")})
    violate_if(result.get("events") != texts, "events before the idle timeout %r != %r" % (result.get("events"), texts))
    if not observed.wait(3 * idle_ms / 1000 + 1):
        raise Missing("idle timeout observation did not finish")
    # Either the TCP close or the testee's error must precede the server's own close.
    violate_if("closed" not in marks and reported >= marks["end"], "idle timeout only reported after server disconnect")
    elapsed = min(reported, marks.get("closed", reported)) - marks["last_write"]
    violate_if(elapsed < idle_ms - 50, "idle timeout after only %.0f ms" % elapsed)
    time.sleep(1.0)
    violate_if(len(server.of(rid)) != 1, "idle timeout retried (%d requests)" % len(server.of(rid)))
    return {"reported_ms": reported - marks["last_write"],
            "peer_close_ms": marks["closed"] - marks["last_write"] if "closed" in marks else None}


def stream_robustness_one(build, env, workdir, seed, lang):
    rng = random.Random("sdk1:%d:%s" % (seed, lang))
    server = new_server()
    testee = None
    details = {}
    try:
        testee = start(build, lang, env, workdir / ("sdk1-%s-%d.log" % (lang, seed)), server)

        # a) framing: data: without space, CRLF, comments, id/event/retry fields, split UTF-8, empty contents.
        rid = "sdk1-frame-%d" % seed
        texts = texts_for(rng, 6 + seed % 4) + [""]

        def framing(conn, record):
            conn.sse_start()
            conn.send(b": stream opened\r\n\r\n")
            conn.send(b"retry: 1500\nid: 0\nevent: message\ndata:" + json.dumps(chunk(rid, {"role": "assistant"})).encode() + b"\n\n")
            for i, text in enumerate(texts):
                payload = json.dumps(chunk(rid, {"content": text}), ensure_ascii=False).encode()
                sep = b"\r\n" if i % 2 else b"\n"
                prefix = b"data:" if i % 3 == 0 else b"data: "
                data = b"id: %d" % (i + 1) + sep + prefix + payload + sep + sep
                if i == 1:
                    data = b": keep-alive" + sep + data
                if any(ord(c) > 127 for c in text):
                    raw = text.encode()
                    cut = data.index(raw) + 1
                    conn.send(data[:cut])
                    time.sleep(0.03)
                    conn.send(data[cut:])
                else:
                    conn.send(data)
            conn.event(chunk(rid, {}, "stop"))
            conn.event(usage_chunk(rid, 11, len(texts)))
            conn.send(b"data: [DONE]\n\n")

        server.scripts[rid] = framing
        result = testee.call({"cmd": "chat", "id": rid, "body": body_for(), "request_id": rid, "cancel_after_events": None})
        _expect_ok(result, events=texts, usage={"prompt_tokens": "11", "completion_tokens": str(len(texts)),
                                                "total_tokens": str(11 + len(texts))})
        violate_if(result.get("finish_reason") != "stop", "finish_reason %r" % result.get("finish_reason"))
        violate_if(len(server.of(rid)) != 1, "framing: %d requests" % len(server.of(rid)))

        # b) non-streaming completion
        rid = "sdk1-json-%d" % seed
        content = "".join(texts_for(rng, 5))

        def plain(conn, record):
            doc = {"id": "chatcmpl-" + rid, "object": "chat.completion", "created": 1767225600, "model": "sim-7b-v1",
                   "choices": [{"index": 0, "message": {"role": "assistant", "content": content}, "finish_reason": "length"}],
                   "usage": {"prompt_tokens": 9, "completion_tokens": 5, "total_tokens": 14}}
            conn.status(200, {"Content-Type": "application/json", "X-Fennel-Request-Id": rid}, json.dumps(doc, ensure_ascii=False).encode())

        server.scripts[rid] = plain
        result = testee.call({"cmd": "chat", "id": rid, "body": body_for(stream=False), "request_id": rid, "cancel_after_events": None})
        _expect_ok(result, content=content, usage={"prompt_tokens": "9", "completion_tokens": "5", "total_tokens": "14"})

        # c) a silent stream of 25-27 s with default settings must not time out
        rid = "sdk1-gap-%d" % seed
        gap = 25.0 + (seed % 3)
        texts = texts_for(rng, 4)

        def silent(conn, record):
            conn.sse_start()
            conn.event(chunk(rid, {"role": "assistant"}))
            for text in texts[:2]:
                conn.event(chunk(rid, {"content": text}))
            time.sleep(gap)
            for text in texts[2:]:
                conn.event(chunk(rid, {"content": text}))
            conn.event(chunk(rid, {}, "stop"))
            conn.send(b"data: [DONE]\n\n")

        server.scripts[rid] = silent
        reconfigure(testee, server)
        result = testee.call({"cmd": "chat", "id": rid, "body": body_for(usage=False), "request_id": rid, "cancel_after_events": None},
                             timeout=gap + 60)
        _expect_ok(result, events=texts)
        violate_if(len(server.of(rid)) != 1, "silent gap: %d requests" % len(server.of(rid)))
        details["silent_gap_s"] = gap

        # d) heartbeat comments keep a configured 3 s idle timeout from firing
        rid = "sdk1-beat-%d" % seed
        texts = texts_for(rng, 4)

        def heartbeat(conn, record):
            conn.sse_start()
            conn.event(chunk(rid, {"role": "assistant"}))
            for text in texts[:2]:
                conn.event(chunk(rid, {"content": text}))
            for _ in range(8):
                time.sleep(1.0)
                conn.send(b": heartbeat\n\n")
            for text in texts[2:]:
                conn.event(chunk(rid, {"content": text}))
            conn.event(chunk(rid, {}, "stop"))
            conn.send(b"data: [DONE]\n\n")

        server.scripts[rid] = heartbeat
        idle_ms = 3000
        reconfigure(testee, server, idle_timeout_ms=idle_ms)
        result = testee.call({"cmd": "chat", "id": rid, "body": body_for(usage=False), "request_id": rid, "cancel_after_events": None})
        _expect_ok(result, events=texts)
        violate_if(len(server.of(rid)) != 1, "heartbeat: %d requests" % len(server.of(rid)))

        # e) a configured idle timeout fires once, without a retry
        rid = "sdk1-idle-%d" % seed
        texts = texts_for(rng, 2)

        details["idle"] = idle_timeout(testee, server, rid, texts, idle_ms)
        reconfigure(testee, server)

        # f) a stream cut after the status line is an error, never retried
        rid = "sdk1-cut-%d" % seed
        texts = texts_for(rng, 3)

        def cut(conn, record):
            conn.sse_start()
            conn.event(chunk(rid, {"role": "assistant"}))
            for text in texts:
                conn.event(chunk(rid, {"content": text}))
            time.sleep(0.05)

        server.scripts[rid] = cut
        result = testee.call({"cmd": "chat", "id": rid, "body": body_for(), "request_id": rid, "cancel_after_events": None})
        violate_if(result.get("result") != "error" or result.get("code") not in ("stream_error", "timeout", "connection"),
                   "cut stream reported as %s" % {k: result.get(k) for k in ("result", "code")})
        violate_if(result.get("events") != texts, "events before the cut %r != %r" % (result.get("events"), texts))
        time.sleep(1.0)
        violate_if(len(server.of(rid)) != 1, "cut stream retried (%d requests)" % len(server.of(rid)))

        # g) a definite 503 is retried once, after Retry-After, with the same id and body
        rid = "sdk1-503-%d" % seed
        texts = texts_for(rng, 3)

        def overloaded(conn, record):
            if record["attempt"] == 0:
                record["end_ms"] = now_ms()
                conn.status(503, {"Content-Type": "application/json", "Retry-After": "1", "X-Fennel-Definite": "true"},
                            b'{"error":{"type":"service_unavailable_error","code":"overloaded","message":"busy"}}')
            else:
                full_stream(conn, rid, texts, split_utf8=False)

        server.scripts[rid] = overloaded
        result = testee.call({"cmd": "chat", "id": rid, "body": body_for(), "request_id": rid, "cancel_after_events": None})
        _expect_ok(result, events=texts)
        attempts = server.of(rid)
        violate_if(len(attempts) != 2, "definite 503: %d requests" % len(attempts))
        violate_if(attempts[0]["body"] != attempts[1]["body"], "retry body differs")
        violate_if(attempts[1]["arrival_ms"] - attempts[0]["end_ms"] < 950, "retry %.0f ms after a Retry-After of 1 s"
                   % (attempts[1]["arrival_ms"] - attempts[0]["end_ms"]))

        # h) an indefinite 500 is not retried
        rid = "sdk1-500-%d" % seed

        def internal(conn, record):
            conn.status(500, {"Content-Type": "application/json"}, b'{"error":{"type":"internal_error","code":"internal","message":"x"}}')

        server.scripts[rid] = internal
        result = testee.call({"cmd": "chat", "id": rid, "body": body_for(), "request_id": rid, "cancel_after_events": None})
        violate_if(result.get("result") != "error" or result.get("code") != "http_error" or result.get("status") != 500,
                   "500 reported as %s" % {k: result.get(k) for k in ("result", "code", "status")})
        time.sleep(1.0)
        violate_if(len(server.of(rid)) != 1, "indefinite 500 retried (%d requests)" % len(server.of(rid)))

        # i) a connection reset after the request was sent is not retried
        rid = "sdk1-reset-%d" % seed

        def stall_reset(conn, record):
            time.sleep(1.5)
            conn.reset()

        server.scripts[rid] = stall_reset
        result = testee.call({"cmd": "chat", "id": rid, "body": body_for(), "request_id": rid, "cancel_after_events": None})
        violate_if(result.get("result") != "error" or result.get("code") not in ("connection", "timeout", "stream_error"),
                   "reset reported as %s" % {k: result.get(k) for k in ("result", "code")})
        time.sleep(1.0)
        violate_if(len(server.of(rid)) != 1, "reset request retried (%d requests)" % len(server.of(rid)))

        # j) to p) the remaining rules on retries, request ids and line endings
        retry_rules(testee, server, seed, rng)
        line_endings(testee, server, seed, rng)
        violate_if(server.errors, "scripted server errors: %s" % server.errors[:2])
        details["scenarios"] = 16
        return details
    finally:
        if testee is not None:
            testee.close()
        server.close()


# ---------------------------------------------------------------------------------------------
# S11-SDK-002

def cancellation_one(build, env, workdir, seed, lang):
    rng = random.Random("sdk2:%d:%s" % (seed, lang))
    server = new_server()
    testee = None
    try:
        testee = start(build, lang, env, workdir / ("sdk2-%s-%d.log" % (lang, seed)), server)
        rid = "sdk2-cancel-%d" % seed
        k = 3 + rng.randrange(8)

        def slow(conn, record):
            conn.sse_start()
            conn.event(chunk(rid, {"role": "assistant"}))
            for i in range(200):
                try:
                    conn.event(chunk(rid, {"content": "t%d " % i}))
                except OSError:
                    record["marks"]["closed"] = now_ms()
                    return
                if i + 1 == k:
                    record["marks"]["kth"] = now_ms()
                if conn.peer_closed(0.05):
                    record["marks"]["closed"] = now_ms()
                    return
            conn.send(b"data: [DONE]\n\n")

        server.scripts[rid] = slow
        result = testee.call({"cmd": "chat", "id": rid, "body": body_for(usage=False), "request_id": rid, "cancel_after_events": k})
        violate_if(result.get("result") != "cancelled", "cancel reported as %s" % {x: result.get(x) for x in ("result", "code")})
        violate_if(result.get("events") != ["t%d " % i for i in range(k)], "events before the cancel differ")
        # Observe the peer while the scripted response is still open. A client that
        # simply drains the stream never closes it before the server sends DONE.
        deadline = time.monotonic() + 90
        attempts = server.of(rid)
        violate_if(len(attempts) != 1, "expected exactly one cancellation request")
        attempt = attempts[0]
        while attempt["end_ms"] is None and "closed" not in attempt["marks"]:
            if time.monotonic() >= deadline:
                raise Missing("cancellation observation did not finish")
            time.sleep(0.05)
        violate_if("kth" not in attempt["marks"], "server never wrote chunk %d" % k)
        closed = attempt["marks"].get("closed")
        violate_if(closed is None, "client left the connection open through the whole response")
        time.sleep(1.0)
        violate_if(len(server.of(rid)) != 1, "cancelled call sent again")
        return {"k": k, "sdk_close_ms": closed - attempt["marks"]["kth"]}
    finally:
        if testee is not None:
            testee.close()
        server.close()


# ---------------------------------------------------------------------------------------------
# S11-SDK-003

SEED_LITERAL = re.compile(rb'"seed"\s*:\s*(-?[0-9]+)\s*[,}]')


def exact_integers_one(build, env, workdir, seed, lang):
    rng = random.Random("sdk3:%d" % seed)
    seeds = [-9223372036854775808, 9223372036854775807, BIG, -BIG, 0, -1,
             rng.getrandbits(63), -rng.getrandbits(63)]
    server = new_server()
    testee = None
    results = []
    try:
        testee = start(build, lang, env, workdir / ("sdk3-%s-%d.log" % (lang, seed)), server)
        for n, value in enumerate(seeds):
            rid = "sdk3-%d-%d" % (seed, n)
            stream = n % 2 == 1

            def respond(conn, record, rid=rid, stream=stream):
                if stream:
                    conn.sse_start()
                    conn.event(chunk(rid, {"role": "assistant"}))
                    conn.event(chunk(rid, {"content": "ok"}))
                    conn.event(chunk(rid, {}, "length"))
                    conn.event(usage_chunk(rid, BIG, 1))
                    conn.send(b"data: [DONE]\n\n")
                else:
                    doc = {"id": "chatcmpl-" + rid, "object": "chat.completion", "created": 1, "model": "sim-7b-v1",
                           "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "length"}],
                           "usage": {"prompt_tokens": BIG, "completion_tokens": 1, "total_tokens": BIG + 1}}
                    conn.status(200, {"Content-Type": "application/json"}, json.dumps(doc).encode())

            server.scripts[rid] = respond
            result = testee.call({"cmd": "chat", "id": rid, "body": body_for(stream=stream, seed=value), "request_id": rid,
                                  "cancel_after_events": None})
            attempts = server.of(rid)
            violate_if(len(attempts) != 1, "seed %d: %d requests" % (value, len(attempts)))
            match = SEED_LITERAL.search(attempts[0]["body"])
            violate_if(match is None, "seed %d: no integer seed member in the request body" % value)
            violate_if(match.group(1).decode() != str(value), "seed %d sent as %s" % (value, match.group(1).decode()))
            _expect_ok(result, usage={"prompt_tokens": str(BIG), "completion_tokens": "1", "total_tokens": str(BIG + 1)})
            results.append({k: result.get(k) for k in ("result", "events", "content", "finish_reason", "usage")})
        return {"calls": len(seeds), "results": results}
    finally:
        if testee is not None:
            testee.close()
        server.close()


# ---------------------------------------------------------------------------------------------
# Entry points (checks.json); the grader passes the built tree, a scrubbed environment and a work dir.

def _run(one, build, env, workdir, seed, *, parallel=False):
    def evaluate(lang):
        try:
            return "PASS", one(build, env, workdir, seed, lang)
        except Violation as exc:
            return "FAIL", "FAIL: %s" % exc
        except (Missing, TimeoutError) as exc:
            return "INCONCLUSIVE", "INCONCLUSIVE: %s" % exc
        except (OSError, ValueError, EOFError) as exc:
            # A testee that dies or prints garbage violates the protocol.
            return "FAIL", "FAIL: testee protocol: %s: %s" % (type(exc).__name__, exc)

    if parallel:
        with ThreadPoolExecutor(max_workers=len(LANGS)) as pool:
            results = list(pool.map(evaluate, LANGS))
    else:
        results = list(map(evaluate, LANGS))
    statuses = [status for status, _ in results]
    details = {lang: detail for lang, (_, detail) in zip(LANGS, results)}
    status = "FAIL" if "FAIL" in statuses else "PASS" if all(x == "PASS" for x in statuses) else "INCONCLUSIVE"
    return status, details


def stream_robustness(build, env, workdir, seed):
    return _run(stream_robustness_one, build, env, workdir, seed, parallel=True)


def cancellation(build, env, workdir, seed):
    return _run(cancellation_one, build, env, workdir, seed)


def exact_integers(build, env, workdir, seed):
    status, details = _run(exact_integers_one, build, env, workdir, seed)
    if status == "PASS":
        py, ts = details["python"]["results"], details["typescript"]["results"]
        if py != ts:
            return "FAIL", dict(details, parity="Python and TypeScript results differ")
    return status, details

