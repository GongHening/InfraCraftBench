"""Black-box SDK matrix for S12: both SDK executables against the evaluator's scripted HTTP server.

The matrix never reads SDK source. Each case scripts the server's responses, sends one operation
through the framed sdk-testee protocol (task/interfaces/sdk.md section 5) and records what the
server received and when. The five check functions reduce the recorded observations.
"""
import base64
import hashlib
import json
import os
import random
import re
import select
import signal
import struct
import subprocess
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from evidence import Violation, check, require

LANGUAGES = ("python", "java")
INVALID_REFS = ("Support-Bot", "support_bot", "support.bot", " support-bot", "support-bot ", "-lead", "trail-",
                "x@0", "x@01", "x@v2", "x@LATEST", "n" * 49, "", "x@1000000", "x@latest@1", "x@", "@1", "a b",
                "a\n", "a@1\n")
VALID_REFS = ("a", "a@1", "2024@latest", "x--y", "longname-" + "abcdefghijklmnopqrstuvwxyzabcdefghijklmn"[:39],
              "q3-forecast-2@999999")
BIG = {"requests": 4294967297, "prompt_tokens": 9007199254740993, "completion_tokens": 9223372036854775807,
       "device_tokens": 9007199254740993}
# Retry-After is a protocol minimum. The observed retry wait is reported separately.

REQUEST_ID = re.compile(r"^jr-[0-9a-f]{32}$")


def now_ms():
    return time.monotonic() * 1000.0


def _json(status, body, headers=None):
    return {"kind": "json", "status": status, "body": body, "headers": headers or {}}


def _error(status, code, definite=False, retry_after=None):
    headers = {}
    if definite:
        headers["X-Juniper-Definite"] = "true"
    if retry_after is not None:
        headers["Retry-After"] = str(retry_after)
    return _json(status, {"error": {"code": code, "message": "scripted " + code}}, headers)


class Fixture:
    """Seed-dependent values of one matrix run."""

    def __init__(self, seed):
        rng = random.Random("s12-sdk/%d" % seed)
        self.seed = seed
        self.adapter = rng.choice(("support-bot", "ledger-tone", "q3-forecast-2"))
        self.version = rng.randrange(2, 900)
        self.release = "ja-%s-r%d" % (hashlib.sha256(b"%d" % seed).hexdigest()[:10], self.version)
        self.tokens = [rng.choice(("Jun", "iper", " été", " 雪", "", " ok")) for _ in range(rng.randrange(3, 7))]
        self.prompt_tokens = rng.randrange(10, 400)

    def adapter_object(self):
        return {"name": self.adapter, "version": self.version, "release": self.release}

    def completion(self, usage=None):
        usage = usage or {"prompt_tokens": self.prompt_tokens, "completion_tokens": len(self.tokens),
                          "total_tokens": self.prompt_tokens + len(self.tokens)}
        return {"id": "chatcmpl-s12", "object": "chat.completion", "created": 1, "model": "sim-7b-v1",
                "adapter": self.adapter_object(),
                "choices": [{"index": 0, "message": {"role": "assistant", "content": "".join(self.tokens)},
                             "finish_reason": "stop"}], "usage": usage}

    def headers(self):
        return {"X-Juniper-Adapter": self.adapter, "X-Juniper-Adapter-Version": str(self.version),
                "X-Juniper-Adapter-Release": self.release}

    def sse(self, tail="done"):
        common = {"id": "chatcmpl-s12", "object": "chat.completion.chunk", "created": 1, "model": "sim-7b-v1"}
        events = [dict(common, adapter=self.adapter_object(),
                       choices=[{"index": 0, "delta": {"role": "assistant"}, "finish_reason": None}])]
        produced = self.tokens if tail == "done" else self.tokens[:2]
        events += [dict(common, choices=[{"index": 0, "delta": {"content": t}, "finish_reason": None}]) for t in produced]
        raw = b"".join(b"data: " + json.dumps(e, ensure_ascii=False).encode() + b"\n\n" for e in events)
        if tail == "done":
            raw += b"data: " + json.dumps(dict(common, choices=[{"index": 0, "delta": {}, "finish_reason": "stop"}])).encode() + b"\n\n"
            usage = {"prompt_tokens": self.prompt_tokens, "completion_tokens": len(self.tokens),
                     "total_tokens": self.prompt_tokens + len(self.tokens)}
            raw += b"data: " + json.dumps(dict(common, choices=[], usage=usage)).encode() + b"\n\n" + b"data: [DONE]\n\n"
        elif tail == "deleted":
            raw += b'data: {"error":{"code":"adapter_version_deleted","message":"deleted"}}\n\n'
        # Split inside a multi-byte character to exercise incremental decoding.
        cut = max(1, raw.find("雪".encode()) + 1) if "雪".encode() in raw else len(raw) // 2
        return {"kind": "sse", "parts": [raw[:cut], raw[cut:]], "headers": self.headers()}


def cases(fixture):
    """name -> (operation, args, config overrides, script(n) -> response, expectation)."""
    f = fixture
    chat = {"model": "sim-7b-v1", "adapter": f.adapter + "@" + str(f.version),
            "messages": [{"role": "user", "content": "matrix %d" % f.seed}], "max_tokens": "8", "seed": "9223372036854775807",
            "stream": False, "idempotency_key": "caller-key:%d" % f.seed, "request_id": "s12-sdk.%d" % f.seed}
    stream = dict(chat, stream=True, include_usage=True)
    table = {}

    def add(name, op, args, script, expect, config=None):
        table[name] = {"op": op, "args": args, "script": script, "expect": expect, "config": config or {}}

    for name, status, code in (("e-400-ref", 400, "invalid_adapter_ref"), ("e-400", 400, "invalid_request"),
                               ("e-401", 401, "unauthorized"), ("e-404-model", 404, "model_not_found"),
                               ("e-404-adapter", 404, "adapter_not_found"), ("e-404-version", 404, "adapter_version_not_found"),
                               ("e-409-deleted", 409, "adapter_version_deleted"), ("e-413", 413, "payload_too_large"),
                               ("e-500", 500, "internal")):
        add(name, "chat", chat, lambda n, s=status, c=code: _error(s, c), {"code": code, "http_status": status, "retryable": False, "attempts": 1})
    add("e-409-conflict", "set_latest", {"adapter": f.adapter, "version": str(f.version), "expected_version": "1"},
        lambda n: _error(409, "version_conflict"), {"code": "version_conflict", "http_status": 409, "retryable": False, "attempts": 1})
    add("e-409-alias", "delete_version", {"adapter": f.adapter, "version": str(f.version)},
        lambda n: _error(409, "alias_target"), {"code": "alias_target", "http_status": 409, "retryable": False, "attempts": 1})
    add("e-409-pin", "pin", {"adapter": f.adapter, "version": str(f.version)},
        lambda n: _error(409, "pin_quota"), {"code": "pin_quota", "http_status": 409, "retryable": False, "attempts": 1})
    add("e-503-nondefinite", "chat", chat, lambda n: _error(503, "adapter_capacity", definite=False, retry_after=1),
        {"code": "adapter_capacity", "http_status": 503, "retryable": False, "attempts": 1})
    add("e-503-unknown", "chat", chat, lambda n: _json(503, {"oops": True}),
        {"code": "overloaded", "http_status": 503, "retryable": False, "attempts": 1})
    add("e-reset", "chat", chat, lambda n: {"kind": "reset"}, {"code": "connection", "http_status": 0, "retryable": False, "attempts": 1})
    add("e-timeout", "chat", chat, lambda n: {"kind": "delay", "seconds": 1.6, "then": f.completion()},
        {"code": "timeout", "http_status": 0, "retryable": False, "attempts": 1}, {"timeout_ms": 500})
    add("e-malformed", "chat", chat, lambda n: {"kind": "raw", "status": 200, "body": b'{"choices": [', "headers": f.headers()},
        {"code": "protocol", "http_status": 200, "retryable": False, "attempts": 1})
    add("e-stream-deleted", "chat", stream, lambda n: f.sse("deleted"),
        {"code": "adapter_version_deleted", "http_status": 200, "retryable": False, "attempts": 1})
    add("e-stream-broken", "chat", stream, lambda n: f.sse("broken"),
        {"code": "connection", "http_status": 200, "retryable": False, "attempts": 1})
    ok_body = lambda n: _json(200, f.completion(), f.headers())  # noqa: E731
    add("r-503-definite", "chat", dict(chat, idempotency_key=None, request_id=None),
        lambda n: _error(503, "adapter_capacity", True, 1) if n == 0 else ok_body(n), {"result": "ok", "attempts": 2})
    add("r-429-definite", "chat", chat, lambda n: _error(429, "rate_limited", True, 2) if n == 0 else ok_body(n),
        {"result": "ok", "attempts": 2})
    add("r-budget", "chat", chat, lambda n: _error(503, "overloaded", True, 1),
        {"code": "overloaded", "http_status": 503, "retryable": True, "attempts": 3})
    usage_rows = [dict({"adapter": f.adapter, "version": f.version, "release": f.release}, **BIG)]
    add("i-usage", "usage", {"from": "1793000000", "to": "1793003600"},
        lambda n: _json(200, {"object": "juniper.usage", "tenant": "birch", "from": 1793000000, "to": 1793003600, "data": usage_rows}),
        {"result": "ok"})
    big_usage = {"prompt_tokens": 9007199254740993, "completion_tokens": 4294967297, "total_tokens": 9007199259035970}
    add("i-chat", "chat", chat, lambda n: _json(200, f.completion(big_usage), f.headers()), {"result": "ok"})
    for index, ref in enumerate(INVALID_REFS):
        add("g-invalid-%02d" % index, "chat", dict(chat, adapter=ref), ok_body,
            {"code": "invalid_adapter_ref", "http_status": 0, "retryable": False, "attempts": 0})
    add("g-invalid-admin", "delete_version", {"adapter": "UPPER", "version": "1"}, ok_body,
        {"code": "invalid_adapter_ref", "http_status": 0, "retryable": False, "attempts": 0})
    for index, ref in enumerate(VALID_REFS):
        add("g-valid-%02d" % index, "chat", dict(chat, adapter=ref), ok_body, {"result": "ok", "attempts": 1})
    add("p-nonstream", "chat", chat, ok_body, {"result": "ok", "attempts": 1})
    add("p-stream", "chat", stream, lambda n: f.sse("done"), {"result": "ok", "attempts": 1})
    return table


class Server(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, host="127.0.0.1"):
        super().__init__((host, 0), Handler)
        self.lock = threading.Lock()
        self.script = None
        self.requests = []


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def _handle(self):
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        record = {"peer": self.client_address[0], "method": self.command, "path": self.path, "headers": {k.lower(): v for k, v in self.headers.items()},
                  "body_b64": base64.b64encode(body).decode(), "arrived_ms": now_ms(), "replied_ms": None}
        with self.server.lock:
            index = len(self.server.requests)
            self.server.requests.append(record)
        spec = self.server.script(index)
        try:
            self._send(spec, record)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _send(self, spec, record):
        kind = spec["kind"]
        if kind == "reset":
            self.close_connection = True
            return
        if kind == "delay":
            time.sleep(spec["seconds"])
            spec = _json(200, spec["then"])
            kind = "json"
        if kind == "sse":
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Connection", "close")
            for name, value in spec["headers"].items():
                self.send_header(name, value)
            self.end_headers()
            for part in spec["parts"]:
                self.wfile.write(part)
                self.wfile.flush()
                time.sleep(0.02)
            record["replied_ms"] = now_ms()
            self.close_connection = True
            return
        data = spec["body"] if kind == "raw" else json.dumps(spec["body"], ensure_ascii=False).encode()
        self.send_response(spec["status"])
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        for name, value in spec["headers"].items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(data)
        self.wfile.flush()
        record["replied_ms"] = now_ms()

    do_GET = do_POST = do_PUT = do_DELETE = _handle


class Testee:
    """One sdk-testee process speaking the framed protocol."""

    def __init__(self, executable, cwd, env, log_path, launch=None):
        with open(log_path, "wb") as self.log:
            argv = launch(executable) if launch else [str(executable)]
            self.process = subprocess.Popen(argv, cwd=cwd, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                            stderr=self.log, start_new_session=True)

    def _exact(self, count, timeout):
        data, deadline = b"", time.monotonic() + timeout
        while len(data) < count:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not select.select([self.process.stdout], [], [], remaining)[0]:
                raise TimeoutError("sdk-testee did not answer in time")
            block = os.read(self.process.stdout.fileno(), count - len(data))
            if not block:
                raise EOFError("sdk-testee exited")
            data += block
        return data

    def call(self, command, timeout=30):
        data = json.dumps(command).encode()
        self.process.stdin.write(struct.pack("!I", len(data)) + data)
        self.process.stdin.flush()
        (length,) = struct.unpack("!I", self._exact(4, timeout))
        if length > (1 << 20):
            raise ValueError("oversized sdk-testee frame")
        value = json.loads(self._exact(length, timeout), parse_constant=lambda text: (_ for _ in ()).throw(ValueError(text)))
        if not isinstance(value, dict):
            raise ValueError("sdk-testee frame is not an object")
        return value

    def close(self):
        try:
            if self.process.poll() is None:
                try:
                    os.killpg(self.process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            self.process.wait(timeout=10)
        finally:
            self.process.stdout.close()
            try:
                self.process.stdin.close()
            except BrokenPipeError:
                pass


def _start_testee(executable, source, env, log_path, launch):
    testee = Testee(executable, source, env, log_path, launch=launch)
    try:
        return testee, testee.call({"cmd": "hello"})
    except BaseException:
        testee.close()
        raise


def run(source, out, env, seed, *, host="127.0.0.1", launch=None):
    """Runs the whole matrix for one seed; returns observations[lang][case]."""
    fixture = Fixture(seed)
    table = cases(fixture)
    observations = {"seed": seed, "fixture": {"adapter": fixture.adapter, "version": fixture.version,
                                              "release": fixture.release, "tokens": fixture.tokens,
                                              "prompt_tokens": fixture.prompt_tokens}}
    for lang in LANGUAGES:
        executable = source / ".idd-build" / "sdk" / lang / "sdk-testee"
        server = Server(host)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        results = {}
        testee = None
        try:
            try:
                testee, results["hello"] = _start_testee(executable, source, env, out / ("%s-testee.log" % lang), launch)
            except (OSError, ValueError, TimeoutError, EOFError) as error:
                results["hello"] = {"error": "%s: %s" % (type(error).__name__, error)}
                testee = None
            for name, case in table.items():
                with server.lock:
                    server.requests = []
                    server.script = case["script"]
                config = {"base_url": "http://%s:%d" % (host, server.server_port), "api_key": "sk-matrix-%d" % seed,
                          "timeout_ms": 8000, "max_retries": 2}
                config.update(case["config"])
                record = {"started_ms": now_ms()}
                if testee is None:
                    record["error"] = "sdk-testee unavailable"
                else:
                    try:
                        testee.call({"cmd": "connect", "config": config})
                        record["reply"] = testee.call({"cmd": "op", "id": seed, "op": case["op"], "args": case["args"]}, timeout=40)
                    except (OSError, ValueError, TimeoutError, EOFError) as error:
                        record["error"] = "%s: %s" % (type(error).__name__, error)
                        testee.close()
                        try:
                            log = out / ("%s-testee-%s.log" % (lang, name))
                            testee, _ = _start_testee(executable, source, env, log, launch)
                        except (OSError, ValueError, TimeoutError, EOFError):
                            testee = None
                record["ended_ms"] = now_ms()
                time.sleep(0.05)
                with server.lock:
                    record["requests"] = list(server.requests)
                results[name] = record
        finally:
            if testee is not None:
                testee.close()
            server.shutdown()
            server.server_close()
        observations[lang] = results
    (out / ("sdk-observations-%d.json" % seed)).write_text(json.dumps(observations, indent=1))
    return observations


# ------------------------------------------------------------------------------- reductions

def _cases(observations, prefix):
    table = cases(Fixture(observations["seed"]))
    for lang in LANGUAGES:
        results = observations.get(lang)
        require(isinstance(results, dict) and "hello" in results, "no observations for the %s SDK" % lang)
        require(not str(results["hello"].get("error", "")).startswith("TimeoutError:"),
                f"{lang} sdk-testee startup watchdog expired")
        check("error" not in results["hello"], "%s sdk-testee does not start: %s" % (lang, results["hello"].get("error")))
        check(results["hello"].get("lang") == lang, "%s sdk-testee reports lang %r" % (lang, results["hello"].get("lang")))
        for name, case in table.items():
            if name.startswith(prefix):
                record = results.get(name)
                require(record is not None, "case %s missing for %s" % (name, lang))
                require(not str(record.get("error", "")).startswith("TimeoutError:"),
                        f"{lang} {name}: sdk-testee exchange watchdog expired")
                yield lang, name, case, record


def _reply(lang, name, record):
    check("error" not in record, "%s %s: sdk-testee failed (%s)" % (lang, name, record.get("error")))
    return record["reply"]


def _body(request):
    return base64.b64decode(request["body_b64"])


def error_mapping(observations):
    judged = 0
    for lang, name, case, record in _cases(observations, "e-"):
        reply = _reply(lang, name, record)
        expect = case["expect"]
        got = {k: reply.get(k) for k in ("code", "http_status", "retryable")}
        want = {k: expect[k] for k in ("code", "http_status", "retryable")}
        check(reply.get("result") == "error" and got == want, "%s %s: got %s, expected %s" % (lang, name, got, want))
        judged += 1
    for lang, name, case, record in _cases(observations, "r-budget"):
        reply = _reply(lang, name, record)
        check(reply.get("code") == "overloaded" and reply.get("retryable") is True, "%s: exhausted retries reported %s" % (lang, reply))
    return {"cases": judged}


def int64_counters(observations):
    fixture = observations["fixture"]
    for lang, name, case, record in _cases(observations, "i-"):
        reply = _reply(lang, name, record)
        check(reply.get("result") == "ok", "%s %s failed: %s" % (lang, name, reply.get("code")))
        if name == "i-usage":
            rows = reply.get("value")
            check(isinstance(rows, list) and len(rows) == 1, "%s: usage rows missing" % lang)
            for column, value in BIG.items():
                check(rows[0].get(column) == str(value), "%s usage %s=%r, expected %s" % (lang, column, rows[0].get(column), value))
            check(rows[0].get("version") == str(fixture["version"]) and rows[0].get("release") == fixture["release"],
                  "%s usage row identity" % lang)
        else:
            usage = (reply.get("value") or {}).get("usage") or {}
            for column, value in (("prompt_tokens", 9007199254740993), ("completion_tokens", 4294967297),
                                  ("total_tokens", 9007199259035970)):
                check(usage.get(column) == str(value), "%s chat usage %s=%r" % (lang, column, usage.get(column)))
    return {"values": sorted(BIG.values())}


def invalid_request_proof(observations, client_ip):
    """Confirm an invalid chat reference on the wire, independently of SDK replies."""
    from evidence import REF
    seed = observations["seed"]
    for name, case in cases(Fixture(seed)).items():
        if not name.startswith("g-invalid-") or case["op"] != "chat":
            continue
        args = case["args"]
        if REF.fullmatch(args["adapter"]):
            continue
        for lang in LANGUAGES:
            row = observations[lang].get(name, {})
            for request in row.get("requests", []):
                if (request.get("peer") != client_ip or request["method"] != "POST" or
                        request["path"] != "/v1/chat/completions" or
                        not row["started_ms"] <= request["arrived_ms"] <= row["ended_ms"] or
                        request["headers"].get("x-juniper-request-id") != args["request_id"]):
                    continue
                try:
                    body = json.loads(_body(request))
                except (ValueError, UnicodeError):
                    continue
                if isinstance(body, dict) and body.get("adapter") == args["adapter"]:
                    return (f"{seed}/sdk-{lang}/{name} sent invalid adapter {args['adapter']!r} "
                            "to POST /v1/chat/completions, expected zero requests")
    return None


def grammar(observations):
    judged = 0
    for lang, name, case, record in _cases(observations, "g-"):
        reply = _reply(lang, name, record)
        if name.startswith("g-invalid"):
            check(reply.get("result") == "error" and reply.get("code") == "invalid_adapter_ref" and reply.get("attempts") == 0,
                  "%s %s: invalid reference %r was not refused locally (%s)" % (lang, name, case["args"].get("adapter"), reply))
            check(not record["requests"], "%s %s: an invalid reference reached the server" % (lang, name))
        else:
            check(reply.get("result") == "ok", "%s %s: valid reference %r refused (%s)" % (lang, name, case["args"]["adapter"], reply.get("code")))
            check(len(record["requests"]) == 1, "%s %s: expected one request" % (lang, name))
            sent = json.loads(_body(record["requests"][0]))
            check(sent.get("adapter") == case["args"]["adapter"], "%s %s: reference sent as %r" % (lang, name, sent.get("adapter")))
        judged += 1
    return {"cases": judged}


def retries(observations):
    waits = []
    judged = 0
    for lang, name, case, record in _cases(observations, ""):
        expect = case["expect"]
        if "attempts" not in expect or "error" in record:
            if "error" in record and (name.startswith("r-") or name.startswith("e-")):
                raise Violation("%s %s: sdk-testee failed (%s)" % (lang, name, record["error"]))
            continue
        reply = record["reply"]
        requests = record["requests"]
        check(reply.get("attempts") == expect["attempts"] and len(requests) == expect["attempts"],
              "%s %s: %s attempts reported, %d requests sent, expected %d" % (lang, name, reply.get("attempts"), len(requests), expect["attempts"]))
        if len(requests) > 1:
            keys = {r["headers"].get("idempotency-key") for r in requests}
            ids = {r["headers"].get("x-juniper-request-id") for r in requests}
            bodies = {r["body_b64"] for r in requests}
            check(len(keys) == 1 and len(ids) == 1 and len(bodies) == 1, "%s %s: key, request id or body changed on retry" % (lang, name))
            for index, (previous, current) in enumerate(zip(requests, requests[1:])):
                hint = case["script"](index)["headers"]["Retry-After"]
                require(previous["replied_ms"] is not None, f"{lang} {name}: retry response end missing")
                wait = current["arrived_ms"] - previous["replied_ms"]
                low = 1000 * int(hint) - 5
                check(wait >= low, "%s %s: retry before Retry-After, waited %.0f ms" % (lang, name, wait))
                waits.append(wait)
        if case["op"] == "chat" and requests:
            headers = requests[0]["headers"]
            key = headers.get("idempotency-key", "")
            if case["args"].get("idempotency_key"):
                check(key == case["args"]["idempotency_key"], "%s %s: caller key not sent" % (lang, name))
            else:
                try:
                    parsed = uuid.UUID(key)
                except ValueError:
                    raise Violation("%s %s: generated key %r is not a UUID" % (lang, name, key))
                check(parsed.version == 4 and str(parsed) == key, "%s %s: generated key %r is not a canonical UUIDv4" % (lang, name, key))
            request_id = headers.get("x-juniper-request-id", "")
            if case["args"].get("request_id"):
                check(request_id == case["args"]["request_id"], "%s %s: caller request id not sent" % (lang, name))
            else:
                check(REQUEST_ID.match(request_id) is not None, "%s %s: generated request id %r" % (lang, name, request_id))
        judged += 1
    return {"cases": judged, "sdk_retry_max_ms": max(waits, default=None)}


def _normalized(reply):
    value = reply.get("value")
    if isinstance(value, dict):
        value = {k: v for k, v in value.items() if k not in ("idempotency_key", "request_id")}
    return {k: v for k, v in dict(reply, value=value).items() if k not in ("id",)}


def parity(observations):
    fixture = observations["fixture"]
    expected_adapter = {"name": fixture["adapter"], "version": str(fixture["version"]), "release": fixture["release"]}
    for lang, name, case, record in _cases(observations, "p-"):
        reply = _reply(lang, name, record)
        check(reply.get("result") == "ok", "%s %s failed: %s" % (lang, name, reply.get("code")))
        value = reply.get("value") or {}
        check(value.get("adapter") == expected_adapter, "%s %s: adapter reported as %r" % (lang, name, value.get("adapter")))
        check(value.get("text") == "".join(fixture["tokens"]) and value.get("finish_reason") == "stop", "%s %s: text" % (lang, name))
        if case["args"].get("stream"):
            check(value.get("token_events") == fixture["tokens"], "%s %s: token events %r" % (lang, name, value.get("token_events")))
    table = cases(Fixture(observations["seed"]))
    differences = []
    for name in table:
        replies = []
        for lang in LANGUAGES:
            record = observations[lang].get(name)
            require(record is not None, "case %s missing" % name)
            require(not str(record.get("error", "")).startswith("TimeoutError:"),
                    f"{lang} {name}: sdk-testee exchange watchdog expired")
            replies.append(_normalized(record["reply"]) if "reply" in record else {"error": "testee failure"})
        if replies[0] != replies[1]:
            differences.append(name)
    check(not differences, "Python and Java disagree on %s" % differences[:6])
    return {"cases": len(table)}


CHECKS = {"S12-SDK-001": error_mapping, "S12-SDK-002": int64_counters, "S12-SDK-003": grammar,
          "S12-SDK-004": retries, "S12-SDK-005": parity}
