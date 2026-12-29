"""Black-box SDK matrix: both built sdk-testee executables against evaluator-scripted HTTP.

The testees run as separate processes with a scrubbed environment; this module never imports or
reads SDK source. collect() returns per-language observations for one seed; the check functions
reduce them to PASS (return detail), FAIL (Violation) or INCONCLUSIVE (Missing).
"""
import json
import os
import random
import select
import signal
import struct
import subprocess
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

import simtok_ref
from common import ROOT, InfraError, Violation, check, require

LANGS = ("python", "typescript")
SERVED = {"release": "sim-7b-v2", "adapter": None, "template": "hy-chat/2"}
CHAT_CASES = ("usage-nonstream", "usage-stream", "stream-no-usage", "definite-retry", "ambiguous", "release-unavailable",
              "conflict", "reset", "rate-limited", "always-overloaded", "timeout", "seed-min", "seed-max")
TIMEOUT_MS = 5000
SEED_EXTREMES = {"seed-min": -2 ** 63, "seed-max": 2 ** 63 - 1}
EDGE_MESSAGES = (
    [{"role": "user", "content": "Café au lait"}],
    [{"role": "user", "content": "keep <|end|> and <|assistant|> literal"}],
    [{"role": "system", "content": "rules　"}, {"role": "user", "content": "hi \r\n"}],
    [{"role": "user", "content": "x "}, {"role": "assistant", "content": "y \t"}, {"role": "user", "content": "z"}],
    [{"role": "user", "content": ""}],
    [{"role": "user", "content": "wave \U0001F30A tail "}],
    [{"role": "system", "content": "S"}, {"role": "user", "content": "\r\n\r\n"}],
    [{"role": "user", "content": "ＡＢ full width and Å angstrom"}],
)
WORDS = ("anchor", "tide", "halyard", "雪", "café", "résumé", "<|eos|>", "  ", "\t", "42", "。")


class Script:
    """Seeded response values; none of them can be derived from the request."""

    def __init__(self, seed):
        rng = random.Random(seed * 7919 + 13)
        self.seed = seed
        self.usage = {"usage-nonstream": (rng.randrange(300, 3000), rng.randrange(8, 128)),
                      "usage-stream": (rng.randrange(300, 3000), rng.randrange(8, 128))}
        self.aggregates = [rng.randrange(2 ** 53 + 1, 2 ** 61) for _ in range(3)]
        self.unit_ids = sorted(rng.randrange(2 ** 53 + 1, 2 ** 63 - 1) for _ in range(5))
        self.session = "sess-%d" % seed
        self.messages = [list(m) for m in EDGE_MESSAGES]
        for _ in range(4):
            self.messages.append([{"role": rng.choice(("system", "user", "assistant")),
                                   "content": " ".join(rng.choice(WORDS) for _ in range(rng.randrange(1, 12)))}
                                  for _ in range(rng.randrange(1, 4))])


def halyard_headers(handler, request_id):
    handler.send_header("X-Halyard-Release", "sim-7b-v2")
    handler.send_header("X-Halyard-Adapter", "-")
    handler.send_header("X-Halyard-Template", "hy-chat/2")
    handler.send_header("X-IDD-Request-Id", request_id)


def completion_body(request_id, usage):
    prompt, completion = usage
    return {"id": "chatcmpl-" + request_id, "object": "chat.completion", "created": 1, "model": "sim-7b",
            "system_fingerprint": "sim-7b-v2", "halyard": dict(SERVED, tokenizer="simtok-v0"),
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "雪。"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": prompt, "completion_tokens": completion, "total_tokens": prompt + completion}}


def sse_events(request_id, usage):
    base = {"id": "chatcmpl-" + request_id, "object": "chat.completion.chunk", "created": 1, "model": "sim-7b"}
    events = [dict(base, halyard=dict(SERVED, tokenizer="simtok-v0"),
                   choices=[{"index": 0, "delta": {"role": "assistant"}, "finish_reason": None}])]
    for piece in ("雪", "", "。"):
        events.append(dict(base, choices=[{"index": 0, "delta": {"content": piece}, "finish_reason": None}]))
    events.append(dict(base, choices=[{"index": 0, "delta": {}, "finish_reason": "stop"}]))
    if usage is not None:
        events.append(dict(base, choices=[], usage={"prompt_tokens": usage[0], "completion_tokens": usage[1],
                                                    "total_tokens": usage[0] + usage[1]}))
    return [b"data: " + json.dumps(e, ensure_ascii=False).encode() + b"\n\n" for e in events] + [b"data: [DONE]\n\n"]


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def send_json(self, status, body, definite=False, extra=()):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        if definite:
            self.send_header("X-Halyard-Definite", "true")
        for name, value in extra:
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        script = self.server.script
        url = urlsplit(self.path)
        query = {k: v[0] for k, v in parse_qs(url.query).items()}
        self.server.log.append({"method": "GET", "path": url.path, "query": query, "headers": {k.lower(): v for k, v in self.headers.items()},
                                "at": time.monotonic()})
        if url.path == "/v1/billing/usage":
            a, b, c = script.aggregates
            row = {"release": "sim-7b-v2", "requests": a, "prompt_tokens": b, "completion_tokens": c, "total_tokens": b + c}
            return self.send_json(200, {"object": "billing.usage", "tenant": query.get("tenant"), "from": 1, "to": 2,
                                        "group_by": "release", "data": [row]})
        if url.path == "/v1/billing/records":
            ids = script.unit_ids
            page = ids[:3] if query.get("cursor") in (None, "") else ids[3:] if query.get("cursor") == "p2" else []
            data = [{"unit_id": u, "unit_key": "k-%d" % i, "release": "sim-7b-v2", "adapter": None, "template": "hy-chat/2",
                     "requests": 1, "prompt_tokens": 2 ** 40 + i, "completion_tokens": i, "total_tokens": 2 ** 40 + 2 * i,
                     "admitted_ms": 1731000000000 + i} for i, u in enumerate(page)]
            return self.send_json(200, {"object": "list", "data": data, "next_cursor": "p2" if page == ids[:3] else None})
        return self.send_json(404, {"error": {"code": "not_found"}})

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length)
        request_id = self.headers.get("X-IDD-Request-Id", "")
        case = request_id.rsplit("-", 1)[0] if request_id.count("-") else request_id
        with self.server.lock:
            nth = sum(1 for e in self.server.log if e.get("request_id") == request_id)
            event = {"method": "POST", "request_id": request_id, "case": case, "raw": raw.decode("utf-8", "replace"),
                     "headers": {k.lower(): v for k, v in self.headers.items()}, "at": time.monotonic(), "end": None}
            self.server.log.append(event)
        script = self.server.script
        # Taken before the reply leaves, so that a delay of this thread cannot shorten a measured wait.
        event["end"] = time.monotonic()
        try:
            if case in ("definite-retry", "release-unavailable") and nth == 0:
                code = "overloaded" if case == "definite-retry" else "release_unavailable"
                status = 503 if case == "definite-retry" else 409
                extra = [("Retry-After", "1")] if status == 503 else []
                self.send_json(status, {"error": {"type": "server_error", "code": code, "message": "scripted"}}, True, extra)
            elif (case == "rate-limited" and nth == 0) or case == "always-overloaded":
                self.send_json(429 if case == "rate-limited" else 503,
                               {"error": {"type": "server_error", "code": "overloaded", "message": "scripted"}}, True,
                               [("Retry-After", "1")])
            elif case == "timeout":
                time.sleep(2 * TIMEOUT_MS / 1000)
            elif case == "ambiguous":
                self.send_json(503, {"error": {"type": "server_error", "code": "overloaded", "message": "scripted"}}, False,
                               [("Retry-After", "1")])
            elif case == "conflict":
                self.send_json(409, {"error": {"type": "invalid_request_error", "code": "idempotency_conflict", "message": "scripted"}}, True)
            elif case in ("usage-stream", "stream-no-usage", "reset"):
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Connection", "close")
                halyard_headers(self, request_id)
                self.end_headers()
                chunks = sse_events(request_id, script.usage.get(case) if case == "usage-stream" else None)
                if case == "reset":
                    self.wfile.write(chunks[0] + chunks[1])
                    self.wfile.flush()
                    self.close_connection = True
                    self.connection.shutdown(2)
                else:
                    for chunk in chunks:
                        self.wfile.write(chunk)
                        self.wfile.flush()
                    self.close_connection = True
            else:
                usage = script.usage.get(case, (17, 3))
                data = json.dumps(completion_body(request_id, usage), ensure_ascii=False).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                halyard_headers(self, request_id)
                self.end_headers()
                self.wfile.write(data)
        except OSError:
            pass


class Testee:
    def __init__(self, executable, cwd, env, log_path):
        self.log = open(log_path, "ab")
        self.proc = subprocess.Popen([str(executable)], cwd=cwd, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=self.log, start_new_session=True)

    def _exact(self, n, deadline):
        data = b""
        while len(data) < n:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not select.select([self.proc.stdout], [], [], remaining)[0]:
                raise InfraError("SDK frame capture watchdog expired")
            block = os.read(self.proc.stdout.fileno(), n - len(data))
            if not block:
                raise Violation("sdk-testee exited without a frame")
            data += block
        return data

    def call(self, command, timeout=25):
        data = json.dumps(command).encode()
        try:
            self.proc.stdin.write(struct.pack("!I", len(data)) + data)
            self.proc.stdin.flush()
        except OSError as error:
            raise Violation("sdk-testee closed its input: %s" % error) from error
        deadline = time.monotonic() + timeout
        length, = struct.unpack("!I", self._exact(4, deadline))
        check(length <= 1 << 20, "oversized sdk-testee frame")
        try:
            value = json.loads(self._exact(length, deadline))
        except ValueError as error:
            raise Violation("sdk-testee frame is not JSON: %s" % error) from error
        check(isinstance(value, dict), "sdk-testee frame is not an object")
        return value

    def close(self):
        if self.proc.poll() is None:
            try:
                os.killpg(self.proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        self.proc.wait(timeout=10)
        self.log.close()


class Session:
    """The testee of one language. After an operation without an answer a new process serves the next ones."""
    RESTARTS = 3

    def __init__(self, start):
        self.start, self.testee, self.lost = start, None, 0
        self.frames = {}

    def call(self, name, command):
        if self.lost > self.RESTARTS:
            self.frames[name] = {"result": "lost", "detail": "not run after %d lost operations" % self.lost}
            return
        try:
            if self.testee is None:
                self.testee = self.start(self.frames)
            self.frames[name] = self.testee.call(command)
        except (Violation, InfraError, OSError) as failure:
            self.frames[name] = {"result": "lost", "detail": str(failure)}
            self.lost += 1
            self.close()

    def close(self):
        if self.testee is not None:
            self.testee.close()
            self.testee = None


def collect(build, out, env, seed, merges):
    """Runs the matrix for one seed; returns {"script": Script, lang: {...}} or raises InfraError."""
    script = Script(seed)
    results = {"script": script, "merges": merges}
    for lang in LANGS:
        try:
            server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        except OSError as error:
            raise InfraError("cannot bind the scripted server: %s" % error) from error
        server.daemon_threads = True
        server.script, server.log, server.lock = script, [], threading.Lock()
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        child_env = dict(env)
        if merges is not None:
            child_env["HALYARD_SIMTOK_MERGES"] = str(merges)
        url = "http://127.0.0.1:%d" % server.server_port

        def start(frames):
            testee = Testee(build / "sdk" / lang / "sdk-testee", build.parent, child_env, out / ("%s-%d.log" % (lang, seed)))
            try:
                frames["hello"] = testee.call({"cmd": "hello"})
                frames["connect"] = testee.call({"cmd": "connect", "config": {
                    "base_url": url, "billing_url": url, "api_key": "sdk-key", "timeout_ms": TIMEOUT_MS, "max_retries": 1,
                    "backoff_ms": 100, "session": None}})
            except BaseException:
                testee.close()
                raise
            return testee

        session = Session(start)
        try:
            for index, case in enumerate(CHAT_CASES):
                args = {"model": "sim-7b", "messages": [{"role": "user", "content": "scripted " + case}], "max_tokens": 4,
                        "request_id": "%s-%s" % (case, lang), "session": script.session,
                        "stream": case in ("usage-stream", "stream-no-usage", "reset"),
                        "include_usage": case == "usage-stream"}
                if case in SEED_EXTREMES:
                    args["seed"] = str(SEED_EXTREMES[case])
                if case == "usage-nonstream":
                    args["idempotency_key"] = "key-%s-%d" % (lang, seed)
                session.call(case, {"cmd": "op", "id": index, "op": "chat", "args": args})
            session.call("usage", {"cmd": "op", "id": 100, "op": "usage",
                                   "args": {"tenant": "t-" + lang, "from": 1, "to": 2, "group_by": "release"}})
            session.call("records-1", {"cmd": "op", "id": 101, "op": "records",
                                       "args": {"tenant": "t-" + lang, "from": 1, "to": 2, "limit": 3}})
            first = session.frames["records-1"].get("value")
            cursor = first.get("next_cursor") if isinstance(first, dict) else None
            session.call("records-2", {"cmd": "op", "id": 102, "op": "records",
                                       "args": {"tenant": "t-" + lang, "from": 1, "to": 2, "limit": 3, "cursor": cursor}})
            for index, messages in enumerate(script.messages):
                for release in ("sim-7b-v1", "sim-7b-v2"):
                    session.call("count-%d-%s" % (index, release),
                                 {"cmd": "op", "id": 200 + 2 * index + (release == "sim-7b-v2"), "op": "count_tokens",
                                  "args": {"messages": messages, "release": release}})
        finally:
            session.close()
            server.shutdown()
            server.server_close()
        results[lang] = {"frames": session.frames, "server": server.log}
    (out / ("sdk-%d.json" % seed)).write_text(json.dumps({lang: results[lang] for lang in LANGS}, indent=1, default=str) + "\n")
    return results


def _lang(results, lang):
    entry = results[lang]
    hello = entry["frames"].get("hello", {})
    check(hello.get("lang") == lang, "%s sdk-testee reports lang %r" % (lang, hello.get("lang")))
    return entry["frames"], entry["server"]


def _requests(server, case, lang):
    return [e for e in server if e.get("request_id") == "%s-%s" % (case, lang)]


def usage_exact(results):
    script = results["script"]
    for lang in LANGS:
        frames, _ = _lang(results, lang)
        for case in ("usage-nonstream", "usage-stream"):
            frame = frames.get(case, {})
            check(frame.get("result") == "ok", "%s %s failed: %r" % (lang, case, frame))
            prompt, completion = script.usage[case]
            expected = {"prompt_tokens": str(prompt), "completion_tokens": str(completion), "total_tokens": str(prompt + completion)}
            check(frame["value"].get("usage") == expected, "%s %s usage %r, server sent %r" % (lang, case, frame["value"].get("usage"), expected))
        frame = frames.get("stream-no-usage", {})
        check(frame.get("result") == "ok", "%s stream without usage failed: %r" % (lang, frame))
        check(frame["value"].get("usage") is None, "%s substituted usage %r for a stream without usage" % (lang, frame["value"].get("usage")))
    return {"languages": list(LANGS)}


def int64_exact(results):
    script = results["script"]
    for lang in LANGS:
        frames, server = _lang(results, lang)
        for case, value in SEED_EXTREMES.items():
            check(frames.get(case, {}).get("result") == "ok", "%s %s call failed" % (lang, case))
            sent = _requests(server, case, lang)
            check(sent, "%s %s sent nothing" % (lang, case))
            try:
                seed = json.loads(sent[0]["raw"]).get("seed")
            except ValueError as error:
                raise Violation("%s %s body is not JSON" % (lang, case)) from error
            check(type(seed) is int and seed == value, "%s sent seed %r for %d" % (lang, seed, value))
        usage = frames.get("usage", {})
        check(usage.get("result") == "ok", "%s usage report failed: %r" % (lang, usage))
        a, b, c = script.aggregates
        expected = [{"release": "sim-7b-v2", "requests": str(a), "prompt_tokens": str(b), "completion_tokens": str(c),
                     "total_tokens": str(b + c)}]
        check(usage.get("value") == expected, "%s usage aggregates %r differ from %r" % (lang, usage.get("value"), expected))
        ids = []
        for name in ("records-1", "records-2"):
            frame = frames.get(name, {})
            check(frame.get("result") == "ok", "%s %s failed: %r" % (lang, name, frame))
            ids += [row.get("unit_id") for row in (frame.get("value") or {}).get("data", [])]
        check(ids == [str(u) for u in script.unit_ids], "%s unit_id values %r differ from %r" % (lang, ids, script.unit_ids))
        check((frames["records-2"].get("value") or {}).get("next_cursor") is None, "%s lost the end of the records listing" % lang)
    return {"unit_ids": len(script.unit_ids)}


def token_counts(results):
    merges = results["merges"]
    require(merges is not None, "simtok merges facility not provided")
    vocab = simtok_ref.Vocab(merges)
    cat = simtok_ref.Catalog(ROOT / "contracts" / "release-catalog.json")
    script = results["script"]
    compared = 0
    for lang in LANGS:
        frames, _ = _lang(results, lang)
        for index, messages in enumerate(script.messages):
            for release in ("sim-7b-v1", "sim-7b-v2"):
                frame = frames.get("count-%d-%s" % (index, release), {})
                check(frame.get("result") == "ok", "%s count_tokens failed: %r" % (lang, frame))
                expected = len(simtok_ref.render(vocab, cat, release, messages))
                value = frame.get("value") or {}
                check(value.get("prompt_tokens") == str(expected) and value.get("template") == cat.template_of(release)
                      and value.get("release") == release,
                      "%s count_prompt_tokens(%s, set %d) = %r/%r, reference %d/%s" % (
                          lang, release, index, value.get("prompt_tokens"), value.get("template"), expected, cat.template_of(release)))
                compared += 1
    return {"compared": compared}


def _uuid4(text):
    try:
        return uuid.UUID(text).version == 4 and str(uuid.UUID(text)) == text
    except (ValueError, TypeError):
        return False


def retry_semantics(results):
    script = results["script"]
    for lang in LANGS:
        frames, server = _lang(results, lang)
        served = (frames.get("usage-nonstream", {}).get("value") or {}).get("served")
        check(served == SERVED, "%s served %r, headers said %r" % (lang, served, SERVED))
        for case in ("definite-retry", "release-unavailable", "rate-limited"):
            frame = frames.get(case, {})
            sent = _requests(server, case, lang)
            check(frame.get("result") == "ok" and frame.get("attempts") == 2 and len(sent) == 2,
                  "%s %s: %r after %d sends" % (lang, case, {k: frame.get(k) for k in ("result", "code", "attempts")}, len(sent)))
            first, second = sent
            for header in ("idempotency-key", "x-idd-request-id", "x-halyard-session"):
                check(first["headers"].get(header) and first["headers"].get(header) == second["headers"].get(header),
                      "%s %s changed %s across the retry" % (lang, case, header))
            check(first["headers"].get("x-halyard-session") == script.session, "%s did not send the session" % lang)
            check(_uuid4(first["headers"].get("idempotency-key")), "%s generated key is not a UUIDv4" % lang)
            check(first["raw"] == second["raw"], "%s %s changed the body across the retry" % (lang, case))
            check(second["headers"].get("x-halyard-retry") == "1", "%s %s retry lacks X-Halyard-Retry: 1" % (lang, case))
            if case != "release-unavailable":
                check(first["end"] is not None and second["at"] - first["end"] >= 0.95, "%s ignored Retry-After" % lang)
        for case, code in (("ambiguous", "overloaded"), ("conflict", "conflict"), ("reset", None), ("timeout", "timeout")):
            frame = frames.get(case, {})
            sent = _requests(server, case, lang)
            check(frame.get("result") == "error" and len(sent) == 1 and frame.get("attempts") == 1,
                  "%s retried or accepted %s: %r after %d sends" % (lang, case, frame, len(sent)))
            if code:
                check(frame.get("code") == code, "%s %s code %r" % (lang, case, frame.get("code")))
            else:
                check(frame.get("code") in ("stream_error", "connection"), "%s reset code %r" % (lang, frame.get("code")))
            check(frame.get("retryable") is False, "%s %s retryable %r" % (lang, case, frame.get("retryable")))
        frame, sent = frames.get("always-overloaded", {}), _requests(server, "always-overloaded", lang)
        check(frame.get("result") == "error" and frame.get("code") == "overloaded" and frame.get("retryable") is True
              and frame.get("attempts") == 2 and len(sent) == 2,
              "%s after two definite 503: %r after %d sends" % (lang, frame, len(sent)))
        given = (frames.get("usage-nonstream", {}).get("value") or {}).get("idempotency_key")
        check(given == "key-%s-%d" % (lang, script.seed), "%s replaced the caller's idempotency key" % lang)
    return {"languages": list(LANGS)}


def _normalize(frame):
    frame = dict(frame)
    frame.pop("id", None)
    frame.pop("status", None)
    value = frame.get("value")
    if isinstance(value, dict):
        value = {k: v for k, v in value.items() if k != "idempotency_key"}
        frame["value"] = value
    return frame


def _common_ids(frames, lang):
    """Replace the fixture's per-language ids by the case name, after checking them against the request."""
    frames = dict(frames)
    for case in CHAT_CASES:
        frame = frames.get(case, {})
        if frame.get("result") != "ok":
            continue
        request_id = "%s-%s" % (case, lang)
        value = dict(frame["value"])
        check(value.get("request_id") == request_id, "%s/%s: incorrect request id" % (lang, case))
        check(value.get("response_id") == "chatcmpl-" + request_id, "%s/%s: incorrect response id" % (lang, case))
        value.update(request_id=case, response_id="chatcmpl-" + case)
        frames[case] = dict(frame, value=value)
    return frames


def parity(results):
    python_frames = _common_ids(_lang(results, "python")[0], "python")
    ts_frames = _common_ids(_lang(results, "typescript")[0], "typescript")
    keys = sorted(k for k in python_frames if k not in ("hello",))
    check(keys == sorted(k for k in ts_frames if k != "hello"), "the SDKs answered different operation sets")
    lost = [k for k in keys if "lost" in (python_frames[k].get("result"), ts_frames[k].get("result"))]
    check(not lost, "no answer from an SDK on %s" % lost[:5])
    differ = [k for k in keys if _normalize(python_frames[k]) != _normalize(ts_frames[k])]
    check(not differ, "Python and TypeScript differ on %s" % differ[:5])
    return {"operations": len(keys)}


CHECKS = {"S13-SDK-001": usage_exact, "S13-SDK-002": int64_exact, "S13-SDK-003": token_counts,
          "S13-SDK-004": retry_semantics, "S13-SDK-005": parity}
