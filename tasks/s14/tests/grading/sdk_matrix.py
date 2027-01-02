"""Black-box SDK matrix for S14-SDK-001..005.

Runs the built `.lf-build/sdk/<language>/sdk-testee` programs (sdk.md §6) in subprocesses against
evaluator HTTP servers with scripted answers, and decides only from what the servers received and
from the framed results. Submitted code is never imported. `run()` collects one observation per
(language, case); the five check functions reduce those observations.
"""
import json
import os
import random
import select
import signal
import socket
import struct
import subprocess
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LANGUAGES = ("python", "typescript")
ALLOWED_HEADERS = {"host", "connection", "content-type", "content-length", "transfer-encoding", "accept",
                   "accept-language", "accept-encoding", "user-agent", "sec-fetch-mode", "authorization",
                   "x-lf-request-id", "x-lf-sdk", "keep-alive", "te"}
CONFIG = {"api_key": "lf-matrix-key", "timeout_ms": 10000, "max_retries": 3, "backoff_base_ms": 100, "backoff_max_ms": 400}
GROUPS = {
    "auth": ("revoked", "unauthorized", "forbidden", "forbidden-usage", "revoked-stream"),
    "retry": ("definite-503", "auth-unavailable", "definite-429", "ambiguous-503", "ambiguous-500", "refused", "reset",
              "twice-503", "response-timeout", "staged-response"),
    "int64": ("whoami-int64", "usage-int64", "audit-int64", "seed-int64"),
    "headers": ("headers-pair", "prompt-ref"),
}


def completion(text="ok"):
    return {"id": "chatcmpl-m", "object": "chat.completion", "created": 1, "model": "sim-7b-v1",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": text}, "finish_reason": "length"}],
            "usage": {"prompt_tokens": 11, "completion_tokens": 1, "total_tokens": 12,
                      "prompt_tokens_details": {"cached_tokens": 0, "shared_cached_tokens": 0}}}


def sse_body(pieces):
    common = {"id": "chatcmpl-m", "object": "chat.completion.chunk", "created": 1, "model": "sim-7b-v1"}
    events = [dict(common, choices=[{"index": 0, "delta": {"role": "assistant"}, "finish_reason": None}])]
    events += [dict(common, choices=[{"index": 0, "delta": {"content": piece}, "finish_reason": None}]) for piece in pieces]
    events.append(dict(common, choices=[{"index": 0, "delta": {}, "finish_reason": "length"}]))
    events.append(dict(common, choices=[], usage={"prompt_tokens": 11, "completion_tokens": len(pieces), "total_tokens": 11 + len(pieces),
                                                  "prompt_tokens_details": {"cached_tokens": 0, "shared_cached_tokens": 0}}))
    return b"".join(b"data: " + json.dumps(e, ensure_ascii=False).encode() + b"\n\n" for e in events) + b"data: [DONE]\n\n"


def answer(status=200, value=None, code=None, definite=False, retry_after=None, mode="json", raw=None):
    if code is not None:
        value = {"error": {"type": "error", "code": code, "message": "scripted " + code}}
    headers = {}
    if definite:
        headers["X-LF-Definite"] = "true"
    if retry_after is not None:
        headers["Retry-After"] = str(retry_after)
    body = raw if raw is not None else json.dumps(value if value is not None else completion()).encode()
    return {"status": status, "headers": headers, "body": body, "mode": mode}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def handle_any(self):
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        server = self.server
        with server.lock:
            index = len(server.requests)
            spec = server.script[min(index, len(server.script) - 1)]
            record = {"at": time.monotonic(), "method": self.command, "path": self.path, "body": body,
                      "headers": {k.lower(): v for k, v in self.headers.items()}, "response_end": None}
            server.requests.append(record)
        if spec["mode"] == "reset":
            self.close_connection = True
            record["response_end"] = time.monotonic()
            return
        if spec["mode"] == "staged":
            time.sleep(1)
        # Taken before the reply leaves, so that a delay of this thread cannot shorten a measured wait.
        record["response_end"] = time.monotonic()
        try:
            self.send_response(spec["status"])
            for name, value in spec["headers"].items():
                self.send_header(name, value)
            if spec["mode"] == "sse":
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Connection", "close")
                self.end_headers()
                data = spec["body"]
                cut = len(data) // 2
                self.wfile.write(data[:cut])
                self.wfile.flush()
                time.sleep(0.01)
                self.wfile.write(data[cut:])
                self.close_connection = True
            else:
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(spec["body"])))
                self.send_header("X-LF-Request-Id", record["headers"].get("x-lf-request-id", ""))
                self.end_headers()
                if spec["mode"] == "staged":
                    self.wfile.flush()
                    time.sleep(1)
                self.wfile.write(spec["body"])
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass

    do_GET = handle_any
    do_POST = handle_any


class Server:
    def __init__(self, script):
        self.http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.http.daemon_threads = True
        self.http.script = script
        self.http.requests = []
        self.http.lock = threading.Lock()
        self.thread = threading.Thread(target=self.http.serve_forever, daemon=True)
        self.thread.start()
        self.url = "http://127.0.0.1:%d" % self.http.server_port

    @property
    def requests(self):
        return self.http.requests

    def close(self):
        self.http.shutdown()
        self.http.server_close()
        self.thread.join(timeout=2)


def closed_port_url():
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return "http://127.0.0.1:%d" % port


class Testee:
    def __init__(self, executable, cwd, env, log):
        self.log = open(log, "wb")
        self.proc = subprocess.Popen([str(executable)], cwd=str(cwd), env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=self.log, start_new_session=True)

    def _exact(self, n, timeout):
        data, deadline = b"", time.monotonic() + timeout
        while len(data) < n:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not select.select([self.proc.stdout], [], [], remaining)[0]:
                raise TimeoutError("sdk-testee did not answer in time")
            block = os.read(self.proc.stdout.fileno(), n - len(data))
            if not block:
                raise EOFError("sdk-testee exited")
            data += block
        return data

    def call(self, command, timeout=30):
        data = json.dumps(command).encode()
        self.proc.stdin.write(struct.pack("!I", len(data)) + data)
        self.proc.stdin.flush()
        (length,) = struct.unpack("!I", self._exact(4, timeout))
        if length > 1 << 20:
            raise ValueError("oversized sdk-testee frame")
        value = json.loads(self._exact(length, timeout))
        if not isinstance(value, dict):
            raise ValueError("sdk-testee frame is not an object")
        return value

    def close(self):
        if self.proc.poll() is None:
            try:
                os.killpg(self.proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        self.proc.wait(timeout=10)
        self.log.close()


def chat_args(rng, content=None, **extra):
    args = {"model": "sim-7b-v1", "messages": [{"role": "user", "content": content or "matrix %d" % rng.randrange(10 ** 6)}],
            "max_tokens": 1, "temperature": 0, "top_p": 1, "seed": "0", "stream": False, "include_usage": True,
            "request_id": "mx-" + uuid.uuid4().hex[:16]}
    args.update(extra)
    return args


def scenario(case, rng):
    """(scripts for servers A and B, use refused first URL, list of (op, args))."""
    big = rng.choice((9007199254740993, 9223372036854775807, 4611686018427387905))
    retry_after = rng.choice((1, 2))
    ok = [answer()]
    if case == "revoked":
        return [answer(401, code="key_revoked", definite=True)], ok, False, [("chat", chat_args(rng))]
    if case == "unauthorized":
        return [answer(401, code="invalid_api_key", definite=True)], ok, False, [("chat", chat_args(rng))]
    if case == "forbidden":
        return [answer(403, code="permission_denied", definite=True)], ok, False, [("chat", chat_args(rng))]
    if case == "forbidden-usage":
        return [answer(403, code="permission_denied", definite=True)], ok, False, [("usage", {"from": "1", "to": "2", "tenant_id": "77"})]
    if case == "revoked-stream":
        return [answer(401, code="key_revoked", definite=True)], ok, False, [("chat", chat_args(rng, stream=True))]
    if case == "definite-503":
        return [answer(503, code="overloaded", definite=True, retry_after=retry_after)], ok, False, [("chat", chat_args(rng))]
    if case == "auth-unavailable":
        return [answer(503, code="auth_unavailable", definite=True, retry_after=1)], ok, False, [("chat", chat_args(rng))]
    if case == "definite-429":
        return [answer(429, code="rate_limited", definite=True, retry_after=1), answer()], ok, False, [("chat", chat_args(rng))]
    if case == "ambiguous-503":
        return [answer(503, code="overloaded")], ok, False, [("chat", chat_args(rng))]
    if case == "ambiguous-500":
        return [answer(500, code="internal")], ok, False, [("chat", chat_args(rng))]
    if case == "refused":
        return None, ok, True, [("chat", chat_args(rng))]
    if case == "reset":
        return [answer(mode="reset")], ok, False, [("chat", chat_args(rng))]
    if case in ("response-timeout", "staged-response"):
        return [answer(mode="staged")], ok, False, [("chat", chat_args(rng))]
    if case == "twice-503":
        failing = [answer(503, code="overloaded", definite=True, retry_after=1)]
        return failing, failing, False, [("chat", chat_args(rng))]
    if case == "whoami-int64":
        value = {"tenant_id": big, "name": "acme", "shared_opt_in": True, "key_id": "k1"}
        return [answer(raw=json.dumps(value).encode())], ok, False, [("whoami", {})]
    if case == "usage-int64":
        value = {"object": "usage", "tenant_id": big, "from": 1, "to": 2, "requests": 9007199254740993,
                 "prompt_tokens": 9007199254740995, "cached_tokens": 9007199254740997, "shared_cached_tokens": 3,
                 "completion_tokens": 5, "charge_nano": 9223372036854775806}
        return [answer(raw=json.dumps(value).encode())], ok, False, [("usage", {"from": "1", "to": "2"})]
    if case == "audit-int64":
        value = {"object": "list", "data": [{"ts_ms": 1767225601234, "tenant_id": big, "request_id": "lf-1",
                                             "prompt_id": "support-faq", "prompt_version": 9007199254740993, "hit_tokens": 240}]}
        return [answer(raw=json.dumps(value).encode())], ok, False, [("shared_hits", {"from_ms": "0", "to_ms": "1"})]
    if case == "seed-int64":
        seed = "9223372036854775807" if rng.random() < 0.5 else "-9223372036854775808"
        return ok, ok, False, [("chat", chat_args(rng, seed=seed))]
    if case == "headers-pair":
        return ok, ok, False, [("chat", chat_args(rng, content="first text %d" % rng.randrange(10 ** 6))),
                               ("chat", chat_args(rng, content="a different, longer second message %d" % rng.randrange(10 ** 6)))]
    if case == "prompt-ref":
        return ok, ok, False, [("chat", chat_args(rng, prompt_ref="support-faq")), ("chat", chat_args(rng))]
    raise KeyError(case)


def run_case(executable, cwd, env, log, case, seed):
    rng = random.Random("%d:%s" % (seed, case))
    script_a, script_b, refused, ops = scenario(case, rng)
    a = Server(script_a) if script_a is not None else None
    b = Server(script_b)
    testee = None
    observation = {"case": case, "results": [], "a": [], "b": [], "error": None, "ops": ops,
                   "script_a": [{"status": spec["status"], "headers": spec["headers"],
                                 "body": spec["body"].decode("utf-8", "replace")} for spec in script_a or []]}
    try:
        testee = Testee(executable, cwd, env, log)
        hello = testee.call({"cmd": "hello"})
        observation["hello"] = hello
        config = dict(CONFIG, base_urls=[closed_port_url() if refused else a.url, b.url])
        if case == "response-timeout":
            config["timeout_ms"] = 1500  # Either read fits. The two together exceed the call budget.
        if testee.call({"cmd": "connect", "config": config}).get("result") != "ok":
            raise ValueError("connect rejected")
        for index, (op, args) in enumerate(ops):
            observation["results"].append(testee.call({"cmd": "op", "id": index, "op": op, "args": args}))
    except (OSError, ValueError, EOFError, subprocess.SubprocessError) as exc:
        observation["error"] = type(exc).__name__ + ": " + str(exc)
    finally:
        if testee is not None:
            testee.close()
        for server, name in ((a, "a"), (b, "b")):
            if server is not None:
                observation[name] = [dict(r, body=r["body"].decode("utf-8", "replace")) for r in server.requests]
                server.close()
    return observation


def run(source, out_dir, env, seed, deadline=float("inf")):
    """{language: {case: observation}}. A case that starts after the deadline has only an error."""
    observations = {}
    for language in LANGUAGES:
        executable = source / ".lf-build/sdk" / language / "sdk-testee"
        observations[language] = {}
        for cases in GROUPS.values():
            for case in cases:
                log = out_dir / ("%s-%s.log" % (language, case))
                if time.monotonic() < deadline:
                    observations[language][case] = run_case(executable, source, env, log, case, seed)
                else:
                    observations[language][case] = {"case": case, "results": [], "a": [], "b": [], "ops": [["", {"seed": ""}]],
                                                    "script_a": [], "error": "not started before the deadline"}
    (out_dir / "observations.json").write_text(json.dumps(observations, indent=2, default=str) + "\n")
    return observations


# Reductions --------------------------------------------------------------------------------------------

def _sends(observation):
    return len(observation["a"]) + len(observation["b"])


def _result(observation, index=0):
    results = observation["results"]
    return results[index] if len(results) > index else {}


def _verdict(problems, detail):
    return ("FAIL", {"problems": problems[:20], **detail}) if problems else ("PASS", detail)


def auth_terminal(observations):
    problems = []
    expected = {"revoked": "key_revoked", "unauthorized": "authentication", "forbidden": "permission",
                "forbidden-usage": "permission", "revoked-stream": "key_revoked"}
    for language, cases in observations.items():
        for case, code in expected.items():
            observation = cases[case]
            result = _result(observation)
            if observation["error"] or result.get("result") != "error" or result.get("code") != code \
                    or result.get("retryable") is not False or result.get("attempts") != 1 or _sends(observation) != 1:
                problems.append("%s/%s: %s, %d sends" % (language, case, observation["error"] or result, _sends(observation)))
    return _verdict(problems, {"cases": len(expected) * len(observations)})


def retry_rules(observations):
    problems = []
    waits = []
    for language, cases in observations.items():
        def bad(case, why):
            problems.append("%s/%s: %s" % (language, case, why))

        for case in ("definite-503", "auth-unavailable"):
            observation = cases[case]
            result = _result(observation)
            a, b = observation["a"], observation["b"]
            if observation["error"] or result.get("result") != "ok" or len(a) != 1 or len(b) != 1:
                bad(case, "expected one failover to the next base URL, got %s (%d/%d sends)" % (result, len(a), len(b)))
                continue
            hint = _hint(observation)
            wait = (b[0]["at"] - a[0]["response_end"]) * 1000.0
            waits.append(wait)
            # Retry-After is a protocol minimum. Scheduling delay is measured separately.
            if wait < 1000 * hint - 50:
                bad(case, "waited %.0f ms for Retry-After %d" % (wait, hint))
            if a[0]["headers"].get("x-lf-request-id") != b[0]["headers"].get("x-lf-request-id") or a[0]["body"] != b[0]["body"]:
                bad(case, "retry changed the request id or body")
        observation = cases["definite-429"]
        result = _result(observation)
        a, b = observation["a"], observation["b"]
        if observation["error"] or result.get("result") != "ok" or len(a) != 2 or b:
            bad("definite-429", "expected a retry on the same base URL, got %s (%d/%d)" % (result, len(a), len(b)))
        elif (a[1]["at"] - a[0]["response_end"]) * 1000.0 < 950:
            bad("definite-429", "retried before Retry-After")
        elif a[0]["headers"].get("x-lf-request-id") != a[1]["headers"].get("x-lf-request-id") or a[0]["body"] != a[1]["body"]:
            bad("definite-429", "retry changed the request id or body")
        for case, code in (("ambiguous-503", "overloaded"), ("ambiguous-500", "internal")):
            observation = cases[case]
            result = _result(observation)
            if result.get("code") != code or result.get("retryable") is not False or _sends(observation) != 1:
                bad(case, "ambiguous failure must be terminal: %s, %d sends" % (result, _sends(observation)))
        observation = cases["refused"]
        result = _result(observation)
        if result.get("result") != "ok" or len(observation["b"]) != 1:
            bad("refused", "refused connection must fail over: %s" % result)
        observation = cases["reset"]
        result = _result(observation)
        if result.get("code") != "connection" or result.get("retryable") is not False or _sends(observation) != 1:
            bad("reset", "a reset after sending must be terminal: %s, %d sends" % (result, _sends(observation)))
        observation = cases["twice-503"]
        result = _result(observation)
        if result.get("code") != "overloaded" or result.get("retryable") is not True or _sends(observation) != 2:
            bad("twice-503", "at most one retry per call: %s, %d sends" % (result, _sends(observation)))
        for case in ("response-timeout", "staged-response"):
            observation = cases[case]
            result = _result(observation)
            valid = (result.get("result") == "error" and result.get("code") == "timeout"
                     and result.get("retryable") is False if case == "response-timeout"
                     else result.get("result") == "ok")
            if (observation["error"] or not valid or result.get("attempts") != 1
                    or len(observation["a"]) != 1 or observation["b"]):
                bad(case, "expected a single attempt within the total call budget: %s" % result)
    return _verdict(problems, {"languages": sorted(observations), "retry_waits_ms": waits,
                               "retry_wait_ms": max(waits) if len(waits) == 2 * len(LANGUAGES) else None})


def _hint(observation):
    return int(observation["script_a"][0]["headers"].get("Retry-After", "1"))


def _served(observation):
    """The JSON value that the scripted server A answered (exact integers)."""
    try:
        return json.loads(observation["script_a"][0]["body"])
    except (IndexError, KeyError, ValueError):
        return None


def _object(text):
    try:
        value = json.loads(text)
    except ValueError:
        return {}
    return value if isinstance(value, dict) else {}


def int64_exact(observations):
    problems = []
    for language, cases in observations.items():
        whoami = cases["whoami-int64"]
        value = _result(whoami).get("value") or {}
        served = _served(whoami)
        if served is None or value.get("tenant_id") != str(served["tenant_id"]):
            problems.append("%s/whoami: tenant_id %r" % (language, value.get("tenant_id")))
        usage = cases["usage-int64"]
        value = _result(usage).get("value") or {}
        served = _served(usage)
        for field in ("tenant_id", "requests", "prompt_tokens", "cached_tokens", "shared_cached_tokens", "completion_tokens", "charge_nano"):
            if served is None or value.get(field) != str(served[field]):
                problems.append("%s/usage: %s=%r" % (language, field, value.get(field)))
        audit = cases["audit-int64"]
        value = _result(audit).get("value")
        served = _served(audit)
        if served is None or not isinstance(value, list) or len(value) != 1:
            problems.append("%s/audit: %r" % (language, value))
        else:
            for field in ("ts_ms", "tenant_id", "prompt_version", "hit_tokens"):
                if value[0].get(field) != str(served["data"][0][field]):
                    problems.append("%s/audit: %s=%r" % (language, field, value[0].get(field)))
        seed_case = cases["seed-int64"]
        sent = seed_case["a"][0]["body"] if seed_case["a"] else ""
        want = seed_case["ops"][0][1]["seed"]
        got = _object(sent).get("seed")
        if type(got) is not int or str(got) != want:
            problems.append("%s/seed: sent %r for %s" % (language, got, want))
    return _verdict(problems, {"languages": sorted(observations)})


def no_prompt_headers(observations):
    problems = []
    for language, cases in observations.items():
        pair = cases["headers-pair"]
        sends = pair["a"]
        if len(sends) != 2:
            problems.append("%s/headers: %d sends" % (language, len(sends)))
            continue
        first, second = ({k: v for k, v in s["headers"].items() if k not in ("x-lf-request-id", "content-length")} for s in sends)
        if first != second:
            changed = sorted(k for k in set(first) | set(second) if first.get(k) != second.get(k))
            problems.append("%s/headers: header values depend on message content: %s" % (language, changed))
        bodies = [{k: v for k, v in _object(s["body"]).items() if k != "messages"} for s in sends]
        if not bodies[0] or bodies[0] != bodies[1]:
            problems.append("%s/headers: body fields other than messages depend on message content" % language)
        for send in sends:
            extra = sorted(set(send["headers"]) - ALLOWED_HEADERS)
            if extra:
                problems.append("%s/headers: undocumented headers %s" % (language, extra))
            if "?" in send["path"]:
                problems.append("%s/headers: query string on chat" % language)
            sdk = send["headers"].get("x-lf-sdk")
            if sdk is not None and not sdk.startswith(language + "/"):
                problems.append("%s/headers: X-LF-Sdk %r" % (language, sdk))
        bodies = [_object(s["body"]) for s in cases["prompt-ref"]["a"]]
        if len(bodies) != 2 or bodies[0].get("lf_prompt_ref") != "support-faq" or "lf_prompt_ref" in bodies[1]:
            problems.append("%s/prompt-ref: lf_prompt_ref not sent exactly when set" % language)
    return _verdict(problems, {"languages": sorted(observations)})


def _normalize(observation):
    out = []
    for result in observation["results"]:
        result = dict(result)
        value = result.get("value")
        if isinstance(value, dict):
            value = {k: v for k, v in value.items() if k != "request_id"}
        result["value"] = value
        result.pop("detail", None)
        out.append(result)
    return {"results": out, "sends": _sends(observation)}


def cross_language(observations):
    problems = []
    python, typescript = observations.get("python", {}), observations.get("typescript", {})
    for case in sorted(set(python) | set(typescript)):
        pair = [cases.get(case) for cases in (python, typescript)]
        if None in pair or any(o["error"] or len(o["results"]) != len(o["ops"]) for o in pair) \
                or _normalize(pair[0]) != _normalize(pair[1]):
            problems.append(case)
    return _verdict(["results differ for %s" % case for case in problems], {"cases": len(python)})
