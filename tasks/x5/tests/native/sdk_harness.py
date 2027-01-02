"""Black-box SDK checks: both built testees against evaluator script servers that simulate two regions.

The SDK source is never inspected or imported. Every expectation is derived from interfaces/sdk.md and
geo-api.md section 2. Each scenario starts a fresh testee process (sdk.md section 6) so that route caches never
leak between scenarios.
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import select
import socket
import struct
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from common import Incomplete, Violation, kill_group

LANGUAGES = ("python", "typescript")
TWO53 = 2 ** 53


# ---------------------------------------------------------------------------------------------- script servers
class Exchange:
    def __init__(self, region, method, path, headers, body):
        self.region, self.method, self.path, self.headers, self.body = region, method, path, headers, body
        self.started = time.monotonic()
        self.ended = None


class Reply:
    def __init__(self, kind="json", status=200, headers=None, value=None, raw=b"", sent=0):
        self.kind, self.status, self.headers, self.value, self.raw, self.sent = kind, status, headers or {}, value, raw, sent


def error_reply(status, code, definite, retryable, region, epoch, retry_after_ms=None, **extra):
    headers = {"X-Geo-Region": region, "X-Geo-Epoch": epoch}
    if retry_after_ms is not None:
        headers["Retry-After-Ms"] = str(retry_after_ms)
    body = {"error": {"code": code, "message": "scripted", "definite": definite, "retryable": retryable,
                      "region": region, "epoch": epoch, **extra}}
    return Reply("json", status, headers, body)


class Scenario:
    """Programmable behaviour of both regions. Subclass-free: set the callables."""

    def __init__(self):
        self.lock = threading.Lock()
        self.log = []
        self.routes = {}                 # region -> route document or None for default 503
        self.route_override = None       # callable(region, count) -> Reply | None
        self.handler = None              # callable(region, exchange, nth) -> Reply
        self.counts = {}

    def nth(self, key):
        with self.lock:
            self.counts[key] = self.counts.get(key, 0) + 1
            return self.counts[key]


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def _serve(self):
        scenario = self.server.scenario
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        exchange = Exchange(self.server.region, self.command, self.path,
                            {k.lower(): v for k, v in self.headers.items()}, body)
        with scenario.lock:
            scenario.log.append(exchange)
        if self.path == "/geo/v1/routes":
            count = scenario.nth(("routes", self.server.region))
            reply = scenario.route_override(self.server.region, count) if scenario.route_override else None
            if reply is None:
                document = scenario.routes.get(self.server.region)
                reply = Reply("json", 200, {}, document) if document else error_reply(
                    503, "UNAVAILABLE", False, True, self.server.region, "1")
        else:
            key = (self.server.region, self.command, self.path.split("?")[0])
            reply = scenario.handler(self.server.region, exchange, scenario.nth(key))
        self._emit(reply, exchange)

    def _emit(self, reply, exchange):
        # Taken before the reply leaves, so that a delay of this thread cannot shorten a measured wait.
        exchange.ended = time.monotonic()
        try:
            if reply.kind == "lost":
                self.close_connection = True
                self.connection.shutdown(socket.SHUT_RDWR)
                return
            data = reply.raw if reply.kind in ("raw", "partial") else json.dumps(reply.value).encode()
            self.send_response(reply.status)
            headers = {"Content-Type": "application/json", **reply.headers}
            for name, value in headers.items():
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            if reply.kind == "partial":
                self.wfile.write(data[:reply.sent])
                self.wfile.flush()
                self.close_connection = True
                self.connection.shutdown(socket.SHUT_RDWR)
            else:
                self.wfile.write(data)
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass

    def do_GET(self):
        self._serve()

    def do_PUT(self):
        self._serve()

    def do_POST(self):
        self._serve()


class QuietServer(ThreadingHTTPServer):
    daemon_threads = True

    def handle_error(self, request, client_address):
        pass            # scripted connection drops are expected


class Regions:
    def __init__(self, scenario):
        self.scenario = scenario
        self.servers, self.threads, self.url = {}, [], {}
        for region in ("east", "west"):
            server = QuietServer(("127.0.0.1", 0), Handler)
            server.daemon_threads = True
            server.scenario, server.region = scenario, region
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            self.servers[region], self.url[region] = server, "http://127.0.0.1:%d" % server.server_port
            self.threads.append(thread)
        probe = socket.socket()
        probe.bind(("127.0.0.1", 0))
        self.closed_url = "http://127.0.0.1:%d" % probe.getsockname()[1]
        probe.close()

    def close(self):
        servers, self.servers = self.servers, {}
        for server in servers.values():
            server.shutdown()
            server.server_close()
        for thread in self.threads:
            thread.join(timeout=2)


def route_doc(epoch, primary, issued_by, urls, ttl_ms=2000, serving=None, weights=None, healthy=None):
    serving = serving or {"east": True, "west": True}
    weights = weights or {"east": 50, "west": 50}
    healthy = healthy or {"east": True, "west": True}
    return {"format": "twl-routes-v1", "epoch": str(epoch), "primary": primary, "issued_by": issued_by,
            "ttl_ms": ttl_ms,
            "regions": {r: {"api": [urls[r]], "healthy": healthy[r], "accepting_writes": r == primary}
                        for r in ("east", "west")},
            "aliases": {"prod-small": {r: {"ref": "chat-small@1", "weight": weights[r], "serving": serving[r]}
                                       for r in ("east", "west")}}}


def put_ok(region, epoch, exchange, serial):
    return Reply("json", 200, {"X-Geo-Region": region, "X-Geo-Epoch": str(epoch)},
                 {"namespace": "probe", "key": exchange.path.split("/api/v1/objects/probe/", 1)[-1],
                  "version_id": "%s-%d" % (region, serial), "sha256": hashlib.sha256(exchange.body).hexdigest(),
                  "bytes": str(len(exchange.body)), "epoch": str(epoch)})


def chat_ok(region, epoch):
    return Reply("json", 200, {"X-Geo-Region": region, "X-Geo-Epoch": str(epoch), "X-IDD-Served-Region": region,
                               "X-IDD-Served-Model-Version": "chat-small@1"},
                 {"id": "cmpl-1", "object": "chat.completion", "created": 1, "model": "prod-small",
                  "system_fingerprint": "sim-1b-v1",
                  "choices": [{"index": 0, "message": {"role": "assistant", "content": "雪 ok"}, "finish_reason": "stop"}],
                  "usage": {"prompt_tokens": 12, "completion_tokens": 3, "total_tokens": 15}})


# ---------------------------------------------------------------------------------------------- testee driver
class Testee:
    def __init__(self, ctx, language, tag):
        executable = ctx.clean / ".twl-build" / "sdk" / language / "sdk-testee"
        if not executable.is_file():
            raise Incomplete("built testee missing: " + language)
        self.log_path = ctx.out / "sdk-logs" / ("%s-%s.log" % (language, tag))
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self.log = self.log_path.open("wb")
        self.process = subprocess.Popen([str(executable)], cwd=str(ctx.clean), env=ctx.env("sdk-" + language),
                                        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self.log,
                                        start_new_session=True)

    def _exact(self, count, deadline):
        data = b""
        while len(data) < count:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not select.select([self.process.stdout], [], [], remaining)[0]:
                raise Incomplete("testee frame watchdog expired")
            block = os.read(self.process.stdout.fileno(), count - len(data))
            if not block:
                raise Violation("testee exited without a response frame")
            data += block
        return data

    def call(self, command, timeout_s=15.0):
        data = json.dumps(command).encode()
        try:
            self.process.stdin.write(struct.pack("!I", len(data)) + data)
            self.process.stdin.flush()
        except (BrokenPipeError, OSError) as exc:
            raise Violation("testee closed its input: %s" % exc) from exc
        deadline = time.monotonic() + timeout_s
        (length,) = struct.unpack("!I", self._exact(4, deadline))
        if length > 1 << 20:
            raise Violation("oversized testee frame")
        try:
            value = json.loads(self._exact(length, deadline))
        except ValueError as exc:
            raise Violation("testee frame is not JSON: %s" % exc) from exc
        if not isinstance(value, dict):
            raise Violation("testee frame is not an object")
        return value

    def close(self):
        try:
            if self.process.poll() is None:
                self.call({"cmd": "close"}, 5)
        except (Violation, OSError):
            pass
        finally:
            if self.process.poll() is None:
                kill_group(self.process)
            self.log.close()


class Run:
    """One scenario for one language: script servers, a testee and a findings list."""

    def __init__(self, ctx, language, name, seed, config_overrides=None, seeds_order=("east", "west")):
        self.scenario = Scenario()
        self.regions = Regions(self.scenario)
        self.language, self.name, self.seed = language, name, seed
        self.problems = []
        self.testee = None
        try:
            self.testee = Testee(ctx, language, "%s-%d" % (name, seed))
            hello = self.testee.call({"cmd": "hello"})
        except BaseException:
            self.close()
            raise
        self.expect(hello.get("lang") == language and hello.get("protocol") == "twl-sdk-testee-v1",
                    "hello frame %r" % (hello,))
        config = {"seeds": [self.regions.url[r] for r in seeds_order], "api_key": "tenant-key-%d" % seed,
                  "timeout_ms": 4000, "max_retries": 3, "backoff_base_ms": 50, "backoff_max_ms": 200,
                  "jitter_seed": seed}
        config.update(config_overrides or {})
        self.config = config

    def configure(self):
        reply = self.testee.call({"cmd": "configure", "config": self.config})
        self.expect(reply.get("result") == "ok", "configure refused: %r" % (reply,))

    def op(self, identity, op, args, timeout_s=15.0):
        started = time.monotonic()
        reply = self.testee.call({"cmd": "op", "id": identity, "op": op, "args": args}, timeout_s)
        reply["_elapsed"] = time.monotonic() - started
        reply["_started"] = started
        if reply.get("id") != identity or reply.get("result") not in ("ok", "error"):
            self.problems.append("malformed op response %r" % ({k: v for k, v in reply.items() if k != "value"},))
        return reply

    def expect(self, condition, message):
        if not condition:
            self.problems.append("%s/%s: %s" % (self.language, self.name, message))

    def exchanges(self, method=None, path_prefix=None, region=None):
        with self.scenario.lock:
            log = list(self.scenario.log)
        return [x for x in log if (method is None or x.method == method)
                and (path_prefix is None or x.path.startswith(path_prefix)) and (region is None or x.region == region)]

    def close(self):
        if self.testee is not None:
            self.testee.close()
            self.testee = None
        self.regions.close()


def attempts_of(reply):
    attempts = reply.get("attempts")
    return attempts if isinstance(attempts, list) else []


def run_both(ctx, seed, scenario_functions):
    """Run every scenario for both languages; return (problems, normalized results per language)."""
    problems, normalized = [], {language: [] for language in LANGUAGES}
    for language in LANGUAGES:
        for function in scenario_functions:
            run = None
            try:
                run = function(ctx, language, seed)
                normalized[language].extend(getattr(run, "normalized", []))
                problems.extend(run.problems)
            except Violation as exc:
                problems.append("%s/%s: %s" % (language, function.__name__, exc))
            finally:
                if run is not None:
                    run.close()
    return problems, normalized


def finish(problems, detail):
    if problems:
        raise Violation("; ".join(problems[:12]) + (" (+%d more)" % (len(problems) - 12) if len(problems) > 12 else ""))
    return detail


def payload(seed, n):
    return hashlib.sha256(b"x5-sdk-%d-%d" % (seed, n)).digest() * (4 + n % 5)


def put_args(seed, n, **extra):
    return {"namespace": "probe", "key": "sdk/%d/%d" % (seed, n),
            "data_b64": base64.b64encode(payload(seed, n)).decode(), **extra}


def chat_args(seed, n, **extra):
    return {"model": "prod-small", "messages": [{"role": "user", "content": "probe %d" % n}], "max_tokens": 8,
            "seed": str(TWO53 + 1 + seed), **extra}


def traceparent(seed, n):
    return "00-%032x-%016x-01" % (seed * 1000003 + n + 1, n + 7)


# ---------------------------------------------------------------------------------------------- SDK-001 routes
def scenario_bootstrap(ctx, language, seed):
    run = Run(ctx, language, "bootstrap", seed, {"timeout_ms": 4000})
    epoch = TWO53 + 1 + seed
    for region in ("east", "west"):
        run.scenario.routes[region] = route_doc(epoch, "east", region, run.regions.url, ttl_ms=1500)
    run.scenario.handler = lambda region, x, n: put_ok(region, epoch, x, n)
    run.configure()
    view = run.op(1, "routes", {})
    run.expect(view.get("result") == "ok" and view.get("value", {}).get("epoch") == str(epoch)
               and view["value"].get("primary") == "east", "route view %r" % (view.get("value"),))
    for n in range(3):
        reply = run.op(10 + n, "put_object", put_args(seed, n))
        tries = attempts_of(reply)
        run.expect(reply.get("result") == "ok" and len(tries) == 1 and tries[0].get("region") == "east"
                   and tries[0].get("status") == 200, "bootstrap put %d attempts %r" % (n, tries))
    fetches = len(run.exchanges("GET", "/geo/v1/routes"))
    run.expect(1 <= fetches <= 2, "route documents fetched %d times within one TTL" % fetches)
    return run


def scenario_ttl_flip(ctx, language, seed):
    run = Run(ctx, language, "ttl-flip", seed)
    epoch, ttl = TWO53 + 3 + seed, 600
    before = {r: route_doc(epoch, "east", r, run.regions.url, ttl, serving={"east": True, "west": False},
                           weights={"east": 100, "west": 0}) for r in ("east", "west")}
    after = {r: route_doc(epoch + 1, "east", r, run.regions.url, ttl, serving={"east": False, "west": True},
                          weights={"east": 0, "west": 100}) for r in ("east", "west")}
    run.scenario.routes.update(before)
    run.scenario.handler = lambda region, x, n: chat_ok(region, epoch)
    run.configure()
    started = time.monotonic()
    for n in range(2):
        tries = attempts_of(run.op(n, "chat", chat_args(seed, n)))
        run.expect(tries[:1] and tries[0].get("region") == "east", "chat before flip went to %r" % (tries,))
    flip = time.monotonic()
    run.scenario.routes.update(after)
    time.sleep((ttl + 300) / 1000.0)
    for n in range(2, 5):
        reply = run.op(n, "chat", chat_args(seed, n))
        tries = attempts_of(reply)
        run.expect(reply.get("result") == "ok" and tries and all(t.get("region") == "west" for t in tries),
                   "chat after TTL expiry still used the stale region: %r" % (tries,))
    stale = [x for x in run.exchanges("POST", "/v1/chat/completions", "east") if x.started > flip + (ttl + 100) / 1000.0]
    run.expect(not stale, "%d chat requests reached the stale region after the TTL" % len(stale))
    duration_ms = (time.monotonic() - started) * 1000.0
    fetches = run.exchanges("GET", "/geo/v1/routes")
    run.expect(any(x.started > flip for x in fetches), "no route refresh after the document changed")
    run.expect(len(fetches) <= 2 + int(duration_ms // (ttl / 2.0)) + 1,
               "route documents fetched %d times in %.0f ms with ttl %d ms" % (len(fetches), duration_ms, ttl))
    return run


def scenario_epoch_regression(ctx, language, seed):
    run = Run(ctx, language, "epoch-regression", seed, seeds_order=("west", "east"))
    k = seed % 1000
    newer, older = TWO53 + 4 * k + 1, TWO53 + 4 * k      # equal as IEEE754 doubles, different as integers
    fresh = route_doc(newer, "west", "west", run.regions.url, ttl_ms=500)
    stale = route_doc(older, "east", "east", run.regions.url, ttl_ms=500)
    run.scenario.routes.update({"west": fresh, "east": stale})
    run.scenario.route_override = lambda region, count: (error_reply(503, "UNAVAILABLE", False, True, "west", str(newer))
                                                         if region == "west" and count > 1 else None)
    run.scenario.handler = lambda region, x, n: put_ok(region, newer if region == "west" else older, x, n)
    run.configure()
    view = run.op(1, "routes", {})
    run.expect(view.get("value", {}).get("epoch") == str(newer), "bootstrap epoch %r" % (view.get("value"),))
    time.sleep(0.7)
    reply = run.op(2, "put_object", put_args(seed, 1))
    tries = attempts_of(reply)
    run.expect(reply.get("result") == "ok" and len(tries) == 1 and tries[0].get("region") == "west",
               "write after a lower-epoch document went to %r" % (tries,))
    view = run.op(3, "routes", {})
    run.expect(view.get("value", {}).get("epoch") == str(newer) and view["value"].get("primary") == "west",
               "SDK adopted a route document with a lower epoch: %r" % (view.get("value"),))
    return run


def routes(ctx, seed):
    """X5-SDK-001 (REQ-X5-SDK-001)."""
    problems, _ = run_both(ctx, seed, [scenario_bootstrap, scenario_ttl_flip, scenario_epoch_regression])
    return finish(problems, {"scenarios": 3, "languages": list(LANGUAGES)})


# ---------------------------------------------------------------------------------------------- SDK-002 redirects
def _identity_equal(run, exchanges, key, trace):
    keys = {x.headers.get("idempotency-key") for x in exchanges}
    bodies = {x.body for x in exchanges}
    digests = {x.headers.get("x-content-sha256") for x in exchanges}
    traces = {x.headers.get("traceparent") for x in exchanges}
    run.expect(len(keys) == 1 and (key is None or keys == {key}) and None not in keys,
               "Idempotency-Key changed between attempts: %r" % (keys,))
    run.expect(len(bodies) == 1 and len(digests) == 1, "body or digest changed between attempts")
    if trace is not None:
        run.expect(traces == {trace}, "traceparent changed or dropped: %r" % (traces,))


def _redirect(ctx, language, seed, name, refusal):
    run = Run(ctx, language, name, seed)
    epoch = TWO53 + 5 + seed
    run.scenario.routes.update({r: route_doc(epoch, "east", r, run.regions.url, 2000) for r in ("east", "west")})

    def handler(region, x, n):
        if region == "east":
            run.scenario.routes.update({r: route_doc(epoch + 1, "west", r, run.regions.url, 2000) for r in ("east", "west")})
            return refusal(epoch)
        return put_ok(region, epoch + 1, x, n)

    run.scenario.handler = handler
    run.configure()
    key, trace = "caller-key-%d" % seed, traceparent(seed, 1)
    reply = run.op(1, "put_object", put_args(seed, 1, idempotency_key=key, traceparent=trace))
    tries = attempts_of(reply)
    run.expect(reply.get("result") == "ok" and reply.get("value", {}).get("region") == "west"
               and reply["value"].get("epoch") == str(epoch + 1), "redirected write result %r" % (reply.get("value"),))
    run.expect([(t.get("region"), t.get("status")) for t in tries] == [("east", refusal(epoch).status), ("west", 200)],
               "redirect attempts %r" % (tries,))
    puts = run.exchanges("PUT", "/api/v1/objects/")
    run.expect([x.region for x in puts] == ["east", "west"], "observed PUTs %r" % ([x.region for x in puts],))
    _identity_equal(run, puts, key, trace)
    # A second write without a caller key: the generated key must also be stable across the redirect.
    run.scenario.routes.update({r: route_doc(epoch + 2, "east", r, run.regions.url, 2000) for r in ("east", "west")})
    run.scenario.handler = lambda region, x, n: (
        (run.scenario.routes.update({r: route_doc(epoch + 3, "west", r, run.regions.url, 2000) for r in ("east", "west")})
         or refusal(epoch + 2)) if region == "east" else put_ok(region, epoch + 3, x, n))
    time.sleep(2.1)
    before = len(run.exchanges("PUT"))
    reply = run.op(2, "put_object", put_args(seed, 2))
    puts = run.exchanges("PUT")[before:]
    run.expect(reply.get("result") == "ok" and [x.region for x in puts] == ["east", "west"],
               "second redirect attempts %r" % ([x.region for x in puts],))
    _identity_equal(run, puts, None, None)
    return run


def scenario_redirect_421(ctx, language, seed):
    return _redirect(ctx, language, seed, "redirect-421", lambda e: error_reply(
        421, "REGION_NOT_PRIMARY", True, True, "east", str(e + 1), primary="west"))


def scenario_redirect_fenced(ctx, language, seed):
    return _redirect(ctx, language, seed, "redirect-fenced", lambda e: error_reply(
        503, "REGION_FENCED", True, True, "east", str(e), primary="west"))


DEFINITE = [(409, "CONFLICT"), (422, "CHECKSUM_MISMATCH"), (401, "UNAUTHENTICATED")]


def scenario_definite(ctx, language, seed):
    run = Run(ctx, language, "definite", seed)
    epoch = TWO53 + 9 + seed
    run.scenario.routes.update({r: route_doc(epoch, "east", r, run.regions.url, 3000) for r in ("east", "west")})
    current = {}
    run.scenario.handler = lambda region, x, n: error_reply(current["status"], current["code"], True, False, region,
                                                            str(epoch))
    run.configure()
    for index, (status, code) in enumerate(DEFINITE):
        current.update(status=status, code=code)
        before = len(run.exchanges("PUT"))
        reply = run.op(index, "put_object", put_args(seed, index))
        error = reply.get("error", {})
        run.expect(reply.get("result") == "error" and error.get("code") == code and error.get("definite") is True
                   and error.get("retryable") is False and error.get("http_status") == status,
                   "definite %s mapped to %r" % (code, error))
        run.expect(len(run.exchanges("PUT")) - before == 1, "definite %s was retried" % code)
    current.update(status=429, code="QUOTA_EXCEEDED")
    before = len(run.exchanges("POST"))
    reply = run.op(9, "chat", chat_args(seed, 9))
    run.expect(reply.get("error", {}).get("code") == "QUOTA_EXCEEDED" and len(run.exchanges("POST")) - before == 1,
               "QUOTA_EXCEEDED retried or misclassified: %r" % (reply.get("error"),))
    return run


def scenario_last_refusal(ctx, language, seed):
    """A refusal on the last permitted attempt still invalidates the next call's route."""
    run = Run(ctx, language, "last-refusal", seed, {"max_retries": 0})
    epoch = TWO53 + 7 + seed

    def primary(region, number):
        run.scenario.routes.update({r: route_doc(number, region, r, run.regions.url, 5000)
                                    for r in ("east", "west")})

    def handler(region, x, n):
        if region == "east":
            primary("west", epoch + 1)
            return error_reply(421, "REGION_NOT_PRIMARY", True, True, region, str(epoch + 1), primary="west")
        return put_ok(region, epoch + 1, x, n)

    primary("east", epoch)
    run.scenario.handler = handler
    run.configure()
    refused = run.op(1, "put_object", put_args(seed, 1))
    run.expect(refused.get("error", {}).get("code") == "REGION_NOT_PRIMARY" and len(run.exchanges("PUT")) == 1,
               "redirect ignored the zero retry budget")
    next_call = run.op(2, "put_object", put_args(seed, 2))
    puts = run.exchanges("PUT")
    run.expect(next_call.get("result") == "ok" and [x.region for x in puts] == ["east", "west"]
               and any(puts[0].ended <= x.started <= puts[1].started for x in run.exchanges("GET", "/geo/v1/routes")),
               "stale primary reused after a final refusal")
    return run


def write_redirect(ctx, seed):
    """X5-SDK-002 (REQ-X5-SDK-002)."""
    problems, _ = run_both(ctx, seed, [scenario_redirect_421, scenario_redirect_fenced, scenario_definite,
                                       scenario_last_refusal])
    return finish(problems, {"scenarios": 4})


# ---------------------------------------------------------------------------------------------- SDK-003 retries
def scenario_lost_then_ok(ctx, language, seed):
    run = Run(ctx, language, "lost-then-ok", seed)
    epoch = TWO53 + 11 + seed
    run.scenario.routes.update({r: route_doc(epoch, "east", r, run.regions.url, 3000) for r in ("east", "west")})
    run.scenario.handler = lambda region, x, n: Reply("lost") if n == 1 else put_ok(region, epoch, x, n)
    run.configure()
    key = "lost-%d" % seed
    reply = run.op(1, "put_object", put_args(seed, 1, idempotency_key=key))
    puts = run.exchanges("PUT")
    run.expect(reply.get("result") == "ok" and [x.region for x in puts] == ["east", "east"],
               "retry after a lost response %r" % ([x.region for x in puts],))
    _identity_equal(run, puts, key, None)
    tries = attempts_of(reply)
    run.expect(len(tries) == 2 and tries[0].get("transport") == "lost", "attempt record %r" % (tries,))
    return run


def scenario_unavailable(ctx, language, seed):
    run = Run(ctx, language, "unavailable", seed)
    epoch = TWO53 + 13 + seed
    run.scenario.routes.update({r: route_doc(epoch, "east", r, run.regions.url, 3000) for r in ("east", "west")})
    run.scenario.handler = lambda region, x, n: (error_reply(503, "UNAVAILABLE", False, True, region, str(epoch))
                                                 if n <= 2 else put_ok(region, epoch, x, n))
    run.configure()
    reply = run.op(1, "put_object", put_args(seed, 2))
    puts = run.exchanges("PUT")
    run.expect(reply.get("result") == "ok" and len(puts) == 3, "attempts after two UNAVAILABLE: %d" % len(puts))
    _identity_equal(run, puts, None, None)
    return run


def scenario_switchover_wait(ctx, language, seed):
    run = Run(ctx, language, "switchover-wait", seed)
    epoch = TWO53 + 15 + seed
    run.scenario.routes.update({r: route_doc(epoch, "east", r, run.regions.url, 600) for r in ("east", "west")})

    def handler(region, x, n):
        if region == "east" and n == 1:
            return error_reply(503, "SWITCHOVER_IN_PROGRESS", True, True, region, str(epoch), retry_after_ms=700)
        if region == "east":
            return error_reply(421, "REGION_NOT_PRIMARY", True, True, region, str(epoch + 1), primary="west")
        return put_ok(region, epoch + 1, x, n)

    def switch(region, count):
        if any(x.region == "east" and x.method == "PUT" for x in run.scenario.log):
            run.scenario.routes.update({r: route_doc(epoch + 1, "west", r, run.regions.url, 600) for r in ("east", "west")})
        return None

    run.scenario.handler, run.scenario.route_override = handler, switch
    run.configure()
    reply = run.op(1, "put_object", put_args(seed, 3, idempotency_key="sw-%d" % seed))
    puts = run.exchanges("PUT")
    regions = [x.region for x in puts]
    run.expect(reply.get("result") == "ok" and regions in (["east", "west"], ["east", "east", "west"]),
               "switchover retry path %r" % (regions,))
    if len(puts) >= 2 and puts[0].ended is not None:
        wait_ms = (puts[1].started - puts[0].ended) * 1000.0
        run.expect(wait_ms >= 690, "Retry-After-Ms 700 honoured as %.0f ms" % wait_ms)
        run.expect(puts[1].started <= reply["_started"] + run.config["timeout_ms"] / 1000,
                   "retry started after the configured caller deadline")
        run.normalized = [wait_ms / 1000]
    _identity_equal(run, puts, "sw-%d" % seed, None)
    return run


def scenario_exhausted(ctx, language, seed):
    run = Run(ctx, language, "exhausted", seed, {"max_retries": 2, "timeout_ms": 4000})
    epoch = TWO53 + 17 + seed
    run.scenario.routes.update({r: route_doc(epoch, "east", r, run.regions.url, 3000) for r in ("east", "west")})
    run.scenario.handler = lambda region, x, n: error_reply(504, "TIMEOUT", False, True, region, str(epoch))
    run.configure()
    reply = run.op(1, "put_object", put_args(seed, 4))
    puts = run.exchanges("PUT")
    error = reply.get("error", {})
    run.expect(reply.get("result") == "error" and error.get("code") == "TIMEOUT" and error.get("definite") is False
               and len(puts) == 3, "exhausted budget: %d attempts, error %r" % (len(puts), error))
    run.expect(reply["_elapsed"] <= 4.5, "exhausted call took %.2f s" % reply["_elapsed"])
    _identity_equal(run, puts, None, None)
    return run


def scenario_deadline(ctx, language, seed):
    run = Run(ctx, language, "deadline", seed, {"timeout_ms": 1500})
    epoch = TWO53 + 19 + seed
    run.scenario.routes.update({r: route_doc(epoch, "east", r, run.regions.url, 3000) for r in ("east", "west")})
    run.scenario.handler = lambda region, x, n: error_reply(503, "UNAVAILABLE", False, True, region, str(epoch),
                                                            retry_after_ms=5000)
    run.configure()
    reply = run.op(1, "put_object", put_args(seed, 5))
    run.expect(reply.get("result") == "error" and reply.get("error", {}).get("code") == "UNAVAILABLE"
               and len(run.exchanges("PUT")) == 1 and reply["_elapsed"] <= 2.0,
               "retry wait beyond the deadline: %d attempts in %.2f s" % (len(run.exchanges("PUT")), reply["_elapsed"]))
    return run


def indefinite_retry(ctx, seed):
    """X5-SDK-003 (REQ-X5-SDK-003)."""
    problems, waits = run_both(ctx, seed, [scenario_lost_then_ok, scenario_unavailable, scenario_switchover_wait,
                                           scenario_exhausted, scenario_deadline])
    detail = finish(problems, {"scenarios": 5})
    if not all(len(waits[language]) == 1 for language in LANGUAGES):
        raise Incomplete("missing Retry-After observation for a client")
    detail["retry_wait_s"] = max(waits[language][0] for language in LANGUAGES)
    return detail


# ---------------------------------------------------------------------------------------------- SDK-004 reads
def scenario_refused_region(ctx, language, seed):
    run = Run(ctx, language, "refused-region", seed, seeds_order=("west", "east"))
    epoch = TWO53 + 21 + seed
    urls = {"east": run.regions.closed_url, "west": run.regions.url["west"]}
    run.scenario.routes.update({r: route_doc(epoch, "east", r, urls, 3000, weights={"east": 90, "west": 10})
                                for r in ("east", "west")})
    run.scenario.handler = lambda region, x, n: chat_ok(region, epoch)
    run.configure()
    failovers = 0
    for n in range(10):
        args = chat_args(seed, n, request_id="rq-%d-%d" % (seed, n), idempotency_key="ik-%d-%d" % (seed, n),
                         traceparent=traceparent(seed, n))
        reply = run.op(n, "chat", args)
        tries = attempts_of(reply)
        run.expect(reply.get("result") == "ok" and reply.get("value", {}).get("served_region") == "west",
                   "read did not fail over: %r" % (tries,))
        pattern = [(t.get("region"), t.get("transport")) for t in tries]
        run.expect(pattern in ([("west", None)], [("east", "refused"), ("west", None)]), "attempts %r" % (pattern,))
        failovers += pattern == [("east", "refused"), ("west", None)]
        posts = [x for x in run.exchanges("POST") if x.headers.get("x-idd-request-id") == args["request_id"]]
        run.expect(len(posts) == 1 and posts[0].headers.get("idempotency-key") == args["idempotency_key"]
                   and posts[0].headers.get("traceparent") == args["traceparent"],
                   "identity headers not preserved across failover")
    run.expect(failovers >= 5, "weighted choice never preferred the 90%% region (%d failovers)" % failovers)
    return run


def scenario_not_serving(ctx, language, seed):
    run = Run(ctx, language, "not-serving", seed)
    epoch = TWO53 + 23 + seed
    run.scenario.routes.update({r: route_doc(epoch, "east", r, run.regions.url, 3000, serving={"east": False, "west": True})
                                for r in ("east", "west")})
    run.scenario.handler = lambda region, x, n: chat_ok(region, epoch)
    run.configure()
    for n in range(5):
        run.op(n, "chat", chat_args(seed, n))
    regions = [x.region for x in run.exchanges("POST")]
    run.expect(regions == ["west"] * 5, "requests to a non-serving region: %r" % (regions,))
    return run


def scenario_partial(ctx, language, seed):
    run = Run(ctx, language, "partial", seed)
    epoch = TWO53 + 25 + seed
    run.scenario.routes.update({r: route_doc(epoch, "east", r, run.regions.url, 3000, weights={"east": 100, "west": 0})
                                for r in ("east", "west")})

    def handler(region, x, n):
        reply = chat_ok(region, epoch)
        if region == "east" and n == 1:
            raw = json.dumps(reply.value).encode()
            return Reply("partial", 200, reply.headers, raw=raw, sent=len(raw) // 3)
        return reply

    run.scenario.handler = handler
    run.configure()
    args = chat_args(seed, 1, request_id="pq-%d" % seed, idempotency_key="pk-%d" % seed)
    reply = run.op(1, "chat", args)
    posts = run.exchanges("POST")
    run.expect(reply.get("result") == "ok" and [x.region for x in posts] == ["east", "east"],
               "retry after a partial response %r" % ([x.region for x in posts],))
    run.expect(len({x.headers.get("idempotency-key") for x in posts}) == 1, "key changed after a partial response")
    return run


def scenario_not_serving_reply(ctx, language, seed):
    run = Run(ctx, language, "not-serving-reply", seed)
    epoch = TWO53 + 27 + seed
    run.scenario.routes.update({r: route_doc(epoch, "east", r, run.regions.url, 3000, weights={"east": 100, "west": 0})
                                for r in ("east", "west")})
    run.scenario.handler = lambda region, x, n: (error_reply(503, "NOT_SERVING", True, True, region, str(epoch))
                                                 if region == "east" else chat_ok(region, epoch))
    run.configure()
    reply = run.op(1, "chat", chat_args(seed, 1, request_id="ns-%d" % seed))
    regions = [x.region for x in run.exchanges("POST")]
    run.expect(reply.get("result") == "ok" and regions == ["east", "west"], "NOT_SERVING handling %r" % (regions,))
    return run


def scenario_partial_then_refused(ctx, language, seed):
    """Only the region that sent the partial response can replay this call."""
    run = Run(ctx, language, "partial-then-refused", seed, {"max_retries": 2})
    epoch = TWO53 + 29 + seed
    run.scenario.routes.update({r: route_doc(epoch, "east", r, run.regions.url, 3000, weights={"east": 100, "west": 0})
                                for r in ("east", "west")})

    def handler(region, x, n):
        reply = chat_ok(region, epoch)
        if n == 1 and region == "east":
            return Reply("partial", 200, reply.headers, raw=json.dumps(reply.value).encode(), sent=8)
        if n == 2:
            return error_reply(503, "NOT_SERVING", True, True, region, str(epoch))
        return reply

    run.scenario.handler = handler
    run.configure()
    args = chat_args(seed, 1, request_id="pq-%d" % seed, idempotency_key="pk-%d" % seed,
                     traceparent=traceparent(seed, 1))
    result = run.op(1, "chat", args)
    posts = run.exchanges("POST")
    regions = [x.region for x in posts]
    run.expect((regions == ["east", "east", "east"] and result.get("result") == "ok")
               or (regions == ["east", "east"] and result.get("error", {}).get("code") == "NOT_SERVING"),
               "replay after partial response and refusal: %r" % (regions,))
    _identity_equal(run, posts, args["idempotency_key"], args["traceparent"])
    run.expect(all(x.headers.get("x-idd-request-id") == args["request_id"] for x in posts),
               "request ID changed during same-region replay")
    return run


def read_failover(ctx, seed):
    """X5-SDK-004 (REQ-X5-SDK-004)."""
    problems, _ = run_both(ctx, seed, [scenario_refused_region, scenario_not_serving, scenario_partial,
                                       scenario_not_serving_reply, scenario_partial_then_refused])
    return finish(problems, {"scenarios": 5})


# ---------------------------------------------------------------------------------------------- SDK-005 portability
MATRIX = [(400, "BAD_REQUEST", True, False), (401, "UNAUTHENTICATED", True, False),
          (403, "PERMISSION_DENIED", True, False), (404, "NOT_FOUND", True, False),
          (404, "VERSION_NOT_IN_REGION", True, True),
          (409, "CONFLICT", True, False), (409, "EPOCH_MISMATCH", True, False),
          (409, "SWITCHOVER_PRECONDITION", True, True), (409, "RESYNC_INCOMPLETE", True, True),
          (409, "PRIMARY_ALIVE", True, False), (413, "PAYLOAD_TOO_LARGE", True, False),
          (421, "REGION_NOT_PRIMARY", True, True), (422, "CHECKSUM_MISMATCH", True, False),
          (422, "BLOB_MISSING", True, False), (429, "QUOTA_EXCEEDED", True, False), (429, "OVERLOADED", True, True),
          (503, "SWITCHOVER_IN_PROGRESS", True, True), (503, "REGION_FENCED", True, True),
          (503, "NOT_SERVING", True, True), (503, "UNAVAILABLE", False, True), (504, "TIMEOUT", False, True)]
BIG = {"requests": "9007199254740993", "prompt_tokens": "9223372036854775807", "completion_tokens": "9007199254740995",
       "cost_nanos": "9223372036854775806"}
BALANCE = {"initial_nanos": "9223372036854775807", "cost_nanos": "9007199254740995", "balance_nanos": "9214216182122147812"}


def scenario_portability(ctx, language, seed):
    run = Run(ctx, language, "portability", seed)
    epoch = TWO53 + 29 + seed
    big_epoch = "18446744073709551614"
    run.scenario.routes.update({r: route_doc(epoch, "east", r, run.regions.url, 3000) for r in ("east", "west")})
    current = {}

    def handler(region, x, n):
        if x.path.startswith("/api/v1/usage"):
            return Reply("json", 200, {"X-Geo-Region": region, "X-Geo-Epoch": str(epoch)},
                         {"tenant": "alpha", **BIG, "as_of": {"east": "1", "west": "1"}})
        if x.path.startswith("/api/v1/billing/balance"):
            return Reply("json", 200, {"X-Geo-Region": region, "X-Geo-Epoch": str(epoch)}, {"tenant": "alpha", **BALANCE})
        status, code, definite, retryable = current["entry"]
        body_epoch = big_epoch if code == "EPOCH_MISMATCH" else str(epoch)
        wait = 10 if code in ("OVERLOADED", "SWITCHOVER_IN_PROGRESS") else None
        extra = {"primary": "east"} if code in ("REGION_NOT_PRIMARY", "REGION_FENCED") else {}
        return error_reply(status, code, definite, retryable, region, body_epoch, retry_after_ms=wait, **extra)

    run.scenario.handler = handler
    run.configure()
    run.normalized = []
    usage = run.op(1, "usage", {})
    balance = run.op(2, "balance", {})
    run.expect(usage.get("result") == "ok" and all(usage.get("value", {}).get(k) == v for k, v in BIG.items()),
               "64-bit usage values not exact: %r" % (usage.get("value"),))
    run.expect(balance.get("result") == "ok" and all(balance.get("value", {}).get(k) == v for k, v in BALANCE.items()),
               "64-bit balance values not exact: %r" % (balance.get("value"),))
    run.normalized.append({k: usage.get("value", {}).get(k) for k in BIG})
    run.normalized.append({k: balance.get("value", {}).get(k) for k in BALANCE})
    for index, entry in enumerate(MATRIX):
        current["entry"] = entry
        status, code, definite, retryable = entry
        before = len(run.exchanges("PUT"))
        reply = run.op(10 + index, "put_object", put_args(seed, 10 + index))
        error = reply.get("error", {})
        expected = {"code": code, "definite": definite, "retryable": retryable, "http_status": status,
                    "region": "east", "epoch": big_epoch if code == "EPOCH_MISMATCH" else str(epoch)}
        actual = {k: error.get(k) for k in expected}
        run.expect(reply.get("result") == "error" and actual == expected, "error mapping %r != %r" % (actual, expected))
        sent = len(run.exchanges("PUT")) - before
        run.expect(sent == 1 if not retryable else 1 <= sent <= 1 + run.config["max_retries"],
                   "%s was sent %d times" % (code, sent))
        run.normalized.append(actual)
    return run


def portability(ctx, seed):
    """X5-SDK-005 (REQ-X5-SDK-005)."""
    problems, normalized = run_both(ctx, seed, [scenario_portability])
    if normalized.get("python") != normalized.get("typescript"):
        problems.append("Python and TypeScript normalized results differ")
    return finish(problems, {"matrix": len(MATRIX)})
