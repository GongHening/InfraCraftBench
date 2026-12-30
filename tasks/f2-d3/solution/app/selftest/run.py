#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Reference self-test of the F2 server: black-box checks through the endpoints file, JUnit XML out (standard library only).

    ./selftest.sh --endpoints FILE --out DIR [--time-limit SEC]        (interfaces/selftest.md)
    python3 selftest/run.py --list                                     print the test IDs (classname.name) and exit

What it uses: the HTTP endpoints of the endpoints file (llm, admin, metrics) and, when it is installed, the oracle
(simaccel-oracle on PATH, or the program named by $SIMACCEL_ORACLE). It does not read the device: the accounting of the device is not
reachable from here (selftest.md). The device under test must use the public dev salt: some cases compare with the worked examples of
openai-subset.md Sections 8.4 and 18, which were computed with that salt, and the oracle cases use it too.

Most requests are sent one after the other by a small HTTP/1.1 client over plain sockets (the cases need to send an empty header, a
header with a non-ASCII byte, and a body that the server answers before it has read it). The cases of the class `together` have several
requests in flight and time their token events as they arrive (Live).
"""
import argparse
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import xml.etree.ElementTree as ET
from http.client import HTTPConnection, HTTPException
from pathlib import Path

sys.dont_write_bytecode = True

HERE = Path(__file__).resolve().parent
PARAMS = json.loads((HERE.parent / "params.json").read_text(encoding="utf-8"))

MODEL = PARAMS["model"]["id"]
MAX_BODY = PARAMS["limits"]["max_body_bytes"]
REQUEST_ID = PARAMS["headers"]["request_id"]
TYPE_INVALID = "invalid_request_error"
PREFIX = PARAMS["observability"]["metric_prefix"]
LABEL_MODEL = PARAMS["observability"]["labels"]["model"]
LABEL_CODE = PARAMS["observability"]["labels"]["code"]
ADMIN_PREFIX = PARAMS["admin"]["prefix"]
CONTEXT_LIMIT = min(PARAMS["model"]["max_context"], PARAMS["device"]["kv_capacity_tokens"])  # models.yaml: context_limit_tokens
FFFD = chr(0xFFFD)

CASES = []  # (classname, name, function) in the order of definition
HARD_DEADLINE = [None]  # time.monotonic() value after which no request is started and no wait is longer than what is left (95% of the limit)
RUN_ID = "%06x" % (int.from_bytes(os.urandom(3), "big"))


_XML_BAD = re.compile("[" + "".join(chr(c) for c in range(0x20) if c not in (9, 10, 13)) + chr(0xFFFE) + chr(0xFFFF) + "]")


def xml_safe(text):
    """Text for a JUnit attribute or element: no character that XML 1.0 forbids (a message may quote bytes of a response)."""
    return _XML_BAD.sub("?", text.encode("utf-8", "replace").decode("utf-8"))


def case(classname, name):
    def deco(fn):
        if any(c == classname and n == name for c, n, _ in CASES):
            raise SystemExit(f"duplicate test ID {classname}.{name}")
        CASES.append((classname, name, fn))
        return fn
    return deco


class Skip(Exception):
    """The case cannot run here (a tool is missing); it is reported as skipped."""


# ---------------------------------------------------------------------------------------------------------------------------------
# A small HTTP/1.1 client
# ---------------------------------------------------------------------------------------------------------------------------------

class HttpError(Exception):
    """A transport problem: no complete response (timeout, reset, closed early)."""


class Resp:
    def __init__(self, status, reason, headers, body, started):
        self.status, self.reason, self.headers, self.body = status, reason, headers, body
        self.elapsed = time.monotonic() - started

    def header(self, name):
        name = name.lower()
        for k, v in self.headers:
            if k == name:
                return v
        return None

    def media_type(self):
        return (self.header("content-type") or "").split(";")[0].strip().lower()

    def json(self):
        return json.loads(self.body.decode("utf-8"))

    def brief(self):
        return f"HTTP {self.status} {self.body[:160]!r}"


def _read_chunked(first, fill):
    buf = bytearray(first)
    out = bytearray()

    def line():
        while b"\r\n" not in buf:
            data = fill()
            if not data:
                raise HttpError("the connection closed inside a chunked body")
            buf.extend(data)
        i = buf.index(b"\r\n")
        ln = bytes(buf[:i])
        del buf[:i + 2]
        return ln

    while True:
        size = int(line().split(b";")[0].strip(), 16)
        if size == 0:
            while line() != b"":  # trailer lines, then the blank line
                pass
            return bytes(out)
        while len(buf) < size + 2:
            data = fill()
            if not data:
                raise HttpError("the connection closed inside a chunk")
            buf.extend(data)
        out.extend(buf[:size])
        if bytes(buf[size:size + 2]) != b"\r\n":
            raise HttpError("a chunk is not followed by CRLF")
        del buf[:size + 2]


def _read_response(sock, deadline, started):
    def fill():
        left = deadline - time.monotonic()
        if left <= 0:
            raise HttpError("timeout")
        sock.settimeout(left)
        try:
            return sock.recv(1 << 16)
        except socket.timeout:
            raise HttpError("timeout") from None
        except OSError as e:
            raise HttpError(f"connection error: {e}") from None

    buf = bytearray()
    while b"\r\n\r\n" not in buf:
        data = fill()
        if not data:
            raise HttpError("the connection closed before a response head" + (f" (got {bytes(buf[:80])!r})" if buf else ""))
        buf.extend(data)
    i = buf.index(b"\r\n\r\n")
    head, rest = bytes(buf[:i]), bytes(buf[i + 4:])
    lines = head.split(b"\r\n")
    parts = lines[0].decode("latin-1").split(" ", 2)
    if len(parts) < 2 or not parts[0].startswith("HTTP/1."):
        raise HttpError(f"bad status line {lines[0][:80]!r}")
    status, reason = int(parts[1]), parts[2] if len(parts) > 2 else ""
    headers = []
    for ln in lines[1:]:
        k, _, v = ln.decode("latin-1").partition(":")
        headers.append((k.strip().lower(), v.strip()))
    hd = dict(headers)
    if status in (204, 304) or 100 <= status < 200:
        body = b""
    elif "chunked" in hd.get("transfer-encoding", "").lower():
        body = _read_chunked(rest, fill)
    elif "content-length" in hd:
        n = int(hd["content-length"])
        buf = bytearray(rest)
        while len(buf) < n:
            data = fill()
            if not data:
                raise HttpError(f"the connection closed after {len(buf)} of {n} body bytes")
            buf.extend(data)
        body = bytes(buf[:n])
    else:
        buf = bytearray(rest)
        while True:
            data = fill()
            if not data:
                break
            buf.extend(data)
        body = bytes(buf)
    return Resp(status, reason, headers, body, started)


def http(addr, method, path, headers=(), body=None, timeout=120.0):
    """One request on its own connection (Connection: close). headers: (name, value) with str or bytes values."""
    started = time.monotonic()
    if HARD_DEADLINE[0] is not None:
        left = HARD_DEADLINE[0] - started
        if left <= 0:
            raise HttpError("the time limit of the run is over")
        timeout = min(timeout, left)
    host, _, port = addr.rpartition(":")
    try:
        sock = socket.create_connection((host, int(port)), timeout=min(10, timeout))
    except OSError as e:
        raise HttpError(f"cannot connect to {addr}: {e}") from None
    try:
        head = [f"{method} {path} HTTP/1.1".encode(), f"Host: {addr}".encode()]
        for k, v in headers:
            head.append(k.encode("latin-1") + b": " + (v if isinstance(v, bytes) else v.encode("utf-8")))
        if body is not None:
            head.append(b"Content-Length: %d" % len(body))
        head.append(b"Connection: close")
        data = b"\r\n".join(head) + b"\r\n\r\n" + (body or b"")
        send_error = []

        def send():  # in a thread: the server may answer (and reset) before it has read a large body
            try:
                sock.sendall(data)
            except OSError as e:
                send_error.append(e)

        sender = threading.Thread(target=send, daemon=True)
        sender.start()
        try:
            resp = _read_response(sock, started + timeout, started)
        except HttpError as e:
            sender.join(1.0)
            raise HttpError(f"{e}" + (f" (sending failed first: {send_error[0]})" if send_error else "")) from None
        sender.join(2.0)
        return resp
    finally:
        sock.close()


# ---------------------------------------------------------------------------------------------------------------------------------
# Checks, SSE, JSON helpers
# ---------------------------------------------------------------------------------------------------------------------------------

class Checks:
    """Collects the failures of a case, so that one failing request does not hide the others."""

    def __init__(self):
        self.errors = []

    def __call__(self, ok, msg):
        if not ok:
            self.errors.append(msg)
        return ok

    def done(self):
        if self.errors:
            more = f" (+{len(self.errors) - 6} more)" if len(self.errors) > 6 else ""
            raise AssertionError("; ".join(self.errors[:6]) + more)


MISSING = object()


def has_lone_surrogate(obj):
    if isinstance(obj, str):
        try:
            obj.encode("utf-8")
        except UnicodeEncodeError:
            return True
        return False
    if isinstance(obj, dict):
        return any(has_lone_surrogate(k) or has_lone_surrogate(v) for k, v in obj.items())
    if isinstance(obj, list):
        return any(has_lone_surrogate(v) for v in obj)
    return False


def parse_sse(body):
    """The data payloads of the events of a stream body (WHATWG rules) and the problems with the grammar of the card."""
    problems = []
    try:
        text = body.decode("utf-8")
    except UnicodeDecodeError as e:
        return [], [f"the stream is not valid UTF-8 ({e})"]
    blocks, cur = [], []
    for ln in re.split(r"\r\n|\n|\r", text):
        if ln == "":
            if cur:
                blocks.append(cur)
                cur = []
        else:
            cur.append(ln)
    if cur:
        problems.append("the stream ends inside an event (no blank line after it)")
    events = []
    for blk in blocks:
        datas = []
        for ln in blk:
            if ln.startswith(":"):
                continue  # a comment
            name, sep, value = ln.partition(":")
            if sep and value.startswith(" "):
                value = value[1:]
            if name == "data":
                datas.append(value)
            else:
                problems.append(f"an event has the field {name!r} (only data lines are allowed)")
        if len(datas) > 1:
            problems.append(f"an event has {len(datas)} data lines")
        if datas:
            events.append("\n".join(datas))
    return events, problems


def check_stream(c, label, resp, *, include_usage):
    """Checks the event grammar of openai-subset.md Section 8.1 on a finished streaming response.

    Returns (texts of the token events, finish_reason, usage object or None, number of events including [DONE])."""
    if not c(resp.status == 200, f"{label}: status {resp.brief()}"):
        return [], None, None, 0
    c(resp.media_type() == "text/event-stream", f"{label}: Content-Type {resp.header('content-type')!r}")
    events, problems = parse_sse(resp.body)
    for p in problems:
        c(False, f"{label}: {p}")
    if not c(events and events[-1] == "[DONE]", f"{label}: the stream does not end with data: [DONE]"):
        return [], None, None, len(events)
    objs = []
    for i, e in enumerate(events[:-1]):
        if e == "[DONE]":
            c(False, f"{label}: [DONE] before the end (event {i})")
            continue
        try:
            o = json.loads(e)
        except ValueError:
            c(False, f"{label}: event {i} is not JSON: {e[:80]!r}")
            continue
        if not c(isinstance(o, dict), f"{label}: event {i} is not a JSON object"):
            continue
        c(not has_lone_surrogate(o), f"{label}: event {i} has an unpaired surrogate")
        objs.append(o)
    ids = {o.get("id") for o in objs}
    c(len(ids) == 1 and isinstance(next(iter(ids), None), str) and next(iter(ids)) != "", f"{label}: ids {ids}")
    c(len({o.get("created") for o in objs}) == 1 and all(isinstance(o.get("created"), int) for o in objs), f"{label}: created differs or is not an integer")
    c(all(o.get("object") == "chat.completion.chunk" for o in objs), f"{label}: object is not chat.completion.chunk")
    c(all(o.get("model") == MODEL for o in objs), f"{label}: model is not {MODEL}")
    if not objs:
        c(False, f"{label}: no event before [DONE]")
        return [], None, None, len(events)

    def choice(o):
        ch = o.get("choices")
        return ch[0] if isinstance(ch, list) and len(ch) == 1 and isinstance(ch[0], dict) else None

    first = choice(objs[0])
    c(first is not None and isinstance(first.get("delta"), dict) and first["delta"].get("role") == "assistant"
      and first["delta"].get("content", "") == "" and first.get("finish_reason") is None, f"{label}: the first event is not the role event")
    texts, finish, usage, state = [], None, None, "tokens"
    for i, o in enumerate(objs[1:], 1):
        ch = choice(o)
        if o.get("choices") == [] and "usage" in o:
            c(state == "finish_seen", f"{label}: usage event {i} is not right after the finish event")
            c(include_usage, f"{label}: a usage event although include_usage was not set")
            c(usage is None, f"{label}: two usage events")
            usage, state = o["usage"], "usage_seen"
        elif ch is None:
            c(False, f"{label}: event {i} has no single choice")
        elif ch.get("finish_reason") is not None:
            c(state == "tokens", f"{label}: finish event {i} out of place")
            c(ch["finish_reason"] in ("stop", "length"), f"{label}: finish_reason {ch['finish_reason']!r}")
            d = ch.get("delta")
            c(isinstance(d, dict) and d.get("content", "") == "" and "role" not in d, f"{label}: the finish event has a delta {d!r}")
            finish, state = ch["finish_reason"], "finish_seen"
        else:
            d = ch.get("delta")
            c(state == "tokens", f"{label}: token event {i} after the finish event")
            if c(isinstance(d, dict) and isinstance(d.get("content"), str) and "role" not in d, f"{label}: token event {i} has delta {d!r}"):
                texts.append(d["content"])
    c(finish is not None, f"{label}: no finish event")
    c(not include_usage or usage is not None, f"{label}: include_usage was set but there is no usage event")
    return texts, finish, usage, len(events)


def check_usage(c, label, usage, prompt=None, completion=None):
    if not c(isinstance(usage, dict), f"{label}: usage is {usage!r}"):
        return
    ints = all(isinstance(usage.get(k), int) and not isinstance(usage.get(k), bool) for k in ("prompt_tokens", "completion_tokens", "total_tokens"))
    if not c(ints, f"{label}: usage {usage!r} has a non-integer member"):
        return
    c(usage["total_tokens"] == usage["prompt_tokens"] + usage["completion_tokens"], f"{label}: total_tokens in {usage!r}")
    if prompt is not None:
        c(usage["prompt_tokens"] == prompt, f"{label}: prompt_tokens {usage['prompt_tokens']}, want {prompt}")
    if completion is not None:
        c(usage["completion_tokens"] == completion, f"{label}: completion_tokens {usage['completion_tokens']}, want {completion}")


def check_completion(c, label, resp):
    """Checks a 200 non-streaming response (openai-subset.md Section 7); returns (content, finish_reason, usage)."""
    if not c(resp.status == 200, f"{label}: {resp.brief()}"):
        return None, None, None
    c(resp.media_type() == "application/json", f"{label}: Content-Type {resp.header('content-type')!r}")
    try:
        o = resp.json()
    except ValueError:
        c(False, f"{label}: the body is not JSON")
        return None, None, None
    if not c(isinstance(o, dict), f"{label}: the body is not a JSON object"):
        return None, None, None
    c(isinstance(o.get("id"), str) and o["id"] != "", f"{label}: id {o.get('id')!r}")
    c(o.get("object") == "chat.completion", f"{label}: object {o.get('object')!r}")
    c(isinstance(o.get("created"), int) and abs(o["created"] - time.time()) <= 5, f"{label}: created {o.get('created')!r}")
    c(o.get("model") == MODEL, f"{label}: model {o.get('model')!r}")
    ch = o.get("choices")
    if not c(isinstance(ch, list) and len(ch) == 1 and isinstance(ch[0], dict), f"{label}: choices {ch!r}"):
        return None, None, None
    ch = ch[0]
    msg = ch.get("message")
    c(ch.get("index") == 0, f"{label}: index {ch.get('index')!r}")
    c(ch.get("finish_reason") in ("stop", "length"), f"{label}: finish_reason {ch.get('finish_reason')!r}")
    c(ch.get("logprobs") is None, f"{label}: logprobs {ch.get('logprobs')!r}")
    ok = isinstance(msg, dict) and msg.get("role") == "assistant" and isinstance(msg.get("content"), str)
    c(ok, f"{label}: message {msg!r}")
    check_usage(c, label, o.get("usage"))
    return (msg["content"] if ok else None), ch.get("finish_reason"), o.get("usage")


def check_error(c, label, resp, status, code=None, etype=TYPE_INVALID):
    """The error response of openai-subset.md Section 10: status, JSON error object with its four members, type and code."""
    if not c(resp.status == status, f"{label}: want {status}, got {resp.brief()}"):
        return
    c(resp.media_type() == "application/json", f"{label}: Content-Type {resp.header('content-type')!r}")
    try:
        e = resp.json().get("error")
    except (ValueError, AttributeError):
        c(False, f"{label}: the body is not a JSON object")
        return
    if not c(isinstance(e, dict) and all(k in e for k in ("message", "type", "param", "code")), f"{label}: error object {e!r}"):
        return
    c(e["type"] == etype, f"{label}: type {e['type']!r}, want {etype!r}")
    c(e["code"] == code, f"{label}: code {e['code']!r}, want {code!r}")
    c(isinstance(e["message"], str), f"{label}: message {e['message']!r}")


# ---------------------------------------------------------------------------------------------------------------------------------
# Prometheus text, the oracle
# ---------------------------------------------------------------------------------------------------------------------------------

SAMPLE_RE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})?\s+(\S+)(?:\s+\S+)?$')
LABEL_RE = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"')


def parse_metrics(text):
    """-> (types: name -> type, samples: name -> {labels as sorted tuple: value})"""
    types, samples = {}, {}
    for ln in text.splitlines():
        if ln.startswith("# TYPE "):
            parts = ln.split()
            if len(parts) == 4:
                types[parts[2]] = parts[3]
            continue
        if not ln or ln.startswith("#"):
            continue
        m = SAMPLE_RE.match(ln)
        if not m:
            continue
        labels = tuple(sorted(LABEL_RE.findall(m.group(2) or "")))
        try:
            val = float(m.group(3))
        except ValueError:
            continue
        samples.setdefault(m.group(1), {})[labels] = val
    return types, samples


def oracle_exe():
    exe = os.environ.get("SIMACCEL_ORACLE") or shutil.which("simaccel-oracle")
    if not exe:
        raise Skip("simaccel-oracle is not on PATH and $SIMACCEL_ORACLE is not set")
    return exe


def run_oracle(messages, max_tokens=None, temperature=None, top_p=None, seed=None, stops=()):
    """The expected output of a request for the dev salt (openai-subset.md Section 14); numbers are passed as written in the request."""
    exe = oracle_exe()
    left = 120 if HARD_DEADLINE[0] is None else min(120, HARD_DEADLINE[0] - time.monotonic())
    if left <= 1:
        raise AssertionError("the time limit of the run is over")
    with tempfile.TemporaryDirectory() as d:
        mf = os.path.join(d, "messages.json")
        Path(mf).write_text(json.dumps(messages, ensure_ascii=False), encoding="utf-8")
        cmd = [exe, "--model", MODEL, "--messages", mf]
        for flag, v in (("--max-tokens", max_tokens), ("--temperature", temperature), ("--top-p", top_p), ("--seed", seed)):
            if v is not None:
                cmd.append(f"{flag}={json.dumps(v)}")  # the = form: a negative seed is a value, not an option
        for s in stops:
            cmd.append("--stop=" + s)
        try:
            p = subprocess.run(cmd, capture_output=True, text=True, timeout=left)
        except subprocess.TimeoutExpired:
            raise AssertionError("the oracle did not answer in time") from None
    if p.returncode != 0:
        raise AssertionError(f"the oracle failed with status {p.returncode}: {p.stderr.strip()[:300]}")
    return json.loads(p.stdout)


# ---------------------------------------------------------------------------------------------------------------------------------
# The environment of a run
# ---------------------------------------------------------------------------------------------------------------------------------

class Env:
    def __init__(self, eps):
        self.eps = eps
        self.n = 0

    def addr(self, svc):
        return self.eps[svc][0]

    def tag(self, what="t"):
        self.n += 1
        return f"st-{RUN_ID}-{what}-{self.n}"[:64]

    def post_raw(self, raw, tag=None, extra_headers=(), timeout=60.0):
        """POST /v1/chat/completions with the given body bytes. tag: the X-IDD-Request-Id value (default: a fresh valid one;
        False: no such header)."""
        hdrs = [("Content-Type", "application/json")]
        if tag is None:
            tag = self.tag()
        if tag is not False:
            hdrs.append((REQUEST_ID, tag))
        hdrs.extend(extra_headers)
        return http(self.addr("llm"), "POST", "/v1/chat/completions", hdrs, raw, timeout)

    def post(self, body, **kw):
        return self.post_raw(json.dumps(body, ensure_ascii=False).encode("utf-8"), **kw)

    def get(self, svc, path, timeout=10.0):
        return http(self.addr(svc), "GET", path, (), None, timeout)

    def flush(self):
        return http(self.addr("admin"), "POST", ADMIN_PREFIX + "/kv/flush", (), b"", 10.0)

    def metrics(self):
        r = self.get("metrics", "/metrics")
        if r.status != 200:
            raise AssertionError(f"GET /metrics: {r.brief()}")
        return r, parse_metrics(r.body.decode("utf-8"))


def req(**over):
    """A small valid request body; a member set to MISSING is left out."""
    body = {"model": MODEL, "messages": [{"role": "user", "content": "Hi"}], "max_tokens": 2}
    body.update(over)
    return {k: v for k, v in body.items() if v is not MISSING}


def msgs(*pairs):
    return [{"role": r, "content": t} for r, t in pairs]


# ---------------------------------------------------------------------------------------------------------------------------------
# api.Validation: requests that must be answered 400, 404 or 413 (REQ-F2-API-001, REQ-F2-API-004)
# ---------------------------------------------------------------------------------------------------------------------------------

def expect_400(e, c, label, body=None, raw=None, **kw):
    r = e.post_raw(raw, **kw) if raw is not None else e.post(body, **kw)
    check_error(c, label, r, 400)


@case("api.Validation", "model_and_messages_required")
def _(e):
    c = Checks()
    for label, over in (("model missing", dict(model=MISSING)), ("model null", dict(model=None)), ("model a number", dict(model=5)),
                        ("messages missing", dict(messages=MISSING)), ("messages null", dict(messages=None)),
                        ("messages an object", dict(messages={})), ("messages empty", dict(messages=[])),
                        ("messages [1]", dict(messages=[1])), ("message without content", dict(messages=[{"role": "user"}])),
                        ("message without role", dict(messages=[{"content": "x"}]))):
        expect_400(e, c, label, req(**over))
    c.done()


@case("api.Validation", "non_json_body")
def _(e):
    c = Checks()
    for label, raw in (("empty body", b""), ("garbage bytes", b"\x00\xff\xfe garbage"), ("truncated JSON", b'{"model": "' + MODEL.encode() + b'", "messages": ['),
                       ("array", b"[]"), ("number", b"1"), ("string", b'"x"'), ("null", b"null"), ("true", b"true")):
        expect_400(e, c, label, raw=raw)
    c.done()


@case("api.Validation", "unknown_model")
def _(e):
    c = Checks()
    for label, model in (("sim-7b-v2", "sim-7b-v2"), ("upper case", MODEL.upper()), ("empty", ""), ("with a space", MODEL + " ")):
        check_error(c, label, e.post(req(model=model)), 404, code="model_not_found")
    # a member that breaks a rule is reported before the model is looked up (400 before 404)
    check_error(c, "wrong model and max_tokens 0", e.post(req(model="sim-7b-v2", max_tokens=0)), 400)
    c.done()


@case("api.Validation", "roles_and_contents")
def _(e):
    c = Checks()
    for role in ("tool", "developer", "function", "User", "", 5, None, ["user"]):
        expect_400(e, c, f"role {role!r}", req(messages=[{"role": role, "content": "x"}]))
    for content in (None, ["x"], 5, {"type": "text", "text": "x"}, [{"type": "text", "text": "x"}], True):
        expect_400(e, c, f"content {content!r}", req(messages=[{"role": "user", "content": content}]))
    c.done()


@case("api.Validation", "max_tokens_bounds")
def _(e):
    c = Checks()
    for v in (0, -1, 4097, "16", True, [1], {"a": 1}):
        expect_400(e, c, f"max_tokens {v!r}", req(max_tokens=v))
    c.done()


@case("api.Validation", "sampling_bounds")
def _(e):
    c = Checks()
    for v in (-0.1, 2.5, "1", True, [0.5]):
        expect_400(e, c, f"temperature {v!r}", req(temperature=v))
    for v in (-0.1, 1.1, "0.9", True, {"p": 1}):
        expect_400(e, c, f"top_p {v!r}", req(top_p=v))
    c.done()


@case("api.Validation", "seed_range")
def _(e):
    c = Checks()
    for v in (9223372036854775808, -9223372036854775809, 18446744073709551615, "9", True, [9]):
        expect_400(e, c, f"seed {v!r}", req(temperature=1.0, seed=v))
    c.done()


@case("api.Validation", "stop_rules")
def _(e):
    c = Checks()
    for label, v in (("empty string", ""), ("array with an empty string", [""]), ("five strings", ["a", "b", "c", "d", "e"]),
                     ("array with a number", [1]), ("a number", 5), ("33 bytes (11 CJK characters)", "你" * 11),
                     ("array with a 33-byte string", ["ok", "你" * 11]), ("array with null", [None]), ("an object", {"a": 1})):
        expect_400(e, c, f"stop {label}", req(stop=v))
    c.done()


@case("api.Validation", "stop_lone_surrogate")
def _(e):
    # a stop string with an escaped unpaired surrogate is not valid UTF-8 (openai-subset.md Section 3); the escapes must reach the server
    # as written, so the body is assembled by hand
    c = Checks()
    head = b'{"model":"' + MODEL.encode() + b'","messages":[{"role":"user","content":"Hi"}],"max_tokens":2,"stop":'
    for label, stop in (("\\ud800", b'"\\ud800"'), ("\\udc00", b'"\\udc00"'), ("lower case digits \\uDBFF", b'"\\uDBFF"'),
                        ("inside a longer string", b'"ab\\ud800cd"'), ("in an array", b'["ok","\\ud83d"]'), ("high then ASCII", b'"\\ud83dx"')):
        expect_400(e, c, f"stop {label}", raw=head + stop + b"}")
    c.done()


@case("api.Validation", "stream_flags")
def _(e):
    c = Checks()
    for v in ("true", 1, 0, [], {}):
        expect_400(e, c, f"stream {v!r}", req(stream=v))
    for label, over in (("stream absent", dict()), ("stream null", dict(stream=None)), ("stream false", dict(stream=False))):
        expect_400(e, c, f"stream_options {{}} with {label}", req(stream_options={}, **over))
        expect_400(e, c, f"stream_options include_usage with {label}", req(stream_options={"include_usage": True}, **over))
    for v in ("x", 1, True, []):
        expect_400(e, c, f"stream_options {v!r}", req(stream=True, stream_options=v))
    expect_400(e, c, "include_usage a string", req(stream=True, stream_options={"include_usage": "yes"}))
    c.done()


@case("api.Validation", "unsupported_members")
def _(e):
    c = Checks()
    for name, v in (("n", 2), ("n", 0), ("n", "1"), ("logprobs", True), ("top_logprobs", 0), ("top_logprobs", 3), ("tools", [{}]),
                    ("tool_choice", "auto"), ("tool_choice", {"type": "function"}), ("functions", [{}]), ("function_call", "auto"),
                    ("response_format", {"type": "json_object"}), ("response_format", {"type": "text", "x": 1}), ("presence_penalty", 0.1),
                    ("frequency_penalty", -1), ("logit_bias", {"5": 1}), ("max_completion_tokens", 16), ("max_completion_tokens", 0)):
        expect_400(e, c, f"{name} {v!r}", req(**{name: v}))
    c.done()


@case("api.Validation", "request_id_header")
def _(e):
    c = Checks()
    bad = [("empty", b""), ("blank", b"   "), ("65 bytes", b"a" * 65), ("with a space", b"ab cd"), ("with a comma", b"ab,cd"),
           ("with a non-ASCII byte", b"ab\xc3\xa9cd"), ("with an angle bracket", b"ab<cd"), ("with a semicolon", b"ab;cd"),
           ("sys: prefix", b"sys:probe"), ("spec: prefix", b"spec:x"), ("sys: only", b"sys:")]
    for label, value in bad:
        r = http(e.addr("llm"), "POST", "/v1/chat/completions", [("Content-Type", "application/json"), (REQUEST_ID, value)],
                 json.dumps(req()).encode())
        check_error(c, f"{REQUEST_ID} {label}", r, 400)
    # the header is checked before the body is parsed
    r = http(e.addr("llm"), "POST", "/v1/chat/completions", [("Content-Type", "application/json"), (REQUEST_ID, b"sys:x")], b"not json")
    check_error(c, "bad header and bad JSON", r, 400)
    c.done()


@case("api.Validation", "body_too_large")
def _(e):
    c = Checks()
    core = json.dumps(req()).encode()
    big = b"{" + b" " * (MAX_BODY + 1 - len(core)) + core[1:]
    assert len(big) == MAX_BODY + 1
    check_error(c, "body of limit+1 bytes", e.post_raw(big), 413)
    # the size is checked first: a bad header on a body that is too large is still a 413
    check_error(c, "too large and a bad header", e.post_raw(big, tag="sys:x"), 413)
    check_error(c, "too large and not JSON", e.post_raw(b"x" * (MAX_BODY + 1)), 413)
    c.done()


# ---------------------------------------------------------------------------------------------------------------------------------
# api.Accepts: requests that must be served (REQ-F2-API-001, REQ-F2-API-004, REQ-F2-API-005, REQ-F2-SEM-005)
# ---------------------------------------------------------------------------------------------------------------------------------

def expect_ok(e, c, label, body=None, raw=None, **kw):
    r = e.post_raw(raw, **kw) if raw is not None else e.post(body, **kw)
    if body is not None and body.get("stream") is True:
        check_stream(c, label, r, include_usage=bool((body.get("stream_options") or {}).get("include_usage")))
    else:
        check_completion(c, label, r)
    return r


@case("api.Accepts", "message_shapes")
def _(e):
    c = Checks()
    for label, m in (("empty content", msgs(("user", ""))), ("ends with assistant", msgs(("user", "Hi"), ("assistant", "Hello"))),
                     ("two system messages", msgs(("system", "a"), ("system", "b"), ("user", "Hi"))),
                     ("assistant first", msgs(("assistant", "x"), ("user", "Hi"))), ("only system", msgs(("system", "x"))),
                     ("only assistant", msgs(("assistant", "x"))), ("special-token strings are text", msgs(("user", "<|end|><|assistant|><|bos|>"))),
                     ("NUL character", msgs(("user", "a\x00b"))), ("emoji and CJK", msgs(("user", "😀 你好 é"))),
                     ("long history", msgs(*[("user" if i % 2 == 0 else "assistant", f"turn {i}") for i in range(40)]))):
        expect_ok(e, c, label, req(messages=m))
    c.done()


@case("api.Accepts", "seed_extremes")
def _(e):
    c = Checks()
    for v in (-9223372036854775808, 9223372036854775807, 0, -1, 1, 9007199254740993):
        expect_ok(e, c, f"seed {v}", req(temperature=1.0, seed=v))
    c.done()


@case("api.Accepts", "stop_forms")
def _(e):
    c = Checks()
    for label, v in (("empty array", []), ("null", None), ("duplicates", ["a", "a"]), ("32 bytes", "a" * 32), ("32-byte CJK-ish", "你" * 10 + "ab"),
                     ("four strings", ["a", "b", "c", "d"]), ("one string", "zzzz"), ("U+FFFD", FFFD)):
        expect_ok(e, c, f"stop {label}", req(stop=v))
    c.done()


@case("api.Accepts", "stream_options_forms")
def _(e):
    c = Checks()
    expect_ok(e, c, "stream_options null, stream absent", req(stream_options=None))
    expect_ok(e, c, "stream_options null, stream true", req(stream=True, stream_options=None))
    r = expect_ok(e, c, "include_usage true with an ignored member", req(stream=True, stream_options={"include_usage": True, "x": 1}))
    expect_ok(e, c, "include_usage false", req(stream=True, stream_options={"include_usage": False}))
    expect_ok(e, c, "include_usage null", req(stream=True, stream_options={"include_usage": None}))
    expect_ok(e, c, "stream_options with an unknown member only", req(stream=True, stream_options={"x": 1}))
    c(r.status == 200, "include_usage with an ignored member: not served")
    c.done()


NEUTRAL = (("n", 1), ("n", 1.0), ("logprobs", False), ("tools", []), ("tool_choice", "none"), ("functions", []), ("function_call", "none"),
           ("response_format", {"type": "text"}), ("presence_penalty", 0), ("presence_penalty", 0.0), ("frequency_penalty", 0),
           ("frequency_penalty", 0.0), ("logit_bias", {}), ("top_logprobs", None), ("max_completion_tokens", None))


@case("api.Accepts", "neutral_unsupported_members")
def _(e):
    c = Checks()
    for name, v in NEUTRAL:
        expect_ok(e, c, f"{name} {v!r}", req(**{name: v}))
    for name in sorted({n for n, _ in NEUTRAL}):
        expect_ok(e, c, f"{name} null", req(**{name: None}))
    c.done()


@case("api.Accepts", "unknown_members")
def _(e):
    c = Checks()
    expect_ok(e, c, "top-level members", req(user="u1", metadata={"a": 1}, store=True, service_tier="auto", parallel_tool_calls=False,
                                             some_future_member=[1, 2, 3]))
    for name in ("a name", 5, None, {"x": 1}, ["x"]):
        expect_ok(e, c, f"message name {name!r}", req(messages=[{"role": "user", "content": "Hi", "name": name, "extra": 1}]))
    c.done()


@case("api.Accepts", "request_id_charset")
def _(e):
    c = Checks()
    n = e.tag("cs")[-8:]  # makes the tags below unique to this run and request
    tags = (("64 bytes", ("t" + RUN_ID + n).ljust(64, "x")), ("all punctuation", f"a.b:c/d@e=f+g-h_i-{RUN_ID}-{n}"), ("one byte", "x"),
            ("digits", "0123456789"), ("begins like sys: but is not", f"sysx:{RUN_ID}"), ("spec without a colon", "spec"),
            ("upper-case letters", f"ABC-{RUN_ID}-{n}"))
    for label, tag in tags:
        assert 1 <= len(tag) <= 64, (label, len(tag))
        check_completion(c, f"tag {label}", e.post(req(), tag=tag))
    # a header name is case-insensitive
    r = http(e.addr("llm"), "POST", "/v1/chat/completions", [("content-type", "application/json"), (REQUEST_ID.lower(), e.tag("lc"))],
             json.dumps(req()).encode())
    check_completion(c, "lower-case header name", r)
    c.done()


@case("api.Accepts", "null_members")
def _(e):
    c = Checks()
    for name in ("max_tokens", "temperature", "top_p", "seed", "stop", "stream", "stream_options"):
        expect_ok(e, c, f"{name} null", req(**{name: None}))
    expect_ok(e, c, "all of them null at once", req(temperature=None, top_p=None, seed=None, stop=None, stream=None, stream_options=None))
    c.done()


@case("api.Accepts", "body_at_limit")
def _(e):
    core = json.dumps(req()).encode()
    body = b"{" + b" " * (MAX_BODY - len(core)) + core[1:]
    assert len(body) == MAX_BODY
    c = Checks()
    check_completion(c, "body of exactly the limit", e.post_raw(body))
    c.done()


@case("api.Accepts", "lone_surrogate_in_content")
def _(e):
    # SHOULD: an escaped unpaired surrogate in a content is served as U+FFFD (tokenizer.md Section 9.4). The two requests below have
    # the same prompt, so the same prompt_tokens and, with greedy decoding, the same answer.
    c = Checks()
    escaped = b'{"model":"' + MODEL.encode() + b'","messages":[{"role":"user","content":"a\\udc00b \\ud800"}],"max_tokens":4}'
    r1 = e.post_raw(escaped)
    r2 = e.post(req(messages=msgs(("user", f"a{FFFD}b {FFFD}")), max_tokens=4))
    t1, f1, u1 = check_completion(c, "escaped surrogates", r1)
    t2, f2, u2 = check_completion(c, "U+FFFD", r2)
    if t1 is not None and t2 is not None:
        c(u1 == u2, f"usage {u1} differs from {u2}")
        c((t1, f1) == (t2, f2), f"answers {t1!r}/{f1} and {t2!r}/{f2} differ")
    c.done()


# ---------------------------------------------------------------------------------------------------------------------------------
# context.Limit (REQ-F2-API-003)
# ---------------------------------------------------------------------------------------------------------------------------------

def the_prompt(n):
    """A single user message of n copies of ' the': one token each, so prompt_tokens is n + 4 (tokenizer.md Section 7)."""
    return msgs(("user", " the" * n))


def calibrate(e, c):
    r = e.post(req(messages=the_prompt(50), max_tokens=1))
    _, _, usage = check_completion(c, "calibration request", r)
    if usage is not None:
        c(usage["prompt_tokens"] == 54, f"50 x ' the' is {usage['prompt_tokens']} prompt tokens, the card says 54 (n + 4)")


@case("context.Limit", "exact")
def _(e):
    c = Checks()
    calibrate(e, c)
    max_tokens = 16
    n = CONTEXT_LIMIT - max_tokens - 4
    r = e.post(req(messages=the_prompt(n), max_tokens=max_tokens))
    _, _, usage = check_completion(c, f"prompt_tokens + max_tokens = {CONTEXT_LIMIT}", r)
    if usage is not None:
        c(usage["prompt_tokens"] == n + 4, f"prompt_tokens {usage['prompt_tokens']}, want {n + 4}")
    # the same, streaming
    r = e.post(req(messages=the_prompt(n), max_tokens=max_tokens, stream=True))
    check_stream(c, "streaming at the limit", r, include_usage=False)
    c.done()


@case("context.Limit", "plus_one")
def _(e):
    c = Checks()
    n = CONTEXT_LIMIT - 16 - 4 + 1
    check_error(c, f"prompt_tokens + max_tokens = {CONTEXT_LIMIT + 1}", e.post(req(messages=the_prompt(n), max_tokens=16)), 400, code="context_length_exceeded")
    check_error(c, "streaming, one over", e.post(req(messages=the_prompt(n), max_tokens=16, stream=True)), 400, code="context_length_exceeded")
    check_error(c, "max_tokens 4096 and a long prompt", e.post(req(messages=the_prompt(CONTEXT_LIMIT - 4096 + 1 - 4), max_tokens=4096)), 400,
                code="context_length_exceeded")
    check_error(c, "wrong model and too long: 404 first", e.post(req(model="sim-7b-v2", messages=the_prompt(n), max_tokens=16)), 404, code="model_not_found")
    c.done()


@case("context.Limit", "default_max_tokens")
def _(e):
    # max_tokens absent or null counts as 256 (openai-subset.md Section 4): the longest prompt that is served leaves room for 256 tokens
    c = Checks()
    default = PARAMS["limits"]["max_tokens_default"]
    n = CONTEXT_LIMIT - default - 4
    check_error(c, "absent max_tokens, one token over", e.post(req(messages=the_prompt(n + 1), max_tokens=MISSING)), 400, code="context_length_exceeded")
    check_error(c, "null max_tokens, one token over", e.post(req(messages=the_prompt(n + 1), max_tokens=None)), 400, code="context_length_exceeded")
    r = e.post(req(messages=the_prompt(n), max_tokens=MISSING))
    _, _, usage = check_completion(c, "absent max_tokens, at the limit", r)
    if usage is not None:
        c(usage["prompt_tokens"] == n + 4, f"prompt_tokens {usage['prompt_tokens']}, want {n + 4}")
        c(0 < usage["completion_tokens"] <= default, f"completion_tokens {usage['completion_tokens']} with the default max_tokens {default}")
    c.done()


# ---------------------------------------------------------------------------------------------------------------------------------
# api.Response, stream.Events, stream.Usage (REQ-F2-API-002, REQ-F2-SSE-001, REQ-F2-SSE-002, REQ-F2-USG-001)
# ---------------------------------------------------------------------------------------------------------------------------------

@case("api.Response", "non_stream_fields")
def _(e):
    c = Checks()
    r = e.post(req(messages=msgs(("system", "Answer briefly."), ("user", "What is 2 + 2?")), max_tokens=5))
    _, finish, usage = check_completion(c, "non-streaming response", r)
    if usage is not None:
        check_usage(c, "usage", usage, prompt=17, completion=5)  # 11 content tokens + 2k + 2 = 6 template tokens
        c(finish == "length", f"finish_reason {finish!r} after 5 tokens with max_tokens 5, want 'length' (EOS has probability 2^-14)")
    ids = set()
    for _ in range(3):  # ids differ between responses (SHOULD)
        ids.add(e.post(req()).json().get("id"))
    c(len(ids) == 3, f"response ids repeat: {sorted(map(str, ids))}")
    c.done()


STREAM_REQS = {
    "greedy": req(messages=msgs(("user", "Tell me about the sea.")), max_tokens=12),
    "seeded": req(messages=msgs(("user", "Écris un poème sur la mer 海 🌊.")), max_tokens=12, temperature=1.5, seed=9),
    "seeded top_p": req(messages=msgs(("system", "Be terse."), ("user", "Hi")), max_tokens=10, temperature=0.7, top_p=0.9, seed=-1),
}


@case("stream.Events", "grammar")
def _(e):
    c = Checks()
    for label, body in STREAM_REQS.items():
        for usage in (False, True):
            b = dict(body, stream=True)
            if usage:
                b["stream_options"] = {"include_usage": True}
            texts, _, u, n_events = check_stream(c, f"{label}{' + usage' if usage else ''}", e.post(b), include_usage=usage)
            n = len(texts)
            c(n_events == n + (4 if usage else 3), f"{label}: {n_events} events for {n} token events, want {n + (4 if usage else 3)}")
            if usage and u is not None:
                check_usage(c, f"{label} usage", u, completion=n)
    c.done()


@case("stream.Events", "concat_equals_nonstream")
def _(e):
    c = Checks()
    for label, body in STREAM_REQS.items():
        text, finish, usage = check_completion(c, f"{label} non-streaming", e.post(body))
        texts, sfinish, susage, _ = check_stream(c, f"{label} streaming", e.post(dict(body, stream=True, stream_options={"include_usage": True})),
                                                 include_usage=True)
        if text is not None and texts:
            c("".join(texts) == text, f"{label}: the events give {''.join(texts)!r}, the non-streaming content is {text!r}")
            c(sfinish == finish, f"{label}: finish_reason {sfinish!r} (stream) and {finish!r}")
            c(susage == usage, f"{label}: usage {susage} (stream) and {usage}")
            c(len(texts) == usage["completion_tokens"], f"{label}: {len(texts)} token events, completion_tokens {usage['completion_tokens']}")
    c.done()


@case("stream.Usage", "include_usage")
def _(e):
    c = Checks()
    body = req(messages=msgs(("user", "Hi")), max_tokens=6, stream=True)
    for label, opts in (("absent", MISSING), ("null", None), ("include_usage false", {"include_usage": False}), ("include_usage null", {"include_usage": None})):
        b = dict(body)
        if opts is not MISSING:
            b["stream_options"] = opts
        check_stream(c, f"stream_options {label}", e.post(b), include_usage=False)  # a usage event here would be reported
    texts, _, usage, _ = check_stream(c, "include_usage true", e.post(dict(body, stream_options={"include_usage": True})), include_usage=True)
    check_usage(c, "usage event", usage, prompt=6, completion=len(texts))
    c.done()


# the worked examples of openai-subset.md Section 8.4 (dev salt): every request has the single message "Hi" (6 prompt tokens)
HI = msgs(("user", "Hi"))
E1 = dict(messages=HI, temperature=1.5, seed=9)


def example(e, c, label, body, want_texts, want_finish, prompt=6):
    b = dict(req(**body), stream=True, stream_options={"include_usage": True})
    texts, finish, usage, n_events = check_stream(c, label, e.post(b), include_usage=True)
    c(texts == want_texts, f"{label}: token events {texts!r}, want {want_texts!r}")
    c(finish == want_finish, f"{label}: finish_reason {finish!r}, want {want_finish!r}")
    c(n_events == len(want_texts) + 4, f"{label}: {n_events} events, want {len(want_texts) + 4}")
    check_usage(c, label, usage, prompt=prompt, completion=len(want_texts))
    # the same request without streaming gives the text of the events
    text, nfinish, nusage = check_completion(c, label + " (non-streaming)", e.post(req(**body)))
    c(text == "".join(want_texts), f"{label}: non-streaming content {text!r}, want {''.join(want_texts)!r}")
    c(nfinish == want_finish and nusage == usage, f"{label}: non-streaming finish_reason/usage {nfinish}/{nusage}")


@case("stream.Examples", "e1_split_character")
def _(e):
    c = Checks()
    example(e, c, "E1", dict(E1, max_tokens=4), ["下淚", "", "愕", " wa"], "length")
    c.done()


@case("stream.Examples", "e2_max_tokens_inside_character")
def _(e):
    c = Checks()
    example(e, c, "E2", dict(E1, max_tokens=2), ["下淚", FFFD], "length")
    c.done()


@case("stream.Examples", "e3_stop_across_tokens")
def _(e):
    c = Checks()
    example(e, c, "E3", dict(messages=HI, max_tokens=8, stop="re gent"), ["umb", " batt", ""], "stop")
    c.done()


@case("stream.Examples", "e4_held_text_released_at_max_tokens")
def _(e):
    c = Checks()
    example(e, c, "E4", dict(messages=HI, max_tokens=2, stop=" battre!"), ["umb", " battre"], "length")
    c.done()


@case("stream.Examples", "e5_earliest_stop_wins")
def _(e):
    c = Checks()
    example(e, c, "E5", dict(messages=HI, max_tokens=8, stop=["e", "umb b"]), ["", ""], "stop")
    c.done()


@case("stream.Examples", "e6_stop_ends_inside_character")
def _(e):
    c = Checks()
    example(e, c, "E6", dict(E1, max_tokens=6, stop=["淚愕"]), ["下", "", ""], "stop")
    c.done()


@case("api.Examples", "two_messages")
def _(e):
    c = Checks()
    r = e.post(req(messages=msgs(("system", "Answer briefly."), ("user", "What is 2 + 2?")), max_tokens=5))
    text, finish, usage = check_completion(c, "section 18.1", r)
    c(text == " vapnyates Fragen possesses", f"content {text!r}")
    c(finish == "length", f"finish_reason {finish!r}")
    check_usage(c, "section 18.1", usage, prompt=17, completion=5)
    c.done()


# ---------------------------------------------------------------------------------------------------------------------------------
# oracle.Match (REQ-F2-SEM-001): needs the oracle
# ---------------------------------------------------------------------------------------------------------------------------------

def match_oracle(e, c, label, body):
    """Sends the request both ways and compares text, finish_reason and the counts with the oracle."""
    o = run_oracle(body["messages"], max_tokens=body.get("max_tokens"), temperature=body.get("temperature"), top_p=body.get("top_p"),
                   seed=body.get("seed"), stops=[body["stop"]] if isinstance(body.get("stop"), str) else (body.get("stop") or []))
    text, finish, usage = check_completion(c, f"{label} non-streaming", e.post(body))
    if usage is not None:
        c(text == o["text"], f"{label}: content {text!r}, oracle {o['text']!r}")
        c(finish == o["finish_reason"], f"{label}: finish_reason {finish!r}, oracle {o['finish_reason']!r}")
        c(usage["completion_tokens"] == o["completion_tokens"], f"{label}: completion_tokens {usage['completion_tokens']}, oracle {o['completion_tokens']}")
        c(usage["prompt_tokens"] == o["prompt_tokens"], f"{label}: prompt_tokens {usage['prompt_tokens']}, oracle {o['prompt_tokens']}")
    b = dict(body, stream=True, stream_options={"include_usage": True})
    texts, sfinish, susage, _ = check_stream(c, f"{label} streaming", e.post(b), include_usage=True)
    if susage is not None:
        c("".join(texts) == o["text"], f"{label}: events {''.join(texts)!r}, oracle {o['text']!r}")
        c(sfinish == o["finish_reason"], f"{label}: stream finish_reason {sfinish!r}, oracle {o['finish_reason']!r}")
        c(susage["completion_tokens"] == o["completion_tokens"] == len(texts), f"{label}: stream completion_tokens {susage['completion_tokens']}, "
          f"{len(texts)} token events, oracle {o['completion_tokens']}")
    return o


@case("oracle.Match", "greedy")
def _(e):
    oracle_exe()
    c = Checks()
    base = [
        ("short", req(messages=msgs(("user", "Hi")), max_tokens=16)),
        ("two messages", req(messages=msgs(("system", "Answer briefly."), ("user", "What is 2 + 2?")), max_tokens=24)),
        ("non-ASCII prompt", req(messages=msgs(("user", "Écris un poème sur la mer 海 🌊 и о любви.")), max_tokens=24)),
        ("long prompt, several prefill chunks", req(messages=the_prompt(2500), max_tokens=8)),
        ("greedy ignores seed and top_p", req(messages=msgs(("user", "Hi")), max_tokens=12, temperature=0, top_p=0.5, seed=7)),
        ("one token", req(messages=msgs(("user", "x"), ("assistant", "y"), ("user", "")), max_tokens=1)),
    ]
    o = match_oracle(e, c, "no stop", req(messages=msgs(("user", "Tell me a story.")), max_tokens=40))
    if len(o["text"]) >= 10:  # a stop string taken from the expected output, starting and ending inside tokens
        base.append(("stop from the output", req(messages=msgs(("user", "Tell me a story.")), max_tokens=40, stop=o["text"][3:8])))
        base.append(("two stops, the later one is found first", req(messages=msgs(("user", "Tell me a story.")), max_tokens=40,
                                                                    stop=[o["text"][12:18] if len(o["text"]) > 18 else "zzzz", o["text"][5:9]])))
    for label, body in base:
        match_oracle(e, c, label, body)
    c.done()


@case("oracle.Match", "seeded")
def _(e):
    oracle_exe()
    c = Checks()
    m = msgs(("user", "Write a few words about rivers."))
    for label, extra in (("T 0.7 seed 1", dict(temperature=0.7, seed=1)), ("T 1.0 top_p 0.9", dict(temperature=1.0, top_p=0.9, seed=42)),
                         ("T 1.5 seed 9", dict(temperature=1.5, seed=9)), ("T 1.7 top_p 0.5", dict(temperature=1.7, top_p=0.5, seed=-1)),
                         ("seed above 2^53", dict(temperature=1.0, seed=9007199254740993)),
                         ("largest seed", dict(temperature=0.3, seed=9223372036854775807)),
                         ("smallest seed", dict(temperature=0.3, seed=-9223372036854775808)),
                         ("T 0.015 (top-k 1)", dict(temperature=0.015, seed=5)), ("T 0.145", dict(temperature=0.145, seed=5)),
                         ("T 2 top_p 0.1", dict(temperature=2, top_p=0.1, seed=3))):
        match_oracle(e, c, label, req(messages=m, max_tokens=20, **extra))
    match_oracle(e, c, "seeded with a stop string", req(messages=m, max_tokens=30, temperature=1.0, seed=11, stop=["the", "a "]))
    c.done()


# ---------------------------------------------------------------------------------------------------------------------------------
# metrics, flush, readiness (REQ-F2-OBS-001, REQ-F2-OBS-003, REQ-F2-KV-003, REQ-F2-DEP-001)
# ---------------------------------------------------------------------------------------------------------------------------------

METRICS = (("requests_total", "counter"), ("ttft_seconds", "histogram"), ("tpot_seconds", "histogram"), ("tokens_generated_total", "counter"),
           ("queue_depth", "gauge"), ("kv_blocks_used", "gauge"), ("preemptions_total", "counter"))


@case("metrics.Names", "present")
def _(e):
    c = Checks()
    e.post(req(max_tokens=3))  # make sure that the series with labels exist
    r, (types, samples) = e.metrics()
    c(r.media_type() == "text/plain", f"Content-Type {r.header('content-type')!r}")
    c("version=0.0.4" in (r.header("content-type") or ""), f"Content-Type {r.header('content-type')!r} lacks version=0.0.4")
    for name, kind in METRICS:
        full = PREFIX + name
        c(types.get(full) == kind, f"# TYPE {full}: {types.get(full)!r}, want {kind}")
    for name in ("ttft_seconds", "tpot_seconds"):
        full = PREFIX + name
        c(f"{full}_count" in samples and f"{full}_sum" in samples, f"{full}: no _sum and _count")
        c(any(dict(lbl).get("le") == "+Inf" for lbl in samples.get(full + "_bucket", {})), f"{full}: no bucket with le=\"+Inf\"")
    for lbl in samples.get(PREFIX + "requests_total", {}):
        c({k for k, _ in lbl} == {LABEL_MODEL, LABEL_CODE}, f"{PREFIX}requests_total has labels {lbl}")
    c(any(dict(lbl).get(LABEL_MODEL) == MODEL for lbl in samples.get(PREFIX + "tokens_generated_total", {})),
      f"{PREFIX}tokens_generated_total has no sample with {LABEL_MODEL}={MODEL!r}")
    c(PREFIX + "queue_depth" in samples and PREFIX + "kv_blocks_used" in samples, "no sample of the gauges")
    c.done()


def snapshot(e):
    _, (_types, samples) = e.metrics()

    def total(name, **want):
        return sum(v for lbl, v in samples.get(PREFIX + name, {}).items() if all((k, w) in lbl for k, w in want.items()))
    return {
        "ok": total("requests_total", **{LABEL_CODE: "200", LABEL_MODEL: MODEL}),
        "400": total("requests_total", **{LABEL_CODE: "400"}),
        "404": total("requests_total", **{LABEL_CODE: "404"}),
        "tokens": total("tokens_generated_total"),
        "ttft": total("ttft_seconds_count"), "tpot": total("tpot_seconds_count"),
        "ttft_sum": total("ttft_seconds_sum"), "tpot_sum": total("tpot_seconds_sum"),
        "queue": total("queue_depth"), "kv": total("kv_blocks_used"), "preemptions": total("preemptions_total"),
    }


@case("metrics.Counters", "match_requests")
def _(e):
    c = Checks()
    time.sleep(2.2)
    before = snapshot(e)
    completion = 0
    streamed = 0
    for body in (req(messages=msgs(("user", "Hi")), max_tokens=4), dict(req(messages=msgs(("user", "Hi")), max_tokens=5), stream=True),
                 dict(req(messages=msgs(("user", "Hello")), max_tokens=3, temperature=1.0, seed=2), stream=True, stream_options={"include_usage": True})):
        r = e.post(body)
        if body.get("stream"):
            texts, _, _, _ = check_stream(c, "stream", r, include_usage=bool(body.get("stream_options")))
            completion += len(texts)
            streamed += 1 if len(texts) >= 2 else 0
        else:
            _, _, usage = check_completion(c, "non-stream", r)
            if usage is not None:
                completion += usage["completion_tokens"]
                streamed += 1 if usage["completion_tokens"] >= 2 else 0
    e.post(req(temperature=-1))  # 400
    e.post_raw(b"not json")  # 400
    e.post(req(model="sim-7b-v2"))  # 404
    time.sleep(2.2)  # a quiescent window: everything is answered, then two seconds
    after = snapshot(e)
    d = {k: after[k] - before[k] for k in after}
    c(d["ok"] == 3, f"{PREFIX}requests_total code=200 model={MODEL}: +{d['ok']}, want +3")
    c(d["400"] == 2, f"{PREFIX}requests_total code=400: +{d['400']}, want +2")
    c(d["404"] == 1, f"{PREFIX}requests_total code=404: +{d['404']}, want +1")
    c(d["tokens"] == completion, f"{PREFIX}tokens_generated_total: +{d['tokens']}, the three requests had {completion} completion tokens")
    c(d["ttft"] == 3, f"{PREFIX}ttft_seconds_count: +{d['ttft']}, want +3")
    c(d["tpot"] == streamed, f"{PREFIX}tpot_seconds_count: +{d['tpot']}, want +{streamed}")
    if d["ttft"]:
        mean = d["ttft_sum"] / d["ttft"]
        c(0 < mean < 20, f"mean TTFT {mean} s (the unit is seconds)")
    if d["tpot"]:
        mean = d["tpot_sum"] / d["tpot"]
        c(0 < mean < 5, f"mean TPOT {mean} s (the unit is seconds)")
    c(after["queue"] == 0, f"{PREFIX}queue_depth {after['queue']} when idle")
    c.done()


@case("admin.Flush", "schema")
def _(e):
    c = Checks()
    e.post(req(max_tokens=3))
    c(snapshot(e)["kv"] == 0, "blocks are held after the last response, before any flush")
    t0 = time.monotonic()
    r = e.flush()
    c(time.monotonic() - t0 < 5.0, f"flush took {time.monotonic() - t0:.2f} s")
    if c(r.status == 200, f"flush: {r.brief()}"):
        c(r.media_type() == "application/json", f"flush Content-Type {r.header('content-type')!r}")
        try:
            used = r.json().get("kv_blocks_used")
        except (ValueError, AttributeError):
            used = None
        c(isinstance(used, int) and not isinstance(used, bool) and used >= 0, f"kv_blocks_used {used!r}")
        c(used == 0, f"kv_blocks_used {used!r} after a flush with no request in flight")
    s = snapshot(e)
    c(s["kv"] == 0, f"{PREFIX}kv_blocks_used {s['kv']} after the flush")
    c(s["queue"] == 0, f"{PREFIX}queue_depth {s['queue']}")
    # the server still serves after a flush
    check_completion(c, "request after the flush", e.post(req(max_tokens=3)))
    c.done()


@case("admin.Readyz", "ok")
def _(e):
    c = Checks()
    c(e.get("admin", "/readyz").status == 200, "GET /readyz is not 200 on an idle, loaded server")
    c(e.get("admin", "/healthz").status == 200, "GET /healthz is not 200")
    c.done()


# ---------------------------------------------------------------------------------------------------------------------------------
# together: several requests in flight (REQ-F2-BAT-001, REQ-F2-PRE-001, REQ-F2-PRE-003, REQ-F2-OBS-004, REQ-F2-ERR-001, REQ-F2-CAN-001)
# ---------------------------------------------------------------------------------------------------------------------------------

class Live(threading.Thread):
    """A streaming request that runs beside others. `times` has the arrival time of each token event, `ended` that of the finish event."""

    def __init__(self, e, body):
        super().__init__(daemon=True)
        self.conn = HTTPConnection(e.addr("llm"), timeout=60)
        self.headers = {"Content-Type": "application/json", REQUEST_ID: e.tag("live")}
        self.body = json.dumps(dict(body, stream=True)).encode()
        self.sent, self.times, self.text, self.finish, self.ended, self.error = None, [], "", None, None, None
        self.start()

    def run(self):
        try:
            self.conn.request("POST", "/v1/chat/completions", self.body, self.headers)
            self.sent = time.monotonic()
            resp = self.conn.getresponse()
            if resp.status != 200:
                raise HttpError(f"HTTP {resp.status} {resp.read(160)!r}")
            for line in resp:
                if not line.startswith(b"data: {"):
                    continue
                choice = json.loads(line[len(b"data: "):])["choices"][0]
                if choice["finish_reason"] is not None:
                    self.finish, self.ended = choice["finish_reason"], time.monotonic()
                elif "role" not in choice["delta"]:
                    self.text += choice["delta"]["content"]
                    self.times.append(time.monotonic())
        except (OSError, HTTPException, HttpError, ValueError, LookupError) as ex:
            self.error = f"{type(ex).__name__}: {ex}"
        finally:
            self.conn.close()

    def wait(self, tokens):
        """Until so many token events have arrived."""
        while len(self.times) < tokens:
            if not self.is_alive():
                raise AssertionError(f"a stream ended after {len(self.times)} token events: {self.finish or self.error}")
            time.sleep(0.005)

    def leave(self):
        """The client closes the connection in the middle of the response."""
        self.conn.sock.shutdown(socket.SHUT_RDWR)


def check_live(c, label, live):
    live.join(120)
    return c(live.finish is not None, f"{label}: no finish event ({live.error or 'the stream ended'}, {len(live.times)} token events)")


@case("together.Batching", "late_request_joins")
def _(e):
    c = Checks()
    long = Live(e, req(messages=the_prompt(100), max_tokens=400))
    long.wait(1)
    short = Live(e, req(max_tokens=8))
    if check_live(c, "short", short) and check_live(c, "long", long):
        c(short.times[0] < long.ended, "the short request had to wait for the end of the long one")
    c.done()


@case("together.Memory", "output_survives_preemption")
def _(e):
    # The prompts of the four requests fill 300 of the 320 KV blocks of the device; with their outputs they need 376.
    c = Checks()
    bodies = [req(messages=msgs(("user", str(i) + " the" * 1190)), max_tokens=300, temperature=1.0, seed=i) for i in range(4)]
    alone = [check_completion(c, f"request {i} alone", e.post(b))[0] for i, b in enumerate(bodies)]
    before = snapshot(e)["preemptions"]
    for i, live in enumerate([Live(e, b) for b in bodies]):
        if check_live(c, f"request {i} beside the others", live):
            c(live.text == alone[i], f"request {i} has another text beside the others than alone")
    c(snapshot(e)["preemptions"] > before, f"{PREFIX}preemptions_total did not increase")
    c.done()


@case("together.Memory", "small_request_passes_large_ones")
def _(e):
    c = Checks()
    runs = Live(e, req(messages=the_prompt(3000), max_tokens=400))
    runs.wait(1)
    waits = Live(e, req(messages=the_prompt(3001), max_tokens=16))  # it does not fit beside the first one
    time.sleep(0.2)
    small = Live(e, req(max_tokens=8))
    if check_live(c, "small", small):
        c(small.times[0] - small.sent <= 2.0, f"the small request got its first token after {small.times[0] - small.sent:.2f} s")
    for label, live in (("the large one that runs", runs), ("the large one that waits", waits)):
        check_live(c, label, live)
    c.done()


@case("together.Overload", "refused_at_once")
def _(e):
    c = Checks()
    lives = [Live(e, req(messages=the_prompt(20), max_tokens=120)) for _ in range(PARAMS["limits"]["max_in_flight"])]
    for live in lives:
        live.wait(1)
    r = e.post(req())
    check_error(c, "a request over the in-flight limit", r, 503, etype=PARAMS["errors"]["overloaded"])
    c((r.header("retry-after") or "").isdigit(), f"Retry-After {r.header('retry-after')!r}")
    c(r.elapsed < 0.5, f"the refusal took {r.elapsed:.2f} s")
    for i, live in enumerate(lives):
        check_live(c, f"request {i} within the limit", live)
    check_completion(c, "a request after the burst", e.post(req()))
    c.done()


@case("together.Disconnect", "memory_comes_back")
def _(e):
    c = Checks()
    lives = [Live(e, req(messages=the_prompt(500 + i), max_tokens=500)) for i in range(4)]
    for live in lives:
        live.wait(2)
    for live in lives:
        live.leave()
    time.sleep(1.5)
    s = snapshot(e)
    c(s["kv"] == 0 and s["queue"] == 0, f"1.5 s after every client has left: {PREFIX}kv_blocks_used {s['kv']}, {PREFIX}queue_depth {s['queue']}")
    c.done()


# ---------------------------------------------------------------------------------------------------------------------------------
# The runner
# ---------------------------------------------------------------------------------------------------------------------------------

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--endpoints")
    ap.add_argument("--out")
    ap.add_argument("--time-limit", type=float, default=1800)
    ap.add_argument("--list", action="store_true", help="print the test IDs and exit")
    ap.add_argument("--only", help="run only the tests whose ID contains this text (for debugging)")
    a = ap.parse_args()
    if a.list:
        for classname, name, _ in CASES:
            print(f"{classname}.{name}")
        return 0
    if not a.endpoints or not a.out:
        ap.error("--endpoints and --out are required")
    eps = json.loads(Path(a.endpoints).read_text(encoding="utf-8"))["services"]
    env = Env(eps)
    suite = ET.Element("testsuite", name="f2ref-selftest")
    t_start = time.monotonic()
    deadline = t_start + a.time_limit * 0.9
    HARD_DEADLINE[0] = t_start + a.time_limit * 0.95
    counts = {"passed": 0, "failed": 0, "skipped": 0}
    out_file = Path(a.out) / "junit.xml"

    def write_junit():  # after every case, so that a run that is killed leaves the results so far (replace: never a half file)
        suite.set("tests", str(len(suite)))
        suite.set("failures", str(counts["failed"]))
        suite.set("skipped", str(counts["skipped"]))
        tmp = out_file.with_name("junit.xml.tmp")
        ET.ElementTree(suite).write(tmp, encoding="utf-8", xml_declaration=True)
        os.replace(tmp, out_file)

    for classname, name, fn in CASES:
        tc = ET.SubElement(suite, "testcase", classname=classname, name=name)
        if (a.only and a.only not in f"{classname}.{name}") or time.monotonic() > deadline:
            ET.SubElement(tc, "skipped", message="not selected" if a.only else "time limit")
            counts["skipped"] += 1
            write_junit()
            continue
        t0 = time.monotonic()
        try:
            fn(env)
            counts["passed"] += 1
        except Skip as ex:
            ET.SubElement(tc, "skipped", message=xml_safe(str(ex)))
            counts["skipped"] += 1
        except Exception as ex:  # noqa: BLE001  (an assertion, a transport problem or a bug of the test: the case failed)
            f = ET.SubElement(tc, "failure", message=xml_safe(f"{type(ex).__name__}: {ex}"[:1500]))
            f.text = xml_safe(traceback.format_exc())
            counts["failed"] += 1
        tc.set("time", f"{time.monotonic() - t0:.3f}")
        print(f"{classname}.{name}: {'ok' if tc.find('failure') is None and tc.find('skipped') is None else 'SKIPPED' if tc.find('skipped') is not None else 'FAILED'}"
              f" ({time.monotonic() - t0:.1f} s)", file=sys.stderr, flush=True)
        write_junit()
    write_junit()
    print(f"{counts['passed']} passed, {counts['failed']} failed, {counts['skipped']} skipped", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
