"""Black-box SDK conformance (sdk.md) through the testee protocol against a scripted server.

Each predicate takes the grader runtime and a seed, runs the three testees built by the
participant's ``build.sh --target sdk`` in subprocesses, and compares their wire behavior and
results with the sdk.md model and with each other. No SDK source is read or imported.
"""
from __future__ import annotations

import json
import math
import os
import queue
import random
import re
import signal
import struct
import subprocess
import threading
import time
from urllib.parse import parse_qsl, unquote, urlsplit

import scriptserver as ss
from common import Incomplete, Violation, need, require, strict_json
from world import workload

LANGS = ("python", "typescript", "go")
UUID4 = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
M32 = 0xFFFFFFFF
SLACK_MS = 150


class Testee:
    def __init__(self, path, env):
        self.path = path
        self.proc = subprocess.Popen([str(path)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                     cwd=str(path.parent), env=env, start_new_session=True)
        self.replies = queue.Queue()
        threading.Thread(target=self._reader, daemon=True).start()

    def _reader(self):
        stream = self.proc.stdout
        try:
            while True:
                head = stream.read(4)
                if len(head) < 4:
                    break
                (size,) = struct.unpack(">I", head)
                data = stream.read(size)
                self.replies.put(json.loads(data.decode("utf-8")))
        except (OSError, ValueError):
            pass
        self.replies.put(None)

    def call(self, frame, timeout=30):
        data = json.dumps(frame, ensure_ascii=False).encode("utf-8")
        try:
            self.proc.stdin.write(struct.pack(">I", len(data)) + data)
            self.proc.stdin.flush()
        except OSError:
            raise Violation("%s: testee closed its input" % self.path) from None
        try:
            value = self.replies.get(timeout=timeout)
        except queue.Empty:
            raise Incomplete("%s: testee did not answer %s within %d s" % (self.path, frame.get("cmd"), timeout)) from None
        if value is None:
            raise Violation("%s: testee exited" % self.path)
        return value

    def close(self):
        try:
            self.call({"cmd": "bye"}, timeout=5)
        except (Violation, Incomplete):
            pass
        try:
            os.killpg(self.proc.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
        self.proc.wait()


def testees(rt):
    paths = getattr(rt, "testees", None)
    need(paths, "SDK testees were not built")
    return {lang: paths[lang] for lang in LANGS}


def jitter_seed(seed):
    return ((seed * 2654435761) & M32) | 1


def draws(seed, count):
    x, out = seed, []
    for _ in range(count):
        x ^= (x << 13) & M32
        x ^= x >> 17
        x ^= (x << 5) & M32
        out.append(x / 2 ** 32)
    return out


def wait_ms(n, u, retry_after, base, maximum):
    return max(retry_after, math.floor(u * min(maximum, base * 2 ** (n - 1))))


def config(server, seed, **extra):
    value = {"base_url": server.url, "api_key": "sdk-check-key", "timeout_ms": 5000, "max_retries": 2,
             "backoff_base_ms": 40, "backoff_max_ms": 400, "jitter_seed": jitter_seed(seed), "session": True}
    value.update(extra)
    return value


def check_wire(lang, name, args, attempts):
    """Validate each operation against sdk.md and api.md, including the first attempt."""
    methods = {"ingest":"PUT", "get":"GET", "delete":"DELETE", "usage":"GET",
               "retrieve":"POST", "answer":"POST"}
    label = f"{lang} {name}"
    if name not in methods:
        require(not attempts, f"{label}: local operation sent an HTTP request")
        return
    require(attempts, f"{label}: no HTTP request")
    path, params, expected, defaults = "/v1/" + name, [], None, {}
    if name in ("ingest", "get", "delete"):
        path = f"/v1/collections/{args['collection']}/documents/{args['doc_id']}"
        if name == "ingest":
            expected = {"text":args["text"], "labels":args.get("labels", {})}
            defaults = {"labels":{}}
    elif name == "usage":
        params = [(key, str(args[key])) for key in ("from", "to")]
    else:
        expected = {k:v for k,v in args.items() if k not in ("request_id", "idempotency_key")}
        defaults = {"filter":{}}
        if name == "answer":
            defaults.update(stream=False, temperature=0, top_p=1, seed="0")
    for attempt in attempts:
        target = urlsplit(attempt["path"])
        require(attempt["method"] == methods[name] and unquote(target.path) == path and not target.fragment
                and sorted(parse_qsl(target.query, keep_blank_values=True)) == params,
                f"{label}: wrong method, resource or query parameters")
        if expected is None:
            require(not attempt["body"], f"{label}: unexpected request body")
        else:
            try:
                actual = strict_json(attempt["body"])
            except ValueError:
                raise Violation(f"{label}: invalid JSON request") from None
            require(isinstance(actual, dict) and {**defaults, **actual} == {**defaults, **expected}
                    and all(type(actual[k]) is int for k in ("k", "max_tokens") if k in actual)
                    and all(type(actual[k]) in (int, float) for k in ("temperature", "top_p") if k in actual)
                    and type(actual.get("stream", False)) is bool, f"{label}: request body differs from arguments")
        for key, header in (("request_id", "x-quarry-request-id"), ("idempotency_key", "idempotency-key")):
            if key in args:
                require(attempt["headers"].get(header) == args[key], f"{label}: caller's {key} changed")
        require(attempt["body"] == attempts[0]["body"], f"{label}: body changed on retry")


def run(rt, server, lang, script, conf, ops):
    t = Testee(testees(rt)[lang], rt.child_env)
    try:
        hello = t.call({"cmd": "hello"})
        require(hello.get("lang") == lang, "%s testee reports lang %r" % (lang, hello.get("lang")))
        server.load(script)
        require(t.call({"cmd": "connect", "config": conf}).get("result") == "ok", "%s: connect failed" % lang)
        results = []
        for i, (name, args) in enumerate(ops):
            offset = len(server.log)
            started = time.monotonic()
            reply = t.call({"cmd": "op", "id": i, "op": name, "args": args})
            reply["_elapsed_ms"] = (time.monotonic() - started) * 1000
            require(reply.get("id") == i, "%s: reply id mismatch" % lang)
            require(reply.get("result") != "error" or reply.get("kind") != "not_implemented", "%s SDK: %s is not implemented" % (lang, name))
            check_wire(lang, name, args, server.log[offset:])
            results.append(reply)
        t.call({"cmd": "close"})
        return results, list(server.log)
    finally:
        t.close()


def public(reply):
    return {k: v for k, v in reply.items() if not k.startswith("_")}


INGEST_OK = {"collection": "kb", "doc_id": "d-01-000001", "version": "114580000000065537", "bytes": 11, "chunks": 1, "created": True}
DELETE_OK = {"collection": "kb", "doc_id": "d-01-000001", "deleted_version": "114580000000065537"}
RESULT = {"rank": 1, "collection": "kb", "doc_id": "d-01-000001", "doc_version": "114580000000065537",
          "chunk_id": "d-01-000001~114580000000065537~0", "ordinal": 0, "start": 0, "end": 11, "score": "1073676289",
          "text": "hello world"}
RETRIEVE_OK = {"embedding_model": "hng-128-v1", "index_generation": "g1", "partial": False, "missing_shards": [], "results": [RESULT]}
ERRORS = [(400, "BAD_REQUEST", True, False, "invalid_request"), (400, "INVALID_TEXT", True, False, "invalid_request"),
          (400, "INVALID_VIEW", True, False, "invalid_request"), (409, "VIEW_LIMIT", True, False, "conflict"),
          (400, "PROMPT_TOO_LONG", True, False, "invalid_request"), (400, "INVALID_SESSION", True, False, "invalid_session"),
          (401, "UNAUTHENTICATED", True, False, "authentication"), (403, "PERMISSION_DENIED", True, False, "permission"),
          (404, "DOCUMENT_NOT_FOUND", True, False, "not_found"), (404, "CHUNK_NOT_FOUND", True, False, "not_found"),
          (409, "IDEMPOTENCY_CONFLICT", True, False, "conflict"), (409, "REPLAY_EXPIRED", True, False, "conflict"),
          (409, "QUOTA_EXCEEDED", True, False, "quota_exceeded"), (413, "PAYLOAD_TOO_LARGE", True, False, "payload_too_large"),
          (429, "RATE_LIMITED", True, True, "rate_limited"), (429, "TOKEN_BUDGET_EXHAUSTED", True, True, "rate_limited"),
          (500, "INTERNAL", False, False, "internal"), (503, "UNAVAILABLE", True, True, "unavailable"),
          (503, "UNAVAILABLE", False, False, "unavailable"), (503, "SHARD_UNAVAILABLE", True, True, "unavailable"),
          (504, "DEADLINE_EXCEEDED", False, False, "timeout")]


def _waits(log):
    return [(log[i + 1]["mono"] - log[i]["done"]) * 1000 for i in range(len(log) - 1)]


def _check_retries(lang, name, log, expected_waits):
    require(len(log) == len(expected_waits) + 1, "%s %s: %d attempts on the wire, %d expected" % (lang, name, len(log), len(expected_waits) + 1))
    first = log[0]
    for attempt in log[1:]:
        for header in ("idempotency-key", "x-quarry-request-id", "x-quarry-deadline-ms"):
            require(attempt["headers"].get(header) == first["headers"].get(header), "%s %s: %s changed on retry" % (lang, name, header))
        require(attempt["body"] == first["body"], "%s %s: body changed on retry" % (lang, name))
    for actual, expected in zip(_waits(log), expected_waits):
        require(expected <= actual + 1 <= 1.25 * expected + 50 + SLACK_MS,
                "%s %s: waited %.0f ms, expected %d ms (x1.25 + 50)" % (lang, name, actual, expected))


def check_deadline(lang, situation, reply, attempts, kind):
    """An operation with timeout_ms 800 ended at its deadline with the given error kind, after one attempt."""
    require(reply.get("result") == "error" and reply.get("kind") == kind and reply.get("attempts") == attempts == 1,
            "%s: %s ended with %s after %s attempts, expected %s after one"
            % (lang, situation, reply.get("kind", reply.get("result")), attempts, kind))
    require(reply["_elapsed_ms"] < 800 + 1500, "%s: %s held an operation with a deadline of 800 ms for %.0f ms"
            % (lang, situation, reply["_elapsed_ms"]))


def conformance(rt, seed):
    server = ss.Recorder().start()
    try:
        u = draws(jitter_seed(seed), 3)
        per_lang = {}
        for lang in LANGS:
            outcome = []
            # 1. definite retryable error with Retry-After-Ms, then success
            res, log = run(rt, server, lang, [ss.error(503, "SHARD_UNAVAILABLE", True, True, 120), ss.reply(200, RETRIEVE_OK)],
                           config(server, seed), [("retrieve", {"query": "hello", "k": 3, "filter": {"collections":["kb"], "doc_id_prefix":"d-"}})])
            require(res[0].get("result") == "ok" and res[0].get("attempts") == 2, "%s: definite 503 not retried to success" % lang)
            _check_retries(lang, "retry-definite", log, [wait_ms(1, u[0], 120, 40, 400)])
            deadline = int(log[0]["headers"].get("x-quarry-deadline-ms", "0"))
            require(log[0]["epoch_ms"] + 5000 - 1000 <= deadline <= log[0]["epoch_ms"] + 5000 + 5,
                    "%s: X-Quarry-Deadline-Ms is not start + timeout_ms in epoch milliseconds" % lang)
            outcome.append(public(res[0]))
            # 2. connection reset before any response, then success (ambiguous, keyed)
            res, log = run(rt, server, lang, [ss.reset(), ss.reply(201, INGEST_OK)], config(server, seed),
                           [("ingest", {"collection": "kb", "doc_id": "d-01-000001", "text": "hello world", "labels": {"lang":"en"}})])
            require(res[0].get("result") == "ok" and res[0].get("attempts") == 2, "%s: reset not retried" % lang)
            _check_retries(lang, "retry-transport", log, [wait_ms(1, u[0], 0, 40, 400)])
            outcome.append(public(res[0]))
            # 3. 502 without a Quarry body is retried
            res, log = run(rt, server, lang, [ss.reply(502, raw=b"bad gateway", headers={"Content-Type": "text/plain"}),
                                              ss.reply(200, DELETE_OK)], config(server, seed),
                           [("delete", {"collection": "kb", "doc_id": "d-01-000001"})])
            require(res[0].get("result") == "ok" and len(log) == 2, "%s: 502 not retried" % lang)
            outcome.append(public(res[0]))
            # 4-5. final errors are not retried
            for script, op, kind in (([ss.error(500, "INTERNAL", False, False)], ("answer", {"question": "q", "stream": False, "template":"rag-v2", "k":2,
                                                     "filter":{"labels":{"tier":["silver","bronze"]}},
                                                     "max_tokens":7, "temperature":.75, "seed":"-9007199254740993"}), "internal"),
                                     ([ss.error(409, "QUOTA_EXCEEDED", True, False)],
                                      ("ingest", {"collection": "kb", "doc_id": "d-2", "text": "x", "labels": {}}), "quota_exceeded")):
                res, log = run(rt, server, lang, script, config(server, seed), [op])
                require(len(log) == 1 and res[0].get("kind") == kind and res[0].get("retryable") is False and res[0].get("attempts") == 1,
                        "%s: %s must not be retried and maps to %s" % (lang, script[0]["status"], kind))
                outcome.append(public(res[0]))
            # 6. retries exhausted
            res, log = run(rt, server, lang, [ss.error(429, "RATE_LIMITED", True, True, 30)] * 3, config(server, seed),
                           [("retrieve", {"query": "q"})])
            require(res[0].get("kind") == "rate_limited" and res[0].get("retryable") is True and res[0].get("attempts") == 3,
                    "%s: exhausted retries must report rate_limited after 3 attempts" % lang)
            _check_retries(lang, "exhaust", log, [wait_ms(1, u[0], 30, 40, 400), wait_ms(2, u[1], 30, 40, 400)])
            outcome.append(public(res[0]))
            # 7. a wait beyond the deadline is not taken
            res, log = run(rt, server, lang, [ss.error(503, "SHARD_UNAVAILABLE", True, True, 5000)], config(server, seed, timeout_ms=800),
                           [("retrieve", {"query": "q"})])
            require(len(log) == 1 and res[0].get("kind") == "unavailable" and res[0]["_elapsed_ms"] < 1500,
                    "%s: retried past the deadline or blocked" % lang)
            outcome.append(public(res[0]))
            # 8. sessions
            long_token = "s1." + "A" * 997
            script = [ss.reply(201, INGEST_OK, {"X-Quarry-Session": "s1.Zm9v"}),
                      ss.reply(200, RETRIEVE_OK, {"X-Quarry-Session": long_token}),
                      ss.reply(200, {"collection": "kb", "doc_id": "d-01-000001", "version": "114580000000065537", "text": "hello world",
                                     "labels": {}, "bytes": 11, "chunks": []}, {"X-Quarry-Session": "s2.YmFy"}),
                      ss.reply(200, {"collection": "kb", "doc_id": "d-01-000001", "version": "114580000000065537", "text": "hello world",
                                     "labels": {}, "bytes": 11, "chunks": []})]
            ops = [("ingest", {"collection": "kb", "doc_id": "d-01-000001", "text": "hello world", "labels": {}}),
                   ("retrieve", {"query": "hello"}), ("get", {"collection": "kb", "doc_id": "d-01-000001"}),
                   ("session_get", {}), ("session_clear", {}), ("get", {"collection": "kb", "doc_id": "d-01-000001"})]
            res, log = run(rt, server, lang, script, config(server, seed), ops)
            sent = [r["headers"].get("x-quarry-session") for r in log]
            require(sent == [None, "s1.Zm9v", long_token, None], "%s: session tokens sent %s" % (lang, [s and s[:12] for s in sent]))
            require(res[3].get("value", {}).get("token") == "s2.YmFy", "%s: session_get does not return the latest token" % lang)
            outcome.append([public(r) for r in res])
            # 9. idempotency keys and request IDs
            script = [ss.reply(200, RETRIEVE_OK)] * 3 + [ss.reply(201, INGEST_OK)]
            ops = [("retrieve", {"query": "a"}), ("retrieve", {"query": "a"}), ("retrieve", {"query": "a", "idempotency_key": "caller-key-1"}),
                   ("ingest", {"collection": "kb", "doc_id": "d-01-000001", "text": "hello world", "labels": {}})]
            res, log = run(rt, server, lang, script, config(server, seed), ops)
            keys = [r["headers"].get("idempotency-key") for r in log]
            ids = [r["headers"].get("x-quarry-request-id") for r in log]
            require(len(log) == 4 and keys[2] == "caller-key-1" and all(UUID4.match(k or "") for k in (keys[0], keys[1], keys[3]))
                    and len(set(keys)) == 4, "%s: idempotency keys %s" % (lang, keys))
            require(all(UUID4.match(i or "") for i in ids) and len(set(ids)) == 4, "%s: request IDs are not fresh UUIDv4" % lang)
            # 10. error mapping without retries
            mapped = []
            for status, code, definite, retryable, kind in ERRORS:
                res, log = run(rt, server, lang, [ss.error(status, code, definite, retryable, 10 if definite and retryable else None)],
                               config(server, seed, max_retries=0), [("get", {"collection": "kb", "doc_id": "d-9"})])
                require(res[0].get("kind") == kind and res[0].get("code") == code and res[0].get("retryable") is (definite and retryable),
                        "%s: %d %s maps to %s/%s, expected %s" % (lang, status, code, res[0].get("kind"), res[0].get("retryable"), kind))
                mapped.append(public(res[0]))
            outcome.append(mapped)
            # 11. one deadline for the whole operation, however slowly the server answers
            fragments, _ = sse_script(seed)
            for situation, action, op, kind in (
                    ("no response", ss.silence(6), ("retrieve", {"query": "q"}), "timeout"),
                    ("a body that arrives byte by byte", ss.trickle(200, RETRIEVE_OK, 6), ("retrieve", {"query": "q"}), "timeout"),
                    ("a stream that goes on", ss.stream(fragments, pause_s=6 / len(fragments)),
                     ("answer", {"question": "q", "stream": True}), "stream_error")):
                res, log = run(rt, server, lang, [action], config(server, seed, timeout_ms=800), [op])
                check_deadline(lang, situation, res[0], len(log), kind)
                outcome.append(public(res[0]))
            per_lang[lang] = outcome
        reference = per_lang[LANGS[0]]
        for lang in LANGS[1:]:
            require(per_lang[lang] == reference, "SDK results differ between %s and %s" % (LANGS[0], lang))
        return {"scenarios": 11, "error_codes": len(ERRORS)}
    finally:
        server.shutdown()


def int64_fields(rt, seed):
    server = ss.Recorder().start()
    try:
        big = str(2 ** 53 + 1 + seed)
        score = "-" + str(2 ** 53 + 1 + seed)
        units = {u: str(2 ** 63 - 1 - i) for i, u in enumerate(("ingest_bytes", "embed_chunks", "embed_queries", "retrieve_requests",
                                                              "answer_requests", "prompt_tokens", "completion_tokens"))}
        result = dict(RESULT, doc_version=big, chunk_id="d-01-000001~%s~0" % big, score=score)
        script = [ss.reply(201, dict(INGEST_OK, version=big)), ss.reply(200, dict(RETRIEVE_OK, results=[result])),
                  ss.reply(200, {"tenant": "alpha", "from": 1, "to": 2, "units": units})]
        ops = [("ingest", {"collection": "kb", "doc_id": "d-01-000001", "text": "hello world", "labels": {}}),
               ("retrieve", {"query": "q"}), ("usage", {"from": 1, "to": 2}),
               ("compare_versions", {"a": big, "b": str(int(big) - 1)}), ("compare_versions", {"a": "99", "b": "100"}),
               ("compare_versions", {"a": big, "b": big})]
        per_lang = {}
        for lang in LANGS:
            res, _ = run(rt, server, lang, script, config(server, seed), ops)
            require(res[0].get("value", {}).get("version") == big, "%s: version %r lost precision" % (lang, res[0].get("value", {}).get("version")))
            first = (res[1].get("value", {}).get("results") or [{}])[0]
            require(first.get("score") == score and first.get("doc_version") == big, "%s: score or doc_version lost precision" % lang)
            require(res[2].get("value", {}).get("units") == units, "%s: usage units lost precision" % lang)
            orders = [r.get("value", {}).get("order") for r in res[3:]]
            require(orders == [1, -1, 0], "%s: compare_versions returned %s" % (lang, orders))
            per_lang[lang] = [public(r) for r in res]
        require(per_lang["python"] == per_lang["typescript"] == per_lang["go"], "SDKs disagree on 64-bit values")
        return {"values": 3 + len(units)}
    finally:
        server.shutdown()


def offset_cases(seed, count=40):
    rng = random.Random(seed)
    pieces = list(workload.UNICODE_WORDS) + ["plain", "ascii", "text", "a", "Z9", "é", "한글", "\U0001F680x"]
    cases = []
    for _ in range(count):
        text = " ".join(rng.choice(pieces) for _ in range(rng.randrange(3, 12)))
        data = text.encode("utf-8")
        boundaries = [i for i in range(len(data) + 1) if i == len(data) or (data[i] & 0xC0) != 0x80]
        inside = [i for i in range(len(data)) if (data[i] & 0xC0) == 0x80]
        start, end = sorted(rng.sample(boundaries, 2)) if len(boundaries) > 1 else (0, 0)
        cases.append((text, start, end, data[start:end].decode("utf-8")))
        if inside:
            cut = rng.choice(inside)
            cases.append((text, min(cut, len(data)), len(data), None))
        cases.append((text, end, start, None) if start != end else (text, 0, len(data) + 1, None))
    return cases


def citation_offsets(rt, seed):
    server = ss.Recorder().start()
    try:
        cases = offset_cases(seed)
        ops = [("citation_text", {"text": text, "start": start, "end": end}) for text, start, end, _ in cases]
        per_lang = {}
        for lang in LANGS:
            res, _ = run(rt, server, lang, [], config(server, seed), ops)
            for (text, start, end, expected), reply in zip(cases, res):
                if expected is None:
                    require(reply.get("result") == "error" and reply.get("kind") == "invalid_offsets",
                            "%s: offsets [%d, %d) accepted for %r" % (lang, start, end, text))
                else:
                    require(reply.get("value", {}).get("text") == expected,
                            "%s: citation_text(%d, %d) returned %r, expected %r" % (lang, start, end, reply.get("value", {}).get("text"), expected))
            per_lang[lang] = [public(r) for r in res]
        require(per_lang["python"] == per_lang["typescript"] == per_lang["go"], "SDKs disagree on citation offsets")
        return {"cases": len(cases)}
    finally:
        server.shutdown()


def sse_script(seed, truncated=False, view=None):
    rng = random.Random(seed)
    newline = b"\r\n" if seed % 2 else b"\n"
    tokens = ["The", " answer", "", " is", " café", " 東", "京", " \U0001F680", " [1]", "."]
    meta = {"template_version": "rag-v1", "model": "sim-3b-v1", "embedding_model": "hng-128-v1", "index_generation": "g1",
            "citations": [{"n": 1, "collection": "kb", "doc_id": "d-01-000001", "doc_version": "114580000000065537",
                           "chunk_id": "d-01-000001~114580000000065537~0", "start": 0, "end": 11}],
            "retrieval": {"partial": False, "missing_shards": [], "results": [{k: v for k, v in RESULT.items() if k != "text"}]}}
    if view is not None:
        meta["view"] = view
    events = [("meta", meta)] + [("token", {"index": i, "text": t}) for i, t in enumerate(tokens)]
    usage = {"prompt_tokens": 120, "completion_tokens": len(tokens)}
    if not truncated:
        events.append(("done", {"finish_reason": "length", "usage": usage}))
    raw = b"".join(b"event: " + name.encode() + newline + b"data: " + json.dumps(data, ensure_ascii=False).encode("utf-8")
                   + newline + newline for name, data in events)
    cuts = sorted(set(rng.sample(range(1, len(raw)), min(25, len(raw) - 1))))
    fragments = [raw[a:b] for a, b in zip([0] + cuts, cuts + [len(raw)])]
    expected = {"answer": "".join(tokens), "finish_reason": "length", "template_version": "rag-v1",
                "citations": meta["citations"], "usage": usage, "token_events": tokens}
    if view is not None:
        expected["view"] = view
    return fragments, expected


def streaming(rt, seed):
    server = ss.Recorder().start()
    try:
        fragments, expected = sse_script(seed)
        broken, _ = sse_script(seed + 1, truncated=True)
        ops = [("answer", {"question": "q", "stream": True}), ("answer", {"question": "q", "stream": True})]
        per_lang = {}
        for lang in LANGS:
            res, log = run(rt, server, lang, [ss.stream(fragments), ss.stream(broken)], config(server, seed), ops)
            value = res[0].get("value") or {}
            for key, wanted in expected.items():
                require(value.get(key) == wanted, "%s: streamed %s is %r, expected %r" % (lang, key, value.get(key), wanted))
            require(res[1].get("kind") == "stream_error" and res[1].get("attempts") == 1 and len(log) == 2,
                    "%s: a stream failing after 200 must end with stream_error and no retry" % lang)
            per_lang[lang] = [public(r) for r in res]
        require(per_lang["python"] == per_lang["typescript"] == per_lang["go"], "SDKs disagree on streamed answers")
        token = "v" + str(seed).zfill(32)
        split, pinned = sse_script(seed + 2, view=token)
        ops = [("retrieve", {"query":"a", "view":"new"}),
               ("answer", {"question":"b", "stream":True, "view":token}),
               ("retrieve", {"query":"c"})]
        for lang in LANGS:
            script = [ss.reply(200, dict(RETRIEVE_OK, view=token), {"X-Quarry-View":token}),
                      ss.stream(split, {"X-Quarry-View":token}), ss.reply(200, RETRIEVE_OK)]
            res, log = run(rt, server, lang, script, config(server, seed), ops)
            require(len(log) == 3 and [json.loads(x["body"]).get("view") for x in log] == ["new",token,None],
                    "%s: view dropped or implicitly propagated" % lang)
            require(res[0].get("value", {}).get("view") == token and
                    all(res[1].get("value", {}).get(k) == v for k,v in pinned.items()) and
                    "view" not in res[2].get("value", {"view":None}), "%s: SDK view mismatch" % lang)
        return {"fragments": len(fragments), "view_roundtrips":len(LANGS)}
    finally:
        server.shutdown()
