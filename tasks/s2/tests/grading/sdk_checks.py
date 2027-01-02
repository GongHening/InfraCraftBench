"""Executable black-box SDK matrix. This module does not inspect SDK source text."""
import base64
import json
import math
import os
from pathlib import Path
import select
import socket
import struct
import subprocess
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

IDS = tuple("S2-SDK-00" + str(i) for i in range(1, 6))
CASES = ("normal", "retry", "retry-after", "deadline", "ambiguous", "reset", "timeout", "partial", "cut", "sse", "large",
         "status-400", "status-401", "status-403", "status-404", "status-409", "status-413", "status-429", "status-500",
         "definite-409", "definite-429", "definite-500", "budget")
# A busy host must still answer an ordinary call within the short timeout. The server stalls well beyond it.
SHORT_MS, STALL_S = 500, 1.5
RETRIED = ("retry", "retry-after", "definite-409", "definite-429", "definite-500")
JITTER_CASES = ("retry", "retry-after")
DRAWS = 3


def depends(identifier, case):
    """Whether a case that could not be observed leaves this check without a verdict."""
    if identifier == "S2-SDK-001":
        return case in ("retry", "retry-after", "deadline")
    return case == "budget" if identifier == "S2-SDK-002" else True


def invalid_json_constant(value):
    raise ValueError("nonfinite SDK JSON number: " + value)


def xorshift(seed):
    value = seed
    value ^= (value << 13) & 0xffffffff
    value ^= value >> 17
    value ^= (value << 5) & 0xffffffff
    return value & 0xffffffff


def completion(large=False):
    n = 9007199254740993 if large else 1
    return dict(id="mock", object="chat.completion", model="sim-7b-v1", created=1,
                choices=[dict(index=0, message=dict(role="assistant", content="雪"), finish_reason="stop")],
                usage=dict(prompt_tokens=n, completion_tokens=1, total_tokens=n+1))


def sse(partial=False):
    common = dict(id="mock", object="chat.completion.chunk", created=1, model="sim-7b-v1")
    events = [dict(common, choices=[dict(index=0, delta=dict(role="assistant"), finish_reason=None)]),
              dict(common, choices=[dict(index=0, delta=dict(content="雪"), finish_reason=None)])]
    if not partial:
        events += [dict(common, choices=[dict(index=0, delta={}, finish_reason="stop")]),
                   dict(common, choices=[], usage=dict(prompt_tokens=1, completion_tokens=1, total_tokens=2))]
    raw = b"".join(b"data: " + json.dumps(e, ensure_ascii=False).encode() + b"\n\n" for e in events)
    return raw if partial else raw + b"data: [DONE]\n\n"


class Mock(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def do_GET(self):
        # Recorded before the reply: the check reads the list as soon as the SDK has returned.
        self.server.usage_calls.append(dict(path=self.path, authorization=self.headers.get("Authorization")))
        row = dict(model="sim-7b-v1", requests=9007199254740993, prompt_tokens=9007199254740993,
                   completion_tokens=1, total_tokens=9007199254740994)
        raw = json.dumps(dict(object="billing.usage", data=[row])).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        body = json.loads(raw)
        request_id = self.headers.get("X-IDD-Request-Id", "")
        with self.server.lock:
            nth = sum(r["request_id"] == request_id for r in self.server.observed)
            event = dict(request_id=request_id, started_ms=time.monotonic()*1000,
                         epoch_ms=time.time()*1000, headers={k.lower():v for k,v in self.headers.items()},
                         body=body, raw=base64.b64encode(raw).decode(), replied_ms=None)
            self.server.observed.append(event)
        mode = "normal" if request_id.startswith("prime-") else self.server.mode
        status, definite, retry_after = 200, False, None
        if mode == "budget" or mode in ("retry", "retry-after", "deadline") and nth == 0:
            status, definite = 503, True
            if mode == "deadline":
                retry_after = 2
            elif mode == "retry-after" and request_id == "op-0":
                retry_after = 1
        elif mode == "ambiguous":
            status = 503
        elif mode.startswith("status-"):
            status = int(mode.split("-")[1])
        elif mode.startswith("definite-") and nth == 0:
            status, definite = int(mode.split("-")[1]), True
        if mode == "reset":
            self.close_connection = True
            return
        if mode == "timeout":
            time.sleep(STALL_S)
        data = sse(mode != "sse") if mode in ("sse", "partial", "cut") else json.dumps(
            completion(mode == "large") if status == 200 else {"error": {"type": "varied_type", "message": "scripted"}}).encode()
        # Taken before the reply leaves, so that a delay of this thread cannot shorten a measured wait.
        event["replied_ms"] = time.monotonic()*1000
        try:
            self.send_response(status)
            if definite:
                self.send_header("X-IDD-Definite", "true")
            if retry_after:
                self.send_header("Retry-After", str(retry_after))
            if mode in ("sse", "partial", "cut"):
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Connection", "close")
            else:
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            if mode == "sse":
                cut = data.index("雪".encode())+1
                self.wfile.write(data[:cut]); self.wfile.flush(); time.sleep(0.01)
                self.wfile.write(data[cut:])
            else:
                self.wfile.write(data)
            self.wfile.flush()
            if mode == "partial":
                time.sleep(STALL_S)
            if mode in ("sse", "partial", "cut"):
                self.close_connection = True
        except (BrokenPipeError, ConnectionResetError):
            pass


class Driver:
    def __init__(self, executable, cwd, env, log):
        self.log = log.open("wb")
        self.proc = subprocess.Popen([str(executable)], cwd=cwd, env=env, stdin=subprocess.PIPE,
                                     stdout=subprocess.PIPE, stderr=self.log, start_new_session=True)

    def exact(self, n, timeout=15):
        data, deadline = b"", time.monotonic()+timeout
        while len(data) < n:
            remaining = deadline-time.monotonic()
            if remaining <= 0 or not select.select([self.proc.stdout], [], [], remaining)[0]:
                raise TimeoutError("sdk-testee frame deadline")
            block = os.read(self.proc.stdout.fileno(), n-len(data))
            if not block:
                raise EOFError("sdk-testee exited without frame")
            data += block
        return data

    def call(self, command, timeout=15):
        data = json.dumps(command).encode()
        self.proc.stdin.write(struct.pack("!I", len(data))+data)
        self.proc.stdin.flush()
        length, = struct.unpack("!I", self.exact(4, timeout))
        if length > 1048576:
            raise ValueError("oversized SDK output frame")
        value = json.loads(self.exact(length), parse_constant=invalid_json_constant)
        if not isinstance(value, dict):
            raise ValueError("SDK output frame must be an object")
        return value

    def close(self):
        if self.proc.poll() is None:
            import signal
            os.killpg(self.proc.pid, signal.SIGKILL)
        try:
            self.proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            pass  # tests/execute removes the container
        self.proc.stdout.close()
        try:
            self.proc.stdin.close()
        except OSError:
            pass  # an unread command of a dead process
        self.log.close()


def run(source, out, env, seed):
    result = {i: dict(status="PASS", detail=[]) for i in IDS}
    observed = []
    waits, deadline_replies = [], []
    def check(identifier, predicate, detail):
        result[identifier]["detail"].append(detail)
        if not predicate:
            result[identifier]["status"] = "FAIL"
    languages = {}
    for lang in ("python", "typescript"):
        summaries = []
        for case in CASES:
            server = ThreadingHTTPServer(("127.0.0.1", 0), Mock)
            server.daemon_threads = True
            server.mode, server.observed, server.usage_calls, server.lock = case, [], [], threading.Lock()
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            driver = None
            operations = []
            try:
                driver = Driver(source / ".idd-build/sdk" / lang / "sdk-testee", source, env, out / f"{lang}-{case}.log")
                # The first answer includes the start of the container.
                hello = driver.call(dict(cmd="hello"), timeout=60)
                check("S2-SDK-005", hello.get("lang") == lang and "billing_usage" in hello.get("optional_features", []) and bool(hello.get("sdk_version")), [lang, case, "hello", hello])
                url = f"http://127.0.0.1:{server.server_port}"
                # The first case leaves the timeout to the SDK, whose default is 10000 ms.
                timeout = SHORT_MS if case in ("timeout", "partial", "deadline") else 10000 if case == "normal" else 4000
                config = dict(base_url=url, billing_url=url, api_key="sdk-key", max_retries=7, timeout_ms=timeout,
                              backoff_base_ms=0 if case == "budget" else 800, backoff_max_ms=0 if case == "budget" else 1600, jitter_seed=seed)
                if case == "retry-after":
                    # The first hint dominates. Further draws on this client exercise the smaller cap.
                    config.update(backoff_base_ms=600, backoff_max_ms=300)
                if case == "normal":
                    del config["timeout_ms"]
                assert driver.call(dict(cmd="connect", config=config)).get("result") == "ok"
                args = dict(model="sim-7b-v1", messages=[dict(role="user", content="sample")], seed="9223372036854775807", max_tokens=1)
                count = 100 if case == "budget" else DRAWS if case in JITTER_CASES else 1
                if case != "budget":
                    for i in range(9 * count):
                        start = time.monotonic()*1000
                        value = driver.call(dict(cmd="op", id=i, op="chat", args=dict(args, request_id=f"prime-{i}")))
                        operations.append(dict(id=f"prime-{i}", started_ms=start, result=value))
                        check("S2-SDK-005", value.get("result") == "ok" and value.get("attempts") == 1, [lang, case, "prime", i])
                outputs = []
                state = seed
                for i in range(count):
                    identity = f"op-{i}"
                    call_args = dict(args, request_id=identity)
                    if case in ("sse", "partial", "cut"):
                        call_args.update(stream=True, include_usage=True)
                    if case == "normal":
                        call_args.update(idempotency_key="caller:key", traffic_class="batch")
                    start, epoch = time.monotonic()*1000, time.time()*1000
                    value = driver.call(dict(cmd="op", id=100+i, op="chat", args=call_args))
                    elapsed = time.monotonic()*1000-start
                    # One second covers the framed pipe and the scheduling of the SDK process.
                    check("S2-SDK-003", elapsed <= timeout+1000, [lang, case, "total-timeout", i, elapsed])
                    outputs.append(value)
                    operations.append(dict(id=identity, started_ms=start, epoch_ms=epoch, result=value))
                    sends = [e for e in server.observed if e["request_id"] == identity]
                    if case in JITTER_CASES:
                        state = xorshift(state)
                        width = min(config["backoff_base_ms"], config["backoff_max_ms"])
                        hint = 1000 if case == "retry-after" and i == 0 else 0
                        expected = max(hint, width * state / 2**32)
                        actual = sends[1]["started_ms"]-sends[0]["replied_ms"] if len(sends) == 2 and sends[0]["replied_ms"] is not None else -1
                        check("S2-SDK-001", actual >= max(0, expected-5), [lang, case, "wait", i, expected, actual])
                        if actual >= 0:
                            waits.append(actual)
                        check("S2-SDK-005", value.get("result") == "ok" and len(sends) == 2 and value.get("value", {}).get("text") == "雪",
                              [lang, case, "success", i, value])
                    check("S2-SDK-005", value.get("attempts") == len(sends) and 1 <= len(sends) <= 2, [lang, case, "actual-attempts", i, len(sends)])
                    keys = [e["headers"].get("idempotency-key", "") for e in sends]
                    try:
                        valid_key = keys == ["caller:key"] if case == "normal" else bool(keys) and uuid.UUID(keys[0]).version == 4 and str(uuid.UUID(keys[0])) == keys[0]
                    except (ValueError, IndexError):
                        valid_key = False
                    deadlines = [e["headers"].get("x-idd-deadline-ms", "") for e in sends]
                    try:
                        deadline_ok = (len(set(deadlines)) == 1 and epoch+timeout-5 <= int(deadlines[0])
                                       <= sends[0]["epoch_ms"]+timeout+5)
                    except (ValueError, IndexError):
                        deadline_ok = False
                    check("S2-SDK-003", valid_key and len(set(keys)) == 1 and deadline_ok and all(e["body"].get("seed") == 9223372036854775807 for e in sends), [lang, case, "identity/deadline", i, keys, deadlines])
                    check("S2-SDK-003", all(e["body"] == sends[0]["body"] for e in sends) and all(e["headers"].get("authorization") == "Bearer sdk-key" for e in sends), [lang, case, "wire-values", i])
                    check("S2-SDK-003", all(e["headers"].get("x-idd-retry-remaining") in ("0", "1") for e in sends)
                          and (case != "normal" or sends[0]["headers"].get("x-idd-class") == "batch"), [lang, case, "class/retry-remaining", i])
                sends = [e for e in server.observed if e["request_id"] == "op-0"]
                value = outputs[0]
                expected_code = {"ambiguous":"overloaded", "reset":"connection", "timeout":"timeout", "partial":"timeout", "cut":"stream_error", "deadline":"overloaded",
                                 "status-400":"invalid_request", "status-401":"authentication", "status-403":"permission", "status-404":"not_found", "status-409":"conflict", "status-413":"payload_too_large", "status-429":"rate_limited", "status-500":"internal"}.get(case)
                if expected_code:
                    check("S2-SDK-005", value.get("result") == "error" and value.get("code") == expected_code and len(sends) == 1 and value.get("retryable") == (case == "deadline"), [lang, case, "terminal", value])
                elif case != "budget" and case not in JITTER_CASES:
                    expected_attempts = 2 if case in RETRIED else 1
                    check("S2-SDK-005", value.get("result") == "ok" and len(sends) == expected_attempts and value.get("value", {}).get("text") == "雪", [lang, case, "success", value])
                    if case == "large":
                        check("S2-SDK-005", value.get("value", {}).get("usage", {}).get("prompt_tokens") == "9007199254740993", [lang, case, "int64"])
                if case == "deadline":
                    # Retry-After is 2 s here. An SDK that waits before it gives up exceeds this limit.
                    check("S2-SDK-001", len(sends) == 1 and elapsed <= timeout+1000, [lang, case, "total-deadline", elapsed])
                    deadline_replies.append(elapsed)
                if case == "budget":
                    refused = [o for o in outputs if o.get("result") != "error" or o.get("code") != "overloaded" or o.get("retryable") is not True]
                    check("S2-SDK-005", not refused, [lang, case, "definite-refusals", refused[:3]])
                    first_keys = [next((e["headers"].get("idempotency-key", "") for e in server.observed if e["request_id"] == op["id"]), "") for op in operations]
                    check("S2-SDK-003", len(set(first_keys)) == len(operations), [lang, case, "distinct-logical-keys"])
                    events = [(o["started_ms"], "start") for o in operations]
                    for op in operations:
                        matching = [e for e in server.observed if e["request_id"] == op["id"]]
                        events += [(e["started_ms"], "retry") for e in matching[1:]]
                    for at, kind in events:
                        n = sum(kind2 == "start" and at-60000 < t <= at for t,kind2 in events)
                        r = sum(kind2 == "retry" and at-60000 < t <= at for t,kind2 in events)
                        check("S2-SDK-002", r <= n//10, [lang, case, "window", at, n, r])
                report = driver.call(dict(cmd="op", id=1000, op="usage", args=dict(tenant="bench", **{"from":1,"to":2})))
                check("S2-SDK-005", report.get("result") == "ok" and report.get("value", [{}])[0].get("requests") == "9007199254740993" and len(server.usage_calls) == 1, [lang, case, "billing-usage", report])
                closed = driver.call(dict(cmd="close"))
                check("S2-SDK-005", closed.get("result") == "ok", [lang, case, "close", closed])
                summaries.append([case, [{k:v for k,v in row.items() if k != "id" and k != "value"} | ({"value":{k:v for k,v in row["value"].items() if k != "idempotency_key"}} if "value" in row else {}) for row in outputs]])
                observed.append(dict(seed=seed, lang=lang, case=case, operations=operations, wire=server.observed, usage=server.usage_calls))
            except TimeoutError as error:
                # An evaluator watchdog cannot establish a behavioral failure.
                # Keep any already observed counterexample, and go on with the next case.
                for identifier in IDS:
                    if depends(identifier, case):
                        if result[identifier]["status"] != "FAIL":
                            result[identifier]["status"] = "INCONCLUSIVE"
                        result[identifier]["detail"].append([lang, case, "watchdog", str(error)])
            except (AssertionError, OSError, ValueError, KeyError, IndexError, TypeError, AttributeError, EOFError, subprocess.SubprocessError) as error:
                for identifier in IDS:
                    if depends(identifier, case):
                        check(identifier, False, [lang, case, "driver-or-behavior-error", str(error)])
            finally:
                if driver:
                    driver.close()
                server.shutdown(); server.server_close(); thread.join(timeout=2)
        languages[lang] = summaries
    if result["S2-SDK-004"]["status"] == "PASS":
        check("S2-SDK-004", len(languages["python"]) == len(CASES) and languages["python"] == languages["typescript"], ["cross-language-results", languages])
    if len(waits) == 2 * len(JITTER_CASES) * DRAWS and len(deadline_replies) == 2:
        result["S2-SDK-001"]["metrics"] = dict(sdk_wait_ms=sum(waits)/len(waits),
                                               sdk_deadline_reply_ms=max(deadline_replies))
    (out / "observations.json").write_text(json.dumps(observed, indent=2, allow_nan=False)+"\n")
    return result
