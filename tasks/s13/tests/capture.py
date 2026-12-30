"""Independent ingress tap and open-loop SDK adapters for one Halyard trial."""
from collections import defaultdict
import base64
import gzip
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import queue
import subprocess
import sys
import threading
import time
from urllib.parse import urlsplit


def b64(data):
    return base64.b64encode(data).decode()


def exchange(url, method="GET", body=None, headers=None, timeout=10):
    """One HTTP request. Status 0 means that no complete answer arrived in time."""
    address = urlsplit(url)
    connection = HTTPConnection(address.netloc, timeout=timeout)
    payload = body if body is None or isinstance(body, bytes) else json.dumps(body, ensure_ascii=False).encode()
    full_headers = {"Content-Type": "application/json", **(headers or {})}
    try:
        connection.request(method, address.path + ("?" + address.query if address.query else ""), payload, full_headers)
        response = connection.getresponse()
        return response.status, {k.lower(): v for k, v in response.getheaders()}, response.read()
    except (HTTPException, OSError, UnicodeError):
        return 0, {}, b""
    finally:
        connection.close()


def document(raw):
    """A JSON object or list from the submission, or None."""
    try:
        result = json.loads(raw)
        # The sealed evidence cannot hold NaN, infinities or lone surrogates.
        json.dumps(result, ensure_ascii=False, allow_nan=False).encode()
    except (ValueError, RecursionError):
        return None
    return result if isinstance(result, (dict, list)) else None


def mapping(raw):
    result = document(raw)
    return result if isinstance(result, dict) else None


def auth(token):
    return {"Authorization": "Bearer " + token}


def clock_pair():
    """Wall time, monotonic time and the spread of the reads, in ns. A preempted read has a wide spread."""
    pairs = []
    for _ in range(50):
        wall1 = time.time_ns()
        monotonic = time.monotonic_ns()
        wall2 = time.time_ns()
        pairs.append((wall2 - wall1, (wall1 + wall2) // 2, monotonic))
    spread, wall, monotonic = min(pairs)
    return wall, monotonic, spread


class Clock:
    def __init__(self, prepare_seconds=20):
        wall, monotonic, spread = clock_pair()
        self.wall_offset_ns = wall - monotonic
        self.uncertainty_ms = spread / 2e6
        self.epoch_ms = round(wall / 1e6) + prepare_seconds * 1000

    def error_ms(self):
        wall, monotonic, _ = clock_pair()
        return max(self.uncertainty_ms, abs(wall - monotonic - self.wall_offset_ns) / 1e6)

    def now(self):
        return self.device(time.monotonic_ns())

    def device(self, mono_ns):
        return (int(mono_ns) + self.wall_offset_ns - self.epoch_ms * 1_000_000) / 1e6

    def unix(self, epoch_ms):
        return epoch_ms - self.epoch_ms

    def wait(self, at_ms):
        time.sleep(max(0, (at_ms - self.now()) / 1000))


class IngressServer(ThreadingHTTPServer):
    request_queue_size = 128


class Proxy:
    def __init__(self, upstream, clock, rows):
        self.upstream, self.clock, self.rows = upstream, clock, rows
        self.attempts = defaultdict(int)
        self.begun, self.ended = set(), set()  # Calls that have received a part of a body, and calls with an ended attempt.
        self.lock = threading.Lock()
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(self):
                owner.forward(self)

        self.server = IngressServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        self.worker = threading.Thread(target=self.server.serve_forever, daemon=True)

    def start(self):
        self.worker.start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.worker.join()

    def forward(self, handler):
        raw = handler.rfile.read(int(handler.headers["Content-Length"]))
        headers = {k.lower(): v for k, v in handler.headers.items()}
        ident = headers["x-idd-request-id"]
        with self.lock:
            self.attempts[ident] += 1
            attempt = self.attempts[ident]
        address = urlsplit(self.upstream)
        connection = HTTPConnection(address.netloc, timeout=35)
        excluded = {"host", "connection", "transfer-encoding", "keep-alive"}
        upstream_headers = {k: v for k, v in headers.items() if k not in excluded}
        chunks, response_headers, status, first = [], {}, 0, None
        sent = self.clock.now()
        try:
            connection.request("POST", handler.path, body=raw, headers=upstream_headers)
            response = connection.getresponse()
            status = response.status
            response_headers = {k.lower(): v for k, v in response.getheaders()}
            first = self.clock.now()
            handler.send_response_only(status)
            for name, value in response_headers.items():
                if name not in excluded:
                    handler.send_header(name, value)
            handler.end_headers()
            while chunk := response.read1(65536):
                handler.wfile.write(chunk)
                handler.wfile.flush()
                chunks.append(chunk)
                self.begun.add(ident)
        except (HTTPException, OSError):
            pass
        finally:
            connection.close()
            self.rows.append(dict(id=f"{ident}/{attempt}", call_id=ident, attempt=attempt, sent_ms=sent,
                                  first_byte_ms=first, ended_ms=self.clock.now(), status=status,
                                  request_headers=headers, request_body_b64=b64(raw), response_headers=response_headers,
                                  body_gzip_b64=b64(gzip.compress(b"".join(chunks), mtime=0))))
            self.ended.add(ident)


class Adapter:
    """One sdk-load process. Calls it does not answer keep sdk_result None and count as failed calls."""
    DRAIN_S = 45

    def __init__(self, language, config, clock, directory):
        self.clock = clock
        self.pending = {}
        self.problems = []
        self.malformed = 0
        self.process = None
        self.connected = threading.Event()
        self.outbox = queue.Queue()
        self.log = (directory / "sdk.stderr").open("wb")
        self.frames = (directory / "frames.jsonl").open("wb")
        binary = f"/app/.halyard-build/sdk/{language}/sdk-load"
        sys.path.insert(0, "/opt/cb-runner")
        from cb_sandbox import Processes

        try:
            self.process = Processes(65534).Popen([binary], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                                   stderr=self.log, cwd="/app")
        except OSError as error:
            self.problems.append(f"sdk-load did not start: {error}")
            return
        self.workers = [threading.Thread(target=target, daemon=True) for target in (self.read, self.write)]
        for worker in self.workers:
            worker.start()
        self.outbox.put({"cmd": "connect", "config": config})

    def write(self):
        # A process that stops reading must not hold up the open-loop schedule of the other adapters.
        try:
            while (value := self.outbox.get()) is not None:
                # Node readline treats U+2028 and U+2029 as delimiters. Escape them in the pipe frame.
                self.process.stdin.write(json.dumps(value, ensure_ascii=True).encode() + b"\n")
                self.process.stdin.flush()
            self.process.stdin.close()
        except OSError:
            pass  # The process has ended. Its calls stay unanswered.

    def read(self):
        for raw in self.process.stdout:
            at = self.clock.now()
            self.frames.write(raw)
            self.frames.flush()
            frame = mapping(raw) or {}
            if frame.get("result") == "connected":
                self.connected.set()
                continue
            if frame.get("result") == "drained":
                continue
            ident = frame.get("id")
            row = self.pending.pop(ident, None) if isinstance(ident, str) else None
            if row is None or not isinstance(frame.get("sdk_result"), dict):
                self.malformed += 1
                continue
            row["sdk_result"] = json.dumps(frame["sdk_result"], ensure_ascii=False, separators=(",", ":"))
            row["finished_ms"] = at

    def submit(self, row):
        body = row["body"]
        args = {k: body[k] for k in ("model", "messages", "max_tokens", "temperature", "top_p", "stream", "stop")
                if k in body}
        args.update(seed=str(body["seed"]), include_usage=body.get("stream_options", {}).get("include_usage", False),
                    idempotency_key=row["key"], request_id=row["request_id"], session=row["session"])
        self.pending[row["id"]] = row
        row["started_ms"] = row["finished_ms"] = self.clock.now()
        self.outbox.put(dict(cmd="submit", id=row["id"], args=args,
                             at_epoch_ms=self.clock.epoch_ms + row["scheduled_ms"],
                             abort_after_events=row["abort_after_events"]))

    def finish(self):
        """End the process. Returns what it did against the load adapter protocol, or None."""
        if self.process is not None:
            self.outbox.put({"cmd": "drain"})
            self.outbox.put(None)
            try:
                if code := self.process.wait(timeout=self.DRAIN_S):
                    self.problems.append(f"sdk-load exited with status {code}")
            except subprocess.TimeoutExpired:
                self.problems.append("sdk-load did not exit after drain")
                self.process.proxy.kill()  # The process service then kills the participant's group.
                self.process.wait()
            for worker in self.workers:
                worker.join(timeout=3)
            if not self.connected.is_set():
                self.problems.append("sdk-load did not answer connect")
        lost = list(self.pending.values())
        for row in lost:
            row["finished_ms"] = self.clock.now()
        if lost:
            self.problems.append(f"{len(lost)} calls without a result line")
        if self.malformed:
            self.problems.append(f"{self.malformed} malformed or unexpected result lines")
        self.frames.close()
        self.log.close()
        return "; ".join(self.problems) or None
