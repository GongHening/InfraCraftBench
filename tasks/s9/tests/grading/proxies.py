"""Evaluator-owned HTTP proxies (origin egress, peer fabric) and webhook collector.

Every byte a node receives in a local run crosses one of these proxies, so the
evaluator counts bytes, requests, failures and digests independently of the
submission. Faults (503, stalls, corruption, throttling) are injected here.
"""
import hashlib
import http.client
import json
import re
import select
import socket
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HOP = {"connection", "keep-alive", "proxy-connection", "transfer-encoding", "te", "trailer", "upgrade", "host",
       "content-length"}
CHUNK_PATH = re.compile(r"^/v1/chunks/([0-9a-f]{64})$")
BIN = 0.01  # seconds per byte-accounting bin


class TokenBucket:
    def __init__(self, rate):
        self.rate = float(rate)
        self.lock = threading.Lock()
        self.next_free = time.monotonic()

    def take(self, n):
        with self.lock:
            now = time.monotonic()
            start = max(now, self.next_free)
            self.next_free = start + n / self.rate
            wait = self.next_free - now - 0.05  # allow 50 ms of burst
        if wait > 0:
            time.sleep(wait)


class Faults:
    """Mutable fault policy, changed by scenario drivers while a run is live."""

    def __init__(self, seed=0):
        self.lock = threading.Lock()
        self.seed = seed
        self.first_attempt_503 = None   # (t_start, t_end) on the run clock, or None
        self.stall_ordinals = set()     # origin chunk request ordinals to stall
        self.stall_seconds = 20.0
        self.corrupt_dst = None         # fabric destination node whose bodies get one flipped byte
        self.corrupt_src = None         # node for which only the first peer that serves it is corrupt
        self.corrupt_peer = None        # that peer, once it has served a chunk
        self.dst_buckets = {}           # fabric destination -> TokenBucket (serving rate)
        self.src_buckets = {}           # source node -> TokenBucket (ingress over both proxies)
        self.origin_chunk_count = 0

    def throttle_dst(self, node, rate):
        with self.lock:
            self.dst_buckets[node] = TokenBucket(rate)

    def throttle_src(self, node, rate):
        with self.lock:
            self.src_buckets[node] = TokenBucket(rate)

    def clear_throttles(self):
        with self.lock:
            self.dst_buckets, self.src_buckets = {}, {}

    def corrupts(self, src, dst):
        """Whether the chunk that `dst` is about to send to `src` gets one flipped byte."""
        with self.lock:
            if src == self.corrupt_src and self.corrupt_peer is None:
                self.corrupt_peer = dst
            return dst == self.corrupt_dst or (src == self.corrupt_src and dst == self.corrupt_peer)

    def decide(self, role, digest, attempt, now, *, path=None, method=None):
        if digest is None:
            return None
        with self.lock:
            if role == "egress":
                self.origin_chunk_count += 1
                ordinal = self.origin_chunk_count
                if ordinal in self.stall_ordinals:
                    return "stall"
            window = self.first_attempt_503
        if window and window[0] <= now < window[1] and attempt == 1:
            return "503"
        return None

    def stall_after(self, total):
        return min(total // 2, 1 << 20)

    def stall_disconnect(self):
        return True

    def wait(self, src, dst, n):
        bucket_dst = self.dst_buckets.get(dst)
        bucket_src = self.src_buckets.get(src)
        if bucket_dst is not None:
            bucket_dst.take(n)
        if bucket_src is not None:
            bucket_src.take(n)


class Recorder:
    def __init__(self, clock):
        self.clock = clock
        self.lock = threading.Lock()
        self.records = []
        self.bins = {}          # (src, dst) -> {bin index: bytes}
        self.writes = []        # exact times for windows that cut through a response or a bin
        self.attempts = {}      # (src, dst, path) -> attempts so far
        self.sequence = 0

    def next_attempt(self, key):
        with self.lock:
            self.attempts[key] = self.attempts.get(key, 0) + 1
            self.sequence += 1
            return self.attempts[key], self.sequence

    def add_bytes(self, src, dst, t, n):
        with self.lock:
            series = self.bins.setdefault((src, dst), {})
            index = int(t / BIN)
            series[index] = series.get(index, 0) + n
            self.writes.append((t, dst, n))

    def byte_window(self, start, end):
        """Response bytes forwarded in the interval, including still-open requests."""
        with self.lock:
            through = self.clock.now()
            by_server = {}
            for t, dst, count in self.writes:
                if start <= t <= end:
                    by_server[dst] = by_server.get(dst, 0) + count
            return dict(start=start, end=end, through=through, by_server=by_server)

    def add(self, record):
        with self.lock:
            self.records.append(record)

    def snapshot(self):
        with self.lock:
            return [dict(r) for r in self.records], {"{}>{}".format(*k): dict(v) for k, v in self.bins.items()}


class Proxy:
    """Shared state of one proxy role. One listener per source identity."""

    def __init__(self, role, clock, upstreams, faults):
        self.role = role                # "egress" or "fabric"
        self.clock = clock
        self.upstreams = upstreams      # {"origin": (host, port)} or {node: (host, port)}
        self.faults = faults
        self.recorder = Recorder(clock)
        self.servers = []

    def listen(self, src):
        server = ThreadingHTTPServer(("127.0.0.1", 0), ProxyHandler)
        server.daemon_threads = True
        server.proxy, server.src = self, src
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.2}, daemon=True)
        thread.start()
        self.servers.append(server)
        return server.server_address[1]

    def close(self):
        for server in self.servers:
            server.shutdown()
            server.server_close()


def client_closed(connection, timeout=0):
    try:
        readable, _, _ = select.select([connection], [], [], timeout)
        if not readable:
            return False
        if connection.recv(1, socket.MSG_PEEK) == b"":
            return True
        time.sleep(timeout)  # the next request is already readable
        return False
    except OSError:
        return True


def watch_disconnect(connection, clock, record, deadline):
    """Bound a client's close while the proxy independently drains the stalled upstream."""
    lower = record["t_last"]
    while (left := deadline - time.monotonic()) > 0:
        checked = clock.now()
        if client_closed(connection, min(.005, left)):
            record.update(client_abort_not_before=lower, client_abort_t=clock.now())
            return
        lower = checked


class ProxyHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    timeout = 120

    def log_message(self, *args):
        pass

    def do_GET(self):
        self.forward("GET")

    def do_HEAD(self):
        self.forward("HEAD")

    def do_POST(self):
        self.forward("POST")

    def do_PUT(self):
        self.forward("PUT")

    def do_DELETE(self):
        self.forward("DELETE")

    def reply(self, status, code):
        body = json.dumps({"code": code, "message": "evaluator proxy"}).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def forward(self, method):
        proxy, src = self.server.proxy, self.server.src
        t0 = proxy.clock.now()
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        if proxy.role == "fabric":
            parts = self.path.split("/", 2)
            dst = parts[1] if len(parts) > 1 else ""
            rest = "/" + (parts[2] if len(parts) > 2 else "")
        else:
            dst, rest = "origin", self.path
        match = CHUNK_PATH.match(rest.split("?", 1)[0])
        digest = match.group(1) if match else None
        attempt, sequence = proxy.recorder.next_attempt((src, dst, rest))
        record = {"seq": sequence, "src": src, "dst": dst, "method": method, "path": rest, "digest": digest,
                  "attempt": attempt, "t0": t0, "t_first": None, "t_last": None, "t1": None, "status": None,
                  "length": None, "body_bytes": 0, "upstream_body_bytes": 0, "body_sha256": None, "complete": False, "aborted": False,
                  "client_abort_t": None, "injected": None, "corrupted": False,
                  "node_header": self.headers.get("X-Bramble-Node"), "range": self.headers.get("Range")}
        upstream = proxy.upstreams.get(dst)
        if upstream is None:
            self.reply(404, "NOT_FOUND")
            record.update(status=404, t1=proxy.clock.now(), injected="unknown-destination")
            proxy.recorder.add(record)
            return
        fault = proxy.faults.decide(proxy.role, digest, attempt, t0, path=rest, method=method)
        if fault == "503":
            self.reply(503, "UNAVAILABLE")
            record.update(status=503, t1=proxy.clock.now(), injected="503")
            proxy.recorder.add(record)
            return
        connection = http.client.HTTPConnection(upstream[0], upstream[1], timeout=60)
        headers = {k: v for k, v in self.headers.items() if k.lower() not in HOP}
        try:
            connection.request(method, rest, body=body or None, headers=headers)
            response = connection.getresponse()
        except (OSError, http.client.HTTPException):
            connection.close()
            self.reply(502, "UNAVAILABLE")
            record.update(status=502, t1=proxy.clock.now(), injected="upstream-unreachable")
            proxy.recorder.add(record)
            return
        status = response.status
        declared = response.getheader("Content-Length")
        buffered = None
        if declared is None:
            buffered = response.read()
            declared = len(buffered)
        total = int(declared)
        record.update(status=status, length=total)
        self.send_response(status)
        for k, v in response.getheaders():
            if k.lower() not in HOP and k.lower() not in ("server", "date"):
                self.send_header(k, v)
        self.send_header("Content-Length", str(total))
        self.end_headers()
        hasher = hashlib.sha256() if digest and status == 200 else None
        corrupt = proxy.role == "fabric" and status == 200 and digest and proxy.faults.corrupts(src, dst)
        flip_at = (proxy.faults.seed + sequence) % max(total, 1) if corrupt else -1
        stall = fault == "stall" and 200 <= status < 300
        sent = 0
        upstream_bytes = len(buffered) if buffered is not None else 0
        delayed = None
        try:
            while sent < total and method != "HEAD":
                count = min(65536, total - sent)
                if stall:
                    count = min(count, max(1, proxy.faults.stall_after(total) - sent))
                if delayed is not None:
                    block = delayed.read(count)
                elif buffered is not None:
                    block = buffered[sent:sent + count]
                else:
                    block = response.read(count)
                    upstream_bytes += len(block)
                if not block:
                    break
                if corrupt and sent <= flip_at < sent + len(block):
                    mutable = bytearray(block)
                    mutable[flip_at - sent] ^= 0x5A
                    block = bytes(mutable)
                    record["corrupted"] = True
                proxy.faults.wait(src, dst, len(block))
                self.wfile.write(block)
                now = proxy.clock.now()
                if record["t_first"] is None:
                    record["t_first"] = now
                record["t_last"] = now
                if hasher is not None:
                    hasher.update(block)
                proxy.recorder.add_bytes(src, dst, now, len(block))
                sent += len(block)
                if stall and sent >= proxy.faults.stall_after(total):
                    stall = False
                    record["injected"] = "stall"
                    deadline = time.monotonic() + proxy.faults.stall_seconds
                    # The origin has already started sending its response.
                    # Read it independently of the delayed client forwarding
                    # so origin egress and client ingress stay distinguishable.
                    with ThreadPoolExecutor(max_workers=1) as pool:
                        watcher = pool.submit(watch_disconnect, self.connection, proxy.clock, record, deadline)
                        if buffered is None:
                            delayed = tempfile.SpooledTemporaryFile(max_size=1 << 20)
                            while upstream_bytes < total:
                                tail = response.read(min(65536, total - upstream_bytes))
                                if not tail:
                                    break
                                delayed.write(tail)
                                upstream_bytes += len(tail)
                            delayed.seek(0)
                        watcher.result()
                    if proxy.faults.stall_disconnect() or record["client_abort_t"] is not None:
                        self.close_connection = True
                        break
        except (BrokenPipeError, ConnectionResetError, socket.timeout, OSError):
            record["aborted"] = True
            record["client_abort_t"] = record["client_abort_t"] or proxy.clock.now()
            self.close_connection = True
        finally:
            if delayed is not None:
                delayed.close()
            connection.close()
        record.update(body_bytes=sent, upstream_body_bytes=upstream_bytes,
                      t1=proxy.clock.now(), complete=sent == total and method != "HEAD")
        if hasher is not None and record["complete"]:
            record["body_sha256"] = hasher.hexdigest()
        if not record["complete"]:
            self.close_connection = True
        proxy.recorder.add(record)


class Webhook:
    """Collects controller events; answers 503 to the first rollout.started delivery, or to all while refusing."""

    refusing = False

    def __init__(self, clock):
        self.clock = clock
        self.lock = threading.Lock()
        self.records = []
        self.failed_once = False
        handler = type("WebhookHandler", (WebhookHandler,), {"collector": self})
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        self.server.daemon_threads = True
        threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.2}, daemon=True).start()
        self.port = self.server.server_address[1]

    def close(self):
        self.server.shutdown()
        self.server.server_close()

    def snapshot(self):
        with self.lock:
            return [dict(r) for r in self.records]


class WebhookHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    collector = None

    def log_message(self, *args):
        pass

    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        collector = self.collector
        t = collector.clock.now()
        try:
            event = json.loads(raw)
        except ValueError:
            event = None
        with collector.lock:
            status = 204
            first = not collector.failed_once and isinstance(event, dict) and event.get("type") == "rollout.started"
            if collector.refusing or first:
                collector.failed_once = True
                status = 503
            collector.records.append({"t": t, "status": status, "path": self.path,
                                      "raw": raw.decode("utf-8", "replace"), "event": event})
        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.end_headers()
