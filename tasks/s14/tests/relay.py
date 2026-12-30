"""Relays in front of the services, and the runner of the submitted SDKs and deploy.sh.

The evaluator observes and disturbs the connections between the services here: it delays a dispatch, breaks
one in the middle, closes the port of an engine, cuts a service off or loses its answers.
"""
import http.client
import json
import os
import secrets
import shutil
import signal
import socketserver
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HOLDS, SWITCH, TRACE = Path("/holds"), Path("/switch"), Path("/trace")
TRACE_LOCK = threading.Lock()
# The client of the relay sets these for its own connection. It does not ask for compressed answers.
CONNECTION_HEADERS = {"connection", "transfer-encoding", "content-length", "host", "accept-encoding"}


class Server(ThreadingHTTPServer):
    # The default backlog of 5 delays bursts of connections by whole seconds.
    request_queue_size = 128


class Relay(BaseHTTPRequestHandler):
    # Every line of a stream is one small write.
    disable_nagle_algorithm = True

    def read_body(self):
        if "chunked" not in self.headers.get("Transfer-Encoding", "").lower():
            return self.rfile.read(int(self.headers.get("Content-Length", 0)))
        body = b""
        while size := int(self.rfile.readline().partition(b";")[0], 16):
            body += self.rfile.read(size)
            self.rfile.readline()
        while self.rfile.readline().strip():
            pass
        return body

    def service_headers(self):
        """The headers of the request without those that belong to one connection."""
        return {name: value for name, value in self.headers.items() if name.lower() not in CONNECTION_HEADERS}

    def exchange(self, address, body=b""):
        """Forward the request and read the whole answer: status, content type and body."""
        upstream = http.client.HTTPConnection(*address, timeout=180)
        try:
            upstream.request(self.command, self.path, body=body or None, headers=self.service_headers())
            response = upstream.getresponse()
            return response.status, response.getheader("Content-Type", "application/json"), response.read()
        finally:
            upstream.close()

    def answer(self, status, content_type, body):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def selected_fault(service):
    """The fault that the driver selected for a service, "" for none."""
    try:
        return (SWITCH / service).read_text()
    except FileNotFoundError:
        return ""


def append(name, record):
    with TRACE_LOCK, open(TRACE / name, "a", encoding="utf-8") as log:
        log.write(json.dumps(record, separators=(",", ":")) + "\n")


class ControlRelay(Relay):
    """The control service as gateway c3 reaches it."""
    service = ("control", 8300)

    def do_GET(self):
        if selected_fault("control") == "cut":
            self.send_error(503)
            return
        self.answer(*self.exchange(self.service))


class BillingRelay(Relay):
    """The billing service as the gateways reach it."""
    service = ("billing", 8400)

    def forward(self):
        started = time.monotonic_ns()
        fault = selected_fault("billing")
        body = self.read_body()
        status = 503
        try:
            if fault == "cut":
                self.send_error(status)
                return
            try:
                reply = self.exchange(self.service, body)
            except (OSError, http.client.HTTPException):
                self.send_error(status)
                return
            status = reply[0]
            if fault != "lose-replies":
                self.answer(*reply)
        finally:
            # Without an answer the client reads the end of the connection.
            self.close_connection = True
            append("calls.jsonl", dict(client=self.client_address[0], method=self.command, path=self.path,
                                       fault=fault, status=status, start_ns=started, end_ns=time.monotonic_ns()))

    do_GET = forward
    do_POST = forward


def wait_for_release(rid, holds, trace, timeout=180):
    """Only evaluator-created slots can pause a dispatch. Never use a caller ID as a path."""
    for slot in ("X", "Y"):
        barrier = holds / slot
        try:
            if barrier.read_text() != rid:
                continue
        except FileNotFoundError:
            continue
        start = time.monotonic_ns()
        (trace / (slot + ".arrived")).touch()
        while barrier.exists():
            if time.monotonic_ns() - start >= timeout * 1_000_000_000:
                return dict(slot=slot, held_ns=start, expired=True)
            time.sleep(.005)
        return dict(slot=slot, held_ns=start, expired=False)
    return None


def lines_before_cut(rid):
    """How many lines of the engine's answer reach the gateway before the connection breaks. None is all."""
    try:
        cut = json.loads((HOLDS / "cut").read_text())
    except FileNotFoundError:
        return None
    return cut["lines"] if cut["request_id"] == rid else None


class DispatchRelay(Relay):
    """One engine as the gateways reach it."""
    service_port = 8100

    def forward(self):
        if self.path != "/v1/generate":
            self.stream(self.read_body(), self.service_headers(), None, {})
            return
        started = time.monotonic_ns()
        start_ms = time.time_ns() // 1_000_000
        rid = self.headers.get("X-LF-Request-Id")
        body = self.read_body()
        append("arrivals.jsonl", dict(request_id=rid, arrived_ns=time.monotonic_ns()))
        tag = "s14-" + secrets.token_hex(18)
        hold = wait_for_release(rid, HOLDS, TRACE)
        try:
            submitted = json.loads(body)
        except ValueError:
            submitted = {}
        record = dict(request_id=rid, tag=tag, submitted_tag=self.headers.get("X-IDD-Request-Id"), status=0,
                      start_ns=started, start_ms=start_ms, hold=hold, timed_out=False, dropped=0,
                      forwarded_ns=time.monotonic_ns(), payload=submitted, device=os.environ["S14_ENGINE"])
        try:
            headers = {name: value for name, value in self.service_headers().items()
                       if name.lower() != "x-idd-request-id"}
            record["cut_after_lines"] = lines_before_cut(rid)
            self.stream(body, {**headers, "X-IDD-Request-Id": tag}, record["cut_after_lines"], record)
        finally:
            append("requests.jsonl", dict(record, ended_ns=time.monotonic_ns()))

    def stream(self, body, headers, lines, record):
        """Pass the answer on line by line. After a cut the engine still finishes, but nothing more passes."""
        failure = None
        started = False
        upstream = http.client.HTTPConnection(os.environ["S14_ENGINE"], self.service_port, timeout=180)
        try:
            upstream.request(self.command, self.path, body=body or None, headers=headers)
            response = upstream.getresponse()
            record["status"] = response.status
            if lines != 0:
                started = True
                self.send_response(response.status)
                self.send_header("Content-Type", response.getheader("Content-Type", "application/json"))
                self.send_header("Connection", "close")
                self.end_headers()
            for number, line in enumerate(response):
                if lines is not None and number >= lines:
                    record["dropped"] += 1
                    continue
                self.wfile.write(line)
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass
        except TimeoutError:
            record["timed_out"] = True
            failure = 504
        except OSError:
            failure = 503
        finally:
            upstream.close()
            self.close_connection = True
        if failure and not started and lines != 0:
            self.send_error(failure)

    do_GET = forward
    do_POST = forward


def serve_dispatch(node, address, stopped):
    """Serve one engine. While the evaluator asks for it the port is closed, so connections are refused."""
    refuse = HOLDS / f"refuse-{node}"
    while not stopped.is_set():
        if refuse.exists():
            time.sleep(.02)
            continue
        with Server(address, DispatchRelay) as server:
            thread = threading.Thread(target=server.serve_forever, args=(.05,), daemon=True)
            thread.start()
            while not refuse.exists() and not stopped.wait(.02):
                pass
            server.shutdown()
            thread.join()


def run_deploy(tree, action, inventory, timeout):
    """One deploy.sh command in a private copy of the submission with its build output."""
    arguments = ["bash", "deploy.sh", action, "--inventory", str(tree / "inventory.json")]
    endpoints = tree / "endpoints.json"
    if action == "up":
        arguments += ["--out", str(endpoints)]
    (tree / "inventory.json").write_text(json.dumps(inventory))
    # A process that outlives deploy.sh may hold its output open, so the output goes to files.
    with tempfile.TemporaryFile() as stdout, tempfile.TemporaryFile() as stderr:
        child = subprocess.Popen(arguments, cwd=tree, stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr,
                                 start_new_session=True)
        try:
            status = child.wait(timeout)
        except subprocess.TimeoutExpired:
            status = None
        try:
            os.killpg(child.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        child.wait()
        texts = []
        for stream in (stdout, stderr):
            stream.seek(0)
            texts.append(stream.read(1 << 16).decode("utf-8", "replace"))
    return dict(exit_code=status, stdout=texts[0], stderr=texts[1],
                endpoints=endpoints.read_text(errors="replace") if endpoints.is_file() else None)


class SDK(socketserver.StreamRequestHandler):
    def deploy(self):
        request = json.loads(self.rfile.readline())
        tree = Path("/tmp/deploy")
        if not tree.exists():
            shutil.copytree("/source", tree, symlinks=True, ignore=shutil.ignore_patterns(".lf-build"))
            for part in ("bin", "services", "sdk"):
                shutil.copytree(Path("/artifacts") / part, tree / ".lf-build" / part)
        self.wfile.write(json.dumps(run_deploy(tree, **request)).encode() + b"\n")

    def handle(self):
        language = self.rfile.readline(24).strip().decode()
        if language == "deploy":
            return self.deploy()
        if language not in {"python", "typescript"}:
            return
        with subprocess.Popen([f"/sdk/{language}/sdk-testee"], bufsize=0, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              cwd="/tmp") as child:
            def receive():
                try:
                    while block := self.rfile.read1(65536):
                        child.stdin.write(block)
                except OSError:
                    pass
                finally:
                    try:
                        child.stdin.close()
                        child.wait(2)
                    except (OSError, subprocess.TimeoutExpired):
                        child.kill()

            transfer = threading.Thread(target=receive, daemon=True)
            transfer.start()
            try:
                shutil.copyfileobj(child.stdout, self.wfile, length=65536)
            except OSError:
                pass
            finally:
                if child.poll() is None:
                    child.kill()


if __name__ == "__main__":
    role = sys.argv[1]
    if role == "control":
        Server(("0.0.0.0", 8300), ControlRelay).serve_forever()
    elif role == "billing":
        Server(("0.0.0.0", 8400), BillingRelay).serve_forever()
    elif role == "dispatch":
        serve_dispatch(os.environ["S14_ENGINE"], ("0.0.0.0", 8100), threading.Event())
    else:
        socketserver.ThreadingTCPServer(("127.0.0.1", 8731), SDK).serve_forever()
