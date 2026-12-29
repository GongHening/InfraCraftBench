"""Bounded development service relays for evaluator-driven partition and SDK isolation."""
import http.client
import json
import os
import secrets
import signal
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import shutil
import socketserver
import subprocess
import sys
import tempfile
import threading
from pathlib import Path


class ControlRelay(BaseHTTPRequestHandler):
    def do_GET(self):
        if Path("/switch/partitioned").exists():
            self.send_error(503)
            return
        upstream = http.client.HTTPConnection("control", 8300, timeout=180)
        try:
            upstream.request("GET", self.path, headers={"X-LF-Internal-Token": self.headers.get("X-LF-Internal-Token", "")})
            response = upstream.getresponse()
            data = response.read()
            self.send_response(response.status)
            self.send_header("Content-Type", response.getheader("Content-Type", "application/json"))
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        finally:
            upstream.close()


def wait_for_release(rid, holds=Path("/holds"), trace=Path("/trace"), timeout=180):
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


TRACE_LOCK = threading.Lock()


class DispatchRelay(BaseHTTPRequestHandler):
    def forward(self):
        started = time.monotonic_ns()
        start_ms = time.time_ns() // 1_000_000
        rid = self.headers.get("X-LF-Request-Id")
        submitted_tag = self.headers.get("X-IDD-Request-Id")
        tag = "s14-" + secrets.token_hex(18) if self.path == "/v1/generate" else None
        length = int(self.headers.get("Content-Length", 0))
        data = self.rfile.read(length) if length else None
        headers = {n: v for n, v in self.headers.items()
                   if n.lower() not in ("connection", "transfer-encoding", "host", "x-idd-request-id")}
        if tag:
            headers["X-IDD-Request-Id"] = tag
        hold = wait_for_release(rid) if tag else None
        forwarded = time.monotonic_ns()
        status = 0
        timed_out = False
        upstream = http.client.HTTPConnection(os.environ["S14_ENGINE"], 8100, timeout=180)
        try:
            upstream.request(self.command, self.path, body=data, headers=headers)
            response = upstream.getresponse()
            status = response.status
            self.send_response(response.status)
            self.send_header("Content-Type", response.getheader("Content-Type", "application/json"))
            self.send_header("Connection", "close")
            self.end_headers()
            for chunk in response:
                self.wfile.write(chunk)
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass
        except TimeoutError:
            timed_out = True
            self.send_error(504)
        except OSError:
            self.send_error(503)
        finally:
            upstream.close()
            self.close_connection = True
            if self.path == "/v1/generate":
                try:
                    submitted = json.loads(data or b"{}")
                except ValueError:
                    submitted = {}
                record = dict(request_id=rid, tag=tag, submitted_tag=submitted_tag,
                              status=status, start_ns=started, start_ms=start_ms, hold=hold, timed_out=timed_out,
                              forwarded_ns=forwarded, ended_ns=time.monotonic_ns(),
                              payload=submitted, device=os.environ["S14_ENGINE"])
                with TRACE_LOCK, open("/trace/requests.jsonl", "a", encoding="utf-8") as log:
                    log.write(json.dumps(record, separators=(",", ":")) + "\n")

    do_GET = forward
    do_POST = forward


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
    if sys.argv[1] == "control":
        ThreadingHTTPServer(("0.0.0.0", 8300), ControlRelay).serve_forever()
    elif sys.argv[1] == "dispatch":
        ThreadingHTTPServer(("0.0.0.0", 8100), DispatchRelay).serve_forever()
    else:
        socketserver.ThreadingTCPServer(("127.0.0.1", 8731), SDK).serve_forever()
