# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Optional S1 reference integration checks. Requires a JDK (17+) and Python."""
from contextlib import contextmanager, ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import queue
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE / "evaluator"))
import behavior  # noqa: E402

REQUEST = {"cmd": "op", "op": "get", "id": "one", "args": {"key": "aw=="}}
BODY = json.dumps({"status": "ok", "version": "9007199254740993", "value": "AA==",
                   "definite": True, "retryable": False}).encode()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_POST(self):
        self.close_connection = True
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.observed.put((self.path, request))
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Connection", "close")
        if self.path.startswith("/chunks/"):
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            for part in (BODY[:9], BODY[9:]):
                self.wfile.write(b"%x;x=1\r\n" % len(part) + part + b"\r\n")
            self.wfile.write(b"0\r\nX-End: done\r\n\r\n")
            return
        if self.path.startswith(("/short_ok/", "/short_retry/")):
            # A parseable prefix is not a complete reply, even if it would authorize a retry.
            body = BODY if self.path.startswith("/short_ok/") else json.dumps({
                "status": "error", "code": "UNAVAILABLE", "definite": True, "retryable": True,
            }).encode()
            self.send_header("Content-Length", str(len(body) + 1))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path.startswith("/metadata/"):
            self.send_header("X-Metadata", "a" * 10000)
        if not self.path.startswith("/eof/"):
            self.send_header("Content-Length", str(len(BODY)))
        self.end_headers()
        if self.path.startswith("/paused/"):
            self.wfile.write(BODY[:3])
            self.connection.settimeout(3)
            try:
                if not self.connection.recv(1):
                    self.server.cancelled.set()
            except ConnectionResetError:
                self.server.cancelled.set()
            except TimeoutError:
                pass
            return
        self.wfile.write(BODY)


class ReferenceSdk(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        directory = tempfile.TemporaryDirectory()
        cls.addClassCleanup(directory.cleanup)
        cls.out = Path(directory.name)
        cls.app = cls.out / "app"
        shutil.copytree(HERE.parent / "environment/app", cls.app)
        subprocess.run(["bash", HERE.parent / "solution/solve.sh", cls.app], check=True)
        java = cls.app / "sdk/java"
        (java / "classes").mkdir(exist_ok=True)
        subprocess.run(["javac", "--release", "17", "-encoding", "UTF-8", "-d", "classes",
                        "Json.java", "S1Client.java", "SdkTestee.java"], cwd=java, check=True)
        cls.env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1"}

    @contextmanager
    def client(self, language, gateway):
        endpoint = self.out / "endpoints.json"
        endpoint.write_text(json.dumps({"gateway": gateway}))
        with subprocess.Popen([self.app / "sdk" / language / "sdk-testee", "--endpoints", endpoint],
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, env=self.env) as proc:
            try:
                hello = behavior.exchange(proc, {"cmd": "hello"}, timeout=30)
                self.assertEqual(hello["lang"], language)
                yield proc
                self.assertEqual(behavior.exchange(proc, {"cmd": "close"})["result"], "ok")
                self.assertEqual(behavior.exchange(proc, {"cmd": "bye"})["result"], "ok")
                self.assertEqual(proc.wait(timeout=3), 0)
            finally:
                if proc.poll() is None:
                    proc.kill()

    def test_reference_matrix(self):
        rows = behavior.sdk_matrix(self.app, self.out, self.env, 7)
        self.assertEqual(len(rows), 22)
        self.assertEqual(len({(row["lang"], row["case"]) for row in rows}), 22)

    def test_connection_failure_before_post(self):
        # A reserved, non-listening loopback port can refuse the connection or let it time out.
        with socket.socket() as peer:
            peer.bind(("127.0.0.1", 0))
            url = f"http://127.0.0.1:{peer.getsockname()[1]}"
            for lang in ("python", "java"):
                with self.subTest(lang=lang), self.client(lang, url) as client:
                    reply = behavior.exchange(client, {"cmd": "connect", "config": {}})
                    self.assertEqual(reply["result"], "ok")
                    reply = behavior.exchange(client, REQUEST)
                    self.assertEqual((reply["result"], reply["attempts"]), ("error", 0))
                    self.assertIn(reply["code"], ("CONNECTION", "TIMEOUT"))

    def test_framing_cancellation_and_reconnect(self):
        with ExitStack() as stack:
            server = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), Handler))
            server.observed = queue.Queue()
            server.cancelled = threading.Event()
            worker = threading.Thread(target=server.serve_forever, args=(0.05,), daemon=True)
            worker.start()
            stack.callback(worker.join)
            stack.callback(server.shutdown)
            base = f"http://127.0.0.1:{server.server_port}"
            for lang in ("python", "java"):
                with self.subTest(lang=lang), self.client(lang, base) as client:
                    for kind in ("metadata", "chunks", "eof", "paused", "short_ok", "short_retry", "fixed"):
                        server.cancelled.clear()
                        config = {"base_url": f"{base}/{kind}", "timeout_ms": 300 if kind == "paused" else 1000}
                        for _ in range(2):
                            connected = behavior.exchange(client, {"cmd": "connect", "config": config})
                            self.assertEqual(connected["result"], "ok")
                        reply = behavior.exchange(client, REQUEST)
                        self.assertEqual(server.observed.get(timeout=1),
                                         (f"/{kind}/v1/op", {"op": "get", "key": "aw=="}))
                        self.assertTrue(server.observed.empty())
                        self.assertEqual((reply["attempts"], reply["id"]), (1, "one"))
                        if kind == "paused":
                            self.assertEqual((reply["result"], reply["code"]), ("error", "TIMEOUT"))
                            # The server must see an abort before close, reconnect or driver exit.
                            self.assertTrue(server.cancelled.wait(1), "request remained open after timeout")
                        elif kind in ("short_ok", "short_retry"):
                            self.assertEqual((reply["result"], reply.get("code"), reply["definite"]),
                                             ("error", "CONNECTION", False), (kind, reply))
                        else:
                            self.assertEqual((reply["result"], reply.get("version"), reply.get("value")),
                                             ("ok", "9007199254740993", "AA=="), (kind, reply))


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("The SDK matrix requires Python assertions.")
    unittest.main()
