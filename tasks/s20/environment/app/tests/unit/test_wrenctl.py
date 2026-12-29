# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import http.server
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest

ROOT = Path(__file__).resolve().parents[2]


class FakeCoordinator(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path in ("/healthz", "/readyz"):
            body, status = b"ok\n", 200
        elif self.path == "/v1/workers":
            body = json.dumps({"workers": [{"id": "data-0", "addr": "http://h:7410", "state": "up",
                                            "shards": 2}]}).encode()
            status = 200
        else:
            body, status = b"{}", 404
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


class WrenctlTest(unittest.TestCase):
    def test_status_json_shape(self):
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), FakeCoordinator)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                endpoints = Path(tmp) / "endpoints.json"
                endpoints.write_text(json.dumps({"coordinator": f"http://127.0.0.1:{server.server_port}",
                                                 "workers": {"data-0": "http://h:7410"}}))
                result = subprocess.run([sys.executable, str(ROOT / "tools" / "wrenctl"), "--endpoints",
                                         str(endpoints), "status", "--json"], capture_output=True, text=True,
                                        timeout=30)
            self.assertEqual(result.returncode, 0, result.stderr)
            status = json.loads(result.stdout)
            self.assertTrue(status["coordinator"]["healthy"])
            self.assertEqual(status["workers"][0]["id"], "data-0")
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
