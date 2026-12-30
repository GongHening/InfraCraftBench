# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from wrenloader.health import EVIDENCE, Health


class HealthTest(unittest.TestCase):
    def worker(self, ready):
        """A worker whose answers wait for the event."""
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                ready.wait(30)
                self.send_response(404)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, *args):
                pass

            def handle(self):
                try:
                    super().handle()
                except ConnectionError:
                    pass  # The probe gave up.

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, args=(.05,), daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        self.addCleanup(ready.set)
        return f"http://127.0.0.1:{server.server_port}"

    def until(self, condition):
        deadline = time.monotonic() + 30
        while not condition():
            self.assertLess(time.monotonic(), deadline, "condition not reached")
            time.sleep(.05)

    def test_only_the_late_worker_is_late(self):
        timely, held = threading.Event(), threading.Event()
        timely.set()
        health = Health({"a": self.worker(timely), "b": self.worker(held)}, "p", 4, lambda: None)
        self.addCleanup(health.close)
        self.until(lambda: health.verdicts == {"a": False, "b": True})
        self.assertTrue(health.alive("a") and health.late("b"))
        self.assertFalse(health.alive("b") or health.late("a"))
        held.set()
        self.until(lambda: health.verdicts == {"a": False, "b": False})
        self.assertTrue(health.alive("b"))

    def test_an_outage_is_no_evidence_against_one_worker(self):
        held = threading.Event()
        health = Health({"a": self.worker(held), "b": self.worker(held)}, "p", 4, lambda: None)
        self.addCleanup(health.close)
        self.until(lambda: all(len(starts) == EVIDENCE for starts in health.late_since.values()))
        self.assertFalse(health.alive("a") or health.alive("b"))
        self.assertEqual(health.verdicts, {"a": None, "b": None})

    def test_an_unreachable_worker_is_failing_but_not_late(self):
        timely = threading.Event()
        timely.set()
        health = Health({"a": self.worker(timely), "b": "http://127.0.0.1:1"}, "p", 4, lambda: None)
        self.addCleanup(health.close)
        self.until(lambda: health.verdicts["a"] is False and not health.alive("b"))
        self.assertFalse(health.late("b"))


if __name__ == "__main__":
    unittest.main()
