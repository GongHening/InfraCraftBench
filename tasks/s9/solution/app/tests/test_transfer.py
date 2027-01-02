# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Requests of a download against a scripted peer: broken responses, backoff and cancellation."""
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import sys
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

APP = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(APP / "bramble"), str(APP / "loader")]

from common import Metrics
from transfer import BROKEN, RetrySchedule, Transfer, backoff

DATA = b"weights" * 50_000
CHUNK, OTHER = hashlib.sha256(DATA).hexdigest(), "0" * 64


class Peer(BaseHTTPRequestHandler):
    """Sends the body that the server holds, under a declared length that may be wrong."""

    def log_message(self, *args):
        pass

    def do_GET(self):
        self.server.requests.append(self.path)
        status, length = self.server.answer
        self.send_response(status)
        if length is not None:
            self.send_header("Content-Length", str(length))
        self.end_headers()
        self.wfile.write(DATA[:length or 0])


class TransferTest(unittest.TestCase):
    def setUp(self):
        self.peer = ThreadingHTTPServer(("127.0.0.1", 0), Peer)
        self.peer.requests, self.peer.answer = [], (200, len(DATA))
        threading.Thread(target=self.peer.serve_forever, daemon=True).start()
        self.addCleanup(self.peer.server_close)
        self.addCleanup(self.peer.shutdown)
        self.quarantined = []
        url = f"http://127.0.0.1:{self.peer.server_port}/prefix"
        cache = SimpleNamespace(staging=Path("/nonexistent"), state={}, lock=threading.RLock(),
                                save=lambda: None, flush=lambda: None)
        self.node = SimpleNamespace(
            id="n1", cache=cache, metrics=Metrics(), retries=RetrySchedule(cache),
            quarantined=lambda peer: False, quarantine=lambda peer, rollouts: self.quarantined.append(peer),
            sources={"n2": url, "origin": url})
        self.transfer = Transfer(self.node, "root")

    def wait_for(self, digest):
        return self.transfer.delayed_until(digest, "n2") - time.monotonic()

    def test_complete_response(self):
        self.assertEqual(self.transfer.request(CHUNK, "n2"), DATA)
        self.assertEqual(self.peer.requests, ["/prefix/v1/chunks/" + CHUNK])
        self.assertLessEqual(self.wait_for(CHUNK), 0)

    def test_incomplete_response_is_a_failure_and_its_bytes_count(self):
        for length in (len(DATA) + 1, None):
            self.peer.answer = 200, length
            status, _ = self.transfer.fetch("n2", "/")
            self.assertEqual(status, BROKEN)
        self.assertIn(b'ingress_bytes_total{node="n1",source="peer"} %d\n' % len(DATA), self.node.metrics.render())

    def test_corrupt_body_puts_the_peer_into_quarantine(self):
        self.assertIsNone(self.transfer.request(OTHER, "n2"))
        self.assertEqual(self.quarantined, ["n2"])

    def test_refused_chunk_delays_only_itself(self):
        self.peer.answer = 503, 0
        self.assertIsNone(self.transfer.request(CHUNK, "n2"))
        self.assertGreater(self.wait_for(CHUNK), .1)
        self.assertLessEqual(self.wait_for(OTHER), 0)

    def test_only_a_request_after_a_failure_is_a_retry(self):
        self.peer.answer = 503, 0
        self.transfer.request(CHUNK, "n2")
        self.assertNotIn(b"retries", self.node.metrics.render())
        self.peer.answer = 404, 0
        other = Transfer(self.node, "another-root")
        self.assertIsNone(other.request(CHUNK, "n2"))
        self.assertEqual(len(self.peer.requests), 1)
        with patch("transfer.time.time", return_value=time.time() + 1):
            self.transfer.request(CHUNK, "n2")
        self.transfer.request(CHUNK, "n2")
        self.assertIn(b'retries_total{node="n1",target="peer"} 1\n', self.node.metrics.render())

    def test_dead_peer_delays_every_chunk_until_it_answers(self):
        self.peer.answer = 502, 0
        self.assertIsNone(self.transfer.request(CHUNK, "n2"))
        self.assertGreater(self.wait_for(OTHER), .1)
        self.peer.answer = 404, 0
        self.assertIsNone(self.transfer.request(OTHER, "n2"))
        self.assertLessEqual(self.wait_for(OTHER), 0)
        self.assertEqual(self.transfer.misses, {OTHER: "n2"})

    def test_backoff_doubles_up_to_its_limit(self):
        for failures, seconds in ((1, .25), (2, .5), (3, 1), (6, 8), (20, 8)):
            delays = [backoff(failures) / seconds for _ in range(200)]
            self.assertTrue(.75 <= min(delays) < .9 and 1.35 < max(delays) <= 1.5, (failures, min(delays), max(delays)))

    def test_no_request_starts_after_a_cancellation(self):
        self.transfer.cancel()
        self.assertIsNone(self.transfer.request(CHUNK, "n2"))
        self.assertIsNone(self.transfer.manifest())
        self.assertEqual(self.peer.requests, [])


if __name__ == "__main__":
    unittest.main()
