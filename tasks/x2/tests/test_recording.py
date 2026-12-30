# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Check the evaluator's loopback listener without a deployment."""
from contextlib import ExitStack
from http.client import HTTPConnection
import json
from pathlib import Path
import socket
import tempfile
import unittest
from unittest.mock import patch

from recording import EvaluatorHTTPServer, Proxy, Recorder


class RecordingTests(unittest.TestCase):
    def test_proxy_queues_a_whole_client_burst(self):
        # Model a descheduled accept loop. The open-loop driver can issue
        # twenty simultaneous requests, each with a fresh proxy connection.
        with EvaluatorHTTPServer(("127.0.0.1", 0), Proxy) as server, ExitStack() as stack:
            server.socket.settimeout(1)
            pending = set()
            for _ in range(20):
                client = stack.enter_context(socket.create_connection(server.server_address, timeout=1))
                pending.add(client.getsockname())
            for _ in range(len(pending)):
                conn, peer = server.get_request()
                server.close_request(conn)
                self.assertIn(peer, pending)
                pending.remove(peer)
            self.assertFalse(pending)

    def test_a_request_without_reply_is_a_failed_observation(self):
        with tempfile.TemporaryDirectory() as directory, socket.create_server(("127.0.0.1", 0)) as silent, \
                patch("recording.HTTPConnection", lambda host, port, timeout: HTTPConnection(host, port, timeout=.2)):
            address = "127.0.0.1:%d" % silent.getsockname()[1]
            recorder = Recorder(Path(directory), {"gateway":[address]}, {"tenants":{"alpha":"a"}}, 5)
            try:
                reply = recorder.request("retrieve", "load", "alpha", "POST", "/v1/retrieve", {})
            finally:
                recorder.stop()
            self.assertEqual(reply, (None, {}, b""))
            exchange = json.loads((Path(directory) / "exchanges.jsonl").read_text())
            self.assertIsNone(exchange["status"])


if __name__ == "__main__":
    unittest.main()
