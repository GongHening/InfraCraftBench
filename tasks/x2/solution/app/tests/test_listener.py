# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Exercise the listener and replica calls without a running cluster or native libraries."""
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
import socket
import sys
from threading import Condition
import unittest
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "platform"), str(ROOT / "hng/python")]
import replicas  # noqa: E402
from quarry import Error, Unreachable  # noqa: E402
from service import Handler, QuarryHTTPServer  # noqa: E402


class ListenerTests(unittest.TestCase):
    def test_a_burst_of_connections_waits_for_accept(self):
        # Hold off accept() until every client has connected, as if the process
        # had used up its CPU quota while several services called it at once.
        with QuarryHTTPServer(("127.0.0.1", 0), Handler) as server, ExitStack() as clients:
            server.socket.settimeout(1)
            expected, accepted = [], []
            for _ in range(16):
                client = clients.enter_context(socket.create_connection(server.server_address, timeout=1))
                expected.append(client.getsockname())
            for _ in expected:
                conn, peer = server.get_request()
                server.close_request(conn)
                accepted.append(peer)
            self.assertCountEqual(accepted, expected)


class ReplicaSearchTests(unittest.TestCase):
    def setUp(self):
        group = self.group = replicas.Replicas.__new__(replicas.Replicas)
        group.token, group.telemetry = "internal", Mock()
        group.state = Mock(changed=Condition(), heads=lambda tenant: [3], reached=lambda *args, **kw: True)
        group.shards = [[replicas.Replica(0, i, f"replica-{i}:7070") for i in range(2)]]

    def search(self, deadline=None):
        request = dict(tenant="alpha", trace=None, body={}, deadline=deadline)
        return self.group.search(request, [1], 8, "g", "hng-128-v1", None)

    def test_slow_search_and_transport_failures(self):
        def slow(host, action, token, payload, timeout):
            if timeout < .72:
                raise TimeoutError
            return dict(position=3, results=[])

        with patch.object(replicas, "internal", side_effect=slow) as call, ThreadPoolExecutor(2) as pool:
            self.group.pool = pool
            self.assertEqual(self.search(), ([], []))
            self.assertEqual(call.call_args.kwargs["timeout"], 2.0)
            with self.assertRaisesRegex(Error, "SHARD_UNAVAILABLE"):
                self.search(replicas.now_ms() + 5000)
            self.assertEqual(call.call_args.kwargs["timeout"], .65)
            call.side_effect = Unreachable
            self.assertEqual(self.search(), ([], [0]))
        self.assertTrue(all(r.searches == 0 for r in self.group.shards[0]))

    def test_hedge_and_total_budget_with_stalled_replicas(self):
        # The two RPCs stay queued. Advance the clock by each requested wait.
        for deadline, total, error in ((None, 4.0, "SHARD_UNAVAILABLE"), (5000, 1.3, "SHARD_UNAVAILABLE"),
                                       (1120, .12, "DEADLINE_EXCEEDED")):
            elapsed = 0
            starts = []

            def submit(*args):
                starts.append(elapsed)
                return Future()

            def wait(running, timeout, mode):
                nonlocal elapsed
                elapsed += timeout
                return set(), set(running)

            self.group.pool = Mock(submit=submit)
            with self.subTest(deadline=deadline), patch.object(replicas, "time", monotonic=lambda: elapsed), \
                    patch.object(replicas, "now_ms", side_effect=lambda: 1000 + round(elapsed * 1000)), \
                    patch.object(replicas, "wait", wait):
                with self.assertRaisesRegex(Error, error):
                    self.search(deadline)
                self.assertEqual(starts, [0, .03])
                self.assertAlmostEqual(elapsed, total)


if __name__ == "__main__":
    unittest.main()
