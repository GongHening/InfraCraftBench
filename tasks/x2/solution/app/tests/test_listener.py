# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Exercise the listener without a running cluster or native libraries."""
from contextlib import ExitStack
from pathlib import Path
import socket
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "platform"), str(ROOT / "hng/python")]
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


if __name__ == "__main__":
    unittest.main()
