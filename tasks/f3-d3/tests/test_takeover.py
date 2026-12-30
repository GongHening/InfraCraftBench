"""Offline checks of the takeover relay, with in-memory HTTP streams and synthetic kernel observations."""
import asyncio
import hashlib
from pathlib import Path
import socket
import struct
import sys
import time
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE / "python"))
try:
    from multinode import multinode_launch as launch
    from multinode import multinode_sandbox as sandbox
    from multinode.multinode_audit_timing import launch_execs
finally:
    sys.path.pop(0)


class LaunchSelectionTests(unittest.TestCase):
    def test_serial_orders_and_retries(self):
        for order in ((0, 1, 2, 3), (3, 2, 1, 0), (2, 0, 3, 1)):
            hold = launch.LaunchHold(4)
            for rank in (*order[:2], *order[:3]):
                self.assertIsNone(hold.select(f"worker-{rank}", 30001))
            node = f"worker-{order[-1]}"
            self.assertEqual(hold.select(node, 30002)["node"], node)
            self.assertEqual(hold.target, node)

    def test_http_path_and_message_boundaries(self):
        for prefix in (b"GET /launch", b"PUT /launch?job=foo", b"PATCH http://worker/launch"):
            header = prefix + b" HTTP/1.1\r\nExpect: 100-Continue\r\nCONTENT-length: 12\r\n\r\n"
            self.assertEqual(launch.framing(header), (b"/launch", 12, True))
        self.assertNotEqual(launch.framing(b"GET /launchpad HTTP/1.0\r\n\r\n")[0], b"/launch")
        with self.assertRaises(ValueError):
            launch.framing(b"GET /launch HTTP/1.0\r\nContent-Length: 4\r\nContent-Length: 6\r\n\r\n")

    def test_native_exec_requires_success_and_a_live_matching_caller(self):
        entries = [
            (1, "rank_execve", 5, 100, ""),
            (2, "sched_process_exit", 5, 200, ""),
            (3, "sched_process_exec", 5, 300, "filename=helper pid=5 old_pid=5"),
            (4, "rank_execveat", 7, 400, ""),
            (5, "sched_process_exec", 6, 500, "filename=/dev/fd/3 pid=6 old_pid=7"),
            (6, "rank_execve", 8, 600, ""),
            (7, "sched_process_exec", 8, 700, "filename=python pid=8 old_pid=8"),
        ]
        self.assertEqual(launch_execs(entries, "trace"), [
            {"pid": 6, "called_ns": 400, "exec_ns": 500,
             "trace_ref": {"file": "trace", "call_line": 4, "exec_line": 5}},
            {"pid": 8, "called_ns": 600, "exec_ns": 700,
             "trace_ref": {"file": "trace", "call_line": 6, "exec_line": 7}}])

    def test_redirect_is_scoped_and_undone_even_on_failure(self):
        net = object.__new__(sandbox.Network)
        net.names, net.tag = {"controller": "test-ns"}, "test"
        net.addresses = {"worker-0": "192.0.2.5"}
        with patch.object(sandbox, "run") as run:
            with self.assertRaisesRegex(RuntimeError, "observer"):
                with net.redirect_launches("controller", {"worker-0": ("192.0.2.5", 8080)}, 30000):
                    raise RuntimeError("observer")
            with self.assertRaises(ValueError):
                with net.redirect_launches("controller", {"worker-0": ("192.0.2.9", 8080)}, 30000):
                    self.fail("redirect escaped the task network")
        install, remove = run.call_args_list
        self.assertIn("test-ns", install.args[0])
        rule = install.kwargs["input"]
        self.assertIn("-d 192.0.2.5 --dport 8080 -m owner --uid-owner", rule)
        self.assertEqual(remove.kwargs["input"], rule.replace("-I OUTPUT", "-D OUTPUT"))


class Writer:
    """A stream writer whose tcp_info reflects the bytes its peer acknowledged."""

    def __init__(self, port):
        self.port = port
        self.data = bytearray()

    def get_extra_info(self, name):
        return self if name == "socket" else self.getsockname()

    def getpeername(self):
        return "192.0.2.5", 8080

    def getsockname(self):
        return "192.0.2.1", self.port

    def getsockopt(self, level, option, size):
        if level == socket.SOL_IP and option == launch.SO_ORIGINAL_DST:
            address, port = self.getpeername()
            return b"\0\0" + struct.pack("!H", port) + socket.inet_aton(address) + bytes(8)
        if level == socket.IPPROTO_TCP and option == socket.TCP_INFO:
            return bytes(120) + struct.pack("=Q", 1 + len(self.data))
        raise AssertionError("unexpected kernel observation")

    def write(self, data):
        self.data.extend(data)

    async def drain(self):
        pass

    def is_closing(self):
        return False

    def write_eof(self):
        pass

    def close(self):
        pass


class RelayTests(unittest.IsolatedAsyncioTestCase):
    async def until(self, condition):
        async def wait():
            while not condition():
                await asyncio.sleep(.001)
        await asyncio.wait_for(wait(), 2)

    async def test_one_complete_original_on_a_reused_connection_then_a_new_launch(self):
        worker = "worker-2"
        relay = launch.LaunchRelay(None, {worker: ("192.0.2.5", 8080)})
        previous = b"POST /look HTTP/1.1\r\nContent-Length: 8\r\n\r\n /launch"
        delayed = (b"PATCH /launch?x HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n"
                   b"3;extension\r\nabc\r\n2\r\n\x00x\r\n0\r\nTrailer: end\r\n\r\n")
        fresh = b"PUT /launch HTTP/1.0\r\nContent-Length: 3\r\n\r\nnew"
        old, new = asyncio.StreamReader(), asyncio.StreamReader()
        old_peer, new_peer = Writer(50001), Writer(50002)
        replies = [asyncio.StreamReader(), asyncio.StreamReader()]
        upstreams = [(replies[0], old_peer), (replies[1], new_peer)]
        with patch.object(launch.asyncio, "open_connection", side_effect=upstreams), relay.armed(1) as hold:
            first = asyncio.create_task(relay.session(old, Writer(40001)))
            old.feed_data(previous + delayed[:9])
            await self.until(lambda: old_peer.data == previous)
            old.feed_data(delayed[9:-2])
            await self.until(lambda: hold.target == worker)
            self.assertFalse(hold.captured.is_set())  # The trailer has no final blank line yet.
            old.feed_data(delayed[-2:])
            await self.until(hold.captured.is_set)
            self.assertEqual(hold.original["sha256"], hashlib.sha256(delayed).hexdigest())
            self.assertEqual(old_peer.data, previous)
            old.feed_eof()  # The controller has exited.
            hold.killed_ns = time.monotonic_ns()
            second = asyncio.create_task(relay.session(new, Writer(40002)))
            new.feed_data(fresh)
            await self.until(lambda: hold.waiting_ns is not None)
            hold.send.set()
            await self.until(hold.delivered.is_set)
            self.assertEqual(old_peer.data, previous + delayed)
            self.assertEqual(hold.sent["acked_after"] - hold.sent["acked_before"], len(delayed))
            self.assertEqual(hold.sent["sha256"], hold.original["sha256"])
            self.assertEqual(new_peer.data, b"")
            hold.release()
            await self.until(hold.forwarded.is_set)
            self.assertGreaterEqual(hold.fresh["sent_ns"], hold.release_ns)
            new.feed_eof()
            for reader in replies:
                reader.feed_eof()
            await asyncio.wait_for(asyncio.gather(first, second), 2)
            self.assertEqual(new_peer.data, fresh)

    async def test_server_greetings_and_private_single_line_commands_remain_bidirectional(self):
        relay = launch.LaunchRelay(None, {"worker-2": ("192.0.2.5", 8080)})
        for request in (b"PING\n", b"FENCE 7\r\n", b"\x01\x00\x02", b"READY"):
            reader, replies = asyncio.StreamReader(), asyncio.StreamReader()
            worker, client = Writer(50000), Writer(40000)
            with self.subTest(request=request), patch.object(launch.asyncio, "open_connection",
                    return_value=(replies, worker)), relay.armed(1) as hold:
                connection = asyncio.create_task(relay.session(reader, client))
                if request == b"READY":
                    replies.feed_data(b"server ready")
                    await self.until(lambda: client.data == b"server ready")
                reader.feed_data(request)
                await self.until(lambda: worker.data == request)
                replies.feed_data(b"ok")
                await self.until(lambda: client.data.endswith(b"ok"))
                self.assertFalse(hold.captured.is_set())
                reader.feed_eof()
                replies.feed_eof()
                await asyncio.wait_for(connection, 2)

    async def test_stalled_cumulative_ack_is_not_delivery(self):
        writer = Writer(50000)
        with patch.object(launch.time, "monotonic", side_effect=(1, 5)), self.assertRaises(TimeoutError):
            await launch.acknowledged(writer, 2)


if __name__ == "__main__":
    unittest.main()
