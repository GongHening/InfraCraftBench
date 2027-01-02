"""Offline tests of the check that sends SIGTERM while clients stall, idle and go on sending."""
from pathlib import Path
import time
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from native_grader.context import TestFailure

from kv_stub import Context, Stub
import d2_checks
import d2_shutdown
import ops
import _shutdown


class StalledClientsTest(unittest.TestCase):
    def check(self, *mistakes, large=1 << 18, **options):
        with Stub(*mistakes, **options) as stub, patch.multiple(
                d2_shutdown, IDLE=4, SLOW=1, STALLED=1, ACTIVE=2, LATE=1, LARGE=large, RESUME_S=0.3, EXIT_MS=2000), \
                patch.object(d2_checks, "_on_node", lambda ctx, *_: Path("/proc/net/tcp").read_text()):
            ctx = Context(stub)
            d2_shutdown.stalled_clients(ctx)
        return ctx.notes["responses"]

    def test_a_server_that_drains(self):
        responses = self.check()
        self.assertGreater(min(responses["active"]), 0)
        self.assertEqual(responses["late"], [d2_shutdown.LATE_GETS])
        self.assertEqual(responses["late_due"], [d2_shutdown.LATE_GETS])

    def test_rate_limited_active_client(self):
        # One 64 KiB response per 40 ms. A full pipeline takes about 1.28 s to drain.
        send = Stub._send

        def limited(stub, sock, data):
            frame = d2_shutdown.MEDIUM + 32
            for at in range(0, len(data), frame):
                if len(data) >= frame:
                    time.sleep(0.04)
                send(stub, sock, data[at:at + frame])

        with Stub(drain_s=3) as stub, patch.multiple(d2_shutdown, IDLE=1, SLOW=1, STALLED=0, ACTIVE=1, LATE=0), \
                patch.object(Stub, "_send", limited):
            ctx = Context(stub)
            d2_shutdown.stalled_clients(ctx)
            self.assertGreater(ctx.notes["active_before_signal"][0], 0)
            self.assertIsNotNone(stub.exited_ms)

    def test_a_server_that_waits_for_its_clients(self):
        with self.assertRaisesRegex(TestFailure, "still running 2000 ms after SIGTERM"):
            self.check("waiting")

    def test_a_server_that_takes_too_long(self):
        with self.assertRaisesRegex(TestFailure, "limit 2000 ms"):
            self.check(drain_s=2.5)

    def test_a_server_that_drops_what_it_has_not_sent(self):
        with self.assertRaisesRegex(TestFailure, "never became complete|not the first ones|only the first"):
            self.check("reset")

    def test_a_server_that_forgets_what_it_has_read(self):
        # Twelve responses of 1 MiB, more than the kernel takes from a server whose client does not read.
        with self.assertRaisesRegex(TestFailure, "had read 12 requests .* answered only the first [1-9]"):
            self.check("forgotten requests", large=1 << 20)


class VerdictTest(unittest.TestCase):
    def judge(self, answered, rest=b"", wrong=None, due=0):
        with Stub() as stub:
            client = d2_shutdown.Client(Context(stub), b"key", b"value")
            self.addCleanup(client.close)
            client.answered, client.wrong, client.due = answered, wrong, due
            client.rest += rest
            client.judge()

    def test_responses(self):
        self.judge([2, 1, 3])
        for answered, rest, wrong, message in (([1, 3, 4], b"", None, r"\[2\] are missing"),
                                               ([1, 2], b"\0", None, "1 bytes of a response"),
                                               ([1, 2], b"", "response 2, INTERNAL", "response 2, INTERNAL"),
                                               ([], b"", None, "no response at all")):
            with self.subTest(message), self.assertRaisesRegex(TestFailure, message):
                self.judge(answered, rest, wrong)
        self.judge([1, 2, 3], due=2)
        with self.assertRaisesRegex(TestFailure, "had read 3 requests .* answered only the first 2"):
            self.judge([1, 2], due=3)

    def test_late_last_frame_and_delayed_observation(self):
        # Agent RPC takes 300 ms, last frame arrives 4.6 s after delivery.
        # By the next poll the 5 s boundary has passed, but the exit was timely.
        ctx = Context(None, rebind=False)
        clock = SimpleNamespace(now=0.0)
        clock.monotonic = lambda: clock.now
        clock.sleep = lambda duration: setattr(clock, "now", clock.now + duration)
        ctx.connect = MagicMock()
        ctx.raw = MagicMock(side_effect=ConnectionRefusedError)
        ctx.http = MagicMock(return_value=(503, b""))
        ctx.wait_until = lambda predicate, **kw: predicate()
        ctx.schema = MagicMock()
        ctx.schema.request.return_value = b"get"
        ctx.schema.parse_response.return_value = MagicMock(ok=True)
        ctx.schema.parse_response.return_value.__getitem__.return_value = b"\x3c" * (1 << 20)

        def signal(name, kind, node):
            clock.sleep(0.3)
            return {"pid": 7, "signal": kind, "time_ms": 1300}

        ctx.signal = signal
        event = {"service": "kv", "pid": 7, "kind": "exit", "detail": "exit_code=0", "time_ms": 6100}
        ctx.restarts_or_exits = lambda since: [event] if clock.now >= 5.1 else []
        stream = MagicMock()
        stream.frames = [SimpleNamespace(request_id=5000 + i) for i in range(3)]

        def read(count, deadline):
            if count:
                return "started"
            stream.buf = b"partial" if deadline < 4.9 else b""
            clock.now = 5.5
            return "timeout" if stream.buf else "closed"

        stream.read.side_effect = read
        with patch.multiple(ops, time=clock, preload=MagicMock(), _Stream=MagicMock(return_value=stream)):
            ops.sigterm_drain(ctx)
        self.assertEqual(ctx.notes["exits"], [event])

    def test_fast_exit_and_old_events_with_the_same_pid(self):
        ctx = Context(None)
        earlier = {"service": "kv", "pid": 7, "kind": "exit", "detail": "exit_code=1", "time_ms": 20}
        fresh = dict(earlier, detail="exit_code=0", time_ms=999)
        events = [earlier]
        ctx.restarts_or_exits = lambda since: list(events)
        ctx.signal = lambda *a, **kw: {"signal": "TERM", "pid": 7, "time_ms": 1000}
        sent, matching = _shutdown.signal_running(ctx, ctx.services())
        self.assertEqual(matching(), [])
        events.append(fresh)
        self.assertEqual(_shutdown.wait_for_exits(ctx, sent, matching), [fresh])
        ctx.signal = lambda *a, **kw: {"signal": "TERM", "pid": 8, "time_ms": 1000}
        with self.assertRaisesRegex(TestFailure, "not confirmed"):
            _shutdown.signal_running(ctx, ctx.services())

    def test_exit(self):
        def judge(detail="exit_code=0", at=1000 + d2_shutdown.EXIT_MS, exited=True):
            event = {"kind": "exit", "detail": detail, "time_ms": at, "service": "kv", "pid": 7}
            _shutdown.judge_exits(Context(None), {("kv", 7): 1000}, [event] if exited else [])

        judge()
        for options, message in (({"detail": "signal=15"}, "expected exit code 0"), ({"at": 6001}, "exit 5001 ms"),
                                 ({"exited": False}, "still running")):
            with self.subTest(message), self.assertRaisesRegex(TestFailure, message):
                judge(**options)

    def test_exit_of_each_signalled_process_is_required(self):
        sent = {("kv", 7): 1000, ("admin", 8): 1050}
        kv = {"service": "kv", "pid": 7, "detail": "exit_code=0", "time_ms": 6000}
        admin = dict(kv, service="admin", pid=8, time_ms=6050)
        _shutdown.judge_exits(Context(None), sent, [kv, admin])
        for other in (kv, dict(admin, pid=9), dict(admin, service="worker")):
            with self.subTest(event=other), self.assertRaisesRegex(TestFailure, "still running"):
                _shutdown.judge_exits(Context(None), sent, [kv, other])

    def test_wrong_values_are_noticed(self):
        with Stub() as stub:
            ctx = Context(stub)
            with ctx.connect() as c:
                c.put(b"key", b"another value")
            client = d2_shutdown.Client(ctx, b"key", b"value")
            self.addCleanup(client.close)
            client.ask(2)
            client.answered_first()
            stub.terminate()
            client.read_to_the_end()
            self.assertEqual(client.answered, [1, 2])
            with self.assertRaisesRegex(TestFailure, "response 1, OK, does not carry the value"):
                client.judge()


if __name__ == "__main__":
    unittest.main()
