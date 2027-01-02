"""Offline tests of the latency probe: what counts as a slow second, and what it measures at a server that pauses."""
from contextlib import ExitStack
from pathlib import Path
import select
import socket
from tempfile import TemporaryDirectory
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from kv_stub import SCHEMA, Context, Stub
import _probe


class SlowSecondsTest(unittest.TestCase):
    def slow(self, late, periods=((100.0, 103.0),), waited=0.030):
        """The seconds found in three seconds that begin at 100.0, with the requests in `late` waiting so long."""
        results = [0.001] * 3000
        for i in late:
            results[i] = waited
        found = _probe.slow_seconds({"start": 100.0, "waited": {"GET": results}}, "GET", list(periods))
        return [(round(at, 3), count) for at, count in found]

    def test_more_than_one_percent_of_a_second(self):
        self.assertEqual(self.slow(range(0, 1000, 100)), [])
        self.assertEqual(self.slow(range(0, 1000, 90)), [(100.0, 12)])
        self.assertEqual(self.slow(range(0, 3000, 100)), [])
        self.assertEqual(self.slow(range(500, 511), waited=None), [(100.5, 11)])
        self.assertEqual(self.slow(range(500, 600), waited=0.025), [])

    def test_a_pause_counts_once_wherever_it_falls(self):
        self.assertEqual(self.slow(range(950, 1050)), [(100.95, 100)])
        self.assertEqual(self.slow([*range(950, 1050), *range(2000, 2030)]), [(100.95, 100), (102.0, 30)])
        self.assertEqual(self.slow(range(100, 2100)), [(100.1, 1000), (101.1, 1000)])

    def test_only_the_periods_count(self):
        self.assertEqual(self.slow(range(100, 200), periods=[(101.0, 103.0)]), [])
        self.assertEqual(self.slow(range(990, 1090), periods=[(101.0, 103.0)]), [(101.0, 90)])
        self.assertEqual(self.slow(range(500, 600), periods=[(100.0, 100.505), (100.505, 102.0)]), [(100.505, 95)])


class MeasureTest(unittest.TestCase):
    def setUp(self):
        self.stub = Stub()
        self.addCleanup(self.stub.close)
        self.ctx = Context(self.stub)
        with self.ctx.connect() as c:
            c.put(b"key", b"value")
        self.requests = {"GET": [SCHEMA.request("GET", 1, {"Key": b"key"})],
                         "PUT": [SCHEMA.request("PUT", 1, {"Key": b"key", "Value": b"value"})]}

    def measure(self, samples, *, pause=False):
        """Send exactly one pair per simulated tick, then drain the real loopback sockets."""
        host, port = self.stub.addr.split(":")
        hello = SCHEMA.request("HELLO", 1, {"MinVersion": 1, "MaxVersion": 1, "Capabilities": 0, "ClientName": b""})
        # Keep the whole burst below the in-flight limit even if the host
        # deschedules the server or the probe during the send phase.
        self.assertLess(samples * len(self.requests), _probe.CONNECTIONS * _probe.IN_FLIGHT)
        ticks = 0
        draining = None
        ours, stop = socket.socketpair()

        def clock():
            elapsed = 0.0 if draining is None else time.monotonic() - draining
            return ticks * _probe.INTERVAL_S + elapsed

        def poll(read, write, errors, timeout):
            nonlocal ticks, draining
            if stop in read:
                ticks += 1
                if ticks < samples:
                    return [], [], []
                ours.close()
                paused.close()
                # The drain deadline must keep advancing even if a reply is missing.
                draining = time.monotonic()
            return select.select(read, write, errors, timeout)

        def started(at):
            if pause:
                paused.enter_context(self.stub.lock)

        with ours, stop, ExitStack() as paused, \
                patch.object(_probe, "time", SimpleNamespace(monotonic=clock)), \
                patch.object(_probe, "select", SimpleNamespace(select=poll)):
            report = _probe.measure((host, int(port)), hello, self.requests, stop, started)
        for name in self.requests:
            self.assertEqual(len(report["waited"][name]), samples)
        return report

    def test_a_pause_of_the_server(self):
        report = self.measure(300, pause=True)
        for name in ("GET", "PUT"):
            waited = report["waited"][name]
            self.assertGreater(len(waited), 100)
            self.assertNotIn(None, waited)
            self.assertGreater(max(waited), 0.1)
            self.assertLess(max(waited), 2)

    def test_requests_that_are_not_answered_ok(self):
        self.requests["GET"] = [SCHEMA.request("GET", 1, {"Key": b"no such key"})]
        report = self.measure(200)
        self.assertEqual(set(report["waited"]["GET"]), {None})
        self.assertNotIn(None, report["waited"]["PUT"])

    def test_prober_returns_a_report(self):
        # Exercise the real subprocess and its start/stop protocol separately.
        with TemporaryDirectory() as tmp:
            self.ctx.out = Path(tmp)
            with _probe.Prober(self.ctx, self.requests, "probe") as prober:
                report = prober.stop()
        self.assertLessEqual(report["start"], time.monotonic())
        gets, puts = report["waited"]["GET"], report["waited"]["PUT"]
        self.assertEqual(len(gets), len(puts))
        self.assertTrue(gets)
        self.assertIsNotNone(gets[0])
        self.assertIsNotNone(puts[0])

    def test_a_connection_that_fails(self):
        with TemporaryDirectory() as tmp:
            self.ctx.out = Path(tmp)
            with _probe.Prober(self.ctx, self.requests, "probe") as prober:
                self.stub.terminate()
                time.sleep(1.5)
                with self.assertRaisesRegex(AssertionError, "the server closed a connection"):
                    prober.stop()


if __name__ == "__main__":
    unittest.main()
