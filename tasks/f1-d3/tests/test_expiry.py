"""Offline tests of the check that lets hundreds of thousands of keys expire at one moment, with a few thousand."""
from contextlib import ExitStack
from functools import partial
from itertools import count
from threading import Lock, local
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

from native_grader.context import Inconclusive, TestFailure

import kv_stub
from kv_stub import Context, Judge
from _b2_wire import Wire, poll
import _bulk
import d2_expiry
from _probe import INTERVAL_S


class ExpiryClock:
    """Share the TTL schedule across the probe, clients and server. Socket I/O stays real."""
    def __init__(self):
        self.lock = Lock()
        self.now = 0.0

    def monotonic(self):
        with self.lock:
            return self.now

    def sleep(self, seconds):
        with self.lock:
            self.now += seconds

    def wait_to(self, deadline):
        with self.lock:
            self.now = max(self.now, deadline)

    def scan_dead_keys(self, sets):
        # Give each connection its own window, even if the pool runs the two jobs serially.
        window = local()
        window.monotonic = self.monotonic
        seconds = 0.2

        def scan(job):
            window.monotonic = count(self.monotonic(), 0.01).__next__
            return job()

        def run_scans(jobs):
            counts = _bulk.run_all([partial(scan, job) for job in jobs])
            self.sleep(seconds)
            return counts

        with patch.multiple(d2_expiry, time=window, run_all=run_scans):
            sets.scan_dead_keys(seconds)


class SetsTest(unittest.TestCase):
    def check(self, *mistakes, rss=9 << 20, **options):
        """One set of 2000 keys in a store of 8 MiB, from storing it until some of the keys have been written again."""
        clock = ExpiryClock()
        with patch.object(kv_stub, "time", clock), patch.multiple(_bulk, time=clock, RETRY_S=0.001), \
                Context(*mistakes, rss=lambda: rss, capacity=8 << 20, **options) as ctx, \
                patch.multiple(d2_expiry, time=clock, wait_to=clock.wait_to, LOADED=1, LOADED_BYTES=1040,
                               KEYS=2000, EVERY=20, STORE_S=2.0, WATCHED_S=0.0, PROBED=100):
            with Wire(ctx) as control:
                control.put(b"k%015d" % 0, bytes(1024))
                sets = d2_expiry.Sets(ctx, control)
                self.assertEqual({name: len(frames) for name, frames in sets.probes().items()},
                                 {"GET": 4096, "PUT": 100})
                with ExitStack() as stack:
                    channels = [stack.enter_context(_bulk.Channel(ctx)) for _ in range(d2_expiry.WRITERS)]
                    begin, end = sets.expire(channels, 0)
                    self.assertLess(begin, end)
                    clock.scan_dead_keys(sets)
                    scans = ctx.notes["scans_of_dead_keys"]
                    self.assertEqual(len(scans), 2)
                    self.assertGreater(min(scans), 0)
                sets.fill_up()
                with _bulk.Channel(ctx) as channel:
                    sets.write_dead_keys(channel)
                    sets.verify_written(channel, "in the end")

    def test_write_deadline_excludes_preparation_and_includes_every_last_reply(self):
        def store(last):
            ctx = Judge()
            sets = d2_expiry.Sets(ctx, None)
            clock = SimpleNamespace(monotonic=MagicMock(return_value=100.0))

            def prepare(keys):
                clock.monotonic.return_value += 1.0
                return [b"frame"]

            sets.expiring = SimpleNamespace(batch=prepare)
            writers = [MagicMock(), MagicMock()]
            writers[0].write.return_value = (last, [])
            writers[1].write.return_value = (103.0, [])
            with patch.multiple(d2_expiry, KEYS=2, WRITERS=2, STORE_S=15.0, time=clock):
                moment, _ = sets._store(writers, [b"x", b"y"])
                self.assertEqual(moment, 118.0)
                sets.expiring = SimpleNamespace(batch=lambda keys: [b"frame"])
                clock.monotonic.return_value = last
                writers[0].write.return_value = (117.1, [])
                self.assertEqual(sets._store(writers[:1], [b"x"], moment)[0], moment)
            self.assertEqual(ctx.notes["last_store_s"], 15.0)

        store(117.0)
        with self.assertRaisesRegex(TestFailure, "REQ-F1-ROB-004"):
            store(117.001)

    def test_a_correct_server(self):
        self.check()
        self.check(shift_s=0.080, overload=50)

    def test_mistakes(self):
        for mistake, message in (("late accounting", "STATS 1000 ms after the keys expired"),
                                 ("blind sweeper", "after its set expired, GET .* found NOT_FOUND"),
                                 ("forgotten versions", "after its set expired, GET .* found version 1 "),
                                 ("scan of expired keys", "a SCAN of keys that have expired returned")):
            with self.subTest(mistake), self.assertRaisesRegex(TestFailure, message):
                self.check(mistake)

    def test_memory_of_a_full_store(self):
        with patch.object(d2_expiry, "poll", lambda predicate, timeout, interval: poll(predicate, 0.5, interval)), \
                self.assertRaisesRegex(TestFailure, "REQ-F1-RES-002"):
            self.check(rss=(8 + 512 + 17) << 20)


class VersionsTest(unittest.TestCase):
    def check(self, *mistakes, **options):
        """Keys that expire with version 2 are created again, and the power is lost. Returns their versions."""
        clock = ExpiryClock()
        with patch.object(kv_stub, "time", clock), Context(*mistakes, **options) as ctx, Wire(ctx) as control:
            sets = d2_expiry.Sets(ctx, control)
            sets.dead_twice = [b"x%015d" % i for i in range(20)]
            for key in sets.dead_twice:
                control.put(key, b"first", ttl=50)
                control.put(key, b"second", ttl=50)
            clock.sleep(0.5)
            versions = sets.start_again()
            ctx.power_loss(torn=True)
            ctx.restart()
            with Wire(ctx) as sets.control:
                sets.verify_versions(versions)
        return set(versions.values())

    def test_a_correct_server(self):
        self.assertEqual(self.check(), {3})
        self.assertEqual(self.check(retained_s=0.3), {1})

    def test_a_recovery_that_goes_by_the_highest_version(self):
        with self.assertRaisesRegex(TestFailure, r"created again with version 1, found \('NOT_FOUND'"):
            self.check("highest version", retained_s=0.3)


class JudgeTest(unittest.TestCase):
    PERIODS = [(1.0, 4.0), (6.0, 9.0)]

    def judge(self, late=(), start=0.0):
        """Ten seconds of a GET and a PUT every millisecond, of which the GETs in `late` were not answered."""
        waited = {name: [0.001] * 10_000 for name in ("GET", "PUT")}
        for i in late:
            waited["GET"][i] = None
        d2_expiry.judge(Judge(), "test", {"start": start, "waited": waited}, self.PERIODS)

    def test_verdict(self):
        self.judge()
        self.judge(range(4000, 6000))                               # between the periods
        self.judge(range(2000, 2200))                               # one pause of a fifth of a second
        for late in (range(2000, 2201), [*range(1500, 1530), *range(7000, 7030)]):
            with self.assertRaisesRegex(TestFailure, "GET requests of other keys not answered OK within 100 ms"):
                self.judge(late)
        with self.assertRaises(Inconclusive):
            self.judge(start=1.0 + INTERVAL_S)

    def observe(self, answered, generator=None):
        """What observed() makes of the GET counter at the beginning and at the end, one second apart."""
        report = {"start": 0.0, "waited": {"GET": [0.001] * 1000, "PUT": [0.001] * 1000}}
        job = SimpleNamespace(wait_active=lambda: None, stop=lambda: None, proc=SimpleNamespace(poll=lambda: generator))
        prober = MagicMock()
        prober.__enter__.return_value.stop.return_value = report
        with patch.object(d2_expiry, "LoadJob", return_value=job), patch.object(d2_expiry, "run_args"), \
                patch.object(d2_expiry, "Prober", return_value=prober), \
                patch.object(d2_expiry, "_gets_answered", side_effect=answered), \
                patch.object(d2_expiry, "time", SimpleNamespace(monotonic=MagicMock(side_effect=[0.0, 1.0]))):
            with d2_expiry.observed(Judge(), "test", {}) as periods:
                periods.append((0.0, 1.0))

    def test_the_workload_has_to_run(self):
        self.observe([1000, 13_000])
        with self.assertRaisesRegex(TestFailure, "only 2900 GETs per second"):
            self.observe([1000, 3900])
        with self.assertRaises(Inconclusive):
            self.observe([1000, 13_000], generator=1)


if __name__ == "__main__":
    unittest.main()
