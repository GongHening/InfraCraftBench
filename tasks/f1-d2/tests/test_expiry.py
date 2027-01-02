"""Offline tests of the check that lets hundreds of thousands of keys expire at one moment, with a few thousand."""
from contextlib import ExitStack
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

from native_grader.context import Inconclusive, TestFailure

from kv_stub import Context, Stub
from _b2_wire import Wire, poll
import _bulk
import d2_expiry
from _probe import INTERVAL_S


class SetsTest(unittest.TestCase):
    def check(self, *mistakes, rss=9 << 20, **options):
        """One set of 2000 keys in a store of 8 MiB, from storing it until some of the keys have been written again."""
        with Stub(*mistakes, capacity=8 << 20, **options) as stub, patch.object(_bulk, "RETRY_S", 0.001), \
                patch.multiple(d2_expiry, LOADED=1, LOADED_BYTES=1040, KEYS=2000, EVERY=20, STORE_S=1.0, WATCHED_S=0.0,
                               PROBED=100):
            ctx = Context(stub, rss=lambda: rss)
            with Wire(ctx) as control:
                control.put(b"k%015d" % 0, bytes(1024))
                sets = d2_expiry.Sets(ctx, control)
                self.assertEqual({name: len(frames) for name, frames in sets.probes().items()},
                                 {"GET": 4096, "PUT": 100})
                with ExitStack() as writers:
                    channels = [writers.enter_context(_bulk.Channel(ctx)) for _ in range(d2_expiry.WRITERS)]
                    begin, end = sets.expire(channels, 0)
                    self.assertLess(begin, end)
                    self.scan_once(sets)
                sets.fill_up()
                with _bulk.Channel(ctx) as channel:
                    sets.write_dead_keys(channel)
                    sets.verify_written(channel)

    def test_write_deadline_includes_last_reply_and_excludes_frame_preparation(self):
        def store(last):
            ctx = Context(None)
            sets = d2_expiry.Sets(ctx, None)
            clock = SimpleNamespace(monotonic=MagicMock(return_value=100.0))

            def prepare(keys):
                clock.monotonic.return_value += 1.0
                return [b"frame"]

            sets.expiring = SimpleNamespace(batch=prepare)
            channels = [MagicMock(), MagicMock()]
            channels[0].write.return_value = (last, [])
            channels[1].write.return_value = (103.0, [])
            with patch.multiple(d2_expiry, KEYS=2, WRITERS=2, STORE_S=10.0, time=clock):
                moment, _ = sets._store(channels, [b"x", b"y"])
            self.assertEqual(moment, 113.0)
            self.assertEqual(ctx.notes["last_store_s"], 10.0)

        store(112.0)
        with self.assertRaisesRegex(TestFailure, "REQ-F1-ROB-004"):
            store(112.001)

    def scan_once(self, sets):
        # Advance virtual time only after both real SCAN replies. Leave socket deadlines on real time.
        clock = SimpleNamespace(monotonic=MagicMock(return_value=0.0))
        original = Wire.scan

        def advance():
            clock.monotonic.return_value += 3.0

        replies = threading.Barrier(2, action=advance, timeout=10.0)

        def scan(connection, *args):
            page = original(connection, *args)
            replies.wait()
            return page

        def delayed_workers(jobs):
            advance()  # Starting the workers takes a whole observation window.
            return _bulk.run_all(jobs)

        with patch.object(Wire, "scan", scan), patch.multiple(d2_expiry, time=clock, run_all=delayed_workers):
            self.assertEqual(sets.scan_dead_keys(), (3.0, 6.0))
        self.assertEqual(sets.ctx.notes["scans_of_dead_keys"], [1, 1])

    def test_scan_requires_both_connections(self):
        with Stub() as stub, patch.object(d2_expiry, "run_all", return_value=[1, 0]):
            with self.assertRaisesRegex(Inconclusive, "both connections"):
                d2_expiry.Sets(Context(stub), None).scan_dead_keys()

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


class JudgeTest(unittest.TestCase):
    PERIODS = [(1.0, 4.0), (6.0, 9.0)]

    def judge(self, late=(), start=0.0):
        """Ten seconds of a GET and a PUT every millisecond, of which the GETs in `late` were not answered."""
        waited = {name: [0.001] * 10_000 for name in ("GET", "PUT")}
        for i in late:
            waited["GET"][i] = None
        d2_expiry.judge(Context(None), "test", {"start": start, "waited": waited}, self.PERIODS)

    def test_verdict(self):
        self.judge()
        self.judge(range(4000, 6000))                               # between the periods
        self.judge(range(2000, 2200))                               # one pause of a fifth of a second
        for late in (range(2000, 2201), [*range(1500, 1530), *range(7000, 7030)]):
            with self.assertRaisesRegex(TestFailure, "GET requests of other keys not answered OK within 25 ms"):
                self.judge(late)
        with self.assertRaises(Inconclusive):
            self.judge(start=1.0 + INTERVAL_S)

    def observe(self, rate=12_000, generator=None, stalled=None, records=True):
        report = {"start": 0.0, "waited": {"GET": [0.001] * 3000, "PUT": [0.001] * 3000}}
        job = SimpleNamespace(wait_active=lambda: None, stop=lambda: None, proc=SimpleNamespace(poll=lambda: generator))
        prober = MagicMock()
        prober.__enter__.return_value.stop.return_value = report
        with TemporaryDirectory() as tmp, patch.object(d2_expiry, "LoadJob", return_value=job) as launch, \
                patch.object(d2_expiry, "run_args", return_value=["idload"]), \
                patch.object(d2_expiry, "Prober", return_value=prober), \
                patch.object(d2_expiry, "time", SimpleNamespace(monotonic=MagicMock(side_effect=[0.0, 3.0]))):
            with d2_expiry.observed(Context(None, out=Path(tmp)), "test", {}) as periods:
                periods.append((0.0, 3.0))
                args = launch.call_args.args[1]
                path = Path(args[args.index("--progress-jsonl") + 1])
                with path.open("w") as log:
                    for i in range(31 if records else 0):
                        n = i * rate // 10
                        row = {"at_ns": i * 100_000_000}
                        for op in ("GET", "PUT"):
                            sent = rate if op == stalled and 10 <= i <= 20 else n
                            row[op] = dict(scheduled=n, sent=sent, answered=sent, ok=sent, failed=0)
                        print(json.dumps(row), file=log)
                    log.write('{"at_ns":')       # termination interrupted the last sample

    def test_the_workload_has_to_run(self):
        self.observe()
        with self.assertRaisesRegex(TestFailure, "only 5000 GETs per second"):
            self.observe(rate=5000)
        with self.assertRaises(Inconclusive):
            self.observe(generator=1)
        with self.assertRaises(Inconclusive):
            self.observe(records=False)
        for op in ("GET", "PUT"):
            with self.subTest(op), self.assertRaisesRegex(TestFailure, f"no WL-F1-A {op} progress"):
                self.observe(stalled=op)


if __name__ == "__main__":
    unittest.main()
